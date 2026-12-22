// Package cluster_test drives real Raft TCP links and gRPC servers in one
// process. The separate CLI smoke test exercises process crashes.
package cluster_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/satyaorz/stratadb/client"
	"github.com/satyaorz/stratadb/internal/cluster"
	"github.com/satyaorz/stratadb/internal/server"
	"google.golang.org/grpc"
)

type member struct {
	link    *gate
	backend *lostReply
	config  cluster.Config
	address string
	peer    string
	node    *cluster.Node
	srv     *grpc.Server
	served  chan error
}

type lab struct {
	t       *testing.T
	members [3]*member
	client  *client.Client
}

func listen(t *testing.T, addr string) net.Listener {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func testEngines(t *testing.T, test func(*testing.T, *lab)) {
	t.Helper()
	for _, engine := range []string{"memory", "lsm"} {
		t.Run(engine, func(t *testing.T) {
			test(t, newLab(t, engine))
		})
	}
}

func newLab(t *testing.T, engine string) *lab {
	t.Helper()
	l := &lab{t: t}
	var reserve []net.Listener
	addr := func() string {
		ls := listen(t, "127.0.0.1:0")
		reserve = append(reserve, ls)
		return ls.Addr().String()
	}
	var peers, seeds []string
	root := t.TempDir()
	for i := range l.members {
		id := fmt.Sprintf("n%d", i)
		m := &member{address: addr(), peer: addr(), config: cluster.Config{ID: id, Dir: filepath.Join(root, id), Bootstrap: i == 0}}
		m.config.Engine = engine
		if engine == "lsm" {
			m.config.FlushBytes = 1 // force table lookups and full merges in short runs
		}
		peers = append(peers, id+"="+m.address+"@"+m.peer)
		seeds = append(seeds, m.address)
		l.members[i] = m
	}
	c, err := client.New(seeds...)
	if err != nil {
		t.Fatal(err)
	}
	l.client = c
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
		for _, m := range l.members {
			l.stop(m)
		}
	})
	for _, ls := range reserve {
		if err := ls.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range l.members {
		m.config.Peers = strings.Join(peers, ",")
		l.start(m)
	}
	l.leader(nil)
	return l
}

func (l *lab) start(m *member) {
	m.link = &gate{Listener: listen(l.t, m.peer)}
	m.config.Stream = m.link
	n, err := cluster.Open(m.config)
	if err != nil {
		l.t.Fatal(err)
	}
	m.node = n
	m.backend = &lostReply{Node: n}
	m.srv = server.New(m.backend, n.Info)
	ls := listen(l.t, m.address)
	m.served = make(chan error, 1)
	go func() { m.served <- m.srv.Serve(ls) }()
}

func (l *lab) stop(m *member) {
	if m.node == nil {
		return
	}
	m.srv.Stop()
	if err := <-m.served; err != nil && err != grpc.ErrServerStopped {
		l.t.Error(err)
	}
	if err := m.node.Close(); err != nil {
		l.t.Error(err)
	}
	m.node = nil
}

func (l *lab) wait(what string, check func() bool) {
	l.t.Helper()
	ctx, cancel := context.WithTimeout(l.t.Context(), 12*time.Second)
	defer cancel()
	for !check() {
		select {
		case <-ctx.Done():
			l.t.Fatal("timeout waiting for", what)
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (l *lab) leader(exclude *member) *member {
	var winner *member
	l.wait("leader", func() bool {
		for _, m := range l.members {
			if m != exclude && m.node != nil && m.node.Info().Role == "Leader" {
				winner = m
				return true
			}
		}
		return false
	})
	return winner
}

func (l *lab) put(key, value string) uint64 {
	l.t.Helper()
	r, err := l.client.Put(l.t.Context(), key, []byte(value))
	if err != nil {
		l.t.Fatal(err)
	}
	return r.Revision
}

func (l *lab) converge() {
	l.t.Helper()
	marker := l.put("marker", "end")
	leader := l.leader(nil)
	index := leader.node.Info().CommitIndex
	l.wait("replicas at marker", func() bool {
		var previous string
		for _, m := range l.members {
			if m.node.Info().AppliedIndex < index {
				return false
			}
			h := sha256.New()
			view, err := m.node.StateView()
			if err != nil {
				l.t.Fatal(err)
			}
			if view.Revision() != marker {
				return false
			}
			if err := view.Encode(h); err != nil {
				l.t.Fatal(err)
			}
			digest := fmt.Sprintf("%x", h.Sum(nil))
			if previous != "" && previous != digest {
				return false
			}
			previous = digest
		}
		l.t.Log("replicas agree at revision", marker, "digest", previous)
		return true
	})
}

func TestSnapshotCatchup(t *testing.T) {
	testEngines(t, func(t *testing.T, l *lab) {
		leader := l.leader(nil)
		var follower *member
		for _, m := range l.members {
			if m != leader {
				follower = m
				break
			}
		}
		l.stop(follower)
		for i := range 150 {
			l.put("key", fmt.Sprint(i))
		}
		if err := leader.node.Snapshot(); err != nil {
			t.Fatal(err)
		}
		rev := l.put("later", "committed")
		l.start(follower)
		l.wait("installed snapshot", func() bool { return follower.node.Info().SnapshotIndex >= 150 })
		l.converge()
		for _, m := range l.members {
			l.stop(m)
		}
		for _, m := range l.members {
			l.start(m)
		}
		l.leader(nil)
		current, err := l.client.Get(t.Context(), "later")
		if err != nil || string(current.GetValue()) != "committed" || current.GetRevision() != rev {
			t.Fatal(current, err)
		}
		r, err := l.client.CompareAndSwap(t.Context(), "later", rev, []byte("after-restart"))
		if err != nil || !r.GetApplied() {
			t.Fatal(r, err)
		}
		l.converge()
	})
}

// Change the materialization strategy without changing voter identity. This
// exercises replay without a snapshot first, then cross-engine snapshot restore.
func TestSwitchEngine(t *testing.T) {
	l := newLab(t, "memory")
	rev := l.put("before", "v1")
	follower := l.members[1]
	if follower == l.leader(nil) {
		follower = l.members[2]
	}
	l.stop(follower)
	follower.config.Engine, follower.config.FlushBytes = "lsm", 1
	l.start(follower)
	for i := range 8 {
		l.put("scratch", fmt.Sprint(i))
	}
	l.converge()
	if err := follower.node.Snapshot(); err != nil {
		t.Fatal(err)
	}
	l.stop(follower)
	follower.config.Engine = "memory"
	l.start(follower)
	l.converge()
	got, err := l.client.CompareAndSwap(t.Context(), "before", rev, []byte("v2"))
	if err != nil || !got.GetApplied() {
		t.Fatal(got, err)
	}
	l.converge()
}
