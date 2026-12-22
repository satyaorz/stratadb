package cluster_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/satyaorz/stratadb/api/strata/v1"
	"github.com/satyaorz/stratadb/client"
	"github.com/satyaorz/stratadb/internal/cluster"
	"github.com/satyaorz/stratadb/internal/kv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// gate sits below Raft. Closing both inbound and outbound cached connections
// makes an isolated voter unreachable to its peers while gRPC stays live.
type gate struct {
	net.Listener
	mu       sync.Mutex
	isolated bool
	sockets  []net.Conn
}

func (g *gate) track(c net.Conn, err error) (net.Conn, error) {
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.isolated {
		_ = c.Close()
		return nil, errors.New("partition")
	}
	g.sockets = append(g.sockets, c)
	return c, nil
}

func (g *gate) Accept() (net.Conn, error) {
	for {
		c, err := g.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if tracked, err := g.track(c, nil); err == nil {
			return tracked, nil
		}
	}
}
func (g *gate) Dial(a raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return g.track(net.DialTimeout("tcp", string(a), timeout))
}
func (g *gate) partition(isolated bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.isolated = isolated
	for _, c := range g.sockets {
		_ = c.Close()
	}
	g.sockets = nil
}

type lostReply struct {
	*cluster.Node
	drop atomic.Bool
}

func (d *lostReply) Execute(ctx context.Context, c kv.Command) (kv.Result, error) {
	r, err := d.Node.Execute(ctx, c)
	if err == nil && r.Applied && d.drop.Swap(false) {
		return kv.Result{}, status.Error(codes.Unavailable, "injected reply loss")
	}
	return r, err
}

func TestPartitionAndReplyLoss(t *testing.T) {
	testEngines(t, func(t *testing.T, l *lab) {
		old := l.leader(nil)
		old.backend.drop.Store(true)
		_, err := l.client.Put(t.Context(), "release", []byte("v1"))
		if !errors.Is(err, client.ErrUnknown) {
			t.Fatal("expected uncertain write", err)
		}
		r, err := l.client.Get(t.Context(), "release")
		if err != nil || r.GetRevision() != 1 || string(r.GetValue()) != "v1" {
			t.Fatal("write lost or retried", r, err)
		}
		old.link.partition(true)
		majority := l.leader(old)
		direct, err := client.New(majority.address)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := direct.Close(); err != nil {
				t.Error(err)
			}
		})
		r, err = direct.Put(t.Context(), "release", []byte("v2"))
		if err != nil || r.GetRevision() != 2 {
			t.Fatal(r, err)
		}

		// Bypass redirection. An isolated server must reject, never return v1.
		conn, err := grpc.NewClient("passthrough:///"+old.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		rpc := pb.NewDatabaseClient(conn)
		if _, err = rpc.Status(ctx, &pb.Empty{}); err != nil {
			t.Fatal("client port unavailable", err)
		}
		if r, err = rpc.Get(ctx, &pb.Key{Key: "release"}); err == nil {
			t.Fatal("isolated read succeeded", r)
		}
		old.link.partition(false)
		l.wait("healed peer", func() bool { return old.node.Info().Leader == majority.address })
		l.converge()
	})
}
