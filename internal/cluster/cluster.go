// Package cluster runs one member of a fixed three-voter Raft group.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/raft"
	boltdb "github.com/hashicorp/raft-boltdb/v2"
	pb "github.com/satyaorz/stratadb/api/strata/v1"
	"github.com/satyaorz/stratadb/internal/datadir"
	"github.com/satyaorz/stratadb/internal/kv"
	"github.com/satyaorz/stratadb/internal/lsm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Config struct {
	ID, Peers, Dir string
	Bootstrap      bool
	// Engine is local to this voter. Both engines share the Raft wire format.
	Engine     string
	FlushBytes int64
	// Override the TCP layer for fault injection in local experiments.
	Stream raft.StreamLayer
}

type Node struct {
	id        string
	clients   map[raft.ServerID]string
	dir       *datadir.Dir
	store     *boltdb.BoltStore
	transport *raft.NetworkTransport
	raft      *raft.Raft
	state     stateMachine
	pending   chan struct{}
}

func parsePeers(spec string) (raft.Configuration, map[raft.ServerID]string, error) {
	var group raft.Configuration
	clients := make(map[raft.ServerID]string)
	used := make(map[string]bool)
	for _, peer := range strings.Split(spec, ",") {
		name, addresses, _ := strings.Cut(peer, "=")
		rpc, peerAddr, _ := strings.Cut(addresses, "@")
		id := raft.ServerID(name)
		if id == "" || clients[id] != "" {
			return group, nil, fmt.Errorf("missing or duplicate id %q", id)
		}
		for _, a := range []string{rpc, peerAddr} {
			host, port, err := net.SplitHostPort(a)
			p, e := strconv.ParseUint(port, 10, 16)
			if err != nil || host == "" || e != nil || p == 0 || used[a] {
				return group, nil, fmt.Errorf("invalid or duplicate peer address %q", a)
			}
			used[a] = true
		}
		clients[id] = rpc
		group.Servers = append(group.Servers, raft.Server{ID: id, Address: raft.ServerAddress(peerAddr), Suffrage: raft.Voter})
	}
	if len(group.Servers) != 3 {
		return group, nil, errors.New("expected exactly three voters")
	}
	return group, clients, nil
}

func Open(cfg Config) (_ *Node, err error) {
	if cfg.Engine != "" && cfg.Engine != "memory" && cfg.Engine != "lsm" {
		return nil, fmt.Errorf("unknown engine %q", cfg.Engine)
	}
	if cfg.FlushBytes < 0 {
		return nil, errors.New("negative flush threshold")
	}
	if cfg.FlushBytes == 0 {
		cfg.FlushBytes = lsm.DefaultFlushBytes
	}
	group, clients, err := parsePeers(cfg.Peers)
	if err != nil {
		return nil, err
	}
	id := raft.ServerID(cfg.ID)
	if clients[id] == "" {
		return nil, fmt.Errorf("missing voter %q", id)
	}
	if cfg.Bootstrap && group.Servers[0].ID != id {
		return nil, errors.New("bootstrap only the first voter")
	}
	dir, err := datadir.Acquire(cfg.Dir, "cluster/"+cfg.ID+"/"+cfg.Peers)
	if err != nil {
		return nil, err
	}
	n := &Node{id: cfg.ID, clients: clients, dir: dir, pending: make(chan struct{}, 128)}
	defer func() {
		if err != nil {
			err = errors.Join(err, n.Close())
		}
	}()
	if cfg.Engine == "lsm" {
		state, err := lsm.NewReplica(dir.DescriptorPath(), cfg.FlushBytes)
		if err != nil {
			return nil, err
		}
		n.state = state
	} else {
		n.state = memoryState{kv.New()}
	}
	conf := raft.DefaultConfig()
	conf.LocalID = id
	conf.LogLevel = "WARN"
	conf.SnapshotThreshold = 4096
	conf.SnapshotInterval = 10 * time.Second
	conf.TrailingLogs = 64
	if cfg.Stream != nil {
		n.transport = raft.NewNetworkTransport(cfg.Stream, 3, time.Second, io.Discard)
	} else {
		for _, peer := range group.Servers {
			if peer.ID == id {
				n.transport, err = raft.NewTCPTransport(string(peer.Address), nil, 3, time.Second, os.Stderr)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	// Bolt creates missing files and initializes zero-length files on open.
	// Neither is safe for an established voter, even with -bootstrap.
	if !dir.Initializing() {
		info, err := dir.Lstat("raft.db")
		if err != nil {
			return nil, fmt.Errorf("existing voter requires raft.db: %w", err)
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, errors.New("existing voter has invalid or empty raft.db")
		}
	}
	path := dir.DescriptorPath()
	n.store, err = boltdb.NewBoltStore(filepath.Join(path, "raft.db"))
	if err != nil {
		return nil, err
	}
	snaps, err := raft.NewFileSnapshotStore(path, 2, os.Stderr)
	if err != nil {
		return nil, err
	}
	if err = dir.Ready(); err != nil {
		return nil, err
	}
	existing, err := raft.HasExistingState(n.store, n.store, snaps)
	if err != nil {
		return nil, err
	}
	if cfg.Bootstrap && !existing {
		if err = raft.BootstrapCluster(conf, n.store, n.store, snaps, n.transport, group); err != nil {
			return nil, err
		}
	}
	// NewRaft panics if it encounters a missing entry while scanning the
	// suffix after the restored snapshot. Report that specific startup
	// failure through Open so the normal error path releases the stores.
	defer func() {
		if failure := recover(); failure != nil {
			if failure != raft.ErrLogNotFound {
				panic(failure)
			}
			err = fmt.Errorf("incomplete Raft log after snapshot recovery: %w", raft.ErrLogNotFound)
		}
	}()
	n.raft, err = raft.NewRaft(conf, machine{n.state}, n.store, n.store, snaps, n.transport)
	if err != nil {
		return nil, err
	}
	return n, nil
}

func (n *Node) Close() error {
	var err error
	if n.raft != nil {
		err = n.raft.Shutdown().Error()
	}
	if n.transport != nil {
		err = errors.Join(err, n.transport.Close())
	}
	if n.state != nil {
		err = errors.Join(err, n.state.Close())
	}
	if n.store != nil {
		err = errors.Join(err, n.store.Close())
	}
	return errors.Join(err, n.dir.Close())
}

func (n *Node) Info() *pb.Node {
	_, leader := n.raft.LeaderWithID()
	index, _ := strconv.ParseUint(n.raft.Stats()["last_snapshot_index"], 10, 64)
	return &pb.Node{
		Id: n.id, Role: n.raft.State().String(), Leader: n.clients[leader],
		Term: n.raft.CurrentTerm(), CommitIndex: n.raft.CommitIndex(),
		AppliedIndex: n.raft.AppliedIndex(), SnapshotIndex: index,
	}
}

// Snapshot forces a checkpoint for a local operator or test controller.
func (n *Node) Snapshot() error                 { return n.raft.Snapshot().Error() }
func (n *Node) StateView() (kv.Snapshot, error) { return n.state.Capture() }

func (n *Node) Execute(ctx context.Context, c kv.Command) (kv.Result, error) {
	var zero kv.Result
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	body, err := kv.AppendCommand(nil, c)
	if err != nil {
		return zero, err
	}
	if n.raft.State() != raft.Leader {
		return zero, status.Error(codes.FailedPrecondition, "not leader")
	}
	select {
	case n.pending <- struct{}{}:
	case <-ctx.Done():
		return zero, ctx.Err()
	default:
		return zero, status.Error(codes.ResourceExhausted, "proposal limit reached")
	}
	// The RPC may expire before consensus. Keep the slot occupied until Raft
	// resolves the proposal and never resubmit it after an ambiguous outcome.
	done := make(chan any, 1)
	go func() {
		defer func() { <-n.pending }()
		f := n.raft.Apply(body, time.Second)
		if err := f.Error(); err != nil {
			done <- err
			return
		}
		done <- f.Response()
	}()
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case response := <-done:
		switch v := response.(type) {
		case kv.Result:
			return v, nil
		case error:
			return zero, status.Error(codes.Unavailable, v.Error())
		default:
			return zero, errors.New("unexpected FSM response")
		}
	}
}
