package cluster_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/hashicorp/raft"
	boltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/satyaorz/stratadb/internal/cluster"
)

func TestNoBootstrapAfterStateLoss(t *testing.T) {
	for _, damage := range []string{"missing", "empty", "gap"} {
		t.Run(damage, func(t *testing.T) {
			cfg := cluster.Config{
				ID: "a", Dir: t.TempDir(), Bootstrap: true,
				Peers: "a=localhost:7101@localhost:7201,b=localhost:7102@localhost:7202,c=localhost:7103@localhost:7203",
			}
			open := func() (*cluster.Node, error) {
				cfg.Stream = &gate{Listener: listen(t, "127.0.0.1:0")}
				return cluster.Open(cfg)
			}
			n, err := open()
			if err != nil {
				t.Fatal(err)
			}
			if err = n.Close(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(cfg.Dir, "raft.db")
			switch damage {
			case "missing":
				err = os.Remove(path)
			case "empty":
				err = os.Truncate(path, 0)
			case "gap":
				// The bootstrap record is at 1. No snapshot covers missing index 2.
				store, e := boltdb.NewBoltStore(path)
				if e != nil {
					t.Fatal(e)
				}
				err = errors.Join(store.StoreLog(&raft.Log{Index: 3, Term: 1, Type: raft.LogNoop}), store.Close())
			}
			if err != nil {
				t.Fatal(err)
			}
			// A retry must reach the same check, not fail on a leaked directory lock.
			for range 2 {
				if n, err = open(); err == nil {
					_ = n.Close()
					t.Fatal("bootstrapped over lost Raft state")
				}
				if damage == "gap" && !errors.Is(err, raft.ErrLogNotFound) {
					t.Fatal("expected a Raft log gap", err)
				}
				if damage == "missing" && !errors.Is(err, os.ErrNotExist) {
					t.Fatal("expected missing Raft state", err)
				}
			}
			info, err := os.Stat(path)
			if damage == "missing" && !errors.Is(err, os.ErrNotExist) ||
				damage == "empty" && (err != nil || info.Size() != 0) {
				t.Fatal("changed the damaged store", info, err)
			}
		})
	}
}
