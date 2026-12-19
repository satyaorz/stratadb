package cluster

import (
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/hashicorp/raft"
	"github.com/satyaorz/stratadb/internal/kv"
)

type machine struct{ state *kv.Store }

func (m machine) Apply(log *raft.Log) any {
	c, err := kv.Decode(log.Data)
	if err != nil {
		// Skipping a committed record could silently diverge from other replicas.
		panic(fmt.Errorf("unreadable committed command at %d: %w", log.Index, err))
	}
	result, err := m.state.Apply(c)
	if err != nil {
		return err
	}
	return result
}

func (m machine) Snapshot() (raft.FSMSnapshot, error) {
	return snapshot{m.state.Snapshot()}, nil
}

func (m machine) Restore(r io.ReadCloser) error {
	// Raft owns and closes the snapshot source after Restore returns.
	if err := m.state.Restore(r); err != nil {
		return err
	}
	slog.Info("restored snapshot")
	return nil
}

type snapshot struct{ view kv.Snapshot }

func (s snapshot) Persist(sink raft.SnapshotSink) error {
	if err := s.view.Encode(sink); err != nil {
		return errors.Join(err, sink.Cancel())
	}
	return sink.Close()
}
func (snapshot) Release() {}
