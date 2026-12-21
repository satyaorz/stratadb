package cluster

import (
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/hashicorp/raft"
	"github.com/satyaorz/stratadb/internal/kv"
)

type stateMachine interface {
	Apply(kv.Command) (kv.Result, error)
	Capture() (kv.Snapshot, error)
	Restore(io.Reader) error
	Close() error
}

type memoryState struct{ *kv.Store }

func (m memoryState) Capture() (kv.Snapshot, error) { return m.Snapshot(), nil }
func (memoryState) Close() error                    { return nil }

type machine struct{ state stateMachine }

func (m machine) Apply(log *raft.Log) any {
	c, err := kv.Decode(log.Data)
	if err != nil {
		// Skipping a committed record could silently diverge from other replicas.
		panic(fmt.Errorf("unreadable committed command at %d: %w", log.Index, err))
	}
	result, err := m.state.Apply(c)
	if err != nil && c.Op != kv.Get && !errors.Is(err, kv.ErrRevisionExhausted) {
		// A local storage failure cannot turn a committed write into a
		// no-op on just one member. Stop here and rebuild on restart.
		panic(fmt.Errorf("apply committed command at %d: %w", log.Index, err))
	}
	if err != nil {
		return err
	}
	return result
}

func (m machine) Snapshot() (raft.FSMSnapshot, error) {
	view, err := m.state.Capture()
	if err != nil {
		return nil, err
	}
	return snapshot{view}, nil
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
