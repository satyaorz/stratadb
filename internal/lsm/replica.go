package lsm

import (
	"errors"
	"io"
	"os"
	"sync"

	"github.com/satyaorz/stratadb/internal/kv"
)

// Replica applies already committed commands. Its tables are disposable:
// only the Raft snapshot and log can determine the starting revision.
type Replica struct {
	mu sync.Mutex
	tree
	dir             string
	limit, buffered int64
	closed          bool
}

func NewReplica(dir string, flushBytes int64) (*Replica, error) {
	if dir == "" || flushBytes < 1 {
		return nil, errors.New("replica requires a directory and positive flush threshold")
	}
	return &Replica{dir: dir, limit: flushBytes, tree: tree{mem: make(map[string]row)}}, nil
}

func (r *Replica) Apply(c kv.Command) (kv.Result, error) {
	if err := c.Validate(); err != nil {
		return kv.Result{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return kv.Result{}, os.ErrClosed
	}
	if c.Op == kv.Get {
		return r.get(c.Key)
	}
	result, err := r.decide(c)
	if err != nil || !result.Applied {
		return result, err
	}
	r.remember(c, result)
	r.buffered += int64(kv.MinCommand + len(c.Key) + len(c.Value))
	if r.buffered >= r.limit {
		if err := r.flush(); err != nil {
			return kv.Result{}, err
		}
	}
	return result, nil
}

// Unlink before writing any data. The descriptor remains readable until
// close. On process exit the kernel reclaims even a partially built table.
func (r *Replica) flush() error {
	f, err := os.CreateTemp(r.dir, ".replica-*.sst")
	if err != nil {
		return err
	}
	if err := os.Remove(f.Name()); err != nil {
		return errors.Join(err, f.Close())
	}
	var compact []*table
	if len(r.tables) == maxTables {
		compact = r.tables
	}
	meta, err := encodeTable(f, r.revision, func(emit func(row) error) error {
		return merge(r.mem, compact, emit)
	})
	if err != nil {
		return errors.Join(err, f.Close())
	}
	t := &table{file: f, meta: meta}
	if err := t.load(r.revision); err != nil {
		return errors.Join(err, f.Close())
	}
	if compact != nil {
		r.tables = nil
	}
	r.tables = append(r.tables, t)
	r.mem = make(map[string]row)
	r.buffered = 0
	return closeTables(compact)
}

// Capture copies live values so Raft may persist the view while later
// commands compact and close every table in the current tree.
func (r *Replica) Capture() (kv.Snapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return kv.Snapshot{}, os.ErrClosed
	}
	return kv.BuildSnapshot(r.revision, func(emit func(string, uint64, []byte)) error {
		return merge(r.mem, r.tables, func(e row) error {
			if !e.tomb {
				emit(e.key, e.rev, e.value)
			}
			return nil
		})
	})
}

func (r *Replica) Restore(src io.Reader) error {
	view, err := kv.DecodeSnapshot(src)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return os.ErrClosed
	}
	// Stage a complete replacement. A corrupt snapshot or failed table
	// build must leave the old view available for another restore attempt.
	next := &Replica{dir: r.dir, tree: tree{revision: view.Revision(), mem: make(map[string]row)}}
	view.Visit(func(key string, revision uint64, value []byte) {
		next.mem[key] = row{key: key, rev: revision, value: value}
	})
	if len(next.mem) > 0 {
		if err := next.flush(); err != nil {
			return err
		}
	}
	old := r.tables
	r.tree, r.buffered = next.tree, 0
	return closeTables(old)
}

func (r *Replica) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	err := closeTables(r.tables)
	r.tree = tree{}
	return err
}
