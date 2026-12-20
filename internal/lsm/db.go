// Package lsm implements a standalone, single-writer log-structured merge
// tree. A manifest binds immutable tables to exactly one active WAL.
package lsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/satyaorz/stratadb/internal/datadir"
	"github.com/satyaorz/stratadb/internal/kv"
	"github.com/satyaorz/stratadb/internal/wal"
)

const DefaultFlushBytes = 4 << 20

// tree holds the common read path and revision rules. The caller owns
// synchronization and chooses how successful changes become durable.
type tree struct {
	tables   []*table
	mem      map[string]row
	revision uint64
}

type DB struct {
	tree
	mu              sync.RWMutex
	dir             *datadir.Dir
	log             *os.File
	meta            manifest
	walBytes, limit int64
	scratch         []byte
	failed          error
	hook            func(string) // crash-test barriers, unset in the server
}

func (d *DB) at(phase string) {
	if d.hook != nil {
		d.hook(phase)
	}
}

// Open takes an exclusive directory lock. The limit counts encoded WAL bytes,
// so overwriting one hot key cannot grow the active log indefinitely.
func Open(path string, flushBytes int64) (*DB, error) {
	if flushBytes < 1 {
		return nil, errors.New("flush-bytes must be positive")
	}
	dir, err := datadir.Acquire(path, "lsm-v1")
	if err != nil {
		return nil, err
	}
	d := &DB{dir: dir, tree: tree{mem: make(map[string]row)}, limit: flushBytes}
	if err = d.recover(); err == nil {
		err = dir.Ready()
	}
	if err != nil {
		return nil, fmt.Errorf("recover LSM: %w", errors.Join(err, d.Close()))
	}
	return d, nil
}

func (d *DB) recover() error {
	m, err := readManifest(d.dir.Root)
	if errors.Is(err, os.ErrNotExist) && d.dir.Initializing() {
		m, err = d.initialize()
	}
	if err != nil {
		return err
	}
	d.meta, d.revision = m, m.Revision
	for i, ref := range m.Tables {
		t, err := openTable(d.dir.Root, ref, m.Revision)
		if err != nil {
			return err
		}
		d.meta.Tables[i] = t.meta // include legacy tables in the next checksummed checkpoint
		d.tables = append(d.tables, t)
	}
	// Never create a missing active WAL. It could contain confirmed writes.
	d.log, err = d.dir.OpenFile(filename(m.WAL, "wal"), os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	if err = wal.Replay(d.log, func(c kv.Command) (kv.Result, error) {
		return d.mutate(c, true)
	}); err != nil {
		return err
	}
	info, err := d.log.Stat()
	if err != nil {
		return err
	}
	d.walBytes = info.Size()
	// A previous process might have died between manifest rename and sync.
	if err = d.dir.Sync(); err != nil {
		return err
	}
	if err = d.retire(); err != nil {
		return err
	}
	if d.walBytes >= d.limit {
		return d.flush()
	}
	return nil
}

func (d *tree) lookup(key string) (row, error) {
	if e, ok := d.mem[key]; ok {
		return e, nil
	}
	for i := len(d.tables) - 1; i >= 0; i-- {
		e, err := d.tables[i].lookup(key)
		// A tombstone has a revision and stops the search here.
		if err != nil || e.rev != 0 {
			return e, err
		}
	}
	return row{}, nil
}

func (d *DB) Execute(ctx context.Context, c kv.Command) (kv.Result, error) {
	if err := c.Validate(); err != nil {
		return kv.Result{}, err
	}
	if c.Op == kv.Get {
		d.mu.RLock()
		defer d.mu.RUnlock()
	} else {
		d.mu.Lock()
		defer d.mu.Unlock()
	}
	if d.failed != nil {
		return kv.Result{}, d.failed
	}
	if err := ctx.Err(); err != nil {
		return kv.Result{}, err
	}
	if c.Op == kv.Get {
		return d.get(c.Key)
	}
	r, err := d.mutate(c, false)
	if err == nil && d.walBytes >= d.limit {
		err = d.flush()
	}
	if err != nil {
		// A partial write or a failed publication must be recovered before
		// accepting another command, even when rename already succeeded.
		d.failed = err
		return kv.Result{}, err
	}
	return r, nil
}

func (d *tree) get(key string) (kv.Result, error) {
	e, err := d.lookup(key)
	if err != nil || e.tomb {
		return kv.Result{}, err
	}
	return kv.Result{Revision: e.rev, Value: bytes.Clone(e.value)}, nil
}

func (d *tree) decide(c kv.Command) (kv.Result, error) {
	var current uint64
	if c.Op != kv.Put {
		e, err := d.lookup(c.Key)
		if err != nil {
			return kv.Result{}, err
		}
		if !e.tomb {
			current = e.rev
		}
	}
	return kv.Decide(c, current, d.revision)
}

func (d *tree) remember(c kv.Command, r kv.Result) {
	d.revision = r.Revision
	d.mem[c.Key] = row{key: c.Key, value: bytes.Clone(c.Value), rev: r.Revision, tomb: c.Op == kv.Delete}
}

// Decide under the write lock. Only successful mutations are logged, and
// every logged mutation must still apply during replay.
func (d *DB) mutate(c kv.Command, replay bool) (kv.Result, error) {
	r, err := d.decide(c)
	if err != nil {
		return kv.Result{}, err
	}
	if !r.Applied {
		if replay {
			return kv.Result{}, errors.New("WAL mutation conflicts with recovered state")
		}
		return r, nil
	}
	if !replay {
		d.scratch, err = wal.Frame(d.scratch, c)
		if err != nil {
			return kv.Result{}, err
		}
		if err = wal.AppendSync(d.log, d.scratch); err != nil {
			return kv.Result{}, err
		}
		d.walBytes += int64(len(d.scratch))
		d.at("wal-synced")
	}
	d.remember(c, r)
	return r, nil
}

func (d *DB) flush() error {
	id := d.meta.WAL
	if id == ^uint64(0) {
		return errors.New("WAL generation exhausted")
	}
	next := manifest{Version: 1, WAL: id + 1, Revision: d.revision}
	var compact []*table
	if len(d.tables) == maxTables {
		compact = d.tables
	} else {
		next.Tables = append(next.Tables, d.meta.Tables...)
	}
	ref, err := writeTable(d.dir.Root, id, func(emit func(row) error) error {
		return merge(d.mem, compact, emit)
	})
	if err != nil {
		return err
	}
	d.at("table-synced")
	t, err := openTable(d.dir.Root, ref, d.revision)
	if err != nil {
		return err
	}
	next.Tables = append(next.Tables, ref)
	f, err := d.dir.OpenFile(filename(next.WAL, "wal"), os.O_RDWR|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0600)
	if err != nil {
		return errors.Join(err, t.file.Close())
	}
	if err = f.Sync(); err == nil {
		d.at("next-wal-synced")
		err = d.publish(next)
	}
	if err != nil {
		return errors.Join(err, f.Close(), t.file.Close())
	}
	oldLog := d.log
	d.log, d.meta = f, next
	if compact != nil {
		d.tables = nil
	}
	d.tables = append(d.tables, t)
	d.mem = make(map[string]row)
	d.walBytes = 0
	if err = errors.Join(oldLog.Close(), closeTables(compact)); err != nil {
		return err
	}
	if err = d.retire(); err != nil {
		return err
	}
	d.at("retired")
	return nil
}

func closeTables(tables []*table) error {
	var err error
	for _, t := range tables {
		err = errors.Join(err, t.file.Close())
	}
	return err
}

func (d *DB) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dir == nil {
		return nil
	}
	d.failed = os.ErrClosed
	err := closeTables(d.tables)
	if d.log != nil {
		err = errors.Join(err, d.log.Close())
	}
	err = errors.Join(err, d.dir.Close())
	d.dir = nil
	return err
}
