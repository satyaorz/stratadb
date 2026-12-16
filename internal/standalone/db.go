// Package standalone orders local writes through one durable log.
package standalone

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/satyaorz/stratadb/internal/datadir"
	"github.com/satyaorz/stratadb/internal/kv"
	"github.com/satyaorz/stratadb/internal/wal"
)

type logfile interface {
	io.WriteCloser
	Sync() error
}

type DB struct {
	mu      sync.RWMutex
	dir     *os.File
	log     logfile
	store   *kv.Store
	failed  error
	scratch []byte // owned by the serialized writer
}

func Open(path string) (*DB, error) {
	d, err := datadir.Acquire(path, "standalone")
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(path, "commands.wal"), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		d.Close()
		return nil, err
	}
	db := &DB{dir: d, log: f, store: kv.New()}
	if err = d.Sync(); err == nil {
		err = wal.Replay(f, db.store)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func (db *DB) Execute(ctx context.Context, c kv.Command) (kv.Result, error) {
	if c.Op == kv.Get {
		db.mu.RLock()
		defer db.mu.RUnlock()
	} else {
		db.mu.Lock()
		defer db.mu.Unlock()
	}
	if db.failed != nil {
		return kv.Result{}, db.failed
	}
	if err := ctx.Err(); err != nil {
		return kv.Result{}, err
	}
	if c.Op == kv.Get {
		return db.store.Apply(c)
	}
	record, err := wal.Frame(db.scratch, c)
	if err != nil {
		return kv.Result{}, err
	}
	db.scratch = record
	n, err := db.log.Write(record)
	if err == nil && n != len(record) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = db.log.Sync()
	}
	if err != nil {
		// Another command must never be appended behind a potentially torn frame.
		db.failed = err
		return kv.Result{}, err
	}
	return db.store.Apply(c)
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.dir == nil {
		return nil
	}
	db.failed = os.ErrClosed
	err := errors.Join(db.log.Close(), db.dir.Close())
	db.dir = nil
	return err
}
