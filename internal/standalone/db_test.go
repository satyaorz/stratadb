package standalone

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/satyaorz/stratadb/internal/kv"
	"github.com/satyaorz/stratadb/internal/wal"
)

func openDB(t *testing.T, path string) *DB {
	t.Helper()
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}

func run(t *testing.T, db *DB, op kv.Op, key string, expected uint64) kv.Result {
	t.Helper()
	r, err := db.Execute(t.Context(), kv.Command{Op: op, Key: key, Expected: expected})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestOwnershipAndReplay(t *testing.T) {
	path := t.TempDir()
	db := openDB(t, path)
	if _, err := Open(path); err == nil {
		t.Fatal("second writer")
	}
	run(t, db, kv.Put, "a", 0)
	run(t, db, kv.CAS, "a", 0)
	run(t, db, kv.CAS, "a", 1)
	run(t, db, kv.Delete, "a", 0)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openDB(t, path)
	if run(t, db, kv.Get, "a", 0).Revision != 0 || run(t, db, kv.Put, "b", 0).Revision != 4 {
		t.Fatal("incorrect replay")
	}
	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, "MODE"), []byte("cluster"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(other); err == nil {
		t.Fatal("mixed modes")
	}
}

func TestTornTail(t *testing.T) {
	record, _ := wal.Frame(nil, kv.Command{Op: kv.Put, Key: "lost", Value: []byte("bytes")})

	for cut := range len(record) {
		path := t.TempDir()
		db := openDB(t, path)
		run(t, db, kv.Put, "first", 0)
		if _, err := db.log.Write(record[:cut]); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = openDB(t, path)
		if run(t, db, kv.Get, "first", 0).Revision != 1 || run(t, db, kv.Put, "next", 0).Revision != 2 {
			t.Fatal(cut)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = openDB(t, path)
		if run(t, db, kv.Get, "next", 0).Revision != 2 {
			t.Fatal(cut)
		}
	}
	for i := range record {
		path := t.TempDir()
		db := openDB(t, path)
		record[i] ^= 1
		if _, err := db.log.Write(record); err != nil {
			t.Fatal(err)
		}
		record[i] ^= 1
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(path); err == nil {
			t.Fatal("accepted corruption at", i)
		}
	}
}

type syncHook struct {
	logfile
	sync func() error
}

func (l syncHook) Sync() error { return l.sync() }

func TestFailClosed(t *testing.T) {
	db := openDB(t, t.TempDir())
	fail := errors.New("disk error")
	db.log = syncHook{db.log, func() error { return fail }}
	for _, op := range []kv.Op{kv.Put, kv.Get, kv.Delete} {
		if _, err := db.Execute(t.Context(), kv.Command{Op: op, Key: "a"}); !errors.Is(err, fail) {
			t.Fatal(err)
		}
	}
}

func TestCrash(t *testing.T) {
	// The child blocks at an exact boundary so the parent can kill it without sleeps.
	if phase := os.Getenv("STRATA_TEST_PHASE"); phase != "" {
		db := openDB(t, os.Getenv("STRATA_TEST_DIR"))
		run(t, db, kv.Put, "confirmed", 0)
		fmt.Println("confirmed")
		pause := func() { fmt.Println("kill"); select {} }
		f := db.log
		db.log = syncHook{f, func() error {
			if phase == "before-sync" {
				pause()
			}
			if err := f.Sync(); err != nil {
				return err
			}
			if phase == "before-reply" {
				pause()
			}
			return nil
		}}
		run(t, db, kv.Put, "second", 0)
		fmt.Println("second")
		pause()
	}
	for _, phase := range []string{"before-sync", "before-reply", "after-reply"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrash$")
			cmd.Env = append(os.Environ(), "STRATA_TEST_DIR="+dir, "STRATA_TEST_PHASE="+phase)
			pipe, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			var ack []string
			sc := bufio.NewScanner(pipe)
			for sc.Scan() {
				if sc.Text() == "kill" {
					break
				}
				ack = append(ack, sc.Text())
			}
			if err = cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = cmd.Wait()
			want := 1
			if phase == "after-reply" {
				want = 2
			}
			if sc.Text() != "kill" || len(ack) != want {
				t.Fatal(ack)
			}
			db := openDB(t, dir)
			for _, key := range ack {
				if run(t, db, kv.Get, key, 0).Revision == 0 {
					t.Fatal("lost", key)
				}
			}
			if phase == "before-reply" && run(t, db, kv.Get, "second", 0).Revision != 2 {
				t.Fatal("lost synced command")
			}
		})
	}
}

func TestMissingLogMustNotResetDatabase(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir)
	run(t, db, kv.Put, "confirmed", 0)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(dir, "commands.wal")
	if err := os.Rename(log, log+".saved"); err != nil {
		t.Fatal(err)
	}
	if db, err := Open(dir); err == nil {
		_ = db.Close()
		t.Fatal("reopened a database with a missing log as empty")
	}
	if _, err := os.Stat(log); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("recreated missing WAL", err)
	}
	if err := os.Rename(log+".saved", log); err != nil {
		t.Fatal(err)
	}
	if r := run(t, openDB(t, dir), kv.Get, "confirmed", 0); r.Revision != 1 {
		t.Fatal(r)
	}
}
