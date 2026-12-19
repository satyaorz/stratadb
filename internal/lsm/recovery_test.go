package lsm

import (
	"context"
	"errors"
	"os"
	osexec "os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/satyaorz/stratadb/internal/kv"
)

// The child exits without Close, deferred cleanup or a reply. The parent
// checks both incremental publication and full compaction at the same barriers.
func TestCrashPublication(t *testing.T) {
	const exit = 86
	if phase := os.Getenv("STRATA_LSM_TEST_CRASH"); phase != "" {
		d := openDB(t, os.Getenv("STRATA_LSM_TEST_DIR"), 1)
		d.hook = func(point string) {
			if point == phase {
				os.Exit(exit)
			}
		}
		exec(t, d, kv.Command{Op: kv.CAS, Key: "key", Expected: 2, Value: []byte("new")})
		t.Fatal("did not reach crash barrier")
	}
	for _, kind := range []string{"flush", "compact"} {
		for _, phase := range []string{
			"wal-synced", "table-synced", "next-wal-synced", "manifest-synced",
			"manifest-renamed", "directory-synced", "file-retired", "retired",
		} {
			t.Run(kind+"/"+phase, func(t *testing.T) {
				path := t.TempDir()
				d := openDB(t, path, 1)
				exec(t, d, kv.Command{Op: kv.Put, Key: "key"})
				exec(t, d, kv.Command{Op: kv.Put, Key: "key", Value: []byte("old")})
				expected := uint64(3)
				if kind == "compact" {
					exec(t, d, kv.Command{Op: kv.Put, Key: "deleted", Value: []byte("hidden")})
					exec(t, d, kv.Command{Op: kv.Delete, Key: "deleted"})
					expected = 5
				}
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				cmd := osexec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashPublication$")
				cmd.Env = append(os.Environ(), "STRATA_LSM_TEST_CRASH="+phase, "STRATA_LSM_TEST_DIR="+path)
				out, err := cmd.CombinedOutput()
				var status *osexec.ExitError
				if !errors.As(err, &status) || status.ExitCode() != exit {
					t.Fatalf("child: %s %v", out, err)
				}
				d = openDB(t, path, 1)
				if r := get(t, d, "key"); r.Revision != expected || string(r.Value) != "new" {
					t.Fatal(r)
				}
				if r := get(t, d, "deleted"); r.Revision != 0 {
					t.Fatal("resurrected delete", r)
				}
				if r := exec(t, d, kv.Command{Op: kv.Put, Key: "next"}); r.Revision != expected+1 {
					t.Fatal("replayed more than once", r)
				}
				files, err := os.ReadDir(path)
				if err != nil || len(files) != 3+len(d.tables) {
					t.Fatalf("unexpected files %v %v", files, err)
				}
			})
		}
	}
}

func TestRefuseCorruption(t *testing.T) {
	for _, name := range []string{manifestName, filename(1, "sst"), filename(2, "wal")} {
		for _, damage := range []string{"remove", "flip"} {
			t.Run(name+"/"+damage, func(t *testing.T) {
				path := t.TempDir()
				d := openDB(t, path, 1)
				exec(t, d, kv.Command{Op: kv.Put, Key: "a"})
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
				d = openDB(t, path, 4096)
				exec(t, d, kv.Command{Op: kv.Put, Key: "b"})
				if err := d.Close(); err != nil {
					t.Fatal(err)
				}
				file := filepath.Join(path, name)
				if damage == "remove" {
					if err := os.Remove(file); err != nil {
						t.Fatal(err)
					}
				} else {
					b, err := os.ReadFile(file)
					if err != nil {
						t.Fatal(err)
					}
					b[len(b)-1] ^= 1
					if err = os.WriteFile(file, b, 0600); err != nil {
						t.Fatal(err)
					}
				}
				if db, err := Open(path, 4096); err == nil {
					db.Close()
					t.Fatal("accepted damaged data")
				}
			})
		}
	}
}

func TestStaleManifestKeepsNewerData(t *testing.T) {
	path := t.TempDir()
	d := openDB(t, path, DefaultFlushBytes)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	future := filepath.Join(path, filename(2, "wal"))
	if err := os.WriteFile(future, []byte("newer generation"), 0600); err != nil {
		t.Fatal(err)
	}
	if db, err := Open(path, 1); err == nil {
		db.Close()
		t.Fatal("accepted future writes")
	}
	if b, err := os.ReadFile(future); err != nil || string(b) != "newer generation" {
		t.Fatal("damaged future WAL", err)
	}
}
