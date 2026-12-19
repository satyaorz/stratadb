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
					_ = db.Close()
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
		_ = db.Close()
		t.Fatal("accepted future writes")
	}
	if b, err := os.ReadFile(future); err != nil || string(b) != "newer generation" {
		t.Fatal("damaged future WAL", err)
	}
}

func TestRejectTableSubstitution(t *testing.T) {
	dir := t.TempDir()
	d := openDB(t, dir, 1)
	for _, v := range []string{"old", "new"} {
		exec(t, d, kv.Command{Op: kv.Put, Key: "k", Value: []byte(v)})
	}
	first, err := os.ReadFile(filepath.Join(dir, filename(1, "sst")))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, filename(2, "sst")), first, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Execute(t.Context(), kv.Command{Op: kv.Get, Key: "k"}); err == nil {
		t.Error("live reader accepted a substituted block with a valid CRC")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if d, err := Open(dir, 1); err == nil {
		defer func() { _ = d.Close() }()
		t.Fatalf("accepted older table under a new generation: %+v", get(t, d, "k"))
	}
}

func TestFlushAfterDirectoryRename(t *testing.T) {
	root := t.TempDir()
	path, moved := filepath.Join(root, "db"), filepath.Join(root, "moved")
	d := openDB(t, path, 1)
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	replacement := openDB(t, path, DefaultFlushBytes)
	exec(t, replacement, kv.Command{Op: kv.Put, Key: "other"})
	exec(t, d, kv.Command{Op: kv.Put, Key: "mine"})
	if err := errors.Join(d.Close(), replacement.Close()); err != nil {
		t.Fatal(err)
	}
	check := openDB(t, path, 1)
	if get(t, check, "other").Revision != 1 || get(t, check, "mine").Revision != 0 {
		t.Fatal("a flush replaced another directory's state")
	}
	if get(t, openDB(t, moved, 1), "mine").Revision != 1 {
		t.Fatal("lost original write")
	}
}

func TestLegacyManifestUpgrade(t *testing.T) {
	dir := t.TempDir()
	d := openDB(t, dir, 1)
	exec(t, d, kv.Command{Op: kv.Put, Key: "legacy"})
	// Reproduce an original v1 checkpoint, which omitted table digests.
	d.meta.Tables[0].SHA256 = ""
	if err := d.publish(d.meta); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = openDB(t, dir, 1)
	if get(t, d, "legacy").Revision != 1 {
		t.Fatal("lost legacy value")
	}
	exec(t, d, kv.Command{Op: kv.Put, Key: "new"})
	m, err := readManifest(d.dir.Root)
	if err != nil || len(m.Tables) != 2 || m.Tables[0].SHA256 == "" || m.Tables[1].SHA256 == "" {
		t.Fatal("checkpoint did not bind both tables", m, err)
	}
}

func TestMissingCheckpointAfterInitialization(t *testing.T) {
	dir := t.TempDir()
	d := openDB(t, dir, 1)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, manifestName)); err != nil {
		t.Fatal(err)
	}
	if d, err := Open(dir, 1); err == nil {
		_ = d.Close()
		t.Fatal("created a new manifest in an established database")
	}
}
