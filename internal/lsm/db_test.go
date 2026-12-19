package lsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/satyaorz/stratadb/internal/kv"
	"github.com/satyaorz/stratadb/internal/standalone"
)

func openDB(t *testing.T, path string, limit int64) *DB {
	t.Helper()
	d, err := Open(path, limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d
}

func exec(t *testing.T, d *DB, c kv.Command) kv.Result {
	t.Helper()
	r, err := d.Execute(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func get(t *testing.T, d *DB, key string) kv.Result {
	t.Helper()
	return exec(t, d, kv.Command{Op: kv.Get, Key: key})
}

func TestMatchesMap(t *testing.T) {
	dir := t.TempDir()
	const limit = 2048
	d := openDB(t, dir, limit)
	model := kv.New()
	rng := rand.New(rand.NewPCG(41, 17))
	step := func(i int, c kv.Command) {
		t.Helper()
		want, err := model.Apply(c)
		if err != nil {
			t.Fatal(err)
		}
		got := exec(t, d, c)
		if want.Applied != got.Applied || want.Revision != got.Revision || !bytes.Equal(want.Value, got.Value) {
			t.Fatalf("step %d command %+v: expected %+v, got %+v", i, c, want, got)
		}
		if d.walBytes >= limit || len(d.tables) > maxTables {
			t.Fatalf("unbounded state at step %d", i)
		}
	}
	for i := range 4000 {
		c := kv.Command{Op: kv.Op(rng.IntN(4) + 1), Key: fmt.Sprintf("key/%03d", rng.IntN(75))}
		if c.Op == kv.CAS && rng.IntN(2) == 1 {
			known, err := model.Apply(kv.Command{Op: kv.Get, Key: c.Key})
			if err != nil {
				t.Fatal(err)
			}
			c.Expected = known.Revision
		}
		if c.Op == kv.Put || c.Op == kv.CAS {
			c.Value = bytes.Repeat([]byte{byte(i)}, rng.IntN(160))
		}
		step(i, c)
		if i%113 == 0 {
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			d = openDB(t, dir, limit)
		}
	}
	if d.meta.WAL < 20 {
		t.Fatal("insufficient flush coverage")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = openDB(t, dir, limit)
	for i := range 75 {
		step(i, kv.Command{Op: kv.Get, Key: fmt.Sprintf("key/%03d", i)})
	}
}

func TestTombstonesAndEmptyCompaction(t *testing.T) {
	path := t.TempDir()
	d := openDB(t, path, 1)
	put := kv.Command{Op: kv.Put, Key: "key", Value: []byte("old")}
	del := kv.Command{Op: kv.Delete, Key: "key"}
	exec(t, d, put)
	exec(t, d, del)
	if len(d.tables) != 2 || get(t, d, "key").Revision != 0 {
		t.Fatal("tombstone did not hide old value")
	}
	if got := exec(t, d, kv.Command{Op: kv.CAS, Key: "key", Expected: 1}); got.Applied || got.Revision != 0 {
		t.Fatal(got)
	}
	if got := exec(t, d, kv.Command{Op: kv.CAS, Key: "key"}); !got.Applied || got.Revision != 3 {
		t.Fatal(got)
	}
	if got := get(t, d, "key"); got.Revision != 3 || len(got.Value) != 0 {
		t.Fatal(got)
	}
	exec(t, d, put)
	exec(t, d, del)
	if len(d.tables) != 1 || d.tables[0].meta.Count != 0 {
		t.Fatal("full merge retained obsolete rows")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = openDB(t, path, 1)
	if get(t, d, "key").Revision != 0 || exec(t, d, put).Revision != 6 {
		t.Fatal("lost deletion or global revision")
	}
}

func TestOwnershipAndLimits(t *testing.T) {
	path := t.TempDir()
	d := openDB(t, path, DefaultFlushBytes)
	if _, err := Open(path, 1); err == nil {
		t.Fatal("second writer")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.Execute(ctx, kv.Command{Op: kv.Put, Key: "k"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := d.Execute(t.Context(), kv.Command{Op: kv.Put, Key: "k", Value: make([]byte, kv.MaxValue+1)}); err == nil {
		t.Fatal("accepted oversized value")
	}
	if d.walBytes != 0 {
		t.Fatal("invalid request reached WAL")
	}
	key := strings.Repeat("k", kv.MaxKey)
	value := bytes.Repeat([]byte{0xff}, kv.MaxValue)
	exec(t, d, kv.Command{Op: kv.Put, Key: key, Value: value})
	value[0] = 0
	r := get(t, d, key)
	r.Value[1] = 0
	if again := get(t, d, key); again.Value[0] != 0xff || again.Value[1] != 0xff {
		t.Fatal("mutable memtable bytes escaped")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Open(path); err == nil {
		t.Fatal("engine mismatch")
	}
	d = openDB(t, path, 1)
	if got := get(t, d, key); !bytes.Equal(got.Value, bytes.Repeat([]byte{0xff}, kv.MaxValue)) || got.Revision != 1 {
		t.Fatal("binary data changed across replay and flush")
	}
}

func TestCASDuringFlush(t *testing.T) {
	d := openDB(t, t.TempDir(), 1)
	exec(t, d, kv.Command{Op: kv.Put, Key: "k"})
	var wg sync.WaitGroup
	won := make(chan string, 100)
	for i := range 100 {
		wg.Go(func() {
			v := fmt.Sprint(i)
			r, err := d.Execute(t.Context(), kv.Command{Op: kv.CAS, Key: "k", Expected: 1, Value: []byte(v)})
			if err != nil || r.Revision != 2 {
				t.Errorf("unexpected CAS response %+v %v", r, err)
			}
			if r.Applied {
				won <- v
			}
			if _, err := d.Execute(t.Context(), kv.Command{Op: kv.Put, Key: "other", Value: []byte(v)}); err != nil {
				t.Error(err)
			}
			if _, err := d.Execute(t.Context(), kv.Command{Op: kv.Get, Key: "k"}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(won) != 1 || string(get(t, d, "k").Value) != <-won {
		t.Fatal("expected one winner")
	}
}

func TestFailedFlushRecoversFromWAL(t *testing.T) {
	path := t.TempDir()
	d := openDB(t, path, 1)
	// Force exclusive table creation to fail after the WAL sync.
	if err := os.WriteFile(filepath.Join(path, filename(1, "sst")), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Execute(t.Context(), kv.Command{Op: kv.Put, Key: "k"}); err == nil {
		t.Fatal("flush succeeded")
	}
	if _, err := d.Execute(t.Context(), kv.Command{Op: kv.Get, Key: "k"}); err == nil {
		t.Fatal("continued after failed flush")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = openDB(t, path, 1)
	if get(t, d, "k").Revision != 1 {
		t.Fatal("lost synced data")
	}
}

func TestMergeAcrossBlockBoundaries(t *testing.T) {
	path := t.TempDir()
	d := openDB(t, path, DefaultFlushBytes)
	// Interleave disjoint key ranges in four multi-block files. Overwrite
	// every third key and delete every fifth key as the fifth batch arrives.
	for batch := range maxTables {
		for i := batch; i < 256; i += maxTables {
			exec(t, d, kv.Command{Op: kv.Put, Key: fmt.Sprintf("%03d", i), Value: bytes.Repeat([]byte{byte(i)}, 1024)})
		}
		if err := d.flush(); err != nil {
			t.Fatal(err)
		}
		if len(d.tables[batch].index) < 2 {
			t.Fatal("expected multiple blocks")
		}
	}
	for i := range 256 {
		key := fmt.Sprintf("%03d", i)
		if i%5 == 0 {
			exec(t, d, kv.Command{Op: kv.Delete, Key: key})
		} else if i%3 == 0 {
			exec(t, d, kv.Command{Op: kv.Put, Key: key, Value: []byte("new")})
		}
	}
	if err := d.flush(); err != nil {
		t.Fatal(err)
	}
	if len(d.tables) != 1 {
		t.Fatal("expected full compaction")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = openDB(t, path, DefaultFlushBytes)
	for i := range 256 {
		r := get(t, d, fmt.Sprintf("%03d", i))
		switch {
		case i%5 == 0:
			if r.Revision != 0 {
				t.Fatalf("deleted key %d came back", i)
			}
		case i%3 == 0:
			if string(r.Value) != "new" {
				t.Fatalf("lost overwrite %d", i)
			}
		default:
			if !bytes.Equal(r.Value, bytes.Repeat([]byte{byte(i)}, 1024)) {
				t.Fatalf("lost key %d", i)
			}
		}
	}
}
