package lsm

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/satyaorz/stratadb/internal/kv"
)

const sampleKeys = 8192

// Even keys exist. Odd keys between them are in-range misses.
func sample(tb testing.TB) *table {
	tb.Helper()
	dir, err := os.OpenRoot(tb.TempDir())
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = dir.Close() }()
	value := bytes.Repeat([]byte{0x5a}, 256)
	meta, err := writeTable(dir, 1, func(emit func(row) error) error {
		for i := range sampleKeys {
			e := row{key: fmt.Sprintf("key/%08d", 2*i), rev: uint64(i + 1), value: value}
			if err := emit(e); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	tbl, err := openTable(dir, meta, sampleKeys)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := tbl.file.Close(); err != nil {
			tb.Error(err)
		}
	})
	return tbl
}

type countingFile struct {
	tableFile
	reads int
}

func (f *countingFile) ReadAt(b []byte, off int64) (int, error) {
	f.reads++
	return f.tableFile.ReadAt(b, off)
}

func TestIndexAndFilter(t *testing.T) {
	tbl := sample(t)
	if len(tbl.index) < 2 || len(tbl.index) >= sampleKeys {
		t.Fatal("expected a sparse multi-block index")
	}
	counter := &countingFile{tableFile: tbl.file}
	tbl.file = counter
	for i := range sampleKeys {
		e, err := tbl.lookup(fmt.Sprintf("key/%08d", 2*i))
		if err != nil || e.rev != uint64(i+1) || len(e.value) != 256 {
			t.Fatal("missing key", i, err)
		}
	}
	if counter.reads != sampleKeys {
		t.Fatal("expected one block read per hit", counter.reads)
	}
	counter.reads = 0
	for i := range sampleKeys - 1 {
		e, err := tbl.lookup(fmt.Sprintf("key/%08d", 2*i+1))
		if err != nil || e.rev != 0 {
			t.Fatal("false match", i, err)
		}
	}
	t.Logf("%d in-range misses, %d block reads, %d filter bytes", sampleKeys-1, counter.reads, len(tbl.filter))
	if counter.reads > sampleKeys/20 {
		t.Fatal("filter failed to skip most misses")
	}
	tbl.filter = nil
	counter.reads = 0
	for i := range sampleKeys - 1 {
		e, err := tbl.lookup(fmt.Sprintf("key/%08d", 2*i+1))
		if err != nil || e.rev != 0 {
			t.Fatal("false match without filter", i, err)
		}
	}
	if counter.reads != sampleKeys-1 {
		t.Fatal("expected a read per unfiltered miss")
	}
	t.Logf("filter disabled, %d block reads", counter.reads)
}

func BenchmarkMissingKey(b *testing.B) {
	tbl := sample(b)
	filter := tbl.filter
	keys := make([]string, sampleKeys-1)
	for i := range keys {
		keys[i] = fmt.Sprintf("key/%08d", 2*i+1)
	}
	for _, on := range []bool{false, true} {
		b.Run(fmt.Sprintf("bloom=%t", on), func(b *testing.B) {
			f := &countingFile{tableFile: tbl.file}
			tbl.file = f
			defer func() { tbl.file = f.tableFile }()
			tbl.filter = nil
			if on {
				tbl.filter = filter
			}
			i := 0
			for b.Loop() {
				e, err := tbl.lookup(keys[i%len(keys)])
				if err != nil || e.rev != 0 {
					b.Fatal(e, err)
				}
				i++
			}
			b.ReportMetric(float64(f.reads)/float64(i), "blocks/op")
		})
	}
}

func TestRejectBlockDamageAfterOpen(t *testing.T) {
	dir := t.TempDir()
	d := openDB(t, dir, 1)
	exec(t, d, kv.Command{Op: kv.Put, Key: "key", Value: []byte("original")})
	path := filepath.Join(dir, filename(1, "sst"))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Execute(t.Context(), kv.Command{Op: kv.Get, Key: "key"}); err == nil {
		t.Fatal("returned corrupted bytes")
	}
}

func FuzzRow(f *testing.F) {
	for _, e := range []row{{key: "k", rev: 1, value: []byte{0, 1, 2}}, {key: "test", rev: 2, tomb: true}} {
		b := appendRow(nil, e)
		for i := 0; i <= len(b); i++ {
			f.Add(b[:i])
		}
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		e, rest, err := takeRow(b)
		if err == nil && !bytes.Equal(appendRow(nil, e), b[:len(b)-len(rest)]) {
			t.Fatal("record round trip changed bytes")
		}
	})
}
