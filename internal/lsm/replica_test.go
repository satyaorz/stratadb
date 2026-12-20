package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"

	"github.com/satyaorz/stratadb/internal/kv"
)

func replica(t *testing.T, dir string, limit int64) *Replica {
	t.Helper()
	r, err := NewReplica(dir, limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func encoded(t *testing.T, s kv.Snapshot) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := s.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestReplicaMatchesMapAcrossFlushAndRestore(t *testing.T) {
	dir := t.TempDir()
	r := replica(t, dir, 64)
	m := kv.New()
	apply := func(c kv.Command) {
		t.Helper()
		want, err := m.Apply(c)
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.Apply(c)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("command %+v: got %+v %v, want %+v", c, got, err, want)
		}
	}
	for i := range 150 {
		key := fmt.Sprintf("key-%d", i%13)
		apply(kv.Command{Op: kv.Put, Key: key, Value: []byte{byte(i)}})
		apply(kv.Command{Op: kv.CAS, Key: key, Expected: 1, Value: []byte{}})
		if i%3 == 0 {
			apply(kv.Command{Op: kv.Delete, Key: key})
		}
		apply(kv.Command{Op: kv.Get, Key: key})
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 || len(r.tables) == 0 {
		t.Fatal("replica should use only open, unlinked tables", files, err)
	}
	snap, err := r.Capture()
	if err != nil {
		t.Fatal(err)
	}
	want := encoded(t, m.Snapshot())
	for i := range 40 {
		if _, err := r.Apply(kv.Command{Op: kv.Put, Key: "later", Value: []byte{byte(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(encoded(t, snap), want) {
		t.Fatal("snapshot changed during later compaction")
	}
	if err := r.Restore(bytes.NewReader(want)); err != nil {
		t.Fatal(err)
	}
	apply(kv.Command{Op: kv.Get, Key: "later"})
	apply(kv.Command{Op: kv.Put, Key: "after"})
	for i := range 13 {
		apply(kv.Command{Op: kv.Get, Key: fmt.Sprintf("key-%d", i)})
	}
	if err := r.Restore(bytes.NewReader(want[:len(want)-1])); err == nil {
		t.Fatal("accepted truncated snapshot")
	}
	apply(kv.Command{Op: kv.Get, Key: "after"})
}

func TestReplicaRestoresEmptyRevision(t *testing.T) {
	r := replica(t, t.TempDir(), 1)
	for _, op := range []kv.Op{kv.Put, kv.Delete} {
		if _, err := r.Apply(kv.Command{Op: op, Key: "key"}); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := r.Capture()
	if err != nil {
		t.Fatal(err)
	}
	next := replica(t, t.TempDir(), DefaultFlushBytes)
	if err := next.Restore(bytes.NewReader(encoded(t, snap))); err != nil {
		t.Fatal(err)
	}
	c := kv.Command{Op: kv.CAS, Key: "key"}
	if got, err := next.Apply(c); err != nil || !got.Applied || got.Revision != 3 {
		t.Fatal(got, err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := next.Apply(c); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
}
