package kv

import (
	"bytes"
	"testing"
)

func TestSnapshotIsolation(t *testing.T) {
	s := New()
	apply(t, s, Command{Op: Put, Key: "changing", Value: []byte("before")})
	snap := s.Snapshot()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 500 {
			if _, err := s.Apply(Command{Op: Put, Key: "changing", Value: []byte{byte(i)}}); err != nil {
				t.Error(err)
			}
		}
	}()
	var b bytes.Buffer
	for range 20 {
		b.Reset()
		if err := snap.Encode(&b); err != nil {
			t.Fatal(err)
		}
	}
	<-done
	dst := New()
	if err := dst.Restore(bytes.NewReader(b.Bytes())); err != nil {
		t.Fatal(err)
	}
	if r := apply(t, dst, Command{Op: Get, Key: "changing"}); string(r.Value) != "before" || r.Revision != 1 {
		t.Fatal(r)
	}
	apply(t, dst, Command{Op: Delete, Key: "changing"})
	b.Reset()
	if err := dst.Snapshot().Encode(&b); err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(bytes.NewReader(b.Bytes())); err != nil {
		t.Fatal(err)
	}
	if r := apply(t, s, Command{Op: Get, Key: "changing"}); r.Revision != 0 {
		t.Fatal(r)
	}
	b.Bytes()[0] ^= 1
	if err := s.Restore(&b); err == nil {
		t.Fatal("accepted damaged snapshot")
	}
	if r := apply(t, s, Command{Op: Put, Key: "new"}); r.Revision != 3 {
		t.Fatal(r)
	}
}
