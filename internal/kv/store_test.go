package kv

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func apply(t *testing.T, s *Store, c Command) Result {
	t.Helper()
	r, err := s.Apply(c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestOwnership(t *testing.T) {
	s := New()
	get := Command{Op: Get, Key: "deploy/api"}
	if r := apply(t, s, get); r.Revision != 0 {
		t.Fatal(r)
	}
	set := Command{Op: Put, Key: get.Key}
	if r := apply(t, s, set); !r.Applied || r.Revision != 1 {
		t.Fatal(r)
	}
	if r := apply(t, s, get); len(r.Value) != 0 || r.Revision != 1 {
		t.Fatal(r)
	}
	set.Value = []byte("v41")
	if r := apply(t, s, set); r.Revision != 2 {
		t.Fatal(r)
	}
	set.Value[2] = '2'
	r := apply(t, s, get)
	if string(r.Value) != "v41" {
		t.Fatal("input bytes alias stored value")
	}
	r.Value[2] = '3'
	if r = apply(t, s, get); string(r.Value) != "v41" || r.Revision != 2 {
		t.Fatal("output aliases stored value", r)
	}
}

func TestRevisions(t *testing.T) {
	s := New()
	for _, step := range []struct {
		op             Op
		key            string
		expected, want uint64
		applied        bool
	}{
		{Delete, "A", 0, 0, false}, {CAS, "A", 0, 1, true}, {CAS, "A", 0, 1, false},
		{Put, "B", 0, 2, true}, {Delete, "A", 0, 3, true}, {CAS, "A", 1, 0, false},
		{Put, "A", 0, 4, true}, {CAS, "A", 1, 4, false}, {CAS, "A", 4, 5, true},
		{Put, "A", 0, 6, true}, {Get, "B", 0, 2, false},
	} {
		r := apply(t, s, Command{Op: step.op, Key: step.key, Expected: step.expected})
		if r.Revision != step.want || r.Applied != step.applied {
			t.Fatalf("%+v got %+v", step, r)
		}
	}
}

func TestLimits(t *testing.T) {
	s := New()
	for _, c := range []Command{
		{Op: Get},
		{Op: Delete, Key: "\xff"},
		{Op: CAS, Key: strings.Repeat("k", MaxKey+1)},
		{Op: Put, Key: "k", Value: make([]byte, MaxValue+1)},
		{Op: 99, Key: "k"},
		{Op: Put, Key: "k", Expected: 3},
		{Op: Get, Key: "k", Value: []byte("v")},
	} {
		if _, err := s.Apply(c); err == nil {
			t.Errorf("accepted invalid op %d", c.Op)
		}
	}
	k := strings.Repeat("k", MaxKey)
	v := bytes.Repeat([]byte{0xff}, MaxValue)
	if r := apply(t, s, Command{Op: Put, Key: k, Value: v}); r.Revision != 1 {
		t.Fatal(r.Revision)
	}
	if !bytes.Equal(apply(t, s, Command{Op: Get, Key: k}).Value, v) {
		t.Fatal("binary data changed")
	}
}

func TestSingleWinner(t *testing.T) {
	s := New()
	apply(t, s, Command{Op: Put, Key: "release"})
	const n = 100
	start := make(chan struct{})
	winners := make(chan string, n)
	for i := range n {
		go func() {
			<-start
			val := fmt.Sprint(i)
			r, err := s.Apply(Command{Op: CAS, Key: "release", Expected: 1, Value: []byte(val)})
			if err != nil || r.Revision != 2 {
				t.Errorf("unexpected result %+v %v", r, err)
			}
			if r.Applied {
				winners <- val
			} else {
				winners <- ""
			}
		}()
	}
	close(start)
	var won []string
	for range n {
		if v := <-winners; v != "" {
			won = append(won, v)
		}
	}
	r := apply(t, s, Command{Op: Get, Key: "release"})
	if len(won) != 1 || string(r.Value) != won[0] || r.Revision != 2 {
		t.Fatalf("winners=%v result=%+v", won, r)
	}
}
