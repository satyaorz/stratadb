package kv

import (
	"bytes"
	"testing"
)

func TestCommandFormat(t *testing.T) {
	c := Command{Op: CAS, Key: "部署", Expected: 1 << 48, Value: []byte{0, 255}}
	b, err := AppendCommand(nil, c)
	if err != nil {
		t.Fatal(err)
	}
	r, err := Decode(b)
	if err != nil || r.Op != c.Op || r.Key != c.Key || r.Expected != c.Expected || !bytes.Equal(r.Value, c.Value) {
		t.Fatal(r, err)
	}
	for i := 0; i < MinCommand+len(c.Key); i++ {
		if _, err = Decode(b[:i]); err == nil {
			t.Fatalf("accepted truncated key/header at %d", i)
		}
	}
	b[0] = 2
	if _, err = Decode(b); err == nil {
		t.Fatal("accepted unknown command version")
	}
}
