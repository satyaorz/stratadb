package wal

import (
	"bytes"
	"github.com/satyaorz/stratadb/internal/kv"
	"testing"
)

func FuzzFrame(f *testing.F) {
	b, _ := kv.Encode(kv.Command{Op: kv.CAS, Key: "release", Value: []byte("api"), Expected: 17})
	frame := Frame(b)
	for i := 0; i <= len(frame); i++ {
		f.Add(frame[:i])
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		c, n, err := read(bytes.NewReader(b))
		if err != nil {
			return
		}
		body, err := kv.Encode(c)
		if err != nil || !bytes.Equal(Frame(body), b[:n]) {
			t.Fatal("frame mismatch")
		}
	})
}
