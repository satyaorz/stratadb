package wal

import (
	"bytes"
	"github.com/satyaorz/stratadb/internal/kv"
	"testing"
)

func FuzzFrame(f *testing.F) {
	frame, _ := Frame(nil, kv.Command{Op: kv.CAS, Key: "release", Value: []byte("api"), Expected: 17})

	for i := 0; i <= len(frame); i++ {
		f.Add(frame[:i])
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		c, n, err := read(bytes.NewReader(b))
		if err != nil {
			return
		}
		buf, err := Frame(nil, c)
		if err != nil || !bytes.Equal(buf, b[:n]) {
			t.Fatal("frame mismatch")
		}
	})
}
