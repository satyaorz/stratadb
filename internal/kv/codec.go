package kv

import (
	"encoding/binary"
	"errors"
)

// Version, operation, key length, expected revision, then key and value bytes.
// The outer WAL frame or Raft log entry supplies the total size.
const (
	prefix     = 12
	MaxCommand = prefix + MaxKey + MaxValue
)

func Encode(c Command) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	b := make([]byte, prefix+len(c.Key)+len(c.Value))
	b[0], b[1] = 1, byte(c.Op)
	binary.BigEndian.PutUint16(b[2:], uint16(len(c.Key)))
	binary.BigEndian.PutUint64(b[4:], c.Expected)
	copy(b[prefix:], c.Key)
	copy(b[prefix+len(c.Key):], c.Value)
	return b, nil
}

// Decode borrows value bytes from b until Apply takes its own copy.
func Decode(b []byte) (Command, error) {
	if len(b) < prefix || len(b) > MaxCommand || b[0] != 1 {
		return Command{}, errors.New("invalid command length or version")
	}
	end := prefix + int(binary.BigEndian.Uint16(b[2:]))
	if end > len(b) {
		return Command{}, errors.New("truncated key")
	}
	c := Command{Op: Op(b[1]), Key: string(b[prefix:end]), Expected: binary.BigEndian.Uint64(b[4:]), Value: b[end:]}
	return c, c.Validate()
}
