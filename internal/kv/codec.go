package kv

import (
	"encoding/binary"
	"errors"
)

// Version, operation, key length, expected revision, then key and value bytes.
// The outer WAL frame or Raft log entry supplies the total size.
const (
	MinCommand = 12
	MaxCommand = MinCommand + MaxKey + MaxValue
)

func AppendCommand(dst []byte, c Command) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	buf := append(dst, make([]byte, MinCommand+len(c.Key)+len(c.Value))...)
	b := buf[len(dst):]
	b[0], b[1] = 1, byte(c.Op)
	binary.BigEndian.PutUint16(b[2:], uint16(len(c.Key)))
	binary.BigEndian.PutUint64(b[4:], c.Expected)
	copy(b[MinCommand:], c.Key)
	copy(b[MinCommand+len(c.Key):], c.Value)
	return buf, nil
}

// Decode borrows value bytes from b until Apply takes its own copy.
func Decode(b []byte) (Command, error) {
	if len(b) < MinCommand || len(b) > MaxCommand || b[0] != 1 {
		return Command{}, errors.New("invalid command length or version")
	}
	end := MinCommand + int(binary.BigEndian.Uint16(b[2:]))
	if end > len(b) {
		return Command{}, errors.New("truncated key")
	}
	c := Command{Op: Op(b[1]), Key: string(b[MinCommand:end]), Expected: binary.BigEndian.Uint64(b[4:]), Value: b[end:]}
	return c, c.Validate()
}
