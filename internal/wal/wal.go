// Package wal stores one bounded, checksummed command per frame.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/satyaorz/stratadb/internal/kv"
)

const headerSize = 12

// Frame reuses scratch when possible. The file format is big-endian:
// magic/version, body length, header CRC32, command, command CRC32.
func Frame(scratch []byte, c kv.Command) ([]byte, error) {
	buf, err := kv.AppendCommand(append(scratch[:0], make([]byte, headerSize)...), c)
	if err != nil {
		return nil, err
	}
	body := buf[headerSize:]
	copy(buf, "STW1")
	binary.BigEndian.PutUint32(buf[4:], uint32(len(body)))
	binary.BigEndian.PutUint32(buf[8:], crc32.ChecksumIEEE(buf[:8]))
	return binary.BigEndian.AppendUint32(buf, crc32.ChecksumIEEE(body)), nil
}

func read(r io.Reader) (kv.Command, int, error) {
	var head [headerSize]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return kv.Command{}, 0, err
	}
	n := binary.BigEndian.Uint32(head[4:])
	if string(head[:4]) != "STW1" || binary.BigEndian.Uint32(head[8:]) != crc32.ChecksumIEEE(head[:8]) || n < kv.MinCommand || n > kv.MaxCommand {
		return kv.Command{}, 0, errors.New("invalid WAL header")
	}
	body := make([]byte, n+4)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return kv.Command{}, 0, err
	}
	if binary.BigEndian.Uint32(body[n:]) != crc32.ChecksumIEEE(body[:n]) {
		return kv.Command{}, 0, errors.New("WAL checksum mismatch")
	}
	c, err := kv.Decode(body[:n])
	if err == nil && c.Op == kv.Get {
		err = errors.New("unexpected read in WAL")
	}
	return c, headerSize + len(body), err
}

// Replay requires an exclusively owned file positioned at its beginning.
func Replay(f *os.File, s *kv.Store) error {
	var offset int64
	for {
		c, n, err := read(f)
		switch err {
		case io.EOF:
			return nil
		case io.ErrUnexpectedEOF:
			if err = f.Truncate(offset); err != nil {
				return err
			}
			return f.Sync()
		case nil:
			if _, err = s.Apply(c); err != nil {
				return err
			}
			offset += int64(n)
		default:
			return fmt.Errorf("WAL offset %d: %w", offset, err)
		}
	}
}
