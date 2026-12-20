package lsm

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
	"unicode/utf8"

	"github.com/satyaorz/stratadb/internal/kv"
)

const (
	tableMagic   = "SST1"
	blockHeader  = 8 // payload length, CRC32
	blockTarget  = 32 << 10
	recordHeader = 14 // key length, value length, revision
	maxBlock     = recordHeader + kv.MaxKey + kv.MaxValue
	deleted      = ^uint32(0) // a zero-length value is a live value
)

type row struct {
	key   string
	value []byte
	rev   uint64
	tomb  bool
}

func appendRow(dst []byte, e row) []byte {
	n := uint32(len(e.value))
	if e.tomb {
		n = deleted
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(e.key)))
	dst = binary.BigEndian.AppendUint32(dst, n)
	dst = binary.BigEndian.AppendUint64(dst, e.rev)
	dst = append(dst, e.key...)
	return append(dst, e.value...)
}

// takeRow borrows the value from the block. The caller copies any bytes it retains.
func takeRow(b []byte) (row, []byte, error) {
	if len(b) < recordHeader {
		return row{}, nil, io.ErrUnexpectedEOF
	}
	k := int(binary.BigEndian.Uint16(b))
	n := binary.BigEndian.Uint32(b[2:])
	rev := binary.BigEndian.Uint64(b[6:])
	b = b[recordHeader:]
	tomb := n == deleted
	if tomb {
		n = 0
	}
	if k == 0 || k > kv.MaxKey || n > kv.MaxValue || k+int(n) > len(b) ||
		!utf8.Valid(b[:k]) || rev == 0 {
		return row{}, nil, errors.New("invalid SSTable record")
	}
	end := k + int(n)
	return row{string(b[:k]), b[k:end], rev, tomb}, b[end:], nil
}

type tableMeta struct {
	ID     uint64
	Size   int64
	Count  int
	SHA256 string `json:",omitempty"` // absent in older v1 manifests
}

type blockRef struct {
	first    string
	offset   int64
	size     int
	checksum uint32
}

type tableFile interface {
	io.ReaderAt
	io.Closer
	Stat() (os.FileInfo, error)
}

type table struct {
	meta   tableMeta
	file   tableFile
	index  []blockRef
	last   string
	filter bloom
}

// openTable scans once to validate every block and build a sparse index.
// Only the first key of each block, the upper bound and filter stay resident.
func openTable(dir *os.Root, meta tableMeta, latest uint64) (*table, error) {
	path := filename(meta.ID, "sst")
	f, err := dir.Open(path)
	if err != nil {
		return nil, err
	}
	t := &table{file: f, meta: meta}
	if err = t.load(latest); err != nil {
		return nil, fmt.Errorf("open %s: %w", path, errors.Join(err, f.Close()))
	}
	return t, nil
}

func (t *table) load(latest uint64) error {
	info, err := t.file.Stat()
	if err != nil {
		return err
	}
	if info.Size() != t.meta.Size || t.meta.Count < 0 || int64(t.meta.Count) > info.Size()/(recordHeader+1) {
		return errors.New("SSTable size or record count mismatch")
	}
	var magic [len(tableMagic)]byte
	if _, err := t.file.ReadAt(magic[:], 0); err != nil {
		return err
	}
	if string(magic[:]) != tableMagic {
		return errors.New("unknown SSTable format")
	}
	digest := sha256.New()
	digest.Write(magic[:])
	t.filter = newBloom(t.meta.Count)
	var count int
	for off := int64(len(tableMagic)); off < info.Size(); {
		var header [blockHeader]byte
		if _, err := t.file.ReadAt(header[:], off); err != nil {
			return err
		}
		n := binary.BigEndian.Uint32(header[:])
		if n == 0 || n > maxBlock {
			return errors.New("invalid SSTable block size")
		}
		ref := blockRef{offset: off, size: blockHeader + int(n), checksum: binary.BigEndian.Uint32(header[4:])}
		data, err := t.readBlock(ref)
		if err != nil {
			return err
		}
		digest.Write(header[:])
		digest.Write(data)
		for len(data) > 0 {
			e, rest, err := takeRow(data)
			if err != nil {
				return err
			}
			if e.key <= t.last || e.rev > latest {
				return errors.New("invalid SSTable key order or revision")
			}
			if ref.first == "" {
				ref.first = e.key
			}
			t.last = e.key
			t.filter.add(e.key)
			count++
			data = rest
		}
		t.index = append(t.index, ref)
		off += int64(ref.size)
	}
	sum := fmt.Sprintf("%x", digest.Sum(nil))
	if t.meta.SHA256 != "" && t.meta.SHA256 != sum {
		return errors.New("SSTable digest differs from manifest")
	}
	t.meta.SHA256 = sum
	if count != t.meta.Count {
		return errors.New("SSTable record count mismatch")
	}
	return nil
}

func (t *table) readBlock(ref blockRef) ([]byte, error) {
	buf := make([]byte, ref.size)
	if _, err := t.file.ReadAt(buf, ref.offset); err != nil {
		return nil, err
	}
	data := buf[blockHeader:]
	if binary.BigEndian.Uint32(buf) != uint32(len(data)) ||
		binary.BigEndian.Uint32(buf[4:]) != ref.checksum || crc32.ChecksumIEEE(data) != ref.checksum {
		return nil, fmt.Errorf("SSTable %d checksum mismatch at offset %d", t.meta.ID, ref.offset)
	}
	return data, nil
}

func (t *table) lookup(key string) (row, error) {
	if key > t.last || len(t.index) == 0 || key < t.index[0].first || !t.filter.mayContain(key) {
		return row{}, nil
	}
	i := sort.Search(len(t.index), func(i int) bool { return t.index[i].first > key }) - 1
	data, err := t.readBlock(t.index[i])
	if err != nil {
		return row{}, err
	}
	for len(data) > 0 {
		e, rest, err := takeRow(data)
		if err != nil {
			return row{}, err
		}
		if e.key == key {
			return e, nil
		}
		if e.key > key {
			break
		}
		data = rest
	}
	return row{}, nil
}

// writeTable consumes sorted rows one block at a time. A record larger than
// the target gets a block of its own. The manifest will publish this file.
func writeTable(dir *os.Root, id uint64, emit func(func(row) error) error) (meta tableMeta, err error) {
	f, err := dir.OpenFile(filename(id, "sst"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return meta, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	return encodeTable(f, id, emit)
}

func encodeTable(f *os.File, id uint64, emit func(func(row) error) error) (meta tableMeta, err error) {
	meta.ID = id
	digest := sha256.New()
	out := io.MultiWriter(f, digest)
	if _, err = io.WriteString(out, tableMagic); err != nil {
		return meta, err
	}
	meta.Size = int64(len(tableMagic))
	block := make([]byte, blockHeader, blockHeader+blockTarget)
	flush := func() error {
		if len(block) == blockHeader {
			return nil
		}
		payload := block[blockHeader:]
		binary.BigEndian.PutUint32(block, uint32(len(payload)))
		binary.BigEndian.PutUint32(block[4:], crc32.ChecksumIEEE(payload))
		if _, err := out.Write(block); err != nil {
			return err
		}
		meta.Size += int64(len(block))
		block = block[:blockHeader]
		return nil
	}
	err = emit(func(e row) error {
		if len(block)-blockHeader+recordHeader+len(e.key)+len(e.value) > blockTarget {
			if err := flush(); err != nil {
				return err
			}
		}
		block = appendRow(block, e)
		meta.Count++
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err == nil {
		meta.SHA256 = fmt.Sprintf("%x", digest.Sum(nil))
		err = f.Sync()
	}
	return meta, err
}
