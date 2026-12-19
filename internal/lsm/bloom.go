package lsm

import (
	"crypto/sha256"
	"encoding/binary"
)

// A filter is rebuilt from verified keys on open. A positive answer always
// requires an exact lookup. Deleted keys participate so they hide older data.
type bloom []byte

func newBloom(keys int) bloom {
	return make(bloom, max(8, (keys*10+7)/8))
}

func probes(key string) (uint64, uint64) {
	hash := sha256.Sum256([]byte(key))
	return binary.LittleEndian.Uint64(hash[:]), binary.LittleEndian.Uint64(hash[8:]) | 1
}

func (f bloom) add(key string) {
	hash, step := probes(key)
	for range 7 {
		bit := hash % (uint64(len(f)) * 8)
		f[bit/8] |= 1 << (bit % 8)
		hash += step
	}
}

func (f bloom) mayContain(key string) bool {
	if f == nil {
		return true
	}
	hash, step := probes(key)
	for range 7 {
		bit := hash % (uint64(len(f)) * 8)
		if f[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
		hash += step
	}
	return true
}
