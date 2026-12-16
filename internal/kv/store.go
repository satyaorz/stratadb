// Package kv defines the deterministic state machine shared by both server modes.
package kv

import (
	"bytes"
	"errors"
	"sync"
	"unicode/utf8"
)

const (
	MaxKey   = 1 << 10
	MaxValue = 64 << 10
)

type Op uint8

// These numbers are part of the persistent command format.
const (
	Get    Op = 1
	Put    Op = 2
	Delete Op = 3
	CAS    Op = 4
)

type Command struct {
	Op       Op
	Key      string
	Value    []byte
	Expected uint64
}

func (c Command) Validate() error {
	if len(c.Key) == 0 || len(c.Key) > MaxKey || !utf8.ValidString(c.Key) {
		return errors.New("key must contain 1–1024 bytes of UTF-8")
	}
	if c.Op != CAS && c.Expected != 0 {
		return errors.New("only CAS accepts an expected revision")
	}
	switch c.Op {
	case Get, Delete:
		if len(c.Value) > 0 {
			return errors.New("unexpected value")
		}
	case Put, CAS:
		if len(c.Value) > MaxValue {
			return errors.New("value exceeds 64 KiB")
		}
	default:
		return errors.New("unknown operation")
	}
	return nil
}

// Revision zero denotes an absent key. Applied is true only for mutations.
type Result struct {
	Revision uint64
	Value    []byte
	Applied  bool
}

type entry struct {
	rev   uint64
	value []byte
}

type Store struct {
	mu       sync.RWMutex
	revision uint64
	entries  map[string]entry
}

func New() *Store { return &Store{entries: make(map[string]entry)} }

func (s *Store) Apply(c Command) (Result, error) {
	if err := c.Validate(); err != nil {
		return Result{}, err
	}
	if c.Op == Get {
		s.mu.RLock()
		e := s.entries[c.Key]
		s.mu.RUnlock()
		// Stored slices are immutable. Replacing an entry leaves old readers safe.
		return Result{Revision: e.rev, Value: bytes.Clone(e.value)}, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.entries[c.Key].rev
	if (c.Op == CAS && c.Expected != current) || (c.Op == Delete && current == 0) {
		return Result{Revision: current}, nil
	}
	if s.revision == ^uint64(0) {
		return Result{}, errors.New("revision space exhausted")
	}
	s.revision++
	if c.Op == Delete {
		delete(s.entries, c.Key)
	} else {
		s.entries[c.Key] = entry{rev: s.revision, value: bytes.Clone(c.Value)}
	}
	return Result{Revision: s.revision, Applied: true}, nil
}
