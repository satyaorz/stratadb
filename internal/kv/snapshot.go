package kv

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"maps"
)

// Snapshot is a point-in-time view. The map is private and entry bytes are
// immutable, so capturing the view never copies the whole value payload.
type Snapshot struct {
	rev     uint64
	entries map[string]entry
}

func (s *Store) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Snapshot{s.revision, maps.Clone(s.entries)}
}

// BuildSnapshot copies the live rows of an ordered engine at one revision.
// The source may reuse each row buffer immediately after emit returns.
func BuildSnapshot(revision uint64, scan func(emit func(string, uint64, []byte)) error) (Snapshot, error) {
	view := Snapshot{rev: revision, entries: make(map[string]entry)}
	err := scan(func(key string, rev uint64, value []byte) {
		view.entries[key] = entry{rev, bytes.Clone(value)}
	})
	if err != nil {
		return Snapshot{}, err
	}
	return view, nil
}

func (s Snapshot) Revision() uint64 { return s.rev }

// Visit passes owned values to a replacement state machine.
func (s Snapshot) Visit(fn func(string, uint64, []byte)) {
	for key, e := range s.entries {
		fn(key, e.rev, bytes.Clone(e.value))
	}
}

type image struct {
	Version  int
	Revision uint64
	Entries  map[string]record
}
type record struct {
	Revision uint64
	Value    []byte
}

// Encode uses JSON's sorted string keys for a deterministic snapshot.
func (s Snapshot) Encode(w io.Writer) error {
	im := image{1, s.rev, make(map[string]record, len(s.entries))}
	for k, e := range s.entries {
		im.Entries[k] = record{e.rev, e.value}
	}
	h := sha256.New()
	if err := json.NewEncoder(io.MultiWriter(w, h)).Encode(im); err != nil {
		return err
	}
	_, err := w.Write(h.Sum(nil))
	return err
}

func DecodeSnapshot(r io.Reader) (Snapshot, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return Snapshot{}, err
	}
	if len(b) < sha256.Size {
		return Snapshot{}, errors.New("truncated snapshot")
	}
	data := b[:len(b)-sha256.Size]
	sum := sha256.Sum256(data)
	if !bytes.Equal(b[len(data):], sum[:]) {
		return Snapshot{}, errors.New("snapshot checksum mismatch")
	}
	var im image
	if err = json.Unmarshal(data, &im); err != nil {
		return Snapshot{}, err
	}
	if im.Version != 1 || im.Entries == nil {
		return Snapshot{}, errors.New("invalid snapshot or version")
	}
	entries := make(map[string]entry, len(im.Entries))
	for k, e := range im.Entries {
		if err := (Command{Op: Put, Key: k, Value: e.Value}).Validate(); err != nil {
			return Snapshot{}, err
		}
		if e.Revision == 0 || e.Revision > im.Revision {
			return Snapshot{}, errors.New("invalid snapshot revision")
		}
		entries[k] = entry{e.Revision, e.Value}
	}
	return Snapshot{rev: im.Revision, entries: entries}, nil
}

func (s *Store) Restore(r io.Reader) error {
	view, err := DecodeSnapshot(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries, s.revision = view.entries, view.rev
	return nil
}
