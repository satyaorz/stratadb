package lsm

import (
	"maps"
	"slices"
)

// Each input keeps one row and, for disk inputs, at most one decoded block.
// A zero revision means end of input. Read errors must abort the entire merge.
type cursor struct {
	head row
	next func() (row, error)
}

func (t *table) cursor() cursor {
	var block []byte
	index := 0
	return cursor{next: func() (row, error) {
		if len(block) == 0 {
			if index == len(t.index) {
				return row{}, nil
			}
			var err error
			block, err = t.readBlock(t.index[index])
			if err != nil {
				return row{}, err
			}
			index++
		}
		e, rest, err := takeRow(block)
		block = rest
		return e, err
	}}
}

// A flush normally has only a memory input. A full merge includes every
// older table, so no surviving older value can be exposed by dropping a tombstone.
func merge(mem map[string]row, older []*table, emit func(row) error) error {
	keys := slices.Sorted(maps.Keys(mem))
	inputs := []cursor{{next: func() (row, error) {
		if len(keys) == 0 {
			return row{}, nil
		}
		e := mem[keys[0]]
		keys = keys[1:]
		return e, nil
	}}}
	for _, t := range older {
		inputs = append(inputs, t.cursor())
	}
	advance := func(i int) error {
		e, err := inputs[i].next()
		inputs[i].head = e
		return err
	}
	for i := range inputs {
		if err := advance(i); err != nil {
			return err
		}
	}
	for {
		// Fan-in is bounded by maxTables, so a small linear scan suffices.
		var best row
		for _, in := range inputs {
			e := in.head
			if e.rev != 0 && (best.rev == 0 || e.key < best.key || (e.key == best.key && e.rev > best.rev)) {
				best = e
			}
		}
		if best.rev == 0 {
			return nil
		}
		if !best.tomb || len(older) == 0 {
			if err := emit(best); err != nil {
				return err
			}
		}
		for i, in := range inputs {
			if in.head.key == best.key {
				if err := advance(i); err != nil {
					return err
				}
			}
		}
	}
}
