package cluster

import (
	"errors"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/satyaorz/stratadb/internal/kv"
)

type failingState struct {
	memoryState
	failure error
}

func (s failingState) Apply(kv.Command) (kv.Result, error) {
	return kv.Result{}, s.failure
}

func TestCommittedMutationCannotBeSkipped(t *testing.T) {
	failure := errors.New("flush failed")
	m := machine{state: failingState{failure: failure}}
	data, err := kv.AppendCommand(nil, kv.Command{Op: kv.Put, Key: "k"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		err, ok := recover().(error)
		if !ok || !errors.Is(err, failure) {
			t.Fatalf("expected to stop on a failed committed mutation, got %v", err)
		}
	}()
	m.Apply(&raft.Log{Index: 15, Data: data})
}
