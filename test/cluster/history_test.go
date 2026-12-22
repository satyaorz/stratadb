package cluster_test

import (
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	pb "github.com/satyaorz/stratadb/api/strata/v1"
)

// Independent specification for short, complete histories. Global revisions
// prevent checking each key in isolation.
type request struct {
	Op, Key, Value string
	Expected       uint64
}
type answer struct {
	Value    string
	Revision uint64
	Applied  bool
}
type modelState struct {
	Counter uint64
	Values  map[string]answer
}

var model = porcupine.Model{
	Init: func() any { return modelState{Values: map[string]answer{}} },
	Equal: func(a, b any) bool {
		x, y := a.(modelState), b.(modelState)
		return x.Counter == y.Counter && maps.Equal(x.Values, y.Values)
	},
	Step: func(state, input, output any) (bool, any) {
		s, q, r := state.(modelState), input.(request), output.(answer)
		current := s.Values[q.Key]
		switch q.Op {
		case "get":
			return current == r, s
		case "cas":
			if q.Expected != current.Revision {
				return r == (answer{Revision: current.Revision}), s
			}
		case "del":
			if current.Revision == 0 {
				return r == (answer{}), s
			}
		case "put":
		default:
			panic("invalid model operation")
		}
		next := modelState{s.Counter + 1, maps.Clone(s.Values)}
		if q.Op == "del" {
			delete(next.Values, q.Key)
		} else {
			next.Values[q.Key] = answer{q.Value, next.Counter, false}
		}
		return r == (answer{Revision: next.Counter, Applied: true}), next
	},
}

func TestChecker(t *testing.T) {
	h := []porcupine.Operation{
		{Call: 1, Return: 2, Input: request{Op: "put", Key: "A", Value: "v"}, Output: answer{"", 1, true}},
		{Call: 3, Return: 4, Input: request{Op: "get", Key: "A"}, Output: answer{"v", 1, false}},
	}
	if !porcupine.CheckOperations(model, h) {
		t.Fatal("valid history rejected")
	}
	h[1].Output = answer{}
	if porcupine.CheckOperations(model, h) {
		t.Fatal("stale history accepted")
	}
}

func TestConcurrentHistory(t *testing.T) {
	testEngines(t, func(t *testing.T, l *lab) {
		start := time.Now()
		results := make(chan porcupine.Operation, 12)
		for i := range 3 {
			go func() {
				value := fmt.Sprint(i)
				for _, q := range []request{{"cas", "A", value, 0}, {"put", "B", value, 0}, {"get", "A", "", 0}, {"del", "A", "", 0}} {
					op := porcupine.Operation{ClientId: i, Input: q, Call: time.Since(start).Nanoseconds()}
					var r *pb.Result
					var err error
					switch q.Op {
					case "cas":
						r, err = l.client.CompareAndSwap(t.Context(), q.Key, q.Expected, []byte(q.Value))
					case "put":
						r, err = l.client.Put(t.Context(), q.Key, []byte(q.Value))
					case "get":
						r, err = l.client.Get(t.Context(), q.Key)
					case "del":
						r, err = l.client.Delete(t.Context(), q.Key)
					}
					op.Return = time.Since(start).Nanoseconds()
					if err != nil {
						t.Error("inconclusive history", err)
					}
					op.Output = answer{string(r.GetValue()), r.GetRevision(), r.GetApplied()}
					results <- op
				}
			}()
		}
		var h []porcupine.Operation
		for range 12 {
			h = append(h, <-results)
		}
		if t.Failed() {
			return
		}
		if verdict := porcupine.CheckOperationsTimeout(model, h, 3*time.Second); verdict != porcupine.Ok {
			t.Fatalf("verdict %v history %+v", verdict, h)
		}
	})
}
