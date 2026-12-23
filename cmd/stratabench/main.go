// Command stratabench runs a closed-loop workload against a disposable database.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/satyaorz/stratadb/client"
)

type samples struct {
	get, put        []int64
	errors, unknown int
}

type summary struct {
	Count               int
	P50us, P95us, P99us int64
}

func summarize(v []int64) summary {
	if len(v) == 0 {
		return summary{}
	}
	slices.Sort(v)
	rank := func(p int) int64 { return v[(len(v)*p-1)/100] }
	return summary{len(v), rank(50), rank(95), rank(99)}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:7400", "comma-separated seed addresses")
	readers := flag.Int("reads", 95, "read percentage")
	concurrency := flag.Int("clients", 8, "concurrent workers")
	duration := flag.Duration("duration", 5*time.Second, "measurement window")
	warmup := flag.Duration("warmup", time.Second, "unmeasured warm-up")
	count := flag.Int("keys", 10000, "preloaded key count")
	seed := flag.Uint64("seed", 41, "random seed")
	phase := flag.String("phase", "both", "both, load (prepare a clean template), or measure (use an existing template)")
	prefix := flag.String("prefix", "", "required benchmark key prefix")
	flag.Parse()
	if *phase != "load" && *phase != "measure" && *phase != "both" {
		log.Fatal("-phase must be load, measure or both")
	}
	if *concurrency < 1 || *concurrency > 128 || *count < 1 || *count > 1000000 || *readers < 0 || *readers > 100 || *duration <= 0 || *warmup < 0 || *prefix == "" {
		log.Fatal("supply -prefix for disposable keys, 1–128 clients, 1–1000000 keys, reads in [0,100] and a positive duration")
	}
	keys := make([]string, *count)
	for i := range keys {
		keys[i] = *prefix + strconv.Itoa(i)
	}
	value := bytes.Repeat([]byte{'v'}, 256)
	c, err := client.New(strings.Split(*addr, ",")...)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			log.Printf("closing client: %v", err)
		}
	}()
	ctx := context.Background()
	var wg sync.WaitGroup
	// The template's final key serves as a fence. A copied database must
	// recover that exact revision before warm-up can start.
	last := keys[len(keys)-1]
	if *phase != "measure" {
		put := func(key string) uint64 {
			load, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			result, err := c.Put(load, key, value)
			if err != nil {
				log.Fatalf("preload: %v", err)
			}
			return result.Revision
		}
		for worker := range 16 {
			wg.Go(func() {
				for k := worker; k < len(keys)-1; k += 16 {
					put(keys[k])
				}
			})
		}
		wg.Wait()
		revision := put(last)
		if *phase == "load" {
			if revision != uint64(len(keys)) {
				log.Fatalf("expected fresh template at revision %d, got %d", len(keys), revision)
			}
			return
		}
	} else {
		result, err := c.Get(ctx, last)
		if err != nil || result.GetRevision() != uint64(len(keys)) || !bytes.Equal(result.GetValue(), value) {
			log.Fatalf("missing or invalid preload fence for %s: %v", last, err)
		}
	}
	run := func(window time.Duration) (samples, float64) {
		start := time.Now()
		until := start.Add(window)
		all := make([]samples, *concurrency)
		for id := range all {
			wg.Go(func() {
				rng := rand.New(rand.NewPCG(*seed, uint64(id+1)))
				s := &all[id]
				for time.Now().Before(until) {
					key := keys[rng.IntN(len(keys))]
					read := rng.IntN(100) < *readers
					var err error
					before := time.Now()
					if read {
						result, e := c.Get(ctx, key)
						err = e
						if err == nil && (result.Revision == 0 || !bytes.Equal(result.Value, value)) {
							log.Fatal("invalid read of ", key)
						}
					} else {
						_, err = c.Put(ctx, key, value)
					}
					elapsed := time.Since(before).Microseconds()
					switch {
					case err != nil:
						s.errors++
						if errors.Is(err, client.ErrUnknown) {
							s.unknown++
						}
					case read:
						s.get = append(s.get, elapsed)
					default:
						s.put = append(s.put, elapsed)
					}
				}
			})
		}
		wg.Wait()
		seconds := time.Since(start).Seconds()
		var out samples
		for _, s := range all {
			out.errors += s.errors
			out.unknown += s.unknown
			out.get = append(out.get, s.get...)
			out.put = append(out.put, s.put...)
		}
		return out, seconds
	}
	warmed, _ := run(*warmup)
	if *phase == "both" && warmed.errors > 0 {
		log.Fatal("errors during warmup: ", warmed.errors)
	}
	fmt.Println("ready")
	s, seconds := run(*duration)
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"warmup_errors": warmed.errors, "warmup_unknown": warmed.unknown,
		"completed_per_second": float64(len(s.get)+len(s.put)) / seconds,
		"get":                  summarize(s.get), "put": summarize(s.put), "errors": s.errors, "unknown": s.unknown,
		"seconds": seconds, "seed": *seed, "clients": *concurrency, "reads": *readers, "keys": *count,
	}); err != nil {
		log.Fatal(err)
	}
}
