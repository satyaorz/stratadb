// Command strata manages a local standalone server or a trusted cluster.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/satyaorz/stratadb/client"
)

const usage = "usage: strata [-addr host:port,...] [-timeout 4s] get KEY | set KEY VALUE | del KEY | cas KEY --if-revision N --value VALUE | cluster status"

func main() {
	code, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

func run() (int, error) {
	address := flag.String("addr", "127.0.0.1:7400", "comma-separated client addresses")
	timeout := flag.Duration("timeout", 4*time.Second, "command deadline")
	flag.Usage = func() { fmt.Fprintln(os.Stderr, usage); flag.PrintDefaults() }
	flag.Parse()
	args := flag.Args()
	if len(args) < 2 || *timeout <= 0 {
		return 1, errors.New(usage)
	}
	seeds := strings.Split(*address, ",")
	c, err := client.New(seeds...)
	if err != nil {
		return 1, err
	}
	defer func() {
		if err := c.Close(); err != nil {
			fmt.Fprintln(os.Stderr, "closing client:", err)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	op, key := args[0], args[1]
	switch {
	case op == "get" && len(args) == 2:
		r, err := c.Get(ctx, key)
		if err != nil {
			return 1, err
		}
		if r.Revision == 0 {
			return 2, errors.New("key missing")
		}
		fmt.Printf("value=%s revision=%d\n", r.Value, r.Revision)
	case op == "set" && len(args) == 3:
		r, err := c.Put(ctx, key, []byte(args[2]))
		if err != nil {
			return 1, err
		}
		fmt.Printf("revision=%d\n", r.Revision)
	case op == "del" && len(args) == 2:
		r, err := c.Delete(ctx, key)
		if err != nil {
			return 1, err
		}
		fmt.Printf("deleted=%t revision=%d\n", r.Applied, r.Revision)
	case op == "cas" && len(args) == 6 && args[2] == "--if-revision" && args[4] == "--value":
		rev, err := strconv.ParseUint(args[3], 10, 64)
		if err != nil {
			return 1, err
		}
		r, err := c.CompareAndSwap(ctx, key, rev, []byte(args[5]))
		if err != nil {
			return 1, err
		}
		if !r.Applied {
			fmt.Printf("applied=false current_revision=%d\n", r.Revision)
			return 3, nil
		}
		fmt.Printf("applied=true revision=%d\n", r.Revision)
	case op == "cluster" && key == "status" && len(args) == 2:
		var failures error
		for _, a := range seeds {
			n, err := c.Status(ctx, a)
			if err != nil {
				failures = errors.Join(failures, fmt.Errorf("%s: %w", a, err))
				continue
			}
			fmt.Printf("%s id=%s role=%s leader=%s term=%d committed=%d applied=%d snapshot=%d\n", a, n.Id, n.Role, n.Leader, n.Term, n.CommitIndex, n.AppliedIndex, n.SnapshotIndex)
		}
		if failures != nil {
			return 1, failures
		}
	default:
		return 1, errors.New(usage)
	}
	return 0, nil
}
