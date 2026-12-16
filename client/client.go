// Package client provides a concurrent, deadline-bounded StrataDB client for trusted networks.
package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	pb "github.com/satyaorz/stratadb/api/strata/v1"
	"github.com/satyaorz/stratadb/internal/kv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// ErrUnknown means that a mutation may have committed. Never blindly replay it.
var ErrUnknown = errors.New("mutation outcome unknown")

type Client struct {
	mu        sync.Mutex
	seeds     []string
	conns     map[string]*grpc.ClientConn
	preferred string
}

func New(addresses ...string) (*Client, error) {
	if len(addresses) == 0 {
		return nil, errors.New("missing seed address")
	}
	for _, a := range addresses {
		if _, _, err := net.SplitHostPort(a); err != nil {
			return nil, err
		}
	}
	return &Client{seeds: append([]string(nil), addresses...), conns: make(map[string]*grpc.ClientConn)}, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var err error
	for _, cc := range c.conns {
		err = errors.Join(err, cc.Close())
	}
	c.conns = nil
	return err
}

func (c *Client) node(address string) (pb.DatabaseClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conns == nil {
		return nil, errors.New("client closed")
	}
	cc := c.conns[address]
	if cc == nil {
		var err error
		cc, err = grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return nil, err
		}
		c.conns[address] = cc
	}
	return pb.NewDatabaseClient(cc), nil
}

func (c *Client) Status(ctx context.Context, address string) (*pb.Node, error) {
	rpc, err := c.node(address)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return rpc.Status(ctx, &pb.Empty{})
}

func (c *Client) Get(ctx context.Context, key string) (*pb.Result, error) {
	return c.call(ctx, kv.Command{Op: kv.Get, Key: key}, func(ctx context.Context, rpc pb.DatabaseClient) (*pb.Result, error) {
		return rpc.Get(ctx, &pb.Key{Key: key})
	})
}

func (c *Client) Put(ctx context.Context, key string, value []byte) (*pb.Result, error) {
	return c.call(ctx, kv.Command{Op: kv.Put, Key: key, Value: value}, func(ctx context.Context, rpc pb.DatabaseClient) (*pb.Result, error) {
		return rpc.Put(ctx, &pb.PutRequest{Key: key, Value: value})
	})
}

func (c *Client) Delete(ctx context.Context, key string) (*pb.Result, error) {
	return c.call(ctx, kv.Command{Op: kv.Delete, Key: key}, func(ctx context.Context, rpc pb.DatabaseClient) (*pb.Result, error) {
		return rpc.Delete(ctx, &pb.Key{Key: key})
	})
}

func (c *Client) CompareAndSwap(ctx context.Context, key string, expected uint64, value []byte) (*pb.Result, error) {
	return c.call(ctx, kv.Command{Op: kv.CAS, Key: key, Value: value}, func(ctx context.Context, rpc pb.DatabaseClient) (*pb.Result, error) {
		return rpc.CompareAndSwap(ctx, &pb.CasRequest{Key: key, Expected: expected, Value: value})
	})
}

// Check leadership before the first submission. Rediscover only on a read
// failure or an explicit rejection that guarantees no proposal was made.
func (c *Client) call(ctx context.Context, command kv.Command, send func(context.Context, pb.DatabaseClient) (*pb.Result, error)) (*pb.Result, error) {
	// Reject invalid keys and oversized messages before encoding or discovery.
	if err := command.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
	}
	c.mu.Lock()
	if c.conns == nil {
		c.mu.Unlock()
		return nil, errors.New("client closed")
	}
	target := c.preferred
	c.mu.Unlock()
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("no reachable leader: %w", err)
		}
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("no reachable leader: %w", ctx.Err())
			case <-time.After(40 * time.Millisecond):
			}
		}
		if target == "" {
			seed := c.seeds[attempt%len(c.seeds)]
			probe, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
			info, err := c.Status(probe, seed)
			cancel()
			if err != nil {
				continue
			}
			switch info.Role {
			case "Leader", "Standalone":
				target = seed
			default:
				// A follower may still be advertising the old leader. Check
				// the hint before attaching a mutation to that connection.
				if info.Leader != "" {
					probe, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
					hint, err := c.Status(probe, info.Leader)
					cancel()
					if err == nil && hint.Role == "Leader" {
						target = info.Leader
					}
				}
			}
			if target == "" {
				continue
			}
		}
		rpc, err := c.node(target)
		if err != nil {
			return nil, err
		}
		result, err := send(ctx, rpc)
		if err == nil {
			c.mu.Lock()
			c.preferred = target
			c.mu.Unlock()
			return result, nil
		}
		c.mu.Lock()
		if c.preferred == target {
			c.preferred = ""
		}
		c.mu.Unlock()
		switch status.Code(err) {
		case codes.InvalidArgument:
			return nil, err
		case codes.FailedPrecondition: // follower rejected before submission
		default:
			if command.Op != kv.Get {
				return nil, fmt.Errorf("%w: %w", ErrUnknown, err)
			}
			if status.Code(err) != codes.Unavailable {
				return nil, err
			}
		}
		target = ""
	}
}
