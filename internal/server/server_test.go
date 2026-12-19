package server_test

import (
	"net"
	"testing"

	pb "github.com/satyaorz/stratadb/api/strata/v1"
	"github.com/satyaorz/stratadb/client"
	"github.com/satyaorz/stratadb/internal/server"
	"github.com/satyaorz/stratadb/internal/standalone"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func local(t testing.TB) *client.Client {
	t.Helper()
	db, err := standalone.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	srv := server.New(db, func() *pb.Node { return &pb.Node{Role: "Standalone"} })
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(l) }()
	t.Cleanup(func() {
		server.Stop(srv)
		if err := <-served; err != nil {
			t.Error(err)
		}
	})
	c, err := client.New(l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	return c
}

func TestInvalid(t *testing.T) {
	c := local(t)
	if _, err := c.Put(t.Context(), "", nil); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	if _, err := c.Put(t.Context(), "x", make([]byte, 65537)); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	if r, err := c.Put(t.Context(), "x", nil); err != nil || r.Revision != 1 {
		t.Fatal(r, err)
	}
}

func BenchmarkLoopback(b *testing.B) {
	for _, op := range []string{"get", "put"} {
		b.Run(op, func(b *testing.B) {
			c := local(b)
			v := make([]byte, 256)
			if _, err := c.Put(b.Context(), "key", v); err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				var err error
				if op == "get" {
					_, err = c.Get(b.Context(), "key")
				} else {
					_, err = c.Put(b.Context(), "key", v)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
