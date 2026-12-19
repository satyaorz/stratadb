package client_test

import (
	"context"
	"errors"
	"testing"

	"github.com/satyaorz/stratadb/client"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRejectBeforeDiscovery(t *testing.T) {
	c, err := client.New("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, q := range []struct {
		key   string
		value []byte
	}{
		{"", nil}, {"\xff", nil}, {"a", make([]byte, 100000)},
	} {
		if _, err = c.Put(ctx, q.key, q.value); status.Code(err) != codes.InvalidArgument || errors.Is(err, client.ErrUnknown) {
			t.Fatal(err)
		}
	}
	if _, err = c.Delete(ctx, "a"); !errors.Is(err, context.Canceled) || errors.Is(err, client.ErrUnknown) {
		t.Fatal(err)
	}
}
