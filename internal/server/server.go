// Package server adapts the two execution modes to the same RPC interface.
package server

import (
	"context"
	"errors"
	"log/slog"
	"time"

	pb "github.com/satyaorz/stratadb/api/strata/v1"
	"github.com/satyaorz/stratadb/internal/kv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Backend interface {
	Execute(context.Context, kv.Command) (kv.Result, error)
	Close() error
}

type service struct {
	pb.UnimplementedDatabaseServer
	db   Backend
	info func() *pb.Node
}

func New(db Backend, info func() *pb.Node) *grpc.Server {
	s := grpc.NewServer(grpc.MaxRecvMsgSize(80<<10), grpc.MaxConcurrentStreams(128))
	pb.RegisterDatabaseServer(s, &service{db: db, info: info})
	return s
}

func Stop(s *grpc.Server) {
	timer := time.AfterFunc(5*time.Second, s.Stop)
	defer timer.Stop()
	s.GracefulStop()
}

func (s *service) Status(context.Context, *pb.Empty) (*pb.Node, error) {
	return s.info(), nil
}

func (s *service) execute(ctx context.Context, c kv.Command) (*pb.Result, error) {
	if err := c.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	r, err := s.db.Execute(ctx, c)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, status.FromContextError(err).Err()
		}
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		slog.Error("database operation failed", "error", err)
		return nil, status.Error(codes.Unavailable, "operation failed")
	}
	return &pb.Result{Value: r.Value, Applied: r.Applied, Revision: r.Revision}, nil
}

func (s *service) Get(ctx context.Context, q *pb.Key) (*pb.Result, error) {
	return s.execute(ctx, kv.Command{Op: kv.Get, Key: q.Key})
}
func (s *service) Put(ctx context.Context, q *pb.PutRequest) (*pb.Result, error) {
	return s.execute(ctx, kv.Command{Op: kv.Put, Key: q.Key, Value: q.Value})
}
func (s *service) Delete(ctx context.Context, q *pb.Key) (*pb.Result, error) {
	return s.execute(ctx, kv.Command{Op: kv.Delete, Key: q.Key})
}
func (s *service) CompareAndSwap(ctx context.Context, q *pb.CasRequest) (*pb.Result, error) {
	return s.execute(ctx, kv.Command{Op: kv.CAS, Key: q.Key, Value: q.Value, Expected: q.Expected})
}
