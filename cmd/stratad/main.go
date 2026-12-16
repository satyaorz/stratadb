package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	pb "github.com/satyaorz/stratadb/api/strata/v1"
	"github.com/satyaorz/stratadb/internal/server"
	"github.com/satyaorz/stratadb/internal/standalone"
)

func main() {
	if err := run(); err != nil {
		slog.Error("stratad stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", "127.0.0.1:7400", "gRPC listen address")
	dir := flag.String("data", "data", "exclusive data directory")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flag.Arg(0))
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	db, err := standalone.Open(*dir)
	if err != nil {
		return err
	}
	defer db.Close()
	srv := server.New(db, func() *pb.Node { return &pb.Node{Id: "local", Role: "Standalone"} })
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(stop)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	fmt.Println(listener.Addr())
	select {
	case err := <-done:
		return err
	case <-stop:
		server.Stop(srv)
		return <-done
	}
}
