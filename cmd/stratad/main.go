package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	pb "github.com/satyaorz/stratadb/api/strata/v1"
	"github.com/satyaorz/stratadb/internal/cluster"
	"github.com/satyaorz/stratadb/internal/lsm"
	"github.com/satyaorz/stratadb/internal/server"
	"github.com/satyaorz/stratadb/internal/standalone"
)

var attachLab func(*cluster.Node, string) func()

func main() {
	if err := run(); err != nil {
		slog.Error("stratad stopped", "error", err)
		os.Exit(1)
	}
}

func run() (err error) {
	addr := flag.String("addr", "127.0.0.1:7400", "gRPC listen address")
	dir := flag.String("data", "data", "exclusive data directory")
	engine := flag.String("engine", "memory", "storage engine (memory or lsm)")
	flush := flag.Int64("flush-bytes", lsm.DefaultFlushBytes, "LSM flush threshold in encoded mutation bytes")
	cfg := cluster.Config{}
	flag.StringVar(&cfg.ID, "id", "", "cluster node ID")
	flag.StringVar(&cfg.Peers, "peers", "", "three id=client:port@raft:port entries separated by commas")
	flag.BoolVar(&cfg.Bootstrap, "bootstrap", false, "initialize a fresh cluster on its first voter")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flag.Arg(0))
	}
	clustered := cfg.ID != "" || cfg.Peers != "" || cfg.Bootstrap
	if *engine != "memory" && *engine != "lsm" {
		return fmt.Errorf("unknown engine %q", *engine)
	}
	if *flush < 1 {
		return fmt.Errorf("-flush-bytes must be positive")
	}
	if *engine != "lsm" && *flush != lsm.DefaultFlushBytes {
		return fmt.Errorf("-flush-bytes requires -engine lsm")
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	defer func() {
		// Serve closes the listener. On startup failure we still own it.
		if e := listener.Close(); e != nil && !errors.Is(e, net.ErrClosed) {
			err = errors.Join(err, e)
		}
	}()
	var db server.Backend
	info := func() *pb.Node { return &pb.Node{Id: "local", Role: "Standalone"} }
	if clustered {
		cfg.Dir, cfg.Engine, cfg.FlushBytes = *dir, *engine, *flush
		node, err := cluster.Open(cfg)
		if err != nil {
			return err
		}
		db, info = node, node.Info
		if attachLab != nil {
			defer attachLab(node, *dir)()
		}
	} else if *engine == "lsm" {
		db, err = lsm.Open(*dir, *flush)
	} else {
		db, err = standalone.Open(*dir)
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	srv := server.New(db, info)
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
