//go:build lab

package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/satyaorz/stratadb/internal/cluster"
)

// Only the local demo binary can dump a digest. No diagnostic network API.
func init() {
	attachLab = func(node *cluster.Node, dir string) func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGUSR1)
		go func() {
			for range ch {
				h := sha256.New()
				view, err := node.StateView()
				if err != nil {
					panic(err)
				}
				if err := view.Encode(h); err != nil {
					panic(err)
				}
				tmp := filepath.Join(dir, "digest.tmp")
				if err := os.WriteFile(tmp, []byte(fmt.Sprintf("%x", h.Sum(nil))), 0600); err != nil {
					panic(err)
				}
				if err := os.Rename(tmp, filepath.Join(dir, "digest")); err != nil {
					panic(err)
				}
			}
		}()
		return func() { signal.Stop(ch); close(ch) }
	}
}
