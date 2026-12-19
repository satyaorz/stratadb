package datadir

import (
	"errors"
	"os"
	"testing"
)

func TestInterruptedFirstOpen(t *testing.T) {
	path := t.TempDir()
	for attempt := range 3 {
		d, err := Acquire(path, "test")
		if err != nil {
			t.Fatal(err)
		}
		if d.Initializing() != (attempt < 2) {
			t.Fatal("incorrect initialization state", attempt)
		}
		if attempt == 0 {
			// Closing before Ready simulates an interrupted first open.
			if err := d.WriteFile("partial", nil, 0600); err != nil {
				t.Fatal(err)
			}
		} else if err := d.Ready(); err != nil {
			t.Fatal(err)
		}
		if attempt > 0 {
			if _, err := d.Stat(Pending); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("unexpected pending marker", err)
			}
		}
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		if other, err := Acquire(path, "other"); err == nil {
			_ = other.Close()
			t.Fatal("accepted another engine")
		}
	}
}
