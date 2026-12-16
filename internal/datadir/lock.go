// Package datadir protects a local data directory against accidental reuse.
package datadir

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// Acquire returns a directory descriptor. Close it after closing every store.
func Acquire(path, mode string) (*os.File, error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}
	d, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(d.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		d.Close()
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	if err = checkMode(d, mode); err != nil {
		d.Close()
		return nil, err
	}
	return d, nil
}

func checkMode(d *os.File, mode string) error {
	path := filepath.Join(d.Name(), "MODE")
	b, err := os.ReadFile(path)
	if err == nil {
		if string(b) != mode {
			return fmt.Errorf("data directory belongs to %q, requested %q", b, mode)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	names, err := d.Readdirnames(-1)
	if err != nil {
		return err
	}
	if len(names) > 0 {
		return errors.New("refusing a non-empty directory without MODE")
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err = f.WriteString(mode); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return d.Sync()
}
