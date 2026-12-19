// Package datadir protects a local data directory against accidental reuse.
package datadir

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

const Pending = "MODE.init"

// Dir keeps operations relative to the locked directory even if it is moved.
type Dir struct {
	*os.Root
	lock         *os.File
	initializing bool
}

// Acquire reserves an empty directory or checks the existing engine identity.
// Call Ready after the engine files are durable, before accepting requests.
func Acquire(path, mode string) (*Dir, error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	lock, err := root.Open(".")
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	d := &Dir{Root: root, lock: lock}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("lock %s: %w", path, err), d.Close())
	}
	if err = d.checkMode(mode); err != nil {
		return nil, errors.Join(err, d.Close())
	}
	return d, nil
}

func (d *Dir) checkMode(mode string) error {
	b, err := d.ReadFile("MODE")
	if errors.Is(err, os.ErrNotExist) {
		d.initializing = true
		b, err = d.ReadFile(Pending)
	}
	if err == nil {
		if string(b) != mode {
			return fmt.Errorf("data directory belongs to %q, requested %q", b, mode)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	names, err := d.lock.Readdirnames(-1)
	if err != nil {
		return err
	}
	if len(names) > 0 {
		return errors.New("refusing a non-empty directory without MODE")
	}
	f, err := d.OpenFile(Pending, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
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

func (d *Dir) Initializing() bool { return d.initializing }

// Only an unfinished first open may create missing engine files. Persist
// those directory entries before publishing the permanent mode marker.
func (d *Dir) Ready() error {
	if !d.initializing {
		return nil
	}
	if err := d.Sync(); err != nil {
		return err
	}
	if err := d.Rename(Pending, "MODE"); err != nil {
		return err
	}
	d.initializing = false
	return d.Sync()
}

// DescriptorPath lets path-only Raft stores use the same directory on Linux.
// The path is valid only until Close.
func (d *Dir) DescriptorPath() string { return fmt.Sprintf("/proc/self/fd/%d", d.lock.Fd()) }

func (d *Dir) Sync() error { return d.lock.Sync() }

func (d *Dir) Close() error { return errors.Join(d.Root.Close(), d.lock.Close()) }
