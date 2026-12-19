package lsm

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"strconv"
	"strings"

	"github.com/satyaorz/stratadb/internal/datadir"
)

const (
	manifestName = "MANIFEST"
	pendingName  = "MANIFEST.tmp"
	maxTables    = 4
)

// WAL is the only live log. Every earlier generation is covered by Tables,
// ordered oldest first. Revision survives even a compaction to zero keys.
type manifest struct {
	Version  int
	WAL      uint64
	Revision uint64
	Tables   []tableMeta
}

func filename(id uint64, ext string) string { return fmt.Sprintf("%020d.%s", id, ext) }

func readManifest(dir *os.Root) (manifest, error) {
	var m manifest
	f, err := dir.Open(manifestName)
	if err != nil {
		return m, err
	}
	b, err := io.ReadAll(io.LimitReader(f, 16<<10))
	if err = errors.Join(err, f.Close()); err != nil {
		return m, err
	}
	if len(b) < 4 || len(b) == 16<<10 || binary.BigEndian.Uint32(b) != crc32.ChecksumIEEE(b[4:]) {
		return m, errors.New("manifest checksum or size mismatch")
	}
	if err = json.Unmarshal(b[4:], &m); err != nil {
		return m, err
	}
	if m.Version != 1 || m.WAL == 0 || len(m.Tables) > maxTables {
		return m, errors.New("invalid manifest version or generation")
	}
	// After the initial empty generation, the last table always covers WAL-1.
	if m.WAL == 1 && (len(m.Tables) != 0 || m.Revision != 0) ||
		m.WAL > 1 && (len(m.Tables) == 0 || m.Revision < m.WAL-1) {
		return m, errors.New("inconsistent checkpoint")
	}
	for i, meta := range m.Tables {
		if meta.ID == 0 || meta.ID != m.WAL-uint64(len(m.Tables)-i) {
			return m, errors.New("invalid table order")
		}
	}
	return m, nil
}

func syncedFile(dir *os.Root, path string, contents []byte) error {
	f, err := dir.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if len(contents) > 0 {
		_, err = f.Write(contents)
	}
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// publish orders directory entries before the manifest that references them.
// The old generation must remain intact through the second directory sync.
func (d *DB) publish(next manifest) error {
	if err := d.dir.Sync(); err != nil {
		return err
	}
	body, err := json.Marshal(next)
	if err != nil {
		return err
	}
	data := binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE(body))
	if err = syncedFile(d.dir.Root, pendingName, append(data, body...)); err != nil {
		return err
	}
	d.at("manifest-synced")
	if err = d.dir.Rename(pendingName, manifestName); err != nil {
		return err
	}
	d.at("manifest-renamed")
	if err = d.dir.Sync(); err != nil {
		return err
	}
	d.at("directory-synced")
	return nil
}

func (d *DB) initialize() (manifest, error) {
	// An interrupted first open can leave an empty first WAL or pending
	// manifest. Never infer an empty database if there is any other data.
	m := manifest{Version: 1, WAL: 1}
	names, err := fs.ReadDir(d.dir.FS(), ".")
	if err != nil {
		return m, err
	}
	first := filename(1, "wal")
	for _, e := range names {
		switch e.Name() {
		case datadir.Pending, pendingName:
		case first:
			info, err := e.Info()
			if err != nil {
				return m, err
			}
			if !info.Mode().IsRegular() || info.Size() != 0 {
				return m, errors.New("missing manifest for existing WAL")
			}
		default:
			return m, fmt.Errorf("missing manifest with existing file %q", e.Name())
		}
	}
	for _, name := range []string{pendingName, first} {
		if err = d.dir.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return m, err
		}
	}
	if err = syncedFile(d.dir.Root, first, nil); err != nil {
		return m, err
	}
	return m, d.publish(m)
}

// retire only removes StrataDB generation files after all live files have
// been opened and verified. This also cleans up interrupted flushes.
func (d *DB) retire() error {
	live := map[string]bool{filename(d.meta.WAL, "wal"): true}
	for _, t := range d.meta.Tables {
		live[filename(t.ID, "sst")] = true
	}
	entries, err := fs.ReadDir(d.dir.FS(), ".")
	if err != nil {
		return err
	}
	var obsolete []string
	for _, e := range entries {
		name := e.Name()
		if live[name] || !e.Type().IsRegular() {
			continue
		}
		number, ext, _ := strings.Cut(name, ".")
		id, err := strconv.ParseUint(number, 10, 64)
		generated := err == nil && (ext == "wal" || ext == "sst") && name == filename(id, ext)
		if !generated && name != pendingName {
			continue
		}
		// The only possible future file is an empty replacement WAL.
		// Anything else suggests a stale manifest. Preserve the evidence.
		if generated && id > d.meta.WAL {
			info, err := e.Info()
			if err != nil {
				return err
			}
			if ext != "wal" || id != d.meta.WAL+1 || info.Size() != 0 {
				return fmt.Errorf("unexpected future generation %q", name)
			}
		}
		obsolete = append(obsolete, name)
	}
	for _, name := range obsolete {
		if err := d.dir.Remove(name); err != nil {
			return err
		}
		d.at("file-retired")
	}
	if len(obsolete) == 0 {
		return nil
	}
	return d.dir.Sync()
}
