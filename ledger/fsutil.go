package ledger

import (
	"encoding/json"

	"github.com/cockroachdb/pebble/vfs"
)

func writeJSONFile(fs vfs.FS, path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return writeFileSynced(fs, path, append(data, '\n'))
}

func writeFileSynced(fs vfs.FS, path string, data []byte) error {
	f, err := fs.Create(path, vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func readJSONFile[T any](fs vfs.FS, path string) (*T, error) {
	f, err := fs.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var value T
	dec := json.NewDecoder(f)
	if err := dec.Decode(&value); err != nil {
		return nil, err
	}
	return &value, nil
}

func syncDirectory(fs vfs.FS, path string) error {
	d, err := fs.OpenDir(path)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}

func pathExists(fs vfs.FS, path string) bool {
	_, err := fs.Stat(path)
	return err == nil
}
