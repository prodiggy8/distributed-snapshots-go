package coordinator

import (
	"bytes"
	"encoding/gob"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// State is persisted before the coordinator acts on it.
type State struct {
	Epoch uint64
	// writing this is the completion record; 0 = none yet (initial state)
	LatestComplete uint64
	// highest id handed out, so ids never repeat across restarts
	LastStarted uint64
}

const stateFile = "coordinator.state"

// LoadState returns the zero State if dir has no state file.
func LoadState(dir string) (State, error) {
	var s State
	b, err := os.ReadFile(filepath.Join(dir, stateFile))
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	err = gob.NewDecoder(bytes.NewReader(b)).Decode(&s)
	return s, err
}

func saveState(dir string, s State) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(s); err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(dir, stateFile), buf.Bytes())
}

// write tmp, fsync, rename, fsync dir
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
