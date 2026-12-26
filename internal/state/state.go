// Package state persists what the worker must remember across restarts: its
// pairing, the cloud keys, the clock offset, the folders the cloud assigned
// and the roots the owner allowed.
package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// FileName is the state file inside the state directory.
const FileName = "state.json"

// CloudKey is one Ed25519 public key the cloud signs grants with. Pub is the
// base64url of the raw 32-byte key, Kid its 16 hex char identifier.
type CloudKey struct {
	Kid string `json:"kid"`
	Pub string `json:"pub"`
}

// Folder is a library folder the cloud asked the worker to index.
type Folder struct {
	ID   string `json:"id"`
	Path string `json:"path"`
}

// State is the worker's persisted memory. It is not safe for concurrent use:
// one goroutine owns it and calls Save after each change.
type State struct {
	WorkerID  string     `json:"worker_id"`
	Token     string     `json:"token"`
	CloudKeys []CloudKey `json:"cloud_keys"`

	// ClockOffset is cloud server_time minus local time, in seconds.
	ClockOffset int64 `json:"clock_offset"`

	Folders []Folder `json:"folders"`

	// Roots are the directories set_folders paths must live under. They come
	// from the owner (--root or config), so a wipe keeps them.
	Roots []string `json:"roots"`

	// Dormant is set by the owner's unpair: the worker then asks the cloud
	// for no pair code until the owner's pair clears it. A wipe resets it.
	Dormant bool `json:"dormant,omitempty"`

	dir string
}

// Load reads the state file in dir. A missing file is not an error: it gives
// a zero State that Save writes into dir. A corrupt file is an error, never
// silently replaced, because it holds the worker token.
func Load(dir string) (*State, error) {
	st := &State{dir: dir}

	raw, err := os.ReadFile(filepath.Join(dir, FileName))
	if errors.Is(err, fs.ErrNotExist) {
		return st, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read state: %w", err)
	}

	if err := json.Unmarshal(raw, st); err != nil {
		return nil, fmt.Errorf("decode state: %w", err)
	}

	return st, nil
}

// Save writes the state atomically: a temp file in the same directory is
// written, fsynced and renamed over the state file, so a crash leaves either
// the old or the new file and never a torn one. os.CreateTemp makes the file
// mode 0600, which the worker token needs.
func (s *State) Save() error {
	// 1. Encode before touching the disk so a failure leaves the old file.
	raw, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("encode state: %w", err)
	}

	return replaceFile(s.dir, FileName, raw)
}

// replaceFile writes raw as name in dir: a temp file in the same directory is
// written, fsynced and renamed over it, mode 0600.
func replaceFile(dir, name string, raw []byte) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create state dir: %w", err)
	}

	// 1. Temp file beside the target: rename is only atomic within one filesystem.
	tmp, err := os.CreateTemp(dir, name+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temp state: %w", err)
	}

	if err := writeSynced(tmp, raw); err != nil {
		_ = os.Remove(tmp.Name())

		return err
	}

	// 2. Swap it in.
	if err := os.Rename(tmp.Name(), filepath.Join(dir, name)); err != nil {
		_ = os.Remove(tmp.Name())

		return fmt.Errorf("replace state: %w", err)
	}

	return nil
}

// Wipe removes the state file and resets every field except Roots, which are
// owner configuration. A missing file is not an error. Call it when the cloud
// answers 401 on poll, before pairing again.
func (s *State) Wipe() error {
	if err := os.Remove(filepath.Join(s.dir, FileName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove state: %w", err)
	}

	*s = State{Roots: s.Roots, dir: s.dir}

	return nil
}

func writeSynced(file *os.File, raw []byte) error {
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()

		return fmt.Errorf("write temp state: %w", err)
	}

	if err := file.Sync(); err != nil {
		_ = file.Close()

		return fmt.Errorf("sync temp state: %w", err)
	}

	if err := file.Close(); err != nil {
		return fmt.Errorf("close temp state: %w", err)
	}

	return nil
}
