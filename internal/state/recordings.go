package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// RecordingsFileName is the file of the recordings inside the state directory.
// It is apart from state.json because it has an owner of its own, the
// recorder, and because a wipe of the pairing keeps the files' records.
const RecordingsFileName = "recordings.json"

// Phase is where a recording stands.
type Phase string

const (
	// PhaseScheduled waits for its slot.
	PhaseScheduled Phase = "scheduled"
	// PhaseRecording has a slot under way, whether or not a stream is open.
	PhaseRecording Phase = "recording"
	// PhaseFinishing stopped recording and is assembling its file.
	PhaseFinishing Phase = "finishing"
	// PhaseDone has its whole file.
	PhaseDone Phase = "done"
	// PhaseFailed has nothing, or a part, and Failure says why.
	PhaseFailed Phase = "failed"
	// PhaseDeleted was deleted on the cloud's word.
	PhaseDeleted Phase = "deleted"
)

// Over reports a phase that is never recorded again.
func (p Phase) Over() bool {
	return p == PhaseDone || p == PhaseFailed || p == PhaseDeleted
}

// Run is one upstream stream of a recording; a recording that was cut and
// reopened has several, numbered by position.
type Run struct {
	Started time.Time `json:"started"`
}

// Recording is one scheduled recording and what became of it. The login of a
// relay grant is never part of it. ChannelRef is kept as the cloud named the
// channel, so that a restart goes on recording: an M3U entry's address may
// carry a login in itself.
type Recording struct {
	ID         string    `json:"id"`
	SourceID   string    `json:"source_id"`
	SourceKind string    `json:"source_kind"`
	ChannelRef string    `json:"channel_ref"`
	Title      string    `json:"title"`
	StartsAt   time.Time `json:"starts_at"`
	EndsAt     time.Time `json:"ends_at"`
	// Scheduled is whether the cloud's last set still carried it; Cancelled
	// that it left the set before its end.
	Scheduled bool  `json:"scheduled,omitempty"`
	Cancelled bool  `json:"cancelled,omitempty"`
	Phase     Phase `json:"phase"`
	Runs      []Run `json:"runs,omitempty"`
	// Failure is why the recording failed or was cut short, "" when whole.
	Failure string `json:"failure,omitempty"`
	// File is the finished file's name inside Dir, "" while there is none.
	File string `json:"file,omitempty"`
	Dir  string `json:"dir,omitempty"`
	Size int64  `json:"size,omitempty"`
	// Report is the status still to be told to the cloud, "" when none.
	Report string `json:"report,omitempty"`
	// Delete is a deletion asked for and not yet carried out.
	Delete bool `json:"delete,omitempty"`
}

// Recordings is the worker's persisted memory of its recordings. It is not
// safe for concurrent use: its owner locks around it and calls Save after
// each change.
type Recordings struct {
	// Announced is set by the first set_recordings; until then the worker
	// tells the cloud nothing about recordings.
	Announced bool `json:"announced,omitempty"`
	// FolderID is the cloud's folder of the recordings directory.
	FolderID string       `json:"folder_id,omitempty"`
	Items    []*Recording `json:"recordings"`

	dir string
}

// LoadRecordings reads the recordings file in dir. A missing file gives an
// empty value that Save writes into dir; a corrupt one is an error, never
// replaced, because it is the only record of which files the worker wrote.
func LoadRecordings(dir string) (*Recordings, error) {
	loaded := &Recordings{dir: dir}

	raw, err := os.ReadFile(filepath.Join(dir, RecordingsFileName))
	if errors.Is(err, fs.ErrNotExist) {
		return loaded, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read recordings: %w", err)
	}

	if err := json.Unmarshal(raw, loaded); err != nil {
		return nil, fmt.Errorf("decode recordings: %w", err)
	}

	return loaded, nil
}

// Save writes the recordings atomically, as State.Save does.
func (r *Recordings) Save() error {
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return fmt.Errorf("encode recordings: %w", err)
	}

	return replaceFile(r.dir, RecordingsFileName, raw)
}

// Find is the recording of id, nil when there is none.
func (r *Recordings) Find(id string) *Recording {
	at := slices.IndexFunc(r.Items, func(item *Recording) bool { return item.ID == id })
	if at < 0 {
		return nil
	}

	return r.Items[at]
}

// Remove forgets the recording of id.
func (r *Recordings) Remove(id string) {
	r.Items = slices.DeleteFunc(r.Items, func(item *Recording) bool { return item.ID == id })
}
