// Package recording records live channels on the cloud's schedule: it keeps
// that schedule, writes each stream into segments a viewer can watch while it
// grows, assembles them into one file, reports it and deletes it on the
// cloud's word. No video leaves the machine.
package recording

import (
	"errors"
	"fmt"
	"io"
	"log"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/watchools/worker/internal/state"
)

// uuidPattern is the only shape of an id the recorder takes: it names a
// directory, so nothing else may.
var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$`)

// Entry is one recording of set_recordings.
type Entry struct {
	ID         string    `json:"id"`
	SourceID   string    `json:"source_id"`
	SourceKind string    `json:"source_kind"`
	ChannelRef string    `json:"channel_ref"`
	Title      string    `json:"title"`
	StartsAt   time.Time `json:"starts_at"`
	EndsAt     time.Time `json:"ends_at"`
}

// check refuses an entry the recorder could not carry out. The error never
// carries the channel reference, which may be an address.
func (e Entry) check() error {
	switch {
	case !uuidPattern.MatchString(e.ID):
		return errors.New("an id is no uuid")
	case !uuidPattern.MatchString(e.SourceID):
		return fmt.Errorf("recording %s: source_id is no uuid", e.ID)
	case e.SourceKind != "xtream" && e.SourceKind != "m3u":
		return fmt.Errorf("recording %s: unknown source_kind", e.ID)
	case e.ChannelRef == "":
		return fmt.Errorf("recording %s: no channel_ref", e.ID)
	case e.StartsAt.IsZero() || !e.EndsAt.After(e.StartsAt):
		return fmt.Errorf("recording %s: the slot does not end after it starts", e.ID)
	}

	return nil
}

// Config wires a Recorder.
type Config struct {
	// Dir is the recordings directory, absolute and symlink-free; "" records
	// nothing.
	Dir string
	// Store is the recorder's persisted memory; the recorder is its only
	// user.
	Store *state.Recordings
	// Now is the clock the slots are read on; nil is time.Now.
	Now func() time.Time
	// Logger takes lines naming recording ids only; nil discards them.
	Logger *log.Logger
}

// Recorder carries out the recordings schedule. It is safe for concurrent use.
type Recorder struct {
	dir string
	now func() time.Time
	log *log.Logger

	// mu guards store and everything it holds.
	mu    sync.Mutex
	store *state.Recordings
}

// New builds a Recorder for config.
func New(config Config) *Recorder {
	r := &Recorder{
		dir:   config.Dir,
		now:   config.Now,
		log:   config.Logger,
		store: config.Store,
	}

	if r.now == nil {
		r.now = time.Now
	}

	if r.log == nil {
		r.log = log.New(io.Discard, "", 0)
	}

	return r
}

// SetSchedule replaces the schedule with entries, the whole set the cloud
// holds. Entries it cannot carry out are left out and named by the error; the
// others are kept and saved all the same.
func (r *Recorder) SetSchedule(entries []Entry) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.store.Announced = true

	var problems []error

	kept := map[string]bool{}

	// 1. Add the new ones and take over what the known ones say now.
	for _, entry := range entries {
		if err := entry.check(); err != nil {
			// An entry that is there but unusable is not a cancellation.
			kept[entry.ID] = true
			problems = append(problems, err)

			continue
		}

		kept[entry.ID] = true
		r.upsert(entry)
	}

	// 2. One that left the set before its end was cancelled; one that left
	// at or after it is finishing.
	now := r.now()

	for _, item := range slices.Clone(r.store.Items) {
		if kept[item.ID] || !item.Scheduled {
			continue
		}

		item.Scheduled = false

		switch {
		case !item.EndsAt.After(now):
		case item.Phase == state.PhaseScheduled:
			r.store.Remove(item.ID)
		case item.Phase == state.PhaseRecording:
			item.Cancelled = true
		}
	}

	if err := r.store.Save(); err != nil {
		problems = append(problems, err)
	}

	return errors.Join(problems...)
}

// upsert adds entry or moves the known recording to what it says. Its phase
// stays, so one already over is never started again. mu is held.
func (r *Recorder) upsert(entry Entry) {
	item := r.store.Find(entry.ID)
	if item == nil {
		item = &state.Recording{
			ID:    entry.ID,
			Phase: state.PhaseScheduled,
		}
		r.store.Items = append(r.store.Items, item)
	}

	item.SourceID = entry.SourceID
	item.SourceKind = entry.SourceKind
	item.ChannelRef = entry.ChannelRef
	item.Title = entry.Title
	item.StartsAt = entry.StartsAt.UTC()
	item.EndsAt = entry.EndsAt.UTC()
	item.Scheduled = true
	item.Cancelled = false
}

// Forget drops everything the cloud gave, for a pairing that ended: the
// schedule, what was still to be reported or deleted and the folder. The
// records of the files already written stay.
func (r *Recorder) Forget() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.store.Announced = false
	r.store.FolderID = ""

	for _, item := range slices.Clone(r.store.Items) {
		item.Scheduled, item.Delete, item.Report = false, false, ""

		switch item.Phase {
		case state.PhaseScheduled:
			r.store.Remove(item.ID)
		case state.PhaseRecording:
			item.Cancelled = true
		}
	}

	return r.store.Save()
}

// Directory is the recordings directory to announce to the cloud: ok only
// once a schedule was given and while the worker has a directory.
func (r *Recorder) Directory() (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.dir, r.dir != "" && r.store.Announced
}

// Folder is the recordings directory as an indexed folder: ok only once the
// cloud named its id.
func (r *Recorder) Folder() (state.Folder, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	folder := state.Folder{ID: r.store.FolderID, Path: r.dir}

	return folder, r.dir != "" && folder.ID != ""
}

// SetFolder takes the cloud's id of the recordings folder and reports the id
// it replaced, "" for none, and whether it changed. An empty or unchanged id
// changes nothing.
func (r *Recorder) SetFolder(id string) (string, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	previous := r.store.FolderID
	if id == "" || id == previous {
		return previous, false, nil
	}

	r.store.FolderID = id

	return previous, true, r.store.Save()
}
