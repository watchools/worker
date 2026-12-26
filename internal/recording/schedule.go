// Package recording records live channels on the cloud's schedule: it keeps
// that schedule, writes each stream into segments a viewer can watch while it
// grows, assembles them into one file, reports it and deletes it on the
// cloud's word. No video leaves the machine.
package recording

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os/exec"
	"regexp"
	"slices"
	"sync"
	"time"

	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/upload"
)

const (
	// minFree is the disk space a recording leaves free on the recordings
	// directory's volume, on top of what it needs to be assembled.
	minFree = 2 << 30
	// maxLength is the longest one recording runs.
	maxLength = 6 * time.Hour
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
	case !relay.ValidChannelRef(e.SourceKind, e.ChannelRef):
		return fmt.Errorf("recording %s: channel_ref is no channel id", e.ID)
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
	// Grant asks the cloud for the relay grant of a recording's source.
	Grant func(ctx context.Context, id string) (string, error)
	// Start runs the ffmpeg that cuts a stream into segments; nil runs the one
	// on PATH.
	Start relay.LiveStarter
	// Assemble joins the segments named in list into out; nil runs the ffmpeg
	// on PATH.
	Assemble func(ctx context.Context, list, out string) error
	// Report tells the cloud where a recording stands.
	Report func(ctx context.Context, id string, report cloud.RecordingReport) error
	// Index scans the recordings folder and uploads it.
	Index func(ctx context.Context) error
	// Playing reports whether a finished file, named by its folder and
	// path_hash, was served within idle; nil serves none.
	Playing func(folderID, pathHash string, idle time.Duration) bool
}

// Recorder carries out the recordings schedule. It is safe for concurrent use.
type Recorder struct {
	dir string
	now func() time.Time
	log *log.Logger

	grant    func(ctx context.Context, id string) (string, error)
	start    relay.LiveStarter
	assemble func(ctx context.Context, list, out string) error
	report   func(ctx context.Context, id string, report cloud.RecordingReport) error
	index    func(ctx context.Context) error
	playing  func(folderID, pathHash string, idle time.Duration) bool
	// reportFirst and reportMax bound the wait before a failed report is sent
	// again.
	reportFirst time.Duration
	reportMax   time.Duration
	// findFFmpeg is nil when the caller runs its own.
	findFFmpeg func() error
	free       func(path string) (uint64, error)

	// minFree and maxLength bound a recording. tick is how often the schedule
	// and a running slot are looked at, diskEvery how often the disk is;
	// retryFirst and retryMax bound the wait before a cut stream is reopened;
	// stallAfter cuts a stream that sends nothing; grace is what ffmpeg has to
	// close its last segment. Tests shorten them.
	minFree    uint64
	maxLength  time.Duration
	tick       time.Duration
	diskEvery  time.Duration
	retryFirst time.Duration
	retryMax   time.Duration
	stallAfter time.Duration
	grace      time.Duration
	// watchIdle is how long segments wait for a viewer who stopped asking.
	watchIdle time.Duration

	// wake makes the schedule look at once.
	wake chan struct{}

	// mu guards store, everything it holds, and active.
	mu    sync.Mutex
	store *state.Recordings
	// active are the recordings a goroutine is carrying out.
	active map[string]bool
	// claims maps a channel key, which holds a login and so lives in memory
	// only, to the recording of that channel.
	claims map[string]string
	// watching maps a recording to its viewers.
	watching map[string]*viewers
	// tidied are the recordings whose segments were removed.
	tidied map[string]bool
	// postponed is when a delete that failed is tried again.
	postponed map[string]time.Time
}

// New builds a Recorder for config.
func New(config Config) *Recorder {
	r := &Recorder{
		report:      config.Report,
		index:       config.Index,
		playing:     config.Playing,
		postponed:   map[string]time.Time{},
		reportFirst: 5 * time.Second,
		reportMax:   5 * time.Minute,

		dir:        config.Dir,
		now:        config.Now,
		log:        config.Logger,
		grant:      config.Grant,
		start:      config.Start,
		free:       upload.FreeSpace,
		minFree:    minFree,
		maxLength:  maxLength,
		tick:       500 * time.Millisecond,
		diskEvery:  5 * time.Second,
		retryFirst: time.Second,
		retryMax:   30 * time.Second,
		stallAfter: relay.Timeout,
		grace:      15 * time.Second,
		wake:       make(chan struct{}, 1),
		store:      config.Store,
		active:     map[string]bool{},
		watchIdle:  watchIdle,
		claims:     map[string]string{},
		watching:   map[string]*viewers{},
		tidied:     map[string]bool{},
		assemble:   config.Assemble,
	}

	if r.assemble == nil {
		r.assemble = runAssembler
	}

	if r.start == nil {
		r.start = relay.StartFFmpeg
		r.findFFmpeg = func() error {
			_, err := exec.LookPath("ffmpeg")

			return err
		}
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
		case item.Phase == state.PhaseScheduled && !item.Delete:
			r.store.Remove(item.ID)
		case item.Phase == state.PhaseRecording:
			item.Cancelled = true
		}
	}

	if err := r.store.Save(); err != nil {
		problems = append(problems, err)
	}

	r.poke()

	return errors.Join(problems...)
}

// poke wakes the schedule without waiting for it.
func (r *Recorder) poke() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// save writes the store; a failure is logged, as memory holds the change and
// the next one saves again. mu is held.
func (r *Recorder) save() {
	if err := r.store.Save(); err != nil {
		r.log.Printf("Saving the recordings: %v", err)
	}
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
