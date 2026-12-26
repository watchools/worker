package recording

import (
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/transcode"
)

// workDirName holds the unfinished recordings inside the recordings
// directory. Its dot keeps it out of every scan and of the folder tree, and
// being there a finished file is moved into place by a rename.
const workDirName = ".recording"

// watchIdle is how long a recording's segments are kept for a viewer who
// stopped asking for them.
const watchIdle = 30 * time.Minute

// viewers are who is served a recording's segments.
type viewers struct {
	count int
	// asked is when a viewer last looked at the recording.
	asked time.Time
}

// feed is one recording as the relay serves it.
type feed struct {
	recorder *Recorder
	id       string
}

// Recording is the recording of the channel key while its slot runs, so the
// relay serves it instead of opening an upstream.
func (r *Recorder) Recording(key string) (relay.Recording, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	id, ok := r.claims[key]
	if !ok {
		return nil, false
	}

	return &feed{recorder: r, id: id}, true
}

// Timeline is the recording as it stands on disk.
func (f *feed) Timeline() relay.Timeline {
	f.recorder.mu.Lock()

	f.recorder.viewersOf(f.id).asked = time.Now()

	item := f.recorder.store.Find(f.id)
	ended := item == nil || item.Phase != state.PhaseRecording
	f.recorder.mu.Unlock()

	return relay.Timeline{
		ID:       f.id,
		Segments: f.recorder.segments(f.id),
		Ended:    ended,
	}
}

// Watch counts one viewer until the returned release is called.
func (f *feed) Watch() func() {
	f.recorder.mu.Lock()
	defer f.recorder.mu.Unlock()

	watching := f.recorder.viewersOf(f.id)
	watching.count++
	watching.asked = time.Now()

	return func() {
		f.recorder.mu.Lock()
		defer f.recorder.mu.Unlock()

		watching.count--
	}
}

// viewersOf is id's viewers, made on first use. mu is held.
func (r *Recorder) viewersOf(id string) *viewers {
	watching := r.watching[id]
	if watching == nil {
		watching = &viewers{}
		r.watching[id] = watching
	}

	return watching
}

// watched reports that a viewer of id is attached and still asking. mu is
// held.
func (r *Recorder) watched(id string) bool {
	watching := r.watching[id]

	return watching != nil && watching.count > 0 && time.Since(watching.asked) < r.watchIdle
}

// publish makes id the recording of the channel key, unless another one is.
func (r *Recorder) publish(key, id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if other, ok := r.claims[key]; ok && other != id {
		return false
	}

	r.claims[key] = id

	return true
}

// unpublish ends the serving of id in place of its channel.
func (r *Recorder) unpublish(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	maps.DeleteFunc(r.claims, func(_ string, claimed string) bool { return claimed == id })
}

// workDir is where id's segments are written.
func (r *Recorder) workDir(id string) string {
	return filepath.Join(r.dir, workDirName, id)
}

func (r *Recorder) runDir(id string, run int) string {
	return filepath.Join(r.workDir(id), "run"+strconv.Itoa(run))
}

// segments are id's finished segments on disk, in the order they play: each
// run's as ffmpeg listed them, the first after a cut marked a discontinuity.
func (r *Recorder) segments(id string) []relay.Segment {
	r.mu.Lock()

	item := r.store.Find(id)
	if item == nil {
		r.mu.Unlock()

		return nil
	}

	runs := slices.Clone(item.Runs)
	r.mu.Unlock()

	var segments []relay.Segment

	for n, run := range runs {
		dir := r.runDir(id, n)
		written, _ := transcode.ReadLivePlaylist(dir)
		at := run.Started

		for i, segment := range written {
			segments = append(segments, relay.Segment{
				Path:          filepath.Join(dir, strconv.Itoa(segment.Index)+".ts"),
				Duration:      segment.Duration,
				At:            at,
				Discontinuity: i == 0 && len(segments) > 0,
			})

			at = at.Add(time.Duration(segment.Duration * float64(time.Second)))
		}
	}

	return segments
}
