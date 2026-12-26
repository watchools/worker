package recording

import (
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/transcode"
)

// workDirName holds the unfinished recordings inside the recordings
// directory. Its dot keeps it out of every scan and of the folder tree, and
// being there a finished file is moved into place by a rename.
const workDirName = ".recording"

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
