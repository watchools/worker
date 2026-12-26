package recording

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/transcode"
	"github.com/watchools/worker/internal/upload"
)

// The statuses a recording's report carries.
const (
	reportRecording = "recording"
	reportDone      = "done"
	reportFailed    = "failed"
	reportDeleted   = "deleted"
)

const (
	// assembleTries is how often a file is assembled before the recording is
	// reported failed, its segments kept.
	assembleTries = 3
	// maxTitleBytes bounds the title part of a file name.
	maxTitleBytes = 120
	// fileNameTime is a slot's start as a file name carries it, UTC.
	fileNameTime = "2006-01-02 15-04"
)

// finish closes a slot that ended: it assembles the segments into one file in
// the recordings directory and queues the report. A stop of the worker leaves
// the recording finishing, for the next Run.
func (r *Recorder) finish(ctx context.Context, id string) {
	segments := r.segments(id)

	if len(segments) == 0 {
		r.finishEmpty(id)

		return
	}

	for try := 1; ; try++ {
		err := r.assembleFile(ctx, id, segments)
		if err == nil || ctx.Err() != nil {
			return
		}

		r.log.Printf("Recording %s: the file could not be assembled: %v", id, err)

		if try == assembleTries {
			r.end(id, "the file could not be assembled")

			return
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(r.retryMax):
		}
	}
}

// finishEmpty closes a slot nothing was written in. One the cloud cancelled
// is forgotten.
func (r *Recorder) finishEmpty(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	item := r.store.Find(id)
	if item == nil {
		return
	}

	if item.Cancelled && !item.Delete {
		r.store.Remove(id)

		if err := r.removeWork(id); err != nil {
			r.log.Printf("Recording %s: removing its directory: %v", id, err)
		}
	} else {
		item.Phase, item.Report = state.PhaseFailed, reportFailed
		if item.Failure == "" {
			item.Failure = "nothing was recorded"
		}
	}

	r.save()
}

// end closes id as done or, with a failure of its own or an earlier one,
// failed.
func (r *Recorder) end(id, failure string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	item := r.store.Find(id)
	if item == nil {
		return
	}

	if failure != "" {
		item.Failure = failure
	}

	item.Phase, item.Report = state.PhaseDone, reportDone
	if item.Failure != "" {
		item.Phase, item.Report = state.PhaseFailed, reportFailed
	}

	r.save()
}

// assembleFile joins segments in the work directory and moves the whole file
// into the recordings directory.
func (r *Recorder) assembleFile(ctx context.Context, id string, segments []relay.Segment) error {
	// 1. A file already named is one a stop came between moving and noting.
	name, err := r.fileName(id)
	if err != nil {
		return err
	}

	target := filepath.Join(r.dir, name)

	if info, err := os.Lstat(target); err == nil && info.Mode().IsRegular() {
		r.keep(id, name, info.Size())

		return nil
	}

	// 2. Join beside the segments, where no scan looks.
	work := r.workDir(id)

	var list strings.Builder

	for _, segment := range segments {
		relative, err := filepath.Rel(work, segment.Path)
		if err != nil {
			return fmt.Errorf("list the segments: %w", err)
		}

		fmt.Fprintf(&list, "file '%s'\n", filepath.ToSlash(relative))
	}

	listPath := filepath.Join(work, "segments.txt")
	if err := os.WriteFile(listPath, []byte(list.String()), 0o600); err != nil {
		return fmt.Errorf("list the segments: %w", err)
	}

	whole := filepath.Join(work, "whole.mkv")
	if err := r.assemble(ctx, listPath, whole); err != nil {
		return err
	}

	info, err := os.Stat(whole)
	if err != nil {
		return fmt.Errorf("read the assembled file: %w", err)
	}

	// 3. It is on disk before it has a name, since the segments go next.
	if err := syncFile(whole); err != nil {
		return err
	}

	// 4. Name it, then move it: only a whole file appears in the folder.
	r.name(id, name)

	if err := os.Rename(whole, target); err != nil {
		r.name(id, "")

		return fmt.Errorf("move the file into place: %w", err)
	}

	r.keep(id, name, info.Size())

	return nil
}

func syncFile(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open the assembled file: %w", err)
	}

	if err := errors.Join(file.Sync(), file.Close()); err != nil {
		return fmt.Errorf("write the assembled file out: %w", err)
	}

	return nil
}

// fileName is the name id's file takes: the one already noted, else its title
// and start, with a longer id when another file has that name.
func (r *Recorder) fileName(id string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	item := r.store.Find(id)
	if item == nil {
		return "", errors.New("the recording is gone")
	}

	if item.File != "" {
		return item.File, nil
	}

	title := item.Title
	if len(title) > maxTitleBytes {
		title = title[:maxTitleBytes]
		for !utf8.ValidString(title) && title != "" {
			title = title[:len(title)-1]
		}
	}

	stem := title + " " + item.StartsAt.UTC().Format(fileNameTime)
	name := upload.SanitiseName(fmt.Sprintf("%s (%s).mkv", stem, id[:8]))

	_, err := os.Lstat(filepath.Join(r.dir, name))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return name, nil
	case err != nil:
		return "", fmt.Errorf("name the file: %w", err)
	}

	return upload.SanitiseName(fmt.Sprintf("%s (%s).mkv", stem, id)), nil
}

// name notes the file id is about to get.
func (r *Recorder) name(id, name string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if item := r.store.Find(id); item != nil {
		item.File, item.Dir = name, r.dir
		r.save()
	}
}

// keep records id's finished file and closes the recording.
func (r *Recorder) keep(id, name string, size int64) {
	r.mu.Lock()

	if item := r.store.Find(id); item != nil {
		item.File, item.Dir, item.Size = name, r.dir, size
	}

	r.mu.Unlock()

	r.end(id, "")
}

// tidy removes what over recordings no longer need: the segments of one
// whose file is whole or that wrote none, once no viewer is served them, and
// the record of one the cloud holds nothing more about.
func (r *Recorder) tidy() {
	for _, id := range r.untidied() {
		written := len(r.segments(id))

		r.mu.Lock()
		r.tidyOne(id, written)
		r.mu.Unlock()
	}
}

// untidied are the over recordings that may still hold something.
func (r *Recorder) untidied() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var ids []string

	for _, item := range r.store.Items {
		if item.Phase.Over() && (!r.tidied[item.ID] || (!item.Scheduled && item.File == "")) {
			ids = append(ids, item.ID)
		}
	}

	return ids
}

// tidyOne tidies id, which has written segments on disk. mu is held.
func (r *Recorder) tidyOne(id string, written int) {
	item := r.store.Find(id)

	// Segments of a file that was never assembled are all there is of it.
	if item == nil || !item.Phase.Over() || r.active[id] || r.watched(id) || (item.File == "" && written > 0) {
		return
	}

	if err := r.removeWork(id); err != nil {
		r.log.Printf("Recording %s: removing its segments: %v", id, err)

		return
	}

	r.tidied[id] = true

	if item.File == "" && !item.Scheduled && !item.Delete && item.Report == "" {
		r.store.Remove(id)
		r.save()
	}
}

// runAssembler joins a recording's segments with the ffmpeg on PATH. Its
// output goes nowhere: it names the worker's own paths.
func runAssembler(ctx context.Context, list, out string) error {
	if err := exec.CommandContext(ctx, "ffmpeg", transcode.AssembleArgs(list, out)...).Run(); err != nil {
		return fmt.Errorf("ffmpeg: %w", err)
	}

	return nil
}
