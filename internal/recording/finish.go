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

	if item.Cancelled && item.Failure == "" {
		r.store.Remove(id)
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

	// 3. Name it, then move it: only a whole file appears in the folder.
	r.name(id, name)

	if err := os.Rename(whole, target); err != nil {
		return fmt.Errorf("move the file into place: %w", err)
	}

	r.keep(id, name, info.Size())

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

// tidy removes the segments of recordings that no longer need them: those
// whose file is whole, or that wrote none, once no viewer is served them.
func (r *Recorder) tidy() {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, item := range r.store.Items {
		if !item.Phase.Over() || item.File == "" || r.tidied[item.ID] || r.active[item.ID] || r.watched(item.ID) {
			continue
		}

		if err := os.RemoveAll(r.workDir(item.ID)); err != nil {
			r.log.Printf("Recording %s: removing its segments: %v", item.ID, err)

			continue
		}

		r.tidied[item.ID] = true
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
