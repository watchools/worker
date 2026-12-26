package recording

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/watchools/worker/internal/state"
)

// recordOne records a short slot and returns the path of its finished file.
func (h *harness) recordOne() string {
	h.t.Helper()

	h.schedule(400 * time.Millisecond)
	h.run()
	h.eventually("the done report", func() bool { return len(h.reported()) == 2 })

	return filepath.Join(h.dir, h.item().File)
}

func (h *harness) delete(ids ...string) {
	h.t.Helper()

	if err := h.recorder.Delete(ids); err != nil {
		h.t.Fatalf("Delete: %v", err)
	}
}

// deletions is how often the cloud was told a recording is deleted.
func (h *harness) deletions() int {
	count := 0

	for _, report := range h.reported() {
		if report.Status == "deleted" {
			count++
		}
	}

	return count
}

func exists(t *testing.T, path string) bool {
	t.Helper()

	_, err := os.Lstat(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Lstat: %v", err)
	}

	return err == nil
}

func TestADeletedRecordingLosesItsFileAndIsReportedEachTimeItIsAsked(t *testing.T) {
	h := newHarness(t)
	file := h.recordOne()

	h.delete(idOne)
	h.eventually("the deleted report", func() bool { return h.deletions() == 1 })

	if exists(t, file) {
		t.Error("the file is still there")
	}

	h.delete(idOne)
	h.eventually("the second deleted report", func() bool { return h.deletions() == 2 })
}

func TestAnIDTheWorkerNeverRecordedIsReportedDeleted(t *testing.T) {
	h := newHarness(t)
	h.run()
	h.delete(idTwo)

	h.eventually("the deleted report", func() bool { return h.deletions() == 1 })

	if err := h.recorder.Delete([]string{"../.."}); err == nil {
		t.Error("an id that is no uuid was taken")
	}
}

func TestALinkUnderTheRecordedNameIsNeverFollowed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need a privilege on Windows")
	}

	h := newHarness(t)
	file := h.recordOne()
	outside := filepath.Join(t.TempDir(), "film.mkv")

	if err := os.Rename(file, outside); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(outside, file); err != nil {
		t.Fatal(err)
	}

	h.delete(idOne)
	h.eventually("the deleted report", func() bool { return h.deletions() == 1 })

	for _, path := range []string{outside, file} {
		if !exists(t, path) {
			t.Errorf("%s was removed", path)
		}
	}
}

func TestAWorkDirectoryThatLeadsOutIsLeftAlone(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need a privilege on Windows")
	}

	h := newHarness(t)
	file := h.recordOne()
	work := filepath.Join(h.dir, workDirName)
	elsewhere := t.TempDir()

	if err := os.RemoveAll(work); err != nil {
		t.Fatal(err)
	}

	if err := os.MkdirAll(filepath.Join(elsewhere, idOne), 0o700); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(elsewhere, work); err != nil {
		t.Fatal(err)
	}

	h.delete(idOne)
	h.eventually("the failure in the log", func() bool {
		return strings.Contains(h.logs.String(), "could not be deleted")
	})

	for _, path := range []string{file, filepath.Join(elsewhere, idOne)} {
		if !exists(t, path) {
			t.Errorf("%s was removed", path)
		}
	}
}

func TestAFileThatIsNotTheRecordedOneStays(t *testing.T) {
	h := newHarness(t)
	file := h.recordOne()

	if err := os.WriteFile(file, []byte("another film"), 0o600); err != nil {
		t.Fatal(err)
	}

	h.delete(idOne)
	h.eventually("the deleted report", func() bool { return h.deletions() == 1 })

	if !exists(t, file) {
		t.Error("a file the worker did not record was removed")
	}
}

func TestARecordingBeingRecordedIsDeletedWhenItsSlotEnds(t *testing.T) {
	h := newHarness(t)
	h.schedule(600 * time.Millisecond)
	h.run()
	h.eventually("segments", func() bool { return h.segments() > 0 })
	h.delete(idOne)

	if got := h.item(); got.Phase != state.PhaseRecording || got.Cancelled {
		t.Errorf("the delete stopped the recording: %+v", got)
	}

	h.eventually("the deleted report", func() bool { return h.deletions() == 1 })

	entries, err := os.ReadDir(h.dir)
	if err != nil {
		t.Fatal(err)
	}

	for _, entry := range entries {
		if entry.Name() != workDirName {
			t.Errorf("%s is left", entry.Name())
		}
	}
}

func TestAWatchedRecordingIsDeletedOnceNobodyWatches(t *testing.T) {
	h := newHarness(t)
	file := h.recordOne()
	h.setPlaying(true)
	h.delete(idOne)
	time.Sleep(50 * time.Millisecond)

	if !exists(t, file) || h.deletions() != 0 {
		t.Fatal("a watched file was deleted")
	}

	h.setPlaying(false)
	h.eventually("the deleted report", func() bool { return h.deletions() == 1 })
}
