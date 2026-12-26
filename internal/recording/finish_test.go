package recording

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/watchools/worker/internal/state"
)

func TestAFinishedSlotBecomesOneFileAndTheSegmentsGo(t *testing.T) {
	h := newHarness(t)
	h.schedule(600 * time.Millisecond)
	h.run()

	h.eventually("the slot to be done", func() bool { return h.item().Phase == state.PhaseDone })

	got := h.item()
	if !strings.HasPrefix(got.File, "The Invented Hour ") || !strings.HasSuffix(got.File, " (d4c1b7a2).mkv") {
		t.Errorf("file = %q", got.File)
	}

	info, err := os.Stat(filepath.Join(h.dir, got.File))
	if err != nil || info.Size() != got.Size || got.Size == 0 {
		t.Fatalf("stat: %v, size %d", err, got.Size)
	}

	h.eventually("the segments to go", func() bool {
		_, err := os.Stat(h.recorder.workDir(idOne))

		return errors.Is(err, os.ErrNotExist)
	})
}

func TestSegmentsStayWhileAViewerWatchesAndNothingUnfinishedIsInTheFolder(t *testing.T) {
	h := newHarness(t)
	h.schedule(600 * time.Millisecond)
	h.run()
	h.eventually("the recording to grow", func() bool { return h.segments() > 2 })

	viewer := h.viewer()
	base := strings.TrimSuffix(viewer.live().HLSURL, "master.m3u8")

	entries, err := os.ReadDir(h.dir)
	if err != nil {
		t.Fatal(err)
	}

	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), ".") {
			t.Errorf("%q is in the folder while the slot runs", entry.Name())
		}
	}

	h.eventually("the slot to be done", func() bool { return h.item().Phase == state.PhaseDone })
	time.Sleep(50 * time.Millisecond)

	if status, _ := h.get(base + "seg/0.ts"); status != 200 {
		t.Errorf("seg/0.ts while watched = %d", status)
	}
}

func TestAFileThatCannotBeAssembledIsReportedAndItsSegmentsKept(t *testing.T) {
	h := newHarness(t)
	h.recorder.assemble = func(context.Context, string, string) error { return errors.New("no space") }
	h.schedule(300 * time.Millisecond)
	h.run()

	h.eventually("the failure", func() bool { return h.item().Phase == state.PhaseFailed })

	if got := h.item(); got.Failure != "the file could not be assembled" || h.segments() == 0 {
		t.Errorf("failure = %q, segments = %d", got.Failure, h.segments())
	}
}
