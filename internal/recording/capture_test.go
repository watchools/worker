package recording

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/watchools/worker/internal/state"
)

func TestASlotIsRecordedIntoSegmentsOverOneUpstream(t *testing.T) {
	h := newHarness(t)
	h.schedule(600 * time.Millisecond)
	h.keepSegments()
	h.run()

	h.eventually("the slot to be done", func() bool { return h.item().Phase == state.PhaseDone })

	opened, _, maxOpen := h.provider.counts()
	if opened != 1 || maxOpen != 1 || h.segments() < 2 {
		t.Errorf("opened = %d, at once = %d, segments = %d", opened, maxOpen, h.segments())
	}

	h.assertNoLogin()
}

func TestACutStreamIsReopenedAndTheGapMarked(t *testing.T) {
	h := newHarness(t)
	h.schedule(1200 * time.Millisecond)
	h.keepSegments()
	h.run()

	h.eventually("the first segments", func() bool { return h.segments() > 1 })
	h.provider.cutStreams()
	h.eventually("the slot to be done", func() bool { return h.item().Phase == state.PhaseDone })

	var gaps int

	for _, segment := range h.recorder.segments(idOne) {
		if segment.Discontinuity {
			gaps++
		}
	}

	if got := h.item(); len(got.Runs) != 2 || gaps != 1 {
		t.Errorf("runs = %d, gaps = %d", len(got.Runs), gaps)
	}

	if _, _, maxOpen := h.provider.counts(); maxOpen != 1 {
		t.Errorf("upstreams at once = %d", maxOpen)
	}
}

func TestARefusedLoginIsAskedForAgainAndNamedInTheFailure(t *testing.T) {
	h := newHarness(t)
	h.provider.answer(http.StatusUnauthorized)
	h.schedule(400 * time.Millisecond)
	h.run()

	h.eventually("the slot to fail", func() bool { return h.item().Phase == state.PhaseFailed })

	h.mu.Lock()
	grants := h.grants
	h.mu.Unlock()

	if got := h.item(); grants < 2 || !strings.Contains(got.Failure, "refused the login") {
		t.Errorf("grants = %d, failure = %q", grants, got.Failure)
	}

	h.assertNoLogin()
}

func TestAGrantRefusedForGoodFailsAtOnce(t *testing.T) {
	for status, want := range map[int]string{
		http.StatusNotFound:            "does not know",
		http.StatusUnprocessableEntity: "no login",
	} {
		h := newHarness(t)
		h.grantStatus = status
		h.schedule(time.Hour)
		h.run()

		h.eventually("the failure", func() bool { return h.item().Phase == state.PhaseFailed })

		if got := h.item(); !strings.Contains(got.Failure, want) {
			t.Errorf("%d: failure = %q, want %q", status, got.Failure, want)
		}
	}
}

func TestAFullDiskStopsTheRecordingAndKeepsWhatItHas(t *testing.T) {
	h := newHarness(t)
	h.schedule(time.Hour)
	h.run()

	h.eventually("the first segments", func() bool { return h.segments() > 1 })

	h.mu.Lock()
	h.free = 1 << 20
	h.mu.Unlock()

	h.eventually("the failure", func() bool { return h.item().Phase == state.PhaseFailed })

	if got := h.item(); got.Failure != errDiskFull.Error() || got.File == "" || got.Size == 0 {
		t.Errorf("failure = %q, file = %q of %d bytes", got.Failure, got.File, got.Size)
	}

	h.eventually("the upstream to close", func() bool {
		_, open, _ := h.provider.counts()

		return open == 0
	})
}

func TestARestartInsideASlotGoesOnWithTheSameRecording(t *testing.T) {
	h := newHarness(t)
	h.schedule(1500 * time.Millisecond)
	h.run()

	h.eventually("the first segments", func() bool { return h.segments() > 1 })
	h.halt()

	before := h.segments()

	if got := h.item(); got.Phase != state.PhaseRecording {
		t.Fatalf("phase after the stop = %s", got.Phase)
	}

	h.open()
	h.keepSegments()
	h.run()
	h.eventually("the slot to be done", func() bool { return h.item().Phase == state.PhaseDone })

	if got := h.item(); len(got.Runs) != 2 || h.segments() <= before {
		t.Errorf("runs = %d, segments %d after %d", len(got.Runs), h.segments(), before)
	}
}

func TestAScheduleReplacedWhileOneRunsStopsItAndKeepsItsSegments(t *testing.T) {
	h := newHarness(t)
	h.schedule(time.Hour)
	h.keepSegments()
	h.run()

	h.eventually("the first segments", func() bool { return h.segments() > 1 })

	// A new end counts at once and a move of it does not restart anything.
	h.schedule(2 * time.Hour)

	if err := h.recorder.SetSchedule(nil); err != nil {
		t.Fatalf("SetSchedule: %v", err)
	}

	h.eventually("the cancelled recording to be done", func() bool { return h.item().Phase == state.PhaseDone })

	if opened, _, _ := h.provider.counts(); opened != 1 || h.segments() == 0 {
		t.Errorf("opened = %d, segments = %d", opened, h.segments())
	}
}

func TestARecordingCancelledBeforeAnythingWasWrittenIsForgotten(t *testing.T) {
	h := newHarness(t)
	h.provider.answer(http.StatusInternalServerError)
	h.schedule(time.Hour)
	h.run()
	h.eventually("a try", func() bool { return strings.Contains(h.logs.String(), "trying again") })

	if err := h.recorder.SetSchedule(nil); err != nil {
		t.Fatal(err)
	}

	h.eventually("the record to go", func() bool {
		h.recorder.mu.Lock()
		defer h.recorder.mu.Unlock()

		return h.recorder.store.Find(idOne) == nil
	})

	for _, report := range h.reported() {
		t.Errorf("a cancelled recording was reported %+v", report)
	}
}
