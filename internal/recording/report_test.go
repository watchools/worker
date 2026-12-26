package recording

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/watchools/worker/internal/scan"
)

func TestARecordingIsReportedRecordingThenDoneWithItsIndexIdentity(t *testing.T) {
	h := newHarness(t)
	h.schedule(600 * time.Millisecond)
	h.run()

	h.eventually("both reports", func() bool { return len(h.reported()) == 2 })

	reports := h.reported()
	got := h.item()

	first, done := reports[0], reports[1]
	if first.Status != "recording" || first.SizeBytes != nil || first.FolderID != nil || first.PathHash != nil {
		t.Errorf("first report = %+v", first)
	}

	if done.Status != "done" || done.SizeBytes == nil || *done.SizeBytes != got.Size || done.Error != nil ||
		done.FolderID == nil || *done.FolderID != folderID ||
		done.PathHash == nil || *done.PathHash != scan.PathHash(got.File) {
		t.Errorf("done report = %+v", done)
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if h.indexed != 1 {
		t.Errorf("the folder was indexed %d times before the report", h.indexed)
	}
}

func TestAReportThatFailsIsSentAgainAlsoAfterARestart(t *testing.T) {
	h := newHarness(t)
	h.reportStatus = http.StatusTooManyRequests
	h.schedule(300 * time.Millisecond)
	h.run()

	h.eventually("retries of the done report", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()

		return h.refused > 3 && h.indexed > 1
	})
	h.halt()

	h.mu.Lock()
	h.reportStatus = 0
	h.mu.Unlock()

	h.open()
	h.run()
	h.eventually("the report after the restart", func() bool { return len(h.reported()) == 1 })

	if got := h.reported()[0]; got.Status != "done" {
		t.Errorf("report = %+v", got)
	}
}

func TestAReportTheCloudRefusesForGoodIsDropped(t *testing.T) {
	h := newHarness(t)
	h.reportStatus = http.StatusNotFound
	h.schedule(300 * time.Millisecond)
	h.run()

	h.eventually("the report to be dropped", func() bool {
		return h.item().Phase.Over() && h.item().Report == ""
	})

	if log := h.logs.String(); !strings.Contains(log, "refused the report with 404") {
		t.Errorf("log:\n%s", log)
	}
}
