package recording

import (
	"context"

	"github.com/watchools/worker/internal/state"
)

// The statuses a recording's report carries.
const (
	reportRecording = "recording"
	reportDone      = "done"
	reportFailed    = "failed"
)

// finish closes a slot that ended.
func (r *Recorder) finish(_ context.Context, id string) {
	written := len(r.segments(id))

	r.mu.Lock()
	defer r.mu.Unlock()

	item := r.store.Find(id)
	if item == nil {
		return
	}

	switch {
	case written == 0 && item.Cancelled:
		r.store.Remove(id)
	case item.Failure != "" || written == 0:
		item.Phase, item.Report = state.PhaseFailed, reportFailed
	default:
		item.Phase, item.Report = state.PhaseDone, reportDone
	}

	r.save()
}
