package recording

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/state"
)

// retry is when a report that failed is sent again, and the wait after that.
type retry struct {
	at    time.Time
	delay time.Duration
}

// reportAll sends every queued report until ctx ends. It runs beside the
// schedule, so an unreachable cloud delays no slot.
func (r *Recorder) reportAll(ctx context.Context) {
	ticker := time.NewTicker(r.tick)
	defer ticker.Stop()

	// The waits are memory only: a restart sends what is queued at once.
	retries := map[string]retry{}

	for {
		for _, id := range r.queued() {
			waiting := retries[id]
			if time.Now().Before(waiting.at) {
				continue
			}

			err := r.send(ctx, id)
			if ctx.Err() != nil {
				return
			}

			if err == nil {
				delete(retries, id)

				continue
			}

			waiting.delay = min(max(2*waiting.delay, r.reportFirst), r.reportMax)
			waiting.at = time.Now().Add(waiting.delay)
			retries[id] = waiting
			r.log.Printf("Recording %s: the report failed: %v; sending it again in %s.", id, err, waiting.delay)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// queued are the recordings with something to tell the cloud.
func (r *Recorder) queued() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var ids []string

	for _, item := range r.store.Items {
		if item.Report != "" {
			ids = append(ids, item.ID)
		}
	}

	return ids
}

// send sends id's queued report once. A file is indexed first, so the cloud
// knows the item the report names. It returns the error of a report to send
// again; one the cloud refuses for good is dropped.
func (r *Recorder) send(ctx context.Context, id string) error {
	report, indexed, ready := r.reportOf(id)
	if !ready {
		return nil
	}

	if indexed {
		if err := r.index(ctx); err != nil {
			return err
		}
	}

	err := r.report(ctx, id, report)
	if status, ok := errors.AsType[*cloud.StatusError](err); ok &&
		(status.Status == http.StatusNotFound || status.Status == http.StatusUnprocessableEntity) {
		r.log.Printf("Recording %s: the cloud refused the report with %d; dropping it.", id, status.Status)
		err = nil
	}

	if err != nil {
		return err
	}

	r.sent(id, report.Status)

	return nil
}

// reportOf builds id's queued report; indexed is set when the recordings
// folder must be indexed first. ready is false while there is none, or while
// it names a file in a folder the cloud has not named yet.
func (r *Recorder) reportOf(id string) (report cloud.RecordingReport, indexed, ready bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	item := r.store.Find(id)
	if item == nil || item.Report == "" {
		return cloud.RecordingReport{}, false, false
	}

	report.Status = item.Report
	folder := r.store.FolderID

	switch item.Report {
	case reportFailed, reportDone:
		if item.Failure != "" {
			failure := item.Failure
			report.Error = &failure
		}

		// A file of another directory is in no folder the cloud knows.
		if item.File == "" || item.Dir != r.dir || item.Phase == state.PhaseFinishing {
			return report, false, true
		}

		if folder == "" {
			return report, false, false
		}

		size, hash := item.Size, scan.PathHash(item.File)
		report.SizeBytes, report.FolderID, report.PathHash = &size, &folder, &hash

		return report, true, true
	case reportDeleted:
		// The folder is indexed again, so the cloud drops the file's item.
		return report, folder != "" && r.dir != "", true
	}

	return report, false, true
}

// sent clears id's report, unless a newer one took its place meanwhile.
func (r *Recorder) sent(id, status string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if item := r.store.Find(id); item != nil && item.Report == status {
		item.Report = ""
		r.save()
	}
}
