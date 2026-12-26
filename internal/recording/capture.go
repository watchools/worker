package recording

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/transcode"
)

// Why a slot's context ended.
var (
	errSlotOver = errors.New("the slot is over")
	errDiskFull = errors.New("not enough free disk space")
)

// errCut is a stream that ended while its slot had not.
var errCut = errors.New("the stream was cut")

// errTwin is a channel another recording holds, which ends the wait when its
// slot does.
var errTwin = errors.New("another recording of this channel is running")

// permanent is a failure no retry can change.
type permanent struct {
	reason string
}

func (p *permanent) Error() string {
	return p.reason
}

// link is what one recording holds of the relay: the login, in memory only,
// the channel and the login's connection.
type link struct {
	session *relay.Session
	channel relay.Channel
	release func()
}

// drop gives the connection back and forgets the login.
func (l *link) drop() {
	if l.release != nil {
		l.release()
	}

	*l = link{}
}

// Run carries out the schedule on upstream, the current pairing's relay,
// until ctx ends; it returns once every stream is closed. A recording under
// way then stays under way, and the next Run goes on with it.
func (r *Recorder) Run(ctx context.Context, upstream *relay.Relay) {
	var slots sync.WaitGroup
	defer slots.Wait()

	slots.Go(func() { r.reportAll(ctx) })

	ticker := time.NewTicker(r.tick)
	defer ticker.Stop()

	for {
		for _, id := range r.due() {
			slots.Go(func() { r.carryOut(ctx, upstream, id) })
		}

		r.deleteDue()
		r.tidy()

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-r.wake:
		}
	}
}

// due marks and returns the recordings that need a goroutine now.
func (r *Recorder) due() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var ids []string

	now := r.now()
	changed := false

	for _, item := range r.store.Items {
		if r.active[item.ID] {
			continue
		}

		switch item.Phase {
		case state.PhaseScheduled:
			if item.Delete {
				continue
			}

			if !now.Before(item.EndsAt) {
				// The worker did not run during the slot.
				item.Phase, item.Failure, item.Report = state.PhaseFailed, "the slot was over", reportFailed
				changed = true

				continue
			}

			if now.Before(item.StartsAt) {
				continue
			}

			item.Phase = state.PhaseRecording
			changed = true
		case state.PhaseRecording, state.PhaseFinishing:
		default:
			continue
		}

		r.active[item.ID] = true
		ids = append(ids, item.ID)
	}

	if changed {
		r.save()
	}

	return ids
}

// carryOut records id's slot, then finishes it.
func (r *Recorder) carryOut(ctx context.Context, upstream *relay.Relay, id string) {
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()

		delete(r.active, id)
	}()

	if r.phase(id) == state.PhaseRecording {
		failure := r.record(ctx, upstream, id)
		if ctx.Err() != nil {
			return
		}

		r.stopped(id, failure)
		r.unpublish(id)
	}

	r.finish(ctx, id)
}

func (r *Recorder) phase(id string) state.Phase {
	r.mu.Lock()
	defer r.mu.Unlock()

	if item := r.store.Find(id); item != nil {
		return item.Phase
	}

	return ""
}

// stopped moves a slot that ended to its finishing.
func (r *Recorder) stopped(id, failure string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if item := r.store.Find(id); item != nil {
		item.Phase, item.Failure = state.PhaseFinishing, failure
		r.save()
	}
}

// record writes id's channel into segments until its slot ends, reopening a
// cut stream, and returns why it failed or was cut short, "" when it did not.
func (r *Recorder) record(ctx context.Context, upstream *relay.Relay, id string) string {
	// 1. Refuse what could never record.
	switch {
	case r.dir == "":
		return "the worker has no recordings directory"
	case r.findFFmpeg != nil && r.findFFmpeg() != nil:
		return "ffmpeg is not installed, which a recording needs"
	case !r.spaceLeft():
		return errDiskFull.Error()
	}

	// 2. The slot's context ends with the slot, a cancellation or a full disk.
	slot, cancel := context.WithCancelCause(ctx)

	var watcher sync.WaitGroup
	defer watcher.Wait()
	defer cancel(nil)

	watcher.Go(func() { r.watchSlot(slot, cancel, id) })

	// 3. Open the stream again and again until the slot ends.
	var held link
	defer held.drop()

	retry := r.retryFirst
	last := "nothing was recorded"

	for slot.Err() == nil && !r.over(id) {
		written, err := r.attempt(slot, upstream, id, &held)

		if refused, ok := errors.AsType[*permanent](err); ok {
			return refused.reason
		}

		if errors.Is(err, errSlotOver) || slot.Err() != nil {
			break
		}

		// The wait for a twin is looked at often, so it starts as the other one
		// ends, and said once.
		twin := errors.Is(err, errTwin)
		if !twin || last != err.Error() {
			r.log.Printf("Recording %s: %v; trying again.", id, err)
		}

		last = err.Error()

		if written > 0 || twin {
			retry = r.retryFirst
		}

		select {
		case <-slot.Done():
		case <-time.After(retry):
		}

		retry = min(2*retry, r.retryMax)
	}

	switch {
	case errors.Is(context.Cause(slot), errDiskFull):
		return errDiskFull.Error()
	case len(r.segments(id)) == 0:
		return last
	default:
		return ""
	}
}

// watchSlot cancels the slot once it is over or the disk is full.
func (r *Recorder) watchSlot(ctx context.Context, cancel context.CancelCauseFunc, id string) {
	ticker := time.NewTicker(r.tick)
	defer ticker.Stop()

	checked := time.Now()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if r.over(id) {
			cancel(errSlotOver)

			return
		}

		if time.Since(checked) >= r.diskEvery {
			checked = time.Now()

			if !r.spaceLeft() {
				cancel(errDiskFull)

				return
			}
		}
	}
}

// over reports a slot with nothing left to record: cancelled, past its end or
// past the longest a recording runs.
func (r *Recorder) over(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	item := r.store.Find(id)
	if item == nil || item.Cancelled {
		return true
	}

	end := item.EndsAt
	if len(item.Runs) > 0 {
		if capped := item.Runs[0].Started.Add(r.maxLength); capped.Before(end) {
			end = capped
		}
	}

	return !r.now().Before(end)
}

// spaceLeft reports that the volume holds the minimum beside what assembling
// every running recording will write. A volume that cannot be read is full.
func (r *Recorder) spaceLeft() bool {
	free, err := r.free(r.dir)
	if err != nil {
		r.log.Printf("Reading the free disk space: %v", err)

		return false
	}

	r.mu.Lock()

	ids := make([]string, 0, len(r.active))
	for id := range r.active {
		ids = append(ids, id)
	}

	r.mu.Unlock()

	need := r.minFree

	for _, id := range ids {
		for _, segment := range r.segments(id) {
			if info, err := os.Stat(segment.Path); err == nil {
				need += uint64(info.Size())
			}
		}
	}

	return free >= need
}

// attempt opens the channel once and writes it until it is cut or the slot
// ends, taking the login and its connection first when held has none. It
// returns how many segments it wrote and why it ended.
func (r *Recorder) attempt(ctx context.Context, upstream *relay.Relay, id string, held *link) (int, error) {
	if held.session == nil {
		if err := r.redeem(ctx, upstream, id, held); err != nil {
			return 0, err
		}
	}

	if held.release == nil {
		// Published before the claim, so a viewer of this channel who asks
		// again from here on gets the recording and no upstream of its own.
		if !r.publish(held.channel.Key(), id) {
			return 0, errTwin
		}

		release, err := upstream.Claim(held.session, held.channel)
		if errors.Is(err, relay.ErrBusy) {
			if len(r.segments(id)) == 0 {
				r.unpublish(id)
			}

			return 0, errors.New("the login has no free connection")
		}

		if err != nil {
			return 0, err
		}

		held.release = release
	}

	return r.stream(ctx, upstream, id, held)
}

// redeem gets a relay grant for id from the cloud and spends it.
func (r *Recorder) redeem(ctx context.Context, upstream *relay.Relay, id string, held *link) error {
	raw, err := r.grant(ctx, id)
	if err != nil {
		return grantError(err)
	}

	r.mu.Lock()

	item := r.store.Find(id)
	if item == nil {
		r.mu.Unlock()

		return errSlotOver
	}

	source, ref := item.SourceID, item.ChannelRef
	r.mu.Unlock()

	session, err := upstream.Redeem(ctx, raw)
	if err != nil {
		if refused, ok := errors.AsType[*relay.GrantError](err); ok {
			return fmt.Errorf("the relay grant was refused (%s)", refused.Code)
		}

		return err
	}

	if session.Source() != source {
		return &permanent{reason: "the cloud granted another source"}
	}

	channel, err := upstream.Channel(ctx, session, ref)
	// A list without a channel to open ends a recording that wrote nothing; one
	// that lost it on the way is asked again, as a cut stream is.
	var missing string

	switch {
	case errors.Is(err, relay.ErrNoEntry):
		missing = "the channel is not in the source's playlist"
	case errors.Is(err, relay.ErrBadEntry):
		missing = "the channel's entry is not a stream address"
	case err != nil:
		return err
	}

	if missing != "" {
		if len(r.segments(id)) == 0 {
			return &permanent{reason: missing}
		}

		return errors.New(missing)
	}

	held.session, held.channel = session, channel

	return nil
}

// grantError maps the cloud's answer to a grant request.
func grantError(err error) error {
	status, ok := errors.AsType[*cloud.StatusError](err)
	if !ok {
		return errors.New("the cloud could not be asked for a grant")
	}

	switch status.Status {
	case http.StatusNotFound:
		return &permanent{reason: "the cloud does not know this recording as this worker's"}
	case http.StatusConflict:
		return errSlotOver
	case http.StatusUnprocessableEntity:
		return &permanent{reason: "the source has no login"}
	default:
		return fmt.Errorf("the cloud answered the grant request with %d", status.Status)
	}
}

// stream dials the channel once and pipes it into one ffmpeg run until it is
// cut or ctx ends; ffmpeg then closes its last segment.
func (r *Recorder) stream(ctx context.Context, upstream *relay.Relay, id string, held *link) (int, error) {
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()

	// 1. The upstream first: a channel that does not open makes no run.
	body, err := upstream.Dial(attempt, held.session, held.channel)
	if err != nil {
		return 0, dialError(err, held)
	}
	defer func() { _ = body.Close() }()

	// 2. A run of its own directory, noted before ffmpeg writes into it.
	run := r.runs(id)
	dir := r.runDir(id, run)

	if err := os.RemoveAll(dir); err != nil {
		return 0, fmt.Errorf("the recordings directory cannot be written: %w", err)
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return 0, fmt.Errorf("the recordings directory cannot be written: %w", err)
	}

	reader, writer, err := os.Pipe()
	if err != nil {
		return 0, fmt.Errorf("ffmpeg could not be started: %w", err)
	}

	process, err := r.start(transcode.RecordArgs(dir), reader)
	if err != nil {
		_ = writer.Close()

		return 0, errors.New("ffmpeg could not be started")
	}

	r.addRun(id)

	// 3. Pipe until one of the two ends or the slot does.
	stall := time.AfterFunc(r.stallAfter, cancel)
	defer stall.Stop()

	copied := make(chan struct{})

	go func() {
		defer close(copied)

		// Whatever ends the copy, the run is judged by what ffmpeg wrote.
		_, _ = io.Copy(writer, &stallReader{reader: body, timer: stall, timeout: r.stallAfter})
		_ = writer.Close()
	}()

	select {
	case <-copied:
	case <-process.Done():
	case <-attempt.Done():
	}

	cancel()

	select {
	case <-process.Done():
	case <-time.After(r.grace):
		process.Kill()
	}

	<-copied

	written, _ := transcode.ReadLivePlaylist(dir)

	return len(written), errCut
}

// stallReader cancels its stream when a read brings nothing for timeout.
type stallReader struct {
	reader  io.Reader
	timer   *time.Timer
	timeout time.Duration
}

func (s *stallReader) Read(p []byte) (int, error) {
	s.timer.Reset(s.timeout)
	n, err := s.reader.Read(p)
	s.timer.Stop()

	return n, err
}

// dialError is why a channel did not open. A login the provider refuses is
// dropped, so the next attempt asks the cloud for it again.
func dialError(err error, held *link) error {
	refused, ok := errors.AsType[*relay.DialError](err)
	if !ok {
		return err
	}

	login := refused.Status == http.StatusUnauthorized || refused.Status == http.StatusForbidden
	// An M3U entry's address may hold a token that ran out, so after any
	// refusal the list is read again.
	listed := held.session.Credential().Kind == relay.SourceM3U &&
		(refused.Status != 0 || refused.Code == "unsupported_format")

	if login || listed {
		held.drop()
	}

	switch {
	case login:
		return fmt.Errorf("the provider refused the login (status %d)", refused.Status)
	case refused.Status != 0:
		return fmt.Errorf("the provider answered %d", refused.Status)
	default:
		return fmt.Errorf("the channel could not be opened (%s)", refused.Code)
	}
}

func (r *Recorder) runs(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	if item := r.store.Find(id); item != nil {
		return len(item.Runs)
	}

	return 0
}

// addRun notes a run that starts now; the first one is what the cloud is told
// about as recording.
func (r *Recorder) addRun(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	item := r.store.Find(id)
	if item == nil {
		return
	}

	if len(item.Runs) == 0 {
		item.Report = reportRecording
	}

	item.Runs = append(item.Runs, state.Run{Started: r.now().UTC()})
	r.save()
}
