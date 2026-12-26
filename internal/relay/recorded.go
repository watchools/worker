package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/transcode"
)

const (
	// recordedTarget is the target duration a recording's playlist states
	// while no segment is longer: it may not change between two loads, and a
	// segment runs to the next keyframe.
	recordedTarget = 10
	// recordedBacklog is how many segments behind the live edge a continuous
	// stream of a recording starts.
	recordedBacklog = 2
	// recordedPoll is how often a continuous stream looks for new segments.
	recordedPoll = 200 * time.Millisecond
	// programDateTime is the RFC 8216 time of a segment, to the millisecond.
	programDateTime = "2006-01-02T15:04:05.000Z07:00"
)

// Segment is one finished .ts segment of a recording.
type Segment struct {
	// Path is the segment file; it never leaves the worker.
	Path     string
	Duration float64
	// At is the time the segment's first frame stands for.
	At time.Time
	// Discontinuity marks the first segment after the stream was cut.
	Discontinuity bool
}

// Timeline is a recording as it stands.
type Timeline struct {
	// ID is the cloud's id of the recording.
	ID       string
	Segments []Segment
	// Ended is set once no segment will be added.
	Ended bool
}

// Recording is a channel the worker holds on disk. Its viewers are served the
// segments and open no upstream of their own.
type Recording interface {
	Timeline() Timeline
	// Watch keeps the segments until the returned release is called, or the
	// viewer stops asking; release is safe to call once.
	Watch() (release func())
}

// Recordings finds the recording of the channel key, as Channel.Key names it,
// while one is being made.
type Recordings interface {
	Recording(key string) (Recording, bool)
}

// recordingOf is the recording of the channel one of keys names, none without
// recordings.
func recordingOf(recordings Recordings, keys []string) (Recording, bool) {
	if recordings == nil {
		return nil, false
	}

	for _, key := range keys {
		if recording, ok := recordings.Recording(key); ok {
			return recording, true
		}
	}

	return nil, false
}

// recordedBody is what POST live adds for a channel served from a recording:
// the recording, the time its first segment stands for, the time its newest
// one ends at and the seconds of media between the playlist's start and that
// live edge.
type recordedBody struct {
	ID         string  `json:"id"`
	StartedAt  string  `json:"started_at"`
	LiveEdgeAt string  `json:"live_edge_at"`
	Duration   float64 `json:"duration"`
}

func describe(timeline Timeline) recordedBody {
	first, last := timeline.Segments[0], timeline.Segments[len(timeline.Segments)-1]
	body := recordedBody{
		ID:         timeline.ID,
		StartedAt:  first.At.UTC().Format(time.RFC3339),
		LiveEdgeAt: last.At.Add(seconds(last.Duration)).UTC().Format(time.RFC3339),
	}

	for _, segment := range timeline.Segments {
		body.Duration += segment.Duration
	}

	body.Duration = math.Round(body.Duration*1000) / 1000

	return body
}

func seconds(value float64) time.Duration {
	return time.Duration(value * float64(time.Second))
}

// startRecorded answers POST live for a channel that is being recorded: the
// session's channel becomes the recording, with no upstream and no connection
// of the login.
func (l *Live) startRecorded(w http.ResponseWriter, r *http.Request, session *Session, recording Recording) {
	ch := l.attach(session, recording)
	if ch == nil {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	// A recording that just started has no segment yet.
	deadline := time.Now().Add(l.firstWait)

	timeline := recording.Timeline()
	for len(timeline.Segments) == 0 && !timeline.Ended && time.Now().Before(deadline) && r.Context().Err() == nil {
		select {
		case <-r.Context().Done():
		case <-time.After(livePoll):
		}

		timeline = recording.Timeline()
	}

	if len(timeline.Segments) == 0 {
		l.drop(session, ch)
		ch.stop(errOpenTimeout)
		writeError(w, http.StatusGatewayTimeout, "upstream_timeout")

		return
	}

	if failure := l.prepare(r.Context(), ch, timeline.Segments[0].Path); failure != nil {
		l.drop(session, ch)
		ch.stop(errStopped)
		l.log.Printf("Relay session %s: live %d failed: %s.", session.ID(), ch.n, failure.code)
		writeJSON(w, failure.status, failure.body())

		return
	}

	l.log.Printf("Relay session %s: live %d serves recording %s.", session.ID(), ch.n, timeline.ID)

	writeJSON(w, http.StatusOK, map[string]any{
		"hls_url":   session.URL() + "/live/" + fmt.Sprint(ch.n) + "/" + masterName,
		"recording": describe(timeline),
	})
}

// attach makes a channel that serves recording the session's current one and
// stops what it replaces; nil once the session ended.
func (l *Live) attach(session *Session, recording Recording) *channel {
	l.mu.Lock()

	if session.Ended() {
		l.mu.Unlock()

		return nil
	}

	state := l.sessions[session.ID()]
	if state == nil {
		state = &liveSession{}
		l.sessions[session.ID()] = state
	}

	old := state.current
	ch := l.newChannel(session.ID(), state.next)
	ch.recording = recording
	ch.unwatch = sync.OnceFunc(recording.Watch())
	ch.cancel(errFinished)
	close(ch.done)

	state.next++
	state.current = ch
	state.last = l.now()
	state.busy = 0

	l.mu.Unlock()

	session.dropStream()

	if old != nil {
		old.stop(errReplaced)
	}

	return ch
}

// recordedPlaylist is the whole recording so far as an EVENT playlist, every
// gap of a cut stream marked.
func recordedPlaylist(timeline Timeline) string {
	target := float64(recordedTarget)
	for _, segment := range timeline.Segments {
		target = max(target, segment.Duration)
	}

	var out strings.Builder

	fmt.Fprintf(&out, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:%d\n", int(math.Ceil(target)))
	out.WriteString("#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:EVENT\n")

	for i, segment := range timeline.Segments {
		if segment.Discontinuity {
			out.WriteString("#EXT-X-DISCONTINUITY\n")
		}

		if i == 0 || segment.Discontinuity {
			fmt.Fprintf(&out, "#EXT-X-PROGRAM-DATE-TIME:%s\n", segment.At.UTC().Format(programDateTime))
		}

		fmt.Fprintf(&out, "#EXTINF:%.6f,\nseg/%d.ts\n", segment.Duration, i)
	}

	if timeline.Ended {
		out.WriteString("#EXT-X-ENDLIST\n")
	}

	return out.String()
}

// conversion is how the segments of a recording a browser cannot play are
// turned into ones it can, each as it is asked for.
type conversion struct {
	args []string
	// encodes is set when the video is encoded, which takes a slot.
	encodes bool
}

// prepare probes the recording ch serves and, unless it is h264 with AAC
// sound, sets ch to convert its segments as ordinary live converts a channel.
// A head ffprobe cannot read is served as recorded.
func (l *Live) prepare(ctx context.Context, ch *channel, path string) *liveFailure {
	// 1. Probe what the recording starts with.
	segment, err := os.Open(path)
	if err != nil {
		return failed(http.StatusNotFound, "not_found")
	}
	defer segment.Close()

	head, err := readHead(segment, l.headBytes)

	var facts scan.Facts

	if err == nil {
		facts, err = l.probe(ctx, head)
	}

	if err != nil {
		l.log.Printf("A recording's codecs are unknown, so it is served as recorded: %v", err)

		return nil
	}

	other := func(codec string) bool { return codec != string(transcode.AudioAAC) }
	if facts.VideoCodec == string(transcode.VideoH264) && !slices.ContainsFunc(facts.AudioCodecs, other) {
		return nil
	}

	// 2. Pick copy or an encode, as for a channel.
	video, encoder, err := l.liveVideo(facts)
	if err != nil {
		return failed(http.StatusConflict, "no_encoder")
	}

	args, err := transcode.SegmentArgs(video, facts, encoder)

	switch {
	case errors.Is(err, transcode.ErrNoEncoder):
		return failed(http.StatusConflict, "no_encoder")
	case err != nil:
		return failed(http.StatusUnprocessableEntity, "unsupported_format")
	}

	ch.setRate(video)
	ch.conversion.Store(&conversion{args: args, encodes: video.Codec != transcode.VideoCopy})

	return nil
}

// recordedSegment serves seg/{i}.ts of the recording ch serves, converted when
// ch converts.
func (l *Live) recordedSegment(
	w http.ResponseWriter,
	r *http.Request,
	session *Session,
	ch *channel,
	file string,
) {
	raw, ok := strings.CutPrefix(file, "seg/")
	if ok {
		raw, ok = strings.CutSuffix(raw, ".ts")
	}

	index, valid := transcode.ParseIndex(raw)
	segments := ch.recording.Timeline().Segments

	if !ok || !valid || index >= len(segments) {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	segment, err := os.Open(segments[index].Path)
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}
	defer segment.Close()

	convert := ch.conversion.Load()
	if convert == nil {
		w.Header().Set("Content-Type", "video/mp2t")
		http.ServeContent(w, r, "", time.Time{}, segment)

		return
	}

	release := func() {}

	if convert.encodes && l.slots != nil {
		taken, ok := l.slots.TakeSlot()
		if !ok {
			writeError(w, http.StatusServiceUnavailable, "busy")

			return
		}

		release = taken
	}

	// The slot is ffmpeg's alone: a player that stops reading must not keep it.
	converted, err := l.convert(r.Context(), convert.args, segment)

	release()

	switch {
	case r.Context().Err() != nil:
		// The player is gone; nothing reads the answer.
	case err != nil:
		l.log.Printf("Relay session %s: live %d: a segment could not be converted.", session.ID(), ch.n)
		writeError(w, http.StatusInternalServerError, "ffmpeg_failed")
	default:
		w.Header().Set("Content-Type", "video/mp2t")
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(converted))
	}
}

// convertSegment runs the ffmpeg on PATH over one segment. Its error text is
// dropped, as a live run's is.
func convertSegment(ctx context.Context, args []string, segment io.Reader) ([]byte, error) {
	command := exec.CommandContext(ctx, "ffmpeg", args...)
	command.Stdin = segment

	return command.Output()
}

// passRecorded answers a live pass-through of a channel that is being
// recorded: its segments as one stream from the live edge on, until the
// recording ends or the session takes another stream.
func (r *Relay) passRecorded(w http.ResponseWriter, req *http.Request, session *Session, recording Recording) {
	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()

	hold, err := session.holdRecorded(cancel)
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}
	defer hold.release()

	release := recording.Watch()
	defer release()

	w.Header().Set("Content-Type", "video/mp2t")
	w.WriteHeader(http.StatusOK)

	if req.Method == http.MethodHead {
		return
	}

	out := flushWriter{w: w, controller: http.NewResponseController(w)}
	next := -1

	for ctx.Err() == nil {
		timeline := recording.Timeline()

		if next < 0 && len(timeline.Segments) > 0 {
			next = max(0, len(timeline.Segments)-recordedBacklog)
		}

		for ; next >= 0 && next < len(timeline.Segments); next++ {
			if err := copySegment(out, timeline.Segments[next].Path); err != nil {
				r.log.Printf("Relay session %s: recorded stream cut.", session.id)

				return
			}
		}

		if timeline.Ended {
			return
		}

		select {
		case <-ctx.Done():
		case <-time.After(recordedPoll):
		}
	}
}

func copySegment(w io.Writer, path string) error {
	segment, err := os.Open(path)
	if err != nil {
		return err
	}
	defer segment.Close()

	_, err = io.Copy(w, segment)

	return err
}
