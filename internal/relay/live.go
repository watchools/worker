package relay

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/watchools/worker/internal/capability"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/transcode"
)

// LiveIdleAfter is how long a live channel runs without a request before its
// ffmpeg is killed and its upstream closed. The session stays open, so the
// app starts the channel again after a longer pause.
const LiveIdleAfter = 12 * time.Second

const (
	// liveDir is the directory below the cache root Live owns.
	liveDir = "live"
	// defaultHeadBytes is how much of a channel the probe reads before ffmpeg
	// starts; the same bytes are then replayed into ffmpeg.
	defaultHeadBytes = 2 << 20
	// defaultWait is how long a variant playlist request waits for the first
	// complete segment.
	defaultWait = 20 * time.Second
	// firstSegmentWait bounds POST live from its start to the channel's first
	// complete segment; the open's own Timeout runs inside it.
	firstSegmentWait = 45 * time.Second
	// liveKeep is how many segments behind the newest stay on disk: ten
	// minutes, so a long watch cannot fill the disk.
	liveKeep = 600 / transcode.LiveSegmentSeconds
	// copyBandwidth is the BANDWIDTH a copied channel declares; its real rate
	// is unknown, and a single variant makes the value advisory.
	copyBandwidth = 8_000_000
	// maxLiveBody bounds POST /v1/r/{token}/live: a stream id or one URL.
	maxLiveBody = 8 << 10
	// maxStreamIDDigits bounds an Xtream stream id.
	maxStreamIDDigits = 20
	// maxLiveHeight is the height a transcoded channel is held to.
	maxLiveHeight = 1080
	// defaultLiveHeight stands in when the probe read no height.
	defaultLiveHeight = 720
	// providerBusy is the status a one-connection panel answers while
	// another stream of the login is open (mpv_engine.dart's 509 wait).
	providerBusy = 509
	// playlistSniff is how much of an untyped or generic answer is peeked
	// at for an #EXTM3U header, leading BOM and whitespace included.
	playlistSniff = 1024

	probeTimeout = 15 * time.Second
	liveSweep    = time.Second
	masterName   = "master.m3u8"
	variantName  = "index.m3u8"
	playlistType = "application/vnd.apple.mpegurl"
)

// livePoll is how often a variant request waiting for its first segment
// looks again.
var livePoll = 50 * time.Millisecond

// Why a channel's context ended; the owner of the channel reads the cause.
var (
	errReplaced    = errors.New("relay: live channel replaced")
	errStopped     = errors.New("relay: live channel stopped")
	errIdle        = errors.New("relay: live channel idle")
	errOpenTimeout = errors.New("relay: live channel open timed out")
	errClientGone  = errors.New("relay: live request gone")
	errFinished    = errors.New("relay: live channel finished")
	errNoVideo     = errors.New("relay: live head has no video")
	errNotMPEGTS   = errors.New("relay: live head is not MPEG-TS")
)

// LiveStarter starts ffmpeg with args, stdin feeding it. It owns stdin and
// closes it once ffmpeg holds its own copy, or once the start failed.
type LiveStarter func(args []string, stdin *os.File) (transcode.Process, error)

// LiveProber reads the facts of a channel from its first bytes. It must not
// open anything but the head it is given.
type LiveProber func(ctx context.Context, head []byte) (scan.Facts, error)

// LiveSlots hands out the machine's video encode slots, the ones the LAN
// server's transcodes take, so live encodes and transcodes share one cap.
// TakeSlot reports ok false when none is free; release gives the slot back
// and is safe to call more than once.
type LiveSlots interface {
	TakeSlot() (release func(), ok bool)
}

// LiveConfig wires a Live.
type LiveConfig struct {
	// Policy is the dial policy of every upstream fetch, the owner's
	// relay-allow-lan included.
	Policy Policy
	// CacheRoot is the directory Live writes below, in its own live
	// subdirectory, which NewLive empties.
	CacheRoot string
	// Encoders are this machine's measured encoders; a channel that is not
	// h264 is encoded to h264 by the one ChooseEncoder picks.
	Encoders []capability.Encoder
	// Slots caps the channels that encode: each takes one slot for as long
	// as its ffmpeg runs, a copied channel none. Nil caps nothing.
	Slots LiveSlots
	// Start runs ffmpeg; nil runs the ffmpeg on PATH.
	Start LiveStarter
	// Probe reads a channel's head; nil runs the ffprobe on PATH.
	Probe LiveProber
	// Recordings are the channels served from disk instead of an upstream;
	// nil records none.
	Recordings Recordings
	// Convert runs ffmpeg with args on a recorded segment and returns what it
	// writes; nil runs the one on PATH.
	Convert func(ctx context.Context, args []string, segment io.Reader) ([]byte, error)
	// Now is the idle clock; nil is time.Now.
	Now func() time.Time
	// Logger takes one line per channel started, failed or ended, naming the
	// relay session id and the Xtream stream id only; nil discards them.
	Logger *log.Logger
}

// Live is the relay's LiveHandler: it fetches one channel per relay session
// itself, pipes it into its own ffmpeg and serves the HLS ffmpeg writes. A
// session never holds more than one upstream: a new channel closes the old
// upstream before it dials. It is safe for concurrent use.
type Live struct {
	policy   Policy
	dir      string
	encoders []capability.Encoder
	slots    LiveSlots
	start    LiveStarter
	probe    LiveProber
	now      func() time.Time
	log      *log.Logger
	// recordings are the channels served from disk, nil for none.
	recordings Recordings
	convert    func(ctx context.Context, args []string, segment io.Reader) ([]byte, error)
	// clearErr is why the cache directory could not be emptied; every Start
	// fails with it.
	clearErr error

	headBytes int
	wait      time.Duration
	// openTimeout bounds the whole open, from the upstream fetch through the
	// head read and probe to ffmpeg's start; it reuses Timeout's 30 s.
	openTimeout time.Duration
	// firstWait bounds a Start, from its first step to its answer.
	firstWait time.Duration

	mu       sync.Mutex
	sessions map[string]*liveSession
	sweeping bool

	// sweepMu runs one sweep at a time, so an idle stop has finished when a
	// second sweep returns.
	sweepMu sync.Mutex
}

// liveSession is the live state of one relay session. Live.mu guards it.
type liveSession struct {
	// next is the number of the next channel; a number is never reused, so
	// a replaced channel's URLs answer 404.
	next    int
	current *channel
	// last is when the session's channel last had a request, or last
	// finished its open or a variant wait.
	last time.Time
	// busy counts what is still waiting on the current channel: its open
	// (the probe head read at the channel's own rate) and variant requests
	// waiting for the first segment. The sweep never idles a busy channel.
	busy int
}

// NewLive builds the Live for config and empties its cache directory, since
// no channel survives a restart.
func NewLive(config LiveConfig) *Live {
	l := &Live{
		policy:      config.Policy,
		dir:         filepath.Join(config.CacheRoot, liveDir),
		encoders:    config.Encoders,
		slots:       config.Slots,
		start:       config.Start,
		probe:       config.Probe,
		now:         config.Now,
		log:         config.Logger,
		headBytes:   defaultHeadBytes,
		wait:        defaultWait,
		openTimeout: Timeout,
		firstWait:   firstSegmentWait,
		sessions:    map[string]*liveSession{},
		recordings:  config.Recordings,
		convert:     config.Convert,
	}

	if l.convert == nil {
		l.convert = convertSegment
	}

	if l.start == nil {
		l.start = StartFFmpeg
	}

	if l.probe == nil {
		l.probe = probeHead
	}

	if l.now == nil {
		l.now = time.Now
	}

	if l.log == nil {
		l.log = log.New(io.Discard, "", 0)
	}

	if err := os.RemoveAll(l.dir); err != nil {
		l.clearErr = fmt.Errorf("clear live cache: %w", err)
	}

	return l
}

// Start answers POST /v1/r/{token}/live: {"stream_id"} on an Xtream session,
// {"entry_url"} on an M3U one, 200 {"hls_url"} once ffmpeg wrote the first
// complete segment, within firstSegmentWait of the request; 503 busy when
// the channel must be encoded and no slot is free, 503 provider_busy when
// the session's login has no free connection, 404 when the session ended
// meanwhile. The previous channel of the session is stopped, its
// upstream closed, before the new one is fetched.
func (l *Live) Start(w http.ResponseWriter, r *http.Request, session *Session) {
	deadline := time.Now().Add(l.firstWait)

	// 1. Build the upstream URLs; a body the relay refuses stops nothing.
	targets, keys, label, code := liveTarget(w, r, session)
	if code != "" {
		writeError(w, http.StatusBadRequest, code)

		return
	}

	// A channel that is being recorded is served from its recording, so the
	// provider sees one connection.
	if recording, ok := recordingOf(l.recordings, keys); ok {
		l.startRecorded(w, r, session, recording)

		return
	}

	if l.clearErr != nil {
		writeError(w, http.StatusInternalServerError, "cache_unavailable")

		return
	}

	// 2. Take the session's channel slot and its login's connection; the old
	// upstream is gone on return.
	ch, refused := l.replace(session, keys)

	// A recording published while the connection was taken may have found no
	// stream of this session to stop, or may hold the connection itself, so
	// it is looked for again.
	if recording, ok := recordingOf(l.recordings, keys); ok {
		if ch != nil {
			ch.finish()
		}

		l.startRecorded(w, r, session, recording)

		return
	}

	if refused != nil {
		writeJSON(w, refused.status, refused.body())

		return
	}

	// 3. Fetch, probe and start ffmpeg, then wait for its first segment.
	failure := l.open(r, session, ch, targets)
	if failure == nil {
		failure = l.awaitFirstSegment(r, ch, deadline)
	}

	if failure != nil {
		l.drop(session, ch)
		l.log.Printf("Relay session %s: live %d failed: %s.", session.ID(), ch.n, failure.code)
		writeJSON(w, failure.status, failure.body())

		return
	}

	// 4. The open and the wait held the channel against the idle sweep; its
	// idle clock starts now.
	l.release(session, ch)
	l.log.Printf("Relay session %s: live %d started for %s.", session.ID(), ch.n, label)

	writeJSON(w, http.StatusOK, map[string]string{
		"hls_url": session.URL() + "/live/" + strconv.Itoa(ch.n) + "/" + masterName,
	})
}

// Stop answers DELETE /v1/r/{token}/live with 204, the channel stopped and
// its upstream closed, whether or not one ran.
func (l *Live) Stop(w http.ResponseWriter, _ *http.Request, session *Session) {
	l.mu.Lock()

	var ch *channel

	if state := l.sessions[session.ID()]; state != nil {
		ch, state.current = state.current, nil
	}

	l.mu.Unlock()

	if ch != nil {
		ch.stop(errStopped)
	}

	w.WriteHeader(http.StatusNoContent)
}

// Serve answers GET /v1/r/{token}/live/{n}/{master.m3u8,index.m3u8,seg/{i}.ts}
// for the session's current channel n; any other n is 404.
func (l *Live) Serve(w http.ResponseWriter, r *http.Request, session *Session) {
	raw, file, _ := strings.Cut(r.PathValue("rest"), "/")

	n, ok := transcode.ParseIndex(raw)
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	ch := l.touch(session, n)
	if ch == nil {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	switch {
	case file == masterName:
		w.Header().Set("Content-Type", playlistType)
		_, _ = fmt.Fprintf(w, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-STREAM-INF:BANDWIDTH=%d\n%s\n", ch.rate(), variantName)
	case file == variantName && ch.recording != nil:
		w.Header().Set("Content-Type", playlistType)
		_, _ = io.WriteString(w, recordedPlaylist(ch.recording.Timeline()))
	case file == variantName:
		l.variant(w, r, session, ch)
	case ch.recording != nil:
		l.recordedSegment(w, r, session, ch, file)
	default:
		l.segment(w, r, ch, file)
	}
}

// End stops the session's channel and removes its files; the relay calls it
// once when the session ends.
func (l *Live) End(session *Session) {
	l.mu.Lock()
	state := l.sessions[session.ID()]
	delete(l.sessions, session.ID())
	l.mu.Unlock()

	if state != nil && state.current != nil {
		state.current.stop(errStopped)
	}

	_ = os.RemoveAll(filepath.Join(l.dir, session.ID()))
}

// liveRequest is the body of POST /v1/r/{token}/live.
type liveRequest struct {
	StreamID *string `json:"stream_id"`
	EntryURL *string `json:"entry_url"`
}

// liveTarget is the upstream URLs of the body's channel, in the order they are
// tried, the keys a recording of it may have and the name a log line may give
// it, or the error code to answer 400 with. An Xtream channel is its .ts
// stream, then its .m3u8 playlist; an M3U entry is its own URL alone.
func liveTarget(w http.ResponseWriter, r *http.Request, session *Session) ([]*url.URL, []string, string, string) {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxLiveBody))

	var body liveRequest

	if decoder.Decode(&body) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return nil, nil, "", "invalid_request"
	}

	switch session.credential.Kind {
	case SourceXtream:
		if body.StreamID == nil || body.EntryURL != nil {
			return nil, nil, "", "invalid_request"
		}

		if !validStreamID(*body.StreamID) {
			return nil, nil, "", "invalid_stream"
		}

		targets := xtreamLiveTargets(session, *body.StreamID)

		return targets, []string{targets[0].String()}, "stream " + *body.StreamID, ""
	case SourceM3U:
		if body.EntryURL == nil || body.StreamID != nil {
			return nil, nil, "", "invalid_request"
		}

		entry, ok := fetchURL(*body.EntryURL)
		if !ok {
			return nil, nil, "", "invalid_entry"
		}

		entry.Fragment = ""

		// The id is computed from the address as the app holds it, which the
		// parsed URL may spell differently.
		return []*url.URL{entry}, entryKeys(session.source, *body.EntryURL), "an M3U entry", ""
	}

	return nil, nil, "", "invalid_request"
}

// xtreamLiveTargets is an Xtream channel's .ts stream, then its .m3u8
// playlist.
func xtreamLiveTargets(session *Session, id string) []*url.URL {
	return []*url.URL{
		xtreamLiveURL(session, id, ".ts"),
		xtreamLiveURL(session, id, ".m3u8"),
	}
}

// validStreamID reports an Xtream stream id: ASCII digits only, so it cannot
// add a path segment or a query to the URL it ends.
func validStreamID(id string) bool {
	if id == "" || len(id) > maxStreamIDDigits {
		return false
	}

	for _, c := range []byte(id) {
		if c < '0' || c > '9' {
			return false
		}
	}

	return true
}

// xtreamLiveURL is {base}/live/{user}/{pass}/{id}{extension} on the session's
// panel.
func xtreamLiveURL(session *Session, id string, extension string) *url.URL {
	return xtreamStreamURL(session, passLive, id+extension)
}

// xtreamStreamURL is {base}/{kind}/{user}/{pass}/{file} on the session's
// panel, the login escaped as path segments. file must be a checked id and
// extension, which need no escaping.
func xtreamStreamURL(session *Session, kind string, file string) *url.URL {
	credential := session.credential
	target := *session.base
	prefix := strings.TrimSuffix(target.Path, "/")
	rawPrefix := strings.TrimSuffix(target.EscapedPath(), "/")

	target.Path = prefix + "/" + kind + "/" + credential.Username + "/" + credential.Password + "/" + file
	target.RawPath = rawPrefix + "/" + kind + "/" + url.PathEscape(credential.Username) + "/" +
		url.PathEscape(credential.Password) + "/" + file

	return &target
}

// replace makes a new channel the session's current one and stops the one it
// replaces, closing its upstream, before returning. The new channel takes the
// session's stream hold over, the login's connection with it, so a
// one-connection login switches channels without a free connection for
// another session to take in between. It answers 404 not_found, and nothing
// changed, once the session ended, and 503 provider_busy when the login has no
// free connection.
func (l *Live) replace(session *Session, keys []string) (*channel, *liveFailure) {
	l.mu.Lock()

	// The relay turns Ended true before it calls End, and End takes l.mu to
	// delete the entry: either this check sees the end, or End runs after
	// this lock is released and stops the channel made here.
	if session.Ended() {
		l.mu.Unlock()

		return nil, failed(http.StatusNotFound, "not_found")
	}

	state := l.sessions[session.ID()]
	if state == nil {
		state = &liveSession{}
		l.sessions[session.ID()] = state
	}

	old := state.current
	ch := l.newChannel(session.ID(), state.next)
	state.next++
	state.current = ch
	state.last = l.now()
	state.busy = 1

	if !l.sweeping {
		l.sweeping = true

		go l.reap()
	}

	l.mu.Unlock()

	// The hold stops what the session held before, the old channel or a
	// pass-through, after taking its connection.
	// The channel also leaves the session when a recording takes it over, so
	// the player is told to ask again.
	hold, err := session.takeStream(keys, func() {
		ch.stop(errReplaced)

		if _, recorded := recordingOf(l.recordings, keys); recorded {
			l.drop(session, ch)
		}
	})

	if old != nil {
		old.stop(errReplaced)
	}

	if err != nil {
		ch.finish()
		l.drop(session, ch)

		if errors.Is(err, errLoginBusy) {
			return nil, failed(http.StatusServiceUnavailable, "provider_busy")
		}

		return nil, failed(http.StatusNotFound, "not_found")
	}

	ch.hold = hold

	return ch, nil
}

// drop forgets ch after its open failed, unless a newer channel replaced it.
func (l *Live) drop(session *Session, ch *channel) {
	l.mu.Lock()

	if state := l.sessions[session.ID()]; state != nil && state.current == ch {
		state.current = nil
		state.busy = 0
	}

	l.mu.Unlock()

	_ = os.RemoveAll(ch.dir)
}

// hold marks the session's current channel ch busy, so the sweep leaves it
// running; it reports false, and holds nothing, when ch is no longer current.
func (l *Live) hold(session *Session, ch *channel) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	state := l.sessions[session.ID()]
	if state == nil || state.current != ch {
		return false
	}

	state.busy++

	return true
}

// release ends one hold on ch and restarts its idle clock; a replaced ch has
// no holds left to release.
func (l *Live) release(session *Session, ch *channel) {
	l.mu.Lock()
	defer l.mu.Unlock()

	state := l.sessions[session.ID()]
	if state == nil || state.current != ch {
		return
	}

	state.busy--
	state.last = l.now()
}

// touch is the session's current channel when it is number n, its idle clock
// restarted; nil otherwise.
func (l *Live) touch(session *Session, n int) *channel {
	l.mu.Lock()
	defer l.mu.Unlock()

	state := l.sessions[session.ID()]
	if state == nil || state.current == nil || state.current.n != n {
		return nil
	}

	state.last = l.now()

	return state.current
}

func (l *Live) isCurrent(session *Session, ch *channel) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	state := l.sessions[session.ID()]

	return state != nil && state.current == ch
}

// liveFailure is a refused open: the answer's status and code, and the
// upstream status for upstream_status.
type liveFailure struct {
	status   int
	code     string
	upstream int
	// fallback marks an answer that is no channel at this URL, so the next
	// target of the channel may still be one.
	fallback bool
}

func (f *liveFailure) body() map[string]any {
	body := map[string]any{
		"error": f.code,
	}

	if f.upstream != 0 {
		body["status"] = f.upstream
	}

	return body
}

func failed(status int, code string) *liveFailure {
	return &liveFailure{status: status, code: code}
}

// open fetches the channel from targets for ch, probes its head and starts
// ffmpeg on it; on success the run goroutine owns ch, else ch is finished on
// return.
func (l *Live) open(r *http.Request, session *Session, ch *channel, targets []*url.URL) *liveFailure {
	// 1. The open ends at its deadline, or when the POST is abandoned.
	timer := time.AfterFunc(l.openTimeout, func() { ch.cancel(errOpenTimeout) })
	defer timer.Stop()

	stopWatch := context.AfterFunc(r.Context(), func() { ch.cancel(errClientGone) })
	defer stopWatch()

	// 2. The session's own host, the Xtream panel or the M3U playlist's, is
	// the one relay-allow-lan may reach on the home network; an entry
	// elsewhere stays public-only.
	ctx := WithLANHost(ch.ctx, session.base.Hostname())

	body, head, failure := fetchTargets(ctx, session, ch, targets, l.headBytes)
	if failure != nil {
		ch.finish()

		return failure
	}

	// 4. Start ffmpeg on a pipe the run goroutine fills.
	process, stdin, failure := l.launch(ch, head)
	if failure != nil {
		_ = body.Close()
		ch.finish()

		return failure
	}

	go l.run(session, ch, process, stdin, head, body)

	return nil
}

// fetchTargets tries each target while the one before answered no channel;
// the last failure is the answer. Each failed target's body is closed first.
func fetchTargets(
	ctx context.Context,
	session *Session,
	ch *channel,
	targets []*url.URL,
	headBytes int,
) (io.ReadCloser, []byte, *liveFailure) {
	var (
		body    io.ReadCloser
		head    []byte
		failure *liveFailure
	)

	for _, target := range targets {
		body, head, failure = fetchChannel(ctx, session, ch, target, headBytes)
		if failure == nil || !failure.fallback {
			break
		}
	}

	return body, head, failure
}

// fetchChannel GETs target and returns the channel's MPEG-TS, the answer's
// body or, when the answer is an HLS playlist, the stream of its segments,
// with its head already read off. On failure nothing stays open.
func fetchChannel(
	ctx context.Context,
	session *Session,
	ch *channel,
	target *url.URL,
	headBytes int,
) (io.ReadCloser, []byte, *liveFailure) {
	// 1. Fetch with nothing the browser sent but the session's user agent.
	upstream, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, nil, failed(http.StatusBadGateway, "upstream_failed")
	}

	if session.userAgent != "" {
		upstream.Header.Set("User-Agent", session.userAgent)
	}

	resp, err := ch.client.Do(upstream)
	if err != nil {
		return nil, nil, openError(ch, err)
	}

	// 2. A refusal is named by its status before anything is read.
	switch {
	case resp.StatusCode == providerBusy:
		_ = resp.Body.Close()

		return nil, nil, failed(http.StatusServiceUnavailable, "provider_busy")
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		_ = resp.Body.Close()

		return nil, nil, &liveFailure{
			status:   http.StatusBadGateway,
			code:     "upstream_status",
			upstream: resp.StatusCode,
			fallback: true,
		}
	}

	// 3. A playlist is read through its segments; any other answer may be
	// MPEG-TS. The peeked bytes stay in the body either way.
	contentType := resp.Header.Get("Content-Type")
	peeked := &peekedBody{Reader: bufio.NewReader(resp.Body), Closer: resp.Body}
	playlist := playlistAnswer(contentType, peeked.Reader)

	var (
		body     io.ReadCloser = peeked
		headFrom io.Reader     = peeked
	)

	switch {
	case playlist:
		resp.Body = peeked

		stream, err := newHLSStream(ctx, ch.client, session.userAgent, resp)
		if err != nil {
			return nil, nil, hlsFailure(ch, err)
		}

		// The head comes from the segments fetched at the live edge; ffprobe
		// does with fewer bytes rather than the open waiting for a reload.
		body, headFrom = stream, stream.fetched()
	case !streamContentType(contentType):
		_ = peeked.Close()

		return nil, nil, &liveFailure{
			status:   http.StatusUnprocessableEntity,
			code:     "unsupported_format",
			fallback: true,
		}
	}

	// 4. Read and check the head.
	head, err := readHead(headFrom, headBytes)
	if err != nil {
		_ = body.Close()

		return nil, nil, headFailure(ch, err, playlist)
	}

	return body, head, nil
}

// headFailure maps a failed head read to its answer. An answer that is
// neither a playlist nor MPEG-TS leaves the next target to try; a playlist's
// segments do not, and their failures are named as at the HLS start.
func headFailure(ch *channel, err error, playlist bool) *liveFailure {
	switch {
	case ch.ctx.Err() != nil:
		return openError(ch, err)
	case errors.Is(err, errNotMPEGTS):
		return &liveFailure{
			status:   http.StatusUnprocessableEntity,
			code:     "unsupported_format",
			fallback: !playlist,
		}
	case playlist:
		return hlsFailure(ch, err)
	}

	return failed(http.StatusBadGateway, "upstream_unreachable")
}

// peekedBody is an answer's body read through the buffer that peeked at it.
type peekedBody struct {
	*bufio.Reader
	io.Closer
}

// playlistAnswer reports an answer that is an HLS playlist: one typed as one,
// or one of any type but MPEG-TS whose body opens with #EXTM3U, which it
// peeks at without consuming. Providers type playlists loosely, so the body
// decides; an MPEG-TS stream is never held up by a peek.
func playlistAnswer(contentType string, body *bufio.Reader) bool {
	// An unparsable type yields "" and is sniffed like a missing one.
	mediaType, _, _ := mime.ParseMediaType(contentType)

	switch mediaType {
	case "application/vnd.apple.mpegurl", "application/x-mpegurl", "audio/mpegurl", "audio/x-mpegurl":
		return true
	case "video/mp2t":
		return false
	}

	// A short body peeks short with an error; what arrived still counts.
	start, _ := body.Peek(playlistSniff)
	_, ok := playlistText(start)

	return ok
}

// hlsFailure maps a failed HLS start to its answer: what the relay cannot
// play is unsupported, a refused fetch is named by its status, and the
// channel's own end or a transport failure is an open error.
func hlsFailure(ch *channel, err error) *liveFailure {
	var status *hlsStatusError

	switch {
	case ch.ctx.Err() != nil:
		return openError(ch, err)
	case errors.Is(err, errHLSUnsupported),
		errors.Is(err, errHLSMalformed),
		errors.Is(err, errPlaylistTooLarge),
		errors.Is(err, errSegmentTooLarge):
		return failed(http.StatusUnprocessableEntity, "unsupported_format")
	case errors.As(err, &status) && status.status == providerBusy:
		return failed(http.StatusServiceUnavailable, "provider_busy")
	case errors.As(err, &status):
		return &liveFailure{status: http.StatusBadGateway, code: "upstream_status", upstream: status.status}
	}

	return openError(ch, err)
}

// readHead returns the first headBytes of body, fewer when body ends first,
// or errNotMPEGTS for a head that is no MPEG-TS.
func readHead(body io.Reader, headBytes int) ([]byte, error) {
	head := make([]byte, headBytes)

	n, err := io.ReadFull(body, head)
	head = head[:n]

	switch {
	case err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF):
		return nil, err
	case !tsSynced(head):
		return nil, errNotMPEGTS
	}

	return head, nil
}

// launch probes head, picks copy or an h264 encode, and starts ffmpeg; the
// returned pipe is ffmpeg's stdin.
func (l *Live) launch(ch *channel, head []byte) (transcode.Process, *os.File, *liveFailure) {
	facts, err := l.probe(ch.ctx, head)

	switch {
	case ch.ctx.Err() != nil:
		return nil, nil, openError(ch, err)
	case err != nil:
		return nil, nil, failed(http.StatusUnprocessableEntity, "unsupported_format")
	}

	video, encoder, err := l.liveVideo(facts)
	if err != nil {
		return nil, nil, failed(http.StatusConflict, "no_encoder")
	}

	args, err := transcode.LiveArgs(video, facts, encoder, ch.dir)

	switch {
	case errors.Is(err, transcode.ErrNoEncoder):
		return nil, nil, failed(http.StatusConflict, "no_encoder")
	case err != nil:
		return nil, nil, failed(http.StatusUnprocessableEntity, "unsupported_format")
	}

	// An encode takes a slot as a transcode does; ch.finish gives it back
	// once ffmpeg exited, or once the open failed past this point.
	if video.Codec != transcode.VideoCopy && l.slots != nil {
		release, ok := l.slots.TakeSlot()
		if !ok {
			return nil, nil, failed(http.StatusServiceUnavailable, "busy")
		}

		ch.releaseSlot = release
	}

	if err := os.MkdirAll(ch.dir, 0o700); err != nil {
		return nil, nil, failed(http.StatusInternalServerError, "cache_unavailable")
	}

	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, nil, failed(http.StatusInternalServerError, "ffmpeg_failed")
	}

	process, err := l.start(args, reader)
	if err != nil {
		_ = writer.Close()

		return nil, nil, failed(http.StatusInternalServerError, "ffmpeg_failed")
	}

	ch.setRate(video)

	return process, writer, nil
}

// liveVideo copies an h264 channel and encodes any other to h264, at most
// 1080 lines, with the encoder ChooseEncoder picks.
func (l *Live) liveVideo(facts scan.Facts) (transcode.VideoSpec, capability.Encoder, error) {
	if facts.VideoCodec == string(transcode.VideoH264) {
		return transcode.VideoSpec{Codec: transcode.VideoCopy}, capability.Encoder{}, nil
	}

	height := facts.Height
	if height <= 0 {
		height = defaultLiveHeight
	}

	height = min(height, maxLiveHeight)

	encoder, err := transcode.ChooseEncoder(transcode.VideoH264, height, facts.FrameRate, l.encoders)
	if err != nil {
		return transcode.VideoSpec{}, capability.Encoder{}, err
	}

	return transcode.VideoSpec{
		Codec:  transcode.VideoH264,
		Height: height,
		Kbps:   liveKbps(height),
	}, encoder, nil
}

// liveKbps is the video bitrate of a channel encoded to height lines.
func liveKbps(height int) int {
	switch {
	case height <= 480:
		return 1500
	case height <= 720:
		return 3000
	default:
		return 5000
	}
}

// run pipes the head, then the rest of body, into ffmpeg until either ends
// or ch is stopped, then closes the upstream and finishes ch.
func (l *Live) run(
	session *Session,
	ch *channel,
	process transcode.Process,
	stdin *os.File,
	head []byte,
	body io.ReadCloser,
) {
	copied := make(chan struct{})

	go func() {
		defer close(copied)

		_, _ = io.Copy(stdin, io.MultiReader(bytes.NewReader(head), body))
		_ = stdin.Close()
	}()

	// 1. Wait for the end: ffmpeg exits, upstream ends (ffmpeg then drains
	// what it got), or the channel is stopped.
	select {
	case <-process.Done():
	case <-copied:
		select {
		case <-process.Done():
		case <-ch.ctx.Done():
		}
	case <-ch.ctx.Done():
	}

	cause := context.Cause(ch.ctx)

	// 2. Close the upstream before anything waits, then stop ffmpeg, which
	// unblocks a pump writing to it.
	ch.cancel(errFinished)
	_ = body.Close()
	ch.closeConns()
	process.Kill()
	<-copied

	// 3. ffmpeg's error text is never logged: it may carry what it read.
	switch {
	case cause != nil:
		l.log.Printf("Relay session %s: live %d stopped.", session.ID(), ch.n)
	case process.Err() != nil:
		l.log.Printf("Relay session %s: live %d ended: ffmpeg failed.", session.ID(), ch.n)
	default:
		l.log.Printf("Relay session %s: live %d ended.", session.ID(), ch.n)
	}

	ch.finish()
}

// awaitFirstSegment waits until the started ch lists its first complete
// segment, up to deadline; on any other end it stops ch and returns the
// answer. The caller holds ch against the idle sweep meanwhile.
func (l *Live) awaitFirstSegment(r *http.Request, ch *channel, deadline time.Time) *liveFailure {
	entries, ended := ch.awaitSegment(r.Context(), deadline)

	// 1. The channel has a segment to play.
	if len(entries) > 0 {
		return nil
	}

	// 2. Stop it for the first reason that holds; a cause already set by a
	// replace, a stop or ffmpeg's own exit wins over the one given here.
	switch {
	case r.Context().Err() != nil:
		ch.stop(errClientGone)
	case ended || ch.finished():
		ch.stop(errFinished)
	default:
		ch.stop(errOpenTimeout)
	}

	// 3. A channel that ended by itself without a segment is ffmpeg's
	// failure: an upstream that ends makes ffmpeg close a last segment.
	if context.Cause(ch.ctx) == errFinished {
		return failed(http.StatusInternalServerError, "ffmpeg_failed")
	}

	return openError(ch, nil)
}

// variant answers ffmpeg's playlist with its complete segments only, waiting
// up to wait for the first one.
func (l *Live) variant(w http.ResponseWriter, r *http.Request, session *Session, ch *channel) {
	// The wait can outlast LiveIdleAfter on a slow channel; the request
	// holds the channel until it answers.
	if l.hold(session, ch) {
		defer l.release(session, ch)
	}

	entries, ended := ch.awaitSegment(r.Context(), time.Now().Add(l.wait))
	if r.Context().Err() != nil {
		return
	}

	if !l.isCurrent(session, ch) {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	target := float64(transcode.LiveSegmentSeconds)
	for _, entry := range entries {
		target = max(target, entry.Duration)
	}

	var out strings.Builder

	fmt.Fprintf(&out, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:%d\n", int(math.Ceil(target)))
	out.WriteString("#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:EVENT\n")

	for _, entry := range entries {
		fmt.Fprintf(&out, "#EXTINF:%s,\nseg/%d.ts\n", entry.Extinf, entry.Index)
	}

	if ended {
		out.WriteString("#EXT-X-ENDLIST\n")
	}

	w.Header().Set("Content-Type", playlistType)
	_, _ = io.WriteString(w, out.String())
}

// segment serves seg/{i}.ts once ffmpeg's playlist lists it as complete.
func (l *Live) segment(w http.ResponseWriter, r *http.Request, ch *channel, file string) {
	raw, ok := strings.CutPrefix(file, "seg/")
	if ok {
		raw, ok = strings.CutSuffix(raw, ".ts")
	}

	index, valid := transcode.ParseIndex(raw)
	if !ok || !valid || !ch.complete(index) {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	segment, err := os.Open(ch.segmentPath(index))
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}
	defer segment.Close()

	w.Header().Set("Content-Type", "video/mp2t")
	http.ServeContent(w, r, "", time.Time{}, segment)
}

// reap sweeps every second until no channel is left.
func (l *Live) reap() {
	ticker := time.NewTicker(liveSweep)
	defer ticker.Stop()

	for range ticker.C {
		if !l.sweep() {
			return
		}
	}
}

// sweep stops every channel idle for LiveIdleAfter, trims the rest, and
// reports whether any channel is left.
func (l *Live) sweep() bool {
	l.sweepMu.Lock()
	defer l.sweepMu.Unlock()

	now := l.now()

	var idle, active []*channel

	l.mu.Lock()

	for _, state := range l.sessions {
		switch {
		// A recorded channel has no upstream to idle: it ends with its
		// session or the next channel.
		case state.current == nil, state.current.recording != nil:
		case state.busy > 0:
			active = append(active, state.current)
		case now.Sub(state.last) >= LiveIdleAfter:
			idle = append(idle, state.current)
			state.current = nil
		default:
			active = append(active, state.current)
		}
	}

	if len(active) == 0 {
		l.sweeping = false
	}

	l.mu.Unlock()

	for _, ch := range idle {
		ch.stop(errIdle)
	}

	for _, ch := range active {
		ch.trim()
	}

	return len(active) > 0
}

// channel is one started live channel: its upstream, its ffmpeg run and the
// directory that run writes.
type channel struct {
	// connSet records the upstream connections, so stopping the channel
	// closes them at once rather than when the transport gets to it.
	connSet

	n      int
	dir    string
	client *http.Client
	// ctx ends the upstream fetch; its cause tells why.
	ctx    context.Context
	cancel context.CancelCauseFunc
	// done is closed once the upstream is closed and ffmpeg exited.
	done chan struct{}
	// releaseSlot gives back the encode slot the launch took, nil for a
	// copy; the open sets it before the run goroutine starts, and finish
	// calls it.
	releaseSlot func()
	// hold is the session's stream hold, its login's connection; replace
	// sets it before the open, and finish releases it.
	hold *streamHold
	// recording is set for a channel served from disk, which is finished from
	// the start and lets go of its recording with unwatch.
	recording Recording
	unwatch   func()
	// conversion is set when recording's segments are converted as served.
	conversion atomic.Pointer[conversion]

	stateMu   sync.Mutex
	bandwidth int
	// trimmed is the lowest segment not yet removed by trim.
	trimmed int
}

// newChannel builds channel n of a session with a client of its own that
// stays on the host each fetch starts on (FR-14), so a provider's redirect
// cannot send the login's stream elsewhere.
func (l *Live) newChannel(sessionID string, n int) *channel {
	ch := newChannel(l.policy)
	ch.n = n
	ch.dir = filepath.Join(l.dir, sessionID, strconv.Itoa(n))

	return ch
}

// newChannel is a channel with its client and nothing fetched.
func newChannel(policy Policy) *channel {
	ctx, cancel := context.WithCancelCause(context.Background())
	ch := &channel{
		ctx:       ctx,
		cancel:    cancel,
		done:      make(chan struct{}),
		bandwidth: copyBandwidth,
	}

	ch.client = tracked(policy, &ch.connSet).BoundClient()

	return ch
}

// connSet records the open connections of one upstream until they close.
type connSet struct {
	mu     sync.Mutex
	conns  []net.Conn
	closed bool
}

// tracked is policy with every connection it dials recorded in conns.
func tracked(policy Policy, conns *connSet) Policy {
	dial := policy.Dial
	if dial == nil {
		dial = (&net.Dialer{
			Timeout:        dialTimeout,
			ControlContext: controlContext,
		}).DialContext
	}

	policy.Dial = conns.track(dial)

	return policy
}

// track records every connection dial opens, until it closes, and refuses
// one once closeConns ran. An HLS channel dials again and again for as long
// as it runs, so a closed connection leaves the record.
func (s *connSet) track(dial DialFunc) DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}

		s.mu.Lock()
		defer s.mu.Unlock()

		if s.closed {
			_ = conn.Close()

			return nil, errFinished
		}

		tracked := &trackedConn{Conn: conn, set: s}
		s.conns = append(s.conns, tracked)

		return tracked, nil
	}
}

// closeConns closes every open connection of the set; the connections leave
// the record as they close, outside the lock they take.
func (s *connSet) closeConns() {
	s.mu.Lock()
	s.closed = true
	conns := slices.Clone(s.conns)
	s.mu.Unlock()

	for _, conn := range conns {
		_ = conn.Close()
	}
}

// trackedConn is a connection that leaves its set's record when it closes.
type trackedConn struct {
	net.Conn
	set  *connSet
	once sync.Once
}

func (t *trackedConn) Close() error {
	t.once.Do(func() {
		t.set.mu.Lock()
		t.set.conns = slices.DeleteFunc(t.set.conns, func(conn net.Conn) bool { return conn == t })
		t.set.mu.Unlock()
	})

	return t.Conn.Close()
}

// finish closes the channel's connections, gives back its encode slot and
// its login's connection, and marks it ended; its owner, the open or the run
// goroutine, calls it once, after ffmpeg exited or never started. A stop
// returns with both given back.
func (c *channel) finish() {
	c.cancel(errFinished)
	c.closeConns()

	if c.releaseSlot != nil {
		c.releaseSlot()
	}

	if c.hold != nil {
		c.hold.release()
	}

	close(c.done)
}

func (c *channel) finished() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// stop ends the channel for cause and returns once its upstream is closed,
// its ffmpeg exited and its files are removed.
func (c *channel) stop(cause error) {
	c.cancel(cause)
	<-c.done

	if c.unwatch != nil {
		c.unwatch()
	}

	_ = os.RemoveAll(c.dir)
}

func (c *channel) setRate(video transcode.VideoSpec) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	if video.Codec == transcode.VideoH264 {
		c.bandwidth = (video.Kbps + transcode.LiveAudio.Kbps) * 1000
	}
}

func (c *channel) rate() int {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	return c.bandwidth
}

// playlist reads the segments ffmpeg listed and whether it wrote the end of
// the list.
func (c *channel) playlist() ([]transcode.LiveSegment, bool) {
	return transcode.ReadLivePlaylist(c.dir)
}

// awaitSegment returns the playlist once it lists a complete segment or its
// end, once the channel finished, once ctx ended, or at deadline, whichever
// comes first.
func (c *channel) awaitSegment(ctx context.Context, deadline time.Time) ([]transcode.LiveSegment, bool) {
	for {
		// A channel seen finished before the read has nothing more to write.
		finished := c.finished()
		entries, ended := c.playlist()

		if len(entries) > 0 || ended || finished || !time.Now().Before(deadline) {
			return entries, ended
		}

		select {
		case <-ctx.Done():
			return entries, ended
		case <-c.done:
		case <-time.After(livePoll):
		}
	}
}

func (c *channel) complete(index int) bool {
	entries, _ := c.playlist()

	for _, entry := range entries {
		if entry.Index == index {
			return true
		}
	}

	return false
}

func (c *channel) segmentPath(index int) string {
	return filepath.Join(c.dir, strconv.Itoa(index)+".ts")
}

// trim removes the segments more than liveKeep behind the newest complete
// one. The EVENT playlist still lists them; a seek that far back is a 404.
func (c *channel) trim() {
	entries, _ := c.playlist()
	if len(entries) == 0 {
		return
	}

	keepFrom := entries[len(entries)-1].Index - liveKeep

	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	for ; c.trimmed < keepFrom; c.trimmed++ {
		_ = os.Remove(c.segmentPath(c.trimmed))
	}
}

// openError maps a failed open to its answer, the channel's own cause first.
func openError(ch *channel, err error) *liveFailure {
	switch context.Cause(ch.ctx) {
	case errOpenTimeout:
		return failed(http.StatusGatewayTimeout, "upstream_timeout")
	case errIdle:
		return failed(http.StatusConflict, "live_idle")
	case errReplaced, errStopped, errClientGone, errFinished:
		return failed(http.StatusConflict, "replaced")
	}

	status, code := fetchError(ch.ctx, err)

	return failed(status, code)
}

// streamContentType refuses an answer that declares itself a playlist or a
// document; anything else, no type included, may be MPEG-TS and is checked
// by its sync bytes.
func streamContentType(raw string) bool {
	if raw == "" {
		return true
	}

	mediaType, _, err := mime.ParseMediaType(raw)
	if err != nil {
		return false
	}

	switch {
	case strings.Contains(mediaType, "mpegurl"),
		strings.HasPrefix(mediaType, "text/"),
		mediaType == "application/json",
		mediaType == "application/xml":
		return false
	}

	return true
}

// tsSynced reports a head that carries MPEG-TS: a sync byte within the first
// packet length, and another one packet later when the head reaches it.
func tsSynced(head []byte) bool {
	const packet = 188

	for at := 0; at < min(packet, len(head)); at++ {
		if head[at] == 0x47 && (at+packet >= len(head) || head[at+packet] == 0x47) {
			return len(head) >= packet
		}
	}

	return false
}

// liveProcess is a started live ffmpeg as a transcode.Process.
type liveProcess struct {
	process *os.Process
	done    chan struct{}
	err     error
}

// StartFFmpeg runs the ffmpeg on PATH reading stdin. Its stdout and
// stderr go nowhere, so nothing it says about its input reaches a log. It
// needs no process group: it starts no child, and a worker that dies closes
// the pipe, which ends ffmpeg at EOF.
func StartFFmpeg(args []string, stdin *os.File) (transcode.Process, error) {
	defer stdin.Close()

	command := exec.Command("ffmpeg", args...)
	command.Stdin = stdin

	if err := command.Start(); err != nil {
		return nil, err
	}

	process := &liveProcess{
		process: command.Process,
		done:    make(chan struct{}),
	}

	go func() {
		process.err = command.Wait()
		close(process.done)
	}()

	return process, nil
}

func (p *liveProcess) Done() <-chan struct{} {
	return p.done
}

func (p *liveProcess) Err() error {
	return p.err
}

// Kill ends ffmpeg and returns once it exited; os.Process refuses to signal
// a process Wait has reaped, so a late kill reaches no reused pid.
func (p *liveProcess) Kill() {
	_ = p.process.Kill()
	<-p.done
}

// probeStream is the part of ffprobe's json the live probe reads.
type probeStream struct {
	CodecType    string `json:"codec_type"`
	CodecName    string `json:"codec_name"`
	Width        int    `json:"width"`
	Height       int    `json:"height"`
	AvgFrameRate string `json:"avg_frame_rate"`
	RFrameRate   string `json:"r_frame_rate"`
}

// probeHead runs the ffprobe on PATH on head through its stdin, read as
// MPEG-TS, so it opens nothing else.
func probeHead(ctx context.Context, head []byte) (scan.Facts, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	command := exec.CommandContext(ctx, "ffprobe",
		"-v", "error",
		"-protocol_whitelist", "pipe",
		"-f", "mpegts",
		"-of", "json",
		"-show_entries", "stream=codec_type,codec_name,width,height,avg_frame_rate,r_frame_rate",
		"-i", transcode.LiveInput,
	)
	command.Stdin = bytes.NewReader(head)

	out, err := command.Output()
	if err != nil {
		return scan.Facts{}, fmt.Errorf("relay: probe the live head: %w", err)
	}

	return parseProbe(out)
}

// parseProbe reads the first video stream of ffprobe's json and the codec of
// every audio stream; a head without video is errNoVideo.
func parseProbe(raw []byte) (scan.Facts, error) {
	var decoded struct {
		Streams []probeStream `json:"streams"`
	}

	if err := json.Unmarshal(raw, &decoded); err != nil {
		return scan.Facts{}, fmt.Errorf("relay: decode the live probe: %w", err)
	}

	var audio []string

	for _, stream := range decoded.Streams {
		if stream.CodecType == "audio" && stream.CodecName != "" {
			audio = append(audio, stream.CodecName)
		}
	}

	for _, stream := range decoded.Streams {
		if stream.CodecType != "video" || stream.CodecName == "" {
			continue
		}

		rate := frameRate(stream.AvgFrameRate)
		if rate == 0 {
			rate = frameRate(stream.RFrameRate)
		}

		return scan.Facts{
			VideoCodec:  stream.CodecName,
			AudioCodecs: audio,
			Width:       stream.Width,
			Height:      stream.Height,
			FrameRate:   rate,
			VideoRange:  scan.RangeSDR,
		}, nil
	}

	return scan.Facts{}, errNoVideo
}

// frameRate reads ffprobe's "num/den", 0 for 0/0 or anything unreadable.
func frameRate(raw string) float64 {
	num, den, ok := strings.Cut(raw, "/")
	if !ok {
		return 0
	}

	n, errNum := strconv.ParseFloat(num, 64)
	d, errDen := strconv.ParseFloat(den, 64)

	if errNum != nil || errDen != nil || d == 0 {
		return 0
	}

	return n / d
}
