package transcode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/watchools/worker/internal/capability"
	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/scan"
)

// fakeRun is one process the fake ffmpeg started.
type fakeRun struct {
	args  []string
	input *os.File
	// start is the -start_number, 0 when absent; dir is where it writes.
	start int
	dir   string
	// outs are the subtitle output files of an extraction, none for HLS.
	outs []string

	once   sync.Once
	done   chan struct{}
	err    error
	killed bool
	mu     sync.Mutex
}

func (r *fakeRun) Done() <-chan struct{} {
	return r.done
}

func (r *fakeRun) Err() error {
	return r.err
}

func (r *fakeRun) Kill() {
	r.mu.Lock()
	r.killed = true
	r.mu.Unlock()

	r.exit(errors.New("signal: killed"))
}

func (r *fakeRun) wasKilled() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.killed
}

func (r *fakeRun) exit(err error) {
	r.once.Do(func() {
		r.err = err
		close(r.done)
	})
}

// write puts segment n of the run's extension on disk.
func (r *fakeRun) write(t *testing.T, name string, body string) {
	t.Helper()

	if err := os.WriteFile(filepath.Join(r.dir, name), []byte(body), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

// fakeFFmpeg is the injected Starter: it starts nothing and reports every
// run on started.
type fakeFFmpeg struct {
	mu      sync.Mutex
	runs    []*fakeRun
	started chan *fakeRun
	// fail makes the next start fail.
	fail error
}

func newFakeFFmpeg() *fakeFFmpeg {
	return &fakeFFmpeg{started: make(chan *fakeRun, 64)}
}

func (f *fakeFFmpeg) start(args []string, input *os.File) (Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.fail != nil {
		return nil, f.fail
	}

	run := &fakeRun{
		args:  args,
		input: input,
		done:  make(chan struct{}),
	}

	for _, flag := range []string{"-start_number", "-segment_start_number"} {
		if at := slices.Index(args, flag); at >= 0 {
			run.start, _ = strconv.Atoi(args[at+1])
		}
	}

	// An encode names its segments after -hls_segment_filename, a remux in
	// its last argument; an extraction's outputs follow each -f webvtt.
	switch {
	case slices.Contains(args, "-hls_segment_filename"):
		run.dir = filepath.Dir(args[slices.Index(args, "-hls_segment_filename")+1])
	case slices.Contains(args, "webvtt"):
		for at, arg := range args {
			if arg == "-f" && args[at+1] == "webvtt" {
				run.outs = append(run.outs, args[at+2])
			}
		}

		run.dir = filepath.Dir(run.outs[0])
	default:
		run.dir = filepath.Dir(args[len(args)-1])
	}

	f.runs = append(f.runs, run)
	f.started <- run

	return run, nil
}

func (f *fakeFFmpeg) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.runs)
}

func (f *fakeFFmpeg) next(t *testing.T) *fakeRun {
	t.Helper()

	select {
	case run := <-f.started:
		return run
	case <-time.After(5 * time.Second):
		t.Fatal("ffmpeg was never started")

		return nil
	}
}

// fakeClock is a settable clock.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)
}

type sessionHarness struct {
	t       *testing.T
	ffmpeg  *fakeFFmpeg
	clock   *fakeClock
	manager *Manager
	item    string
	cache   string

	mu sync.Mutex
	// keyframes is what the fake keyframe reader answers, err its failure;
	// reads counts the reads.
	keyframes []float64
	keysErr   error
	reads     int
}

func newSessionHarness(t *testing.T, encoders ...capability.Encoder) *sessionHarness {
	t.Helper()

	h := &sessionHarness{
		t:         t,
		ffmpeg:    newFakeFFmpeg(),
		clock:     &fakeClock{now: time.Unix(1795900000, 0)},
		item:      filepath.Join(t.TempDir(), itemName),
		cache:     t.TempDir(),
		keyframes: keyframesEvery(0, SegmentSeconds, uhdHDR10().Duration),
	}

	if err := os.WriteFile(h.item, []byte("the item"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	h.manager = NewManager(Config{
		Encoders:  encoders,
		CacheRoot: h.cache,
		Start:     h.ffmpeg.start,
		Keyframes: h.readKeyframes,
		Now:       h.clock.Now,
	})
	t.Cleanup(h.manager.Close)

	return h
}

func (h *sessionHarness) readKeyframes(_ context.Context, input *os.File, _ string) ([]float64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.reads++

	if input == nil {
		return nil, errors.New("no input")
	}

	return h.keyframes, h.keysErr
}

func (h *sessionHarness) setKeyframes(keyframes []float64, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.keyframes = keyframes
	h.keysErr = err
}

func (h *sessionHarness) open() (*os.File, string, error) {
	file, err := os.Open(h.item)

	return file, h.item, err
}

func remuxPlay() grant.Play {
	return grant.Play{
		Mode:    grant.ModeRemux,
		Segment: grant.SegmentTS,
		Video:   grant.PlayVideo{Codec: grant.VideoCopy},
		Audio: grant.PlayAudio{
			Index:    1,
			Codec:    grant.AudioAAC,
			Channels: 2,
			Kbps:     192,
		},
	}
}

func transcodePlay() grant.Play {
	play := remuxPlay()
	play.Mode = grant.ModeTranscode
	play.Video = grant.PlayVideo{
		Codec:  grant.VideoH264,
		Height: 720,
		Kbps:   3600,
	}

	return play
}

func (h *sessionHarness) openSession(play grant.Play) *Session {
	h.t.Helper()

	session, err := h.tryOpen(play)
	if err != nil {
		h.t.Fatalf("Open: %v", err)
	}

	return session
}

func (h *sessionHarness) tryOpen(play grant.Play) (*Session, error) {
	facts := uhdHDR10()

	return h.manager.Open(h.t.Context(), Params{
		Play:    play,
		Facts:   &facts,
		Open:    h.open,
		Expires: h.clock.Now().Add(6 * time.Hour),
	})
}

// segment requests n on its own goroutine; the answer arrives on the
// returned channel.
type answer struct {
	body string
	err  error
}

func request(ctx context.Context, fetch func(context.Context) (*os.File, error)) <-chan answer {
	answers := make(chan answer, 1)

	go func() {
		file, err := fetch(ctx)
		if err != nil {
			answers <- answer{err: err}

			return
		}
		defer file.Close()

		body, err := io.ReadAll(file)
		answers <- answer{body: string(body), err: err}
	}()

	return answers
}

func segmentOf(session *Session, n int) func(context.Context) (*os.File, error) {
	return func(ctx context.Context) (*os.File, error) {
		return session.Segment(ctx, n)
	}
}

func await(t *testing.T, answers <-chan answer) answer {
	t.Helper()

	select {
	case got := <-answers:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("the request never answered")

		return answer{}
	}
}

func assertPending(t *testing.T, answers <-chan answer) {
	t.Helper()

	select {
	case got := <-answers:
		t.Fatalf("answered %+v before the segment was complete", got)
	case <-time.After(3 * pollEvery):
	}
}

func TestASegmentIsServedOnceTheNextExists(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())

	// 1. The first request starts ffmpeg at segment 0 on the item's fd.
	answers := request(t.Context(), segmentOf(session, 0))
	run := h.ffmpeg.next(t)

	if run.start != 0 || run.input == nil {
		t.Fatalf("run start %d input %v, want 0 and the item file", run.start, run.input)
	}

	if runtime.GOOS != "windows" && !slices.Contains(run.args, UnixInput) {
		t.Fatalf("args %q do not read %s", run.args, UnixInput)
	}

	if at := slices.Index(run.args, "-protocol_whitelist"); at < 0 || run.args[at+1] != "file,pipe" {
		t.Fatalf("args %q lack -protocol_whitelist file,pipe", run.args)
	}

	if want := filepath.Join(h.cache, "hls"); filepath.Dir(run.dir) != want {
		t.Fatalf("session dir %s is not below %s", run.dir, want)
	}

	// 2. 0.ts alone may still be written; 1.ts proves it complete.
	run.write(t, "0.ts", "segment zero")
	assertPending(t, answers)

	run.write(t, "1.ts", "segment one, partial")

	if got := await(t, answers); got.err != nil || got.body != "segment zero" {
		t.Fatalf("segment 0 = %+v, want its bytes", got)
	}
}

func TestTheLastSegmentIsServedOnceFFmpegExits(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())
	last := session.timeline.Count() - 1

	answers := request(t.Context(), segmentOf(session, last))
	run := h.ffmpeg.next(t)
	run.write(t, strconv.Itoa(last)+".ts", "the end")
	assertPending(t, answers)

	run.exit(nil)

	if got := await(t, answers); got.err != nil || got.body != "the end" {
		t.Fatalf("last segment = %+v, want its bytes", got)
	}

	if _, err := session.Segment(t.Context(), last+1); !errors.Is(err, ErrNoSegment) {
		t.Fatalf("segment past the end error = %v, want ErrNoSegment", err)
	}
}

func TestARequestFarAheadRestartsFFmpegThere(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())

	first0 := request(t.Context(), segmentOf(session, 0))
	first := h.ffmpeg.next(t)

	for n := range 4 {
		first.write(t, strconv.Itoa(n)+".ts", strconv.Itoa(n))
	}

	await(t, first0)

	// 1. Within four segments of the encoder (at 3): wait, no restart. The
	// player drops that request when it seeks, as a real one does.
	nearCtx, dropNear := context.WithCancel(t.Context())
	near := request(nearCtx, segmentOf(session, 7))
	assertPending(t, near)

	if h.ffmpeg.count() != 1 {
		t.Fatalf("a request 4 ahead started %d runs, want 1", h.ffmpeg.count())
	}

	dropNear()

	if got := await(t, near); !errors.Is(got.err, context.Canceled) {
		t.Fatalf("dropped request = %+v, want context.Canceled", got)
	}

	// 2. Further ahead: the run is killed and a new one starts there.
	far := request(t.Context(), segmentOf(session, 12))
	second := h.ffmpeg.next(t)

	if !first.wasKilled() || second.start != 12 {
		t.Fatalf("first killed %v, second start %d; want a kill and start 12", first.wasKilled(), second.start)
	}

	second.write(t, "12.ts", "twelve")
	second.write(t, "13.ts", "thirteen")

	if got := await(t, far); got.body != "twelve" {
		t.Fatalf("segment 12 = %+v", got)
	}

	// 3. A complete segment of the earlier run is served without a restart.
	if got := await(t, request(t.Context(), segmentOf(session, 2))); got.body != "2" {
		t.Fatalf("segment 2 = %+v, want the earlier run's bytes", got)
	}

	if h.ffmpeg.count() != 2 {
		t.Fatalf("runs = %d, want 2", h.ffmpeg.count())
	}

	// 4. Behind the new run and missing: restart there.
	_ = request(t.Context(), segmentOf(session, 5))
	if third := h.ffmpeg.next(t); third.start != 5 || !second.wasKilled() {
		t.Fatalf("third start %d, second killed %v; want 5 and a kill", third.start, second.wasKilled())
	}
}

// TestASegmentGoneAfterACleanEndRestartsTheRun covers a run that wrote to the
// end: a segment it wrote and an idle stop or a trim then removed is
// written again, never answered 404.
func TestASegmentGoneAfterACleanEndRestartsTheRun(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())
	last := session.timeline.Count() - 1

	// 1. A run from near the end writes the last two segments and exits.
	answers := request(t.Context(), segmentOf(session, last-1))
	first := h.ffmpeg.next(t)
	first.write(t, strconv.Itoa(last-1)+".ts", "a")
	first.write(t, strconv.Itoa(last)+".ts", "b")
	first.exit(nil)
	await(t, answers)

	// 2. The idle stop removes the directory.
	h.clock.advance(IdleAfter)
	h.manager.sweep()

	// 3. The last segment is written again by a new run there.
	answers = request(t.Context(), segmentOf(session, last))
	second := h.ffmpeg.next(t)

	if second.start != last {
		t.Fatalf("restart at %d, want %d", second.start, last)
	}

	second.write(t, strconv.Itoa(last)+".ts", "b again")
	second.exit(nil)

	if got := await(t, answers); got.err != nil || got.body != "b again" {
		t.Fatalf("last segment = %+v, want it written again", got)
	}

	// 4. A run of its own that ends cleanly without n is ErrNoSegment.
	answers = request(t.Context(), segmentOf(session, 3))
	third := h.ffmpeg.next(t)
	third.exit(nil)

	if got := await(t, answers); !errors.Is(got.err, ErrNoSegment) {
		t.Fatalf("segment its run never wrote = %+v, want ErrNoSegment", got)
	}
}

// TestATrimmedSegmentBehindTheEncoderRestartsTheRun covers a request for a
// segment the live run already wrote and a trim deleted: waiting would never
// end, so the run restarts there.
func TestATrimmedSegmentBehindTheEncoderRestartsTheRun(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())

	_ = request(t.Context(), segmentOf(session, 0))
	run := h.ffmpeg.next(t)

	for n := range 32 {
		run.write(t, strconv.Itoa(n)+".ts", "x")
	}

	// 1. Playing at 30 trims everything before 10.
	if got := await(t, request(t.Context(), segmentOf(session, 30))); got.err != nil {
		t.Fatalf("segment 30: %v", got.err)
	}

	// 2. A rewind to 3, gone from disk and below the frontier, restarts.
	answers := request(t.Context(), segmentOf(session, 3))
	restarted := h.ffmpeg.next(t)

	if restarted.start != 3 || !run.wasKilled() {
		t.Fatalf("restart at %d, first killed %v; want 3 and a kill", restarted.start, run.wasKilled())
	}

	restarted.write(t, "3.ts", "three")
	restarted.write(t, "4.ts", "four")

	if got := await(t, answers); got.body != "three" {
		t.Fatalf("segment 3 = %+v, want the new run's bytes", got)
	}
}

func TestARemuxCutsWhereTheSourceHasKeyframes(t *testing.T) {
	h := newSessionHarness(t)
	h.setKeyframes(keyframesEvery(0, 10, uhdHDR10().Duration), nil)

	session := h.openSession(remuxPlay())

	// 1. The playlist lists the 10 s GOPs, read once at Open.
	if got := strings.Count(session.Media(), "#EXTINF:10.000000,"); got != 726 || h.reads != 1 {
		t.Fatalf("playlist has %d 10 s segments after %d reads, want 726 after 1", got, h.reads)
	}

	// 2. A restart seeks to its keyframe and cuts on the rest.
	_ = request(t.Context(), segmentOf(session, 12))
	run := h.ffmpeg.next(t)

	assertBeforeInput(t, run.args, "-ss", "119.999")
	assertSeq(t, run.args, "-f", "segment")
	assertSeq(t, run.args, "-segment_start_number", "12")

	// 3. An encode reads no keyframes.
	transcoding := newSessionHarness(t, x264)
	transcoding.openSession(transcodePlay())

	if transcoding.reads != 0 {
		t.Fatalf("a transcode read keyframes %d times", transcoding.reads)
	}
}

func TestARemuxWithoutKeyframesIsRefused(t *testing.T) {
	h := newSessionHarness(t)

	for name, keyframes := range map[string]struct {
		keys []float64
		err  error
	}{
		"ffprobe failed":   {nil, errors.New("exit status 1")},
		"no keyframe read": {[]float64{}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			h.setKeyframes(keyframes.keys, keyframes.err)

			if _, err := h.tryOpen(remuxPlay()); !errors.Is(err, ErrUnknownFacts) {
				t.Fatalf("Open = %v, want ErrUnknownFacts", err)
			}
		})
	}
}

func TestTheManagerEmptiesItsCacheWhenCreated(t *testing.T) {
	cache := t.TempDir()
	orphan := filepath.Join(cache, "hls", "a-crashed-session", "7.ts")

	if err := os.MkdirAll(filepath.Dir(orphan), 0o700); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(orphan, []byte("left by a crash"), 0o600); err != nil {
		t.Fatal(err)
	}

	manager := NewManager(Config{
		CacheRoot: cache,
		Start:     newFakeFFmpeg().start,
	})
	t.Cleanup(manager.Close)

	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("orphan after NewManager: %v, want it removed", err)
	}
}

func TestEverySessionTogetherIsCapped(t *testing.T) {
	h := newSessionHarness(t)
	h.manager.maxTotalBytes = 2000

	small := h.openSession(remuxPlay())
	large := h.openSession(remuxPlay())

	runs := map[*Session]*fakeRun{}

	for session, size := range map[*Session]int{small: 100, large: 400} {
		answers := request(t.Context(), segmentOf(session, 0))
		run := h.ffmpeg.next(t)

		for n := range 4 {
			run.write(t, strconv.Itoa(n)+".ts", string(make([]byte, size)))
		}

		await(t, answers)
		runs[session] = run
	}

	// 1. Under the cap (400 + 1600 bytes): nothing stops.
	h.manager.sweep()

	if runs[small].wasKilled() || runs[large].wasKilled() {
		t.Fatal("a run under the total cap was stopped")
	}

	// 2. Over it, the largest session sheds what is ahead of its playhead.
	runs[large].write(t, "4.ts", string(make([]byte, 400)))
	h.manager.sweep()

	if !runs[large].wasKilled() || runs[small].wasKilled() {
		t.Fatalf("killed large %v small %v, want the large one only",
			runs[large].wasKilled(), runs[small].wasKilled())
	}

	for n, want := range map[int]bool{0: true, 1: false, 4: false} {
		_, err := os.Stat(filepath.Join(runs[large].dir, strconv.Itoa(n)+".ts"))
		if kept := err == nil; kept != want {
			t.Fatalf("large segment %d kept = %v, want %v", n, kept, want)
		}
	}
}

func TestStderrTailKeepsTheLastLinesWithoutPaths(t *testing.T) {
	tail := newStderrTail()

	_, _ = tail.Write([]byte("line one\nline two\n[in#0] Error opening input /srv/media/Some.Movie.mkv\n"))
	_, _ = tail.Write([]byte("Conversion failed!\nline five\nlast, unterminated"))

	got := tail.suffix()

	if strings.Contains(got, "/srv") || strings.Contains(got, "line one") {
		t.Fatalf("suffix = %q, want the last lines without paths", got)
	}

	want := ": line two | [in#0] Error opening input <path> | Conversion failed! | line five | last, unterminated"
	if !strings.Contains(got, "<path>") || got != want {
		t.Fatalf("suffix = %q, want %q", got, want)
	}

	if newStderrTail().suffix() != "" {
		t.Fatal("an empty stderr has a suffix")
	}
}

func TestAKilledRunsLastSegmentIsDropped(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())

	_ = request(t.Context(), segmentOf(session, 0))
	first := h.ffmpeg.next(t)
	first.write(t, "0.ts", "0")
	first.write(t, "1.ts", "partial")

	_ = request(t.Context(), segmentOf(session, 6))
	h.ffmpeg.next(t)

	if _, err := os.Stat(filepath.Join(first.dir, "1.ts")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the killed run's partial 1.ts is still there: %v", err)
	}

	if _, err := os.Stat(filepath.Join(first.dir, "0.ts")); err != nil {
		t.Fatalf("the complete 0.ts went: %v", err)
	}
}

func TestAFailedRunAnswersErrFailed(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())

	answers := request(t.Context(), segmentOf(session, 3))
	h.ffmpeg.next(t).exit(errors.New("exit status 1"))

	if got := await(t, answers); !errors.Is(got.err, ErrFailed) {
		t.Fatalf("error = %v, want ErrFailed", got.err)
	}
}

func TestAnIdleSessionIsKilledAndItsDirRemoved(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())

	answers := request(t.Context(), segmentOf(session, 0))
	run := h.ffmpeg.next(t)
	run.write(t, "0.ts", "0")
	run.write(t, "1.ts", "1")
	await(t, answers)

	// 1. Just under a minute: still running.
	h.clock.advance(IdleAfter - time.Second)
	h.manager.sweep()

	if run.wasKilled() {
		t.Fatal("killed before a minute without a request")
	}

	// 2. A minute: killed, segments gone.
	h.clock.advance(time.Second)
	h.manager.sweep()

	if !run.wasKilled() {
		t.Fatal("still running after a minute without a request")
	}

	if _, err := os.Stat(run.dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("session dir after idle: %v, want it removed", err)
	}

	// 3. The session itself lives on: the next request starts a new run.
	_ = request(t.Context(), segmentOf(session, 2))
	if again := h.ffmpeg.next(t); again.start != 2 {
		t.Fatalf("restart after idle at %d, want 2", again.start)
	}
}

func TestCloseAndExpiryKillTheRun(t *testing.T) {
	h := newSessionHarness(t)

	closed := h.openSession(remuxPlay())
	_ = request(t.Context(), segmentOf(closed, 0))
	first := h.ffmpeg.next(t)

	closed.Close()

	if !first.wasKilled() {
		t.Fatal("Close left ffmpeg running")
	}

	if _, err := closed.Segment(t.Context(), 0); !errors.Is(err, ErrEnded) {
		t.Fatalf("Segment after Close = %v, want ErrEnded", err)
	}

	expiring := h.openSession(remuxPlay())
	_ = request(t.Context(), segmentOf(expiring, 0))
	second := h.ffmpeg.next(t)

	// Requests keep it from idling; the expiry ends it anyway.
	for range 6 * 60 {
		h.clock.advance(time.Minute)

		if second.wasKilled() {
			break
		}

		_ = request(t.Context(), segmentOf(expiring, 0))
		h.manager.sweep()
	}

	if !second.wasKilled() {
		t.Fatal("the session outlived its expiry")
	}
}

func TestManagerCloseKillsEveryRun(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())

	_ = request(t.Context(), segmentOf(session, 0))
	run := h.ffmpeg.next(t)

	h.manager.Close()

	if !run.wasKilled() {
		t.Fatal("Manager.Close left ffmpeg running")
	}

	if _, err := h.tryOpen(remuxPlay()); !errors.Is(err, ErrEnded) {
		t.Fatalf("Open after Close = %v, want ErrEnded", err)
	}
}

func TestVideoTranscodesAreCappedByTheSlots(t *testing.T) {
	h := newSessionHarness(t, videotoolbox)
	h.manager.slots = 2

	first := h.openSession(transcodePlay())
	h.openSession(transcodePlay())

	if _, err := h.tryOpen(transcodePlay()); !errors.Is(err, ErrBusy) {
		t.Fatalf("third transcode = %v, want ErrBusy", err)
	}

	// A remux takes no slot.
	h.openSession(remuxPlay())

	// Closing one frees its slot.
	first.Close()
	h.openSession(transcodePlay())
}

func TestATakenSlotCountsAgainstTheSameCapAsTranscodes(t *testing.T) {
	h := newSessionHarness(t, videotoolbox)
	h.manager.slots = 2

	for range 2 {
		if _, ok := h.manager.TakeSlot(); !ok {
			t.Fatal("TakeSlot with a free slot = false, want true")
		}
	}

	if _, ok := h.manager.TakeSlot(); ok {
		t.Fatal("third TakeSlot on two slots = true, want false")
	}

	if _, err := h.tryOpen(transcodePlay()); !errors.Is(err, ErrBusy) {
		t.Fatalf("transcode with every slot taken = %v, want ErrBusy", err)
	}

	// A remux takes no slot.
	h.openSession(remuxPlay())
}

func TestReleasingATakenSlotTwiceFreesOneSlotOnly(t *testing.T) {
	h := newSessionHarness(t, videotoolbox)
	h.manager.slots = 2

	release, ok := h.manager.TakeSlot()
	if !ok {
		t.Fatal("first TakeSlot = false, want true")
	}

	if _, ok := h.manager.TakeSlot(); !ok {
		t.Fatal("second TakeSlot = false, want true")
	}

	release()
	release()

	if _, ok := h.manager.TakeSlot(); !ok {
		t.Fatal("TakeSlot after one release = false, want true")
	}

	if _, ok := h.manager.TakeSlot(); ok {
		t.Fatal("TakeSlot after a double release freed two slots, want one")
	}
}

func TestATranscodeStartsOnceATakenSlotIsReleased(t *testing.T) {
	h := newSessionHarness(t, x264)

	release, ok := h.manager.TakeSlot()
	if !ok {
		t.Fatal("TakeSlot = false, want true")
	}

	if _, err := h.tryOpen(transcodePlay()); !errors.Is(err, ErrBusy) {
		t.Fatalf("transcode on a taken slot = %v, want ErrBusy", err)
	}

	release()

	h.openSession(transcodePlay())
}

func TestNoSlotCanBeTakenAfterClose(t *testing.T) {
	h := newSessionHarness(t, videotoolbox)

	h.manager.Close()

	if _, ok := h.manager.TakeSlot(); ok {
		t.Fatal("TakeSlot after Close = true, want false")
	}
}

func TestReleasingATakenSlotAfterCloseIsHarmless(t *testing.T) {
	h := newSessionHarness(t, videotoolbox)

	release, ok := h.manager.TakeSlot()
	if !ok {
		t.Fatal("TakeSlot = false, want true")
	}

	h.manager.Close()
	release()
	release()

	h.manager.mu.Lock()
	used := h.manager.used
	h.manager.mu.Unlock()

	if used != 0 {
		t.Fatalf("used after release past Close = %d, want 0", used)
	}
}

func TestSlotsFollowTheMeasuredEncoders(t *testing.T) {
	cases := []struct {
		name     string
		encoders []capability.Encoder
		want     int
	}{
		{"a hardware encoder", []capability.Encoder{videotoolbox, x264}, 3},
		{"software only", []capability.Encoder{x264}, 1},
		{"no encoder", nil, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newSessionHarness(t, tc.encoders...)

			if h.manager.slots != tc.want {
				t.Fatalf("slots = %d, want %d", h.manager.slots, tc.want)
			}
		})
	}

	h := newSessionHarness(t)
	if _, err := h.tryOpen(transcodePlay()); !errors.Is(err, ErrBusy) && !errors.Is(err, ErrNoEncoder) {
		t.Fatalf("transcode without an encoder = %v, want a refusal", err)
	}

	h.openSession(remuxPlay())
}

func TestAnIdleTranscodeGivesBackItsSlot(t *testing.T) {
	h := newSessionHarness(t, x264)

	idle := h.openSession(transcodePlay())

	if _, err := h.tryOpen(transcodePlay()); !errors.Is(err, ErrBusy) {
		t.Fatalf("second transcode on one slot = %v, want ErrBusy", err)
	}

	h.clock.advance(IdleAfter)
	h.manager.sweep()

	h.openSession(transcodePlay())

	// The idle one has lost its slot: it is busy until one frees.
	if _, err := idle.Segment(t.Context(), 0); !errors.Is(err, ErrBusy) {
		t.Fatalf("resumed idle transcode = %v, want ErrBusy", err)
	}
}

func TestSegmentsFarBehindThePlayheadAreDeleted(t *testing.T) {
	h := newSessionHarness(t)
	session := h.openSession(remuxPlay())

	_ = request(t.Context(), segmentOf(session, 0))
	run := h.ffmpeg.next(t)

	for n := range 32 {
		run.write(t, strconv.Itoa(n)+".ts", "x")
	}

	if got := await(t, request(t.Context(), segmentOf(session, 30))); got.err != nil {
		t.Fatalf("segment 30: %v", got.err)
	}

	for n, want := range map[int]bool{9: false, 10: true, 31: true} {
		_, err := os.Stat(filepath.Join(run.dir, strconv.Itoa(n)+".ts"))
		if kept := err == nil; kept != want {
			t.Fatalf("segment %d kept = %v, want %v", n, kept, want)
		}
	}
}

func TestARunOverTheCacheCapIsStopped(t *testing.T) {
	h := newSessionHarness(t)
	h.manager.maxBytes = 1000
	session := h.openSession(remuxPlay())

	answers := request(t.Context(), segmentOf(session, 0))
	run := h.ffmpeg.next(t)
	run.write(t, "0.ts", "0")
	run.write(t, "1.ts", "1")
	await(t, answers)

	for n := 2; n < 6; n++ {
		run.write(t, strconv.Itoa(n)+".ts", string(make([]byte, 300)))
	}

	h.manager.sweep()

	if !run.wasKilled() {
		t.Fatal("a run past the cap still runs")
	}
}

func TestOpenRefusesWhatCannotPlay(t *testing.T) {
	h := newSessionHarness(t, x264)

	noAudio := remuxPlay()
	noAudio.Audio.Index = 9

	hevc := transcodePlay()
	hevc.Video.Codec = grant.VideoHEVC

	direct := remuxPlay()
	direct.Mode = grant.ModeDirect

	cases := map[string]struct {
		play  grant.Play
		facts *scan.Facts
		want  error
	}{
		"unknown facts":          {remuxPlay(), nil, ErrUnknownFacts},
		"no such audio stream":   {noAudio, new(uhdHDR10()), ErrInvalidSpec},
		"no encoder for hevc":    {hevc, new(uhdHDR10()), ErrNoEncoder},
		"direct plays no ffmpeg": {direct, new(uhdHDR10()), ErrInvalidSpec},
		"no duration": {remuxPlay(), func() *scan.Facts {
			facts := uhdHDR10()
			facts.Duration = 0

			return &facts
		}(), ErrUnknownFacts},
		"over 48 hours": {transcodePlay(), func() *scan.Facts {
			facts := uhdHDR10()
			facts.Duration = MaxDuration + 1

			return &facts
		}(), ErrUnknownFacts},
		"a transcode too slow for the frame rate": {transcodePlay(), func() *scan.Facts {
			facts := uhdHDR10()
			facts.FrameRate = 200

			return &facts
		}(), ErrNoEncoder},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := h.manager.Open(t.Context(), Params{
				Play:    tc.play,
				Facts:   tc.facts,
				Open:    h.open,
				Expires: h.clock.Now().Add(time.Hour),
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("Open = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestThePlayMapsOntoTheSpec(t *testing.T) {
	facts := uhdHDR10()

	// An audio-only conversion is a remux, whatever the mode says.
	audioOnly := remuxPlay()
	audioOnly.Mode = grant.ModeTranscode

	// AAC with 0 channels keeps the source layout.
	sourceLayout := remuxPlay()
	sourceLayout.Audio.Index = 2
	sourceLayout.Audio.Channels = 0

	cases := map[string]struct {
		play grant.Play
		want Spec
	}{
		"audio only": {audioOnly, remux()},
		"source layout": {sourceLayout, Spec{
			Mode:    ModeRemux,
			Segment: SegmentTS,
			Video:   VideoSpec{Codec: VideoCopy},
			Audio:   AudioSpec{Index: 2, Codec: AudioAAC, Channels: 6, Kbps: 192},
		}},
		"transcode": {transcodePlay(), transcode720p(VideoH264, SegmentTS)},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := specOf(tc.play, facts)
			if err != nil || got != tc.want {
				t.Fatalf("specOf = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func subtitleOf(session *Session, i int) func(context.Context) (*os.File, error) {
	return func(ctx context.Context) (*os.File, error) {
		return session.Subtitle(ctx, i)
	}
}

func TestEmbeddedTextSubtitlesAreExtractedInOneRun(t *testing.T) {
	h := newSessionHarness(t)

	play := remuxPlay()
	play.Subs = []int{4, 5, 3}
	session := h.openSession(play)

	// 1. The image subtitle (4) is not listed; the text ones are, in order.
	listed := session.Subtitles()
	if len(listed) != 2 || listed[0].Index != 5 || listed[1].Index != 3 {
		t.Fatalf("Subtitles = %+v, want streams 5 and 3", listed)
	}

	// 2. The first request extracts both in one run on the item fd.
	answers := request(t.Context(), subtitleOf(session, 1))
	run := h.ffmpeg.next(t)

	assertSeq(t, run.args, "-map", "0:5")
	assertSeq(t, run.args, "-map", "0:3")

	if len(run.outs) != 2 || run.input == nil {
		t.Fatalf("extraction outputs %q on input %v, want two on the item fd", run.outs, run.input)
	}

	for n, out := range run.outs {
		if err := os.WriteFile(out, []byte("WEBVTT "+strconv.Itoa(n)+"\n"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}

	// A second subtitle asked for meanwhile waits on the same run.
	other := request(t.Context(), subtitleOf(session, 0))

	assertPending(t, answers)
	run.exit(nil)

	if got := await(t, answers); got.err != nil || got.body != "WEBVTT 1\n" {
		t.Fatalf("subtitle 1 = %+v, want stream 3's file", got)
	}

	if got := await(t, other); got.err != nil || got.body != "WEBVTT 0\n" {
		t.Fatalf("subtitle 0 = %+v, want stream 5's file", got)
	}

	// 3. Later requests read the files without a second run.
	if got := await(t, request(t.Context(), subtitleOf(session, 0))); got.body != "WEBVTT 0\n" ||
		h.ffmpeg.count() != 1 {
		t.Fatalf("again = %+v after %d runs, want the same file and 1 run", got, h.ffmpeg.count())
	}

	if _, err := session.Subtitle(t.Context(), 2); !errors.Is(err, ErrNoSegment) {
		t.Fatalf("unlisted subtitle = %v, want ErrNoSegment", err)
	}
}

func TestTheSubtitleRunIsPartOfTheSession(t *testing.T) {
	h := newSessionHarness(t)

	play := remuxPlay()
	play.Subs = []int{3}
	session := h.openSession(play)

	ctx, hangUp := context.WithCancel(t.Context())
	waiting := request(ctx, subtitleOf(session, 0))
	extract := h.ffmpeg.next(t)

	hangUp()
	await(t, waiting)

	// 1. An idle stop kills it with the session's files.
	h.clock.advance(IdleAfter)
	h.manager.sweep()

	if !extract.wasKilled() {
		t.Fatal("an idle stop left the subtitle run going")
	}

	// 2. The next request extracts again; closing the session kills it.
	_ = request(t.Context(), subtitleOf(session, 0))
	again := h.ffmpeg.next(t)

	session.Close()

	if !again.wasKilled() {
		t.Fatal("Close left the subtitle run going")
	}
}

func TestAFailedSubtitleRunAnswersWithFFmpegsReason(t *testing.T) {
	h := newSessionHarness(t)

	play := remuxPlay()
	play.Subs = []int{3}
	session := h.openSession(play)

	answers := request(t.Context(), subtitleOf(session, 0))
	h.ffmpeg.next(t).exit(errors.New("exit status 1: Invalid data found"))

	got := await(t, answers)
	if !errors.Is(got.err, ErrFailed) || !strings.Contains(got.err.Error(), "Invalid data found") {
		t.Fatalf("error = %v, want ErrFailed with ffmpeg's reason", got.err)
	}
}

func TestFMP4InitIsServedOnceTheFirstSegmentIsComplete(t *testing.T) {
	h := newSessionHarness(t)

	play := remuxPlay()
	play.Segment = grant.SegmentFMP4
	session := h.openSession(play)

	answers := request(t.Context(), session.Init)
	run := h.ffmpeg.next(t)
	run.write(t, InitName, "moov")
	run.write(t, "0.m4s", "0")
	assertPending(t, answers)

	run.write(t, "1.m4s", "1")

	if got := await(t, answers); got.err != nil || got.body != "moov" {
		t.Fatalf("init = %+v, want its bytes", got)
	}

	ts := h.openSession(remuxPlay())
	if _, err := ts.Init(t.Context()); !errors.Is(err, ErrNoSegment) {
		t.Fatalf("init of a ts session = %v, want ErrNoSegment", err)
	}
}

// TestRealFFmpegWritesAPlayableSegment runs the real ffmpeg on a generated
// 5 s clip handed over as fd 3.
func TestRealFFmpegWritesAPlayableSegment(t *testing.T) {
	ffmpeg, ffprobe := realTools(t)

	// 1. A 5 s h264 + aac clip.
	clip := generateClip(t, ffmpeg, 25, 5, "-g", "25")

	// 2. A remux session on the real Starter and keyframe reader.
	session := openReal(t, remuxPlay(), realFacts(5, 25), clip)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	segment, err := session.Segment(ctx, 0)
	if err != nil {
		t.Fatalf("Segment(0): %v", err)
	}
	defer segment.Close()

	// 3. ffprobe reads a video and an audio stream out of it.
	probe := exec.CommandContext(ctx, ffprobe,
		"-v", "error",
		"-show_entries", "stream=codec_type",
		"-of", "csv=p=0",
		segment.Name(),
	)

	out, err := probe.Output()
	if err != nil {
		t.Fatalf("ffprobe seg/0.ts: %v", err)
	}

	if got := string(out); got != "video\naudio\n" {
		t.Fatalf("seg/0.ts streams = %q, want video and audio", got)
	}
}

// realTools finds ffmpeg and ffprobe, skipping in -short, on Windows (fd
// input is Unix only) and without them.
func realTools(t *testing.T) (string, string) {
	t.Helper()

	if testing.Short() {
		t.Skip("runs the real ffmpeg")
	}

	if runtime.GOOS == "windows" {
		t.Skip("fd input is Unix only")
	}

	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("no ffmpeg on PATH")
	}

	ffprobe, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("no ffprobe on PATH")
	}

	return ffmpeg, ffprobe
}

// generateClip encodes a 360p h264 + aac matroska clip of seconds at rate
// (an ffmpeg rate, e.g. "24000/1001") with the extra libx264 options.
func generateClip(t *testing.T, ffmpeg string, rate any, seconds int, x264Options ...string) string {
	t.Helper()

	clip := filepath.Join(t.TempDir(), itemName)
	args := slices.Concat([]string{
		"-hide_banner", "-nostdin", "-y", "-loglevel", "error",
		"-f", "lavfi", "-i", fmt.Sprintf("testsrc2=size=640x360:rate=%v:duration=%d", rate, seconds),
		"-f", "lavfi", "-i", fmt.Sprintf("sine=frequency=440:duration=%d", seconds),
		"-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
	}, x264Options, []string{
		"-c:a", "aac",
		"-f", "matroska", clip,
	})

	if out, err := exec.CommandContext(t.Context(), ffmpeg, args...).CombinedOutput(); err != nil {
		t.Fatalf("generate the clip: %v\n%s", err, out)
	}

	return clip
}

func realFacts(duration, frameRate float64) scan.Facts {
	return scan.Facts{
		Duration:   duration,
		VideoCodec: "h264",
		Width:      640,
		Height:     360,
		FrameRate:  frameRate,
		AudioStreams: []scan.AudioStream{
			{Index: 1, Codec: "aac", Channels: 1},
		},
	}
}

// openReal opens a session for clip on the real ffmpeg, ffprobe and clock.
func openReal(t *testing.T, play grant.Play, facts scan.Facts, clip string, encoders ...capability.Encoder) *Session {
	t.Helper()

	manager := NewManager(Config{
		Encoders:  encoders,
		CacheRoot: t.TempDir(),
	})
	t.Cleanup(manager.Close)

	session, err := manager.Open(t.Context(), Params{
		Play:  play,
		Facts: &facts,
		Open: func() (*os.File, string, error) {
			file, err := os.Open(clip)

			return file, clip, err
		},
		Expires: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	return session
}

// probeSegment is a segment's video packet count and video start time;
// init is prepended for fMP4.
func probeSegment(t *testing.T, ffprobe string, segment *os.File, init []byte) (int, float64) {
	t.Helper()

	path := segment.Name()

	if init != nil {
		body, err := io.ReadAll(segment)
		if err != nil {
			t.Fatalf("read segment: %v", err)
		}

		path = filepath.Join(t.TempDir(), "joined.mp4")
		if err := os.WriteFile(path, append(slices.Clone(init), body...), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}

	out, err := exec.CommandContext(t.Context(), ffprobe,
		"-v", "error",
		"-select_streams", "v:0",
		"-count_packets",
		"-show_entries", "stream=nb_read_packets,start_time",
		"-of", "csv=p=0",
		path,
	).Output()
	if err != nil {
		t.Fatalf("ffprobe %s: %v", path, err)
	}

	start, packets, ok := strings.Cut(strings.TrimSpace(string(out)), ",")
	if !ok {
		t.Fatalf("ffprobe output %q", out)
	}

	count, err := strconv.Atoi(packets)
	if err != nil {
		t.Fatalf("packets %q: %v", packets, err)
	}

	at, err := strconv.ParseFloat(start, 64)
	if err != nil {
		t.Fatalf("start %q: %v", start, err)
	}

	return count, at
}

func readAll(t *testing.T, file *os.File) []byte {
	t.Helper()
	defer file.Close()

	body, err := io.ReadAll(file)
	if err != nil {
		t.Fatalf("read: %v", err)
	}

	return body
}

// TestRealRemuxSegmentsMatchThePlaylist is the reviewer's reproduction: a
// 60 s clip keyed every 10 s. Its remux lists six 10 s segments, ffmpeg cuts
// exactly those six files, and a restart at segment 3 writes the same 3.
func TestRealRemuxSegmentsMatchThePlaylist(t *testing.T) {
	ffmpeg, ffprobe := realTools(t)

	clip := generateClip(t, ffmpeg, 24, 60, "-g", "240", "-keyint_min", "240", "-sc_threshold", "0")

	for _, segment := range []grant.Segment{grant.SegmentTS, grant.SegmentFMP4} {
		t.Run(string(segment), func(t *testing.T) {
			play := remuxPlay()
			play.Segment = segment

			// 1. The playlist lists the source's GOPs.
			first := openReal(t, play, realFacts(60, 24), clip)
			if got := strings.Count(first.Media(), "#EXTINF:10.000000,"); got != 6 ||
				!strings.Contains(first.Media(), "#EXT-X-TARGETDURATION:10\n") {
				t.Fatalf("media playlist =\n%s\nwant six 10 s segments", first.Media())
			}

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()

			var init []byte

			if segment == grant.SegmentFMP4 {
				file, err := first.Init(ctx)
				if err != nil {
					t.Fatalf("Init: %v", err)
				}

				init = readAll(t, file)
			}

			// 2. Every listed segment is 240 frames, opening 10 s after the last.
			starts := []float64{}

			for n := range 6 {
				file, err := first.Segment(ctx, n)
				if err != nil {
					t.Fatalf("Segment(%d): %v", n, err)
				}

				packets, start := probeSegment(t, ffprobe, file, init)
				_ = file.Close()

				if packets != 240 {
					t.Fatalf("segment %d has %d frames, want 240", n, packets)
				}

				if n > 0 && math.Abs(start-starts[n-1]-10) > 0.001 {
					t.Fatalf("segment %d starts at %.3f, want 10 s after %.3f", n, start, starts[n-1])
				}

				starts = append(starts, start)
			}

			if _, err := first.Segment(ctx, 6); !errors.Is(err, ErrNoSegment) {
				t.Fatalf("segment 6 = %v, want ErrNoSegment", err)
			}

			// 3. A run started at segment 3 writes the same segment 3.
			restart := openReal(t, play, realFacts(60, 24), clip)

			file, err := restart.Segment(ctx, 3)
			if err != nil {
				t.Fatalf("restart Segment(3): %v", err)
			}

			packets, start := probeSegment(t, ffprobe, file, init)
			_ = file.Close()

			if packets != 240 || math.Abs(start-starts[3]) > 0.001 {
				t.Fatalf("restarted segment 3 = %d frames at %.3f, want 240 at %.3f", packets, start, starts[3])
			}
		})
	}
}

// TestRealLibx264RestartKeepsSixSecondSegments restarts an encode at segment
// 2 of a 23.976 fps clip: with the keyframe grid counted from the first
// encoded frame, every segment of the run is 6 s, never one frame long.
func TestRealLibx264RestartKeepsSixSecondSegments(t *testing.T) {
	ffmpeg, ffprobe := realTools(t)

	clip := generateClip(t, ffmpeg, "24000/1001", 30, "-g", "48")
	play := transcodePlay()
	play.Video.Height = 360
	play.Video.Kbps = 800

	session := openReal(t, play, realFacts(30, 23.976), clip, x264)

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	for n := 2; n < 4; n++ {
		file, err := session.Segment(ctx, n)
		if err != nil {
			t.Fatalf("Segment(%d): %v", n, err)
		}

		packets, _ := probeSegment(t, ffprobe, file, nil)
		_ = file.Close()

		// 6 s at 23.976 fps is 143.86 frames.
		if packets != 143 && packets != 144 {
			t.Fatalf("segment %d has %d frames, want 6 s (143 or 144)", n, packets)
		}
	}
}

func TestRealKeyframeReaderReadsTheFD(t *testing.T) {
	ffmpeg, _ := realTools(t)

	clip := generateClip(t, ffmpeg, 24, 30, "-g", "240", "-keyint_min", "240", "-sc_threshold", "0")

	input, err := os.Open(clip)
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()

	got, err := readKeyframes(t.Context(), input, "/nonexistent/"+itemName)
	if err != nil {
		t.Fatalf("readKeyframes: %v", err)
	}

	if !slices.Equal(got, []float64{0, 10, 20}) {
		t.Fatalf("keyframes = %v, want 0, 10, 20", got)
	}
}

func TestRealFFmpegConvertsARecordedSegmentAndKeepsItsTimestamps(t *testing.T) {
	ffmpeg, ffprobe := realTools(t)

	// 1. A segment as a recording holds it: h264 with MP2 sound, 100 s into
	// its stream.
	segment, err := exec.CommandContext(t.Context(), ffmpeg, "-v", "error",
		"-f", "lavfi", "-i", "testsrc=size=160x90:rate=25", "-f", "lavfi", "-i", "sine=sample_rate=48000",
		"-t", "2", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "mp2",
		"-output_ts_offset", "100", "-f", "mpegts", "pipe:1").Output()
	if err != nil {
		t.Fatalf("generate the segment: %v", err)
	}

	args, err := SegmentArgs(
		VideoSpec{Codec: VideoCopy},
		scan.Facts{VideoCodec: "h264", AudioCodecs: []string{"mp2"}},
		capability.Encoder{},
	)
	if err != nil {
		t.Fatalf("SegmentArgs: %v", err)
	}

	convert := exec.CommandContext(t.Context(), ffmpeg, args...)
	convert.Stdin = bytes.NewReader(segment)

	converted, err := convert.Output()
	if err != nil {
		t.Fatalf("convert: %v", err)
	}

	// 2. A browser plays it, at the same place on the timeline.
	probe := exec.CommandContext(t.Context(), ffprobe, "-v", "error", "-f", "mpegts",
		"-show_entries", "stream=codec_name:format=start_time", "-of", "default=noprint_wrappers=1", "pipe:0")
	probe.Stdin = bytes.NewReader(converted)

	out, err := probe.Output()
	if err != nil {
		t.Fatalf("ffprobe: %v", err)
	}

	for _, want := range []string{"codec_name=h264", "codec_name=aac", "start_time=101."} {
		if !strings.Contains(string(out), want) {
			t.Errorf("the converted segment misses %q:\n%s", want, out)
		}
	}
}
