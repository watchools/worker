package recording

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/transcode"
)

const (
	workerID = "9d2f6c1e-4b7a-4c55-9e0d-2a8b3f71c6d4"
	folderID = "1f6a2c94-0b7e-4d35-9c81-a4e7d2b60f59"
	username = "viewer-name"
	password = "viewer-secret"
	// packetsPerSegment is how many TS packets the fake ffmpeg puts in one.
	packetsPerSegment = 8
)

// syncBuffer is a log sink safe to read while the recorder writes.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// provider is a fake IPTV panel whose live stream numbers its packets, so a
// reader can tell where in the stream it is.
type provider struct {
	url string

	mu sync.Mutex
	// status, when set, answers every stream request.
	status  int
	opened  int
	open    int
	maxOpen int
	next    uint32
	// first is how many packets a stream opens with.
	first int
	// list is the M3U playlist, asked for as listAgent.
	list      string
	listAgent string
	// cut ends the streams open now.
	cut chan struct{}
}

func newProvider(t *testing.T) *provider {
	t.Helper()

	p := &provider{cut: make(chan struct{}), first: 400}
	server := httptest.NewServer(p)
	t.Cleanup(server.Close)
	p.url = server.URL

	return p
}

func packet(n uint32) []byte {
	raw := make([]byte, 188)
	raw[0] = 0x47
	copy(raw[4:], fmt.Sprintf("%010d", n))

	return raw
}

// appHash is the app's hash52, for an address the test does not know ahead.
func appHash(text string) uint64 {
	sum := fnv.New64a()
	_, _ = sum.Write([]byte(text))

	return sum.Sum64() & (1<<52 - 1)
}

func (p *provider) playlist(list string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.list = list
}

func (p *provider) agent() string {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.listAgent
}

func (p *provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()

	if r.URL.Path == "/get.m3u" {
		list := p.list
		p.listAgent = r.UserAgent()
		p.mu.Unlock()

		_, _ = io.WriteString(w, list)

		return
	}

	status, cut := p.status, p.cut

	if status == 0 && !strings.HasSuffix(r.URL.Path, ".ts") && !strings.HasSuffix(r.URL.Path, ".php") {
		status = http.StatusNotFound
	}

	p.opened++

	if status == 0 {
		p.open++
		p.maxOpen = max(p.maxOpen, p.open)
	}

	p.mu.Unlock()

	if status != 0 {
		w.WriteHeader(status)

		return
	}

	defer func() {
		p.mu.Lock()
		defer p.mu.Unlock()

		p.open--
	}()

	w.Header().Set("Content-Type", "video/mp2t")

	// The first write is large enough for the worker's head check.
	p.mu.Lock()
	first := p.first
	p.mu.Unlock()

	for burst := first; ; burst = 2 {
		var chunk []byte

		p.mu.Lock()

		for range burst {
			chunk = append(chunk, packet(p.next)...)
			p.next++
		}

		p.mu.Unlock()

		if _, err := w.Write(chunk); err != nil {
			return
		}

		_ = http.NewResponseController(w).Flush()

		select {
		case <-r.Context().Done():
			return
		case <-cut:
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (p *provider) cutStreams() {
	p.mu.Lock()
	defer p.mu.Unlock()

	close(p.cut)
	p.cut = make(chan struct{})
}

func (p *provider) answer(status int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.status = status
}

func (p *provider) counts() (opened, open, maxOpen int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.opened, p.open, p.maxOpen
}

// fakeProcess is a fake ffmpeg run.
type fakeProcess struct {
	done  chan struct{}
	stdin *os.File
}

func (f *fakeProcess) Done() <-chan struct{} { return f.done }
func (f *fakeProcess) Err() error            { return nil }

func (f *fakeProcess) Kill() {
	_ = f.stdin.Close()
	<-f.done
}

// fakeSegmenter cuts its stdin into segments of packetsPerSegment packets,
// each one second long, listing them as ffmpeg does.
func fakeSegmenter(args []string, stdin *os.File) (transcode.Process, error) {
	dir := filepath.Dir(args[len(args)-1])
	process := &fakeProcess{done: make(chan struct{}), stdin: stdin}

	go func() {
		defer close(process.done)
		defer stdin.Close()

		list := "#EXTM3U\n"
		chunk := make([]byte, 188*packetsPerSegment)

		for i := 0; ; i++ {
			n, err := io.ReadFull(stdin, chunk)
			if n > 0 {
				_ = os.WriteFile(filepath.Join(dir, strconv.Itoa(i)+".ts"), chunk[:n], 0o600)
				list += "#EXTINF:1.000000,\n" + strconv.Itoa(i) + ".ts\n"
				writeList(dir, list)
			}

			if err != nil {
				writeList(dir, list+"#EXT-X-ENDLIST\n")

				return
			}
		}
	}()

	return process, nil
}

func writeList(dir, list string) {
	path := filepath.Join(dir, transcode.PlaylistName)
	_ = os.WriteFile(path+".tmp", []byte(list), 0o600)
	_ = os.Rename(path+".tmp", path)
}

// fakeAssembler joins the listed segments byte for byte.
func fakeAssembler(list, out string) error {
	raw, err := os.ReadFile(list)
	if err != nil {
		return err
	}

	var whole []byte

	for line := range strings.Lines(string(raw)) {
		name := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(line), "file '"), "'")

		segment, err := os.ReadFile(filepath.Join(filepath.Dir(list), name))
		if err != nil {
			return err
		}

		whole = append(whole, segment...)
	}

	return os.WriteFile(out, whole, 0o600)
}

// harness is a recorder on a real relay, between a fake cloud and a fake
// provider.
type harness struct {
	t        *testing.T
	provider *provider
	dir      string
	stateDir string
	logs     *syncBuffer
	key      ed25519.PrivateKey
	relay    *relay.Relay
	// lan is the origin of the relay's routes, as a viewer reaches them.
	lan string

	mu sync.Mutex
	// kind and username answer /relay-credentials; grantStatus, when set,
	// refuses every grant request.
	grantStatus int
	grants      int
	free        uint64

	reportStatus int
	refused      int
	reports      []cloud.RecordingReport
	indexed      int
	playing      bool
	// audio is the codec the channel's probe finds.
	audio string
	// misses is how many lookups answer no recording, as one asked for just
	// before it was published.
	misses int
	// m3u makes the source an M3U one.
	m3u bool

	recorder *Recorder
	stop     func()
}

func newHarness(t *testing.T) *harness {
	t.Helper()

	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	resolved, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	h := &harness{
		t:        t,
		provider: newProvider(t),
		dir:      resolved,
		stateDir: t.TempDir(),
		logs:     &syncBuffer{},
		key:      private,
		free:     1 << 50,
		audio:    "aac",
	}

	keys := []state.CloudKey{{Kid: "k1", Pub: base64.RawURLEncoding.EncodeToString(public)}}
	h.relay = relay.New(relay.Config{
		Verifier:   grant.NewVerifier(workerID, func() []state.CloudKey { return keys }, time.Now),
		Policy:     relay.Policy{AllowLAN: true},
		Logger:     log.New(h.logs, "", 0),
		Recordings: h,
		Live: relay.NewLive(relay.LiveConfig{
			Policy:     relay.Policy{AllowLAN: true},
			CacheRoot:  t.TempDir(),
			Logger:     log.New(h.logs, "", 0),
			Recordings: h,
			Start:      fakeSegmenter,
			Probe: func(context.Context, []byte) (scan.Facts, error) {
				h.mu.Lock()
				defer h.mu.Unlock()

				return scan.Facts{VideoCodec: "h264", AudioCodecs: []string{h.audio}}, nil
			},
			Convert: func(_ context.Context, args []string, segment io.Reader) ([]byte, error) {
				raw, err := io.ReadAll(segment)

				return append([]byte(strings.Join(args, " ")+"\n"), raw...), err
			},
		}),
		Credentials: func(context.Context, string) (relay.CloudCredential, error) {
			h.mu.Lock()
			defer h.mu.Unlock()

			if h.m3u {
				return relay.CloudCredential{
					Credential: relay.Credential{
						Kind:        relay.SourceM3U,
						PlaylistURL: h.provider.url + "/get.m3u",
					},
					UserAgent:      userAgent,
					MaxConnections: 1,
				}, nil
			}

			return relay.CloudCredential{
				Credential: relay.Credential{
					Kind:     relay.SourceXtream,
					BaseURL:  h.provider.url,
					Username: username,
					Password: password,
				},
				MaxConnections: 1,
			}, nil
		},
	})
	t.Cleanup(h.relay.CloseAll)

	mux := http.NewServeMux()
	h.relay.Mount(mux)

	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	h.lan = server.URL

	h.open()
	t.Cleanup(func() { h.halt() })

	return h
}

// open builds a recorder on the state left on disk, as a start of the worker
// does.
func (h *harness) open() {
	h.t.Helper()

	recorder := New(Config{
		Dir:    h.dir,
		Store:  loadStore(h.t, h.stateDir),
		Logger: log.New(h.logs, "", 0),
		Grant:  h.grant,
		Start:  fakeSegmenter,
		Report: h.report,
		Index:  h.index,
		Playing: func(folder, _ string, _ time.Duration) bool {
			h.mu.Lock()
			defer h.mu.Unlock()

			return h.playing && folder == folderID
		},
		Assemble: func(_ context.Context, list, out string) error {
			return fakeAssembler(list, out)
		},
	})
	recorder.tick = 5 * time.Millisecond
	recorder.diskEvery = 20 * time.Millisecond
	recorder.retryFirst = 10 * time.Millisecond
	recorder.retryMax = 50 * time.Millisecond
	recorder.grace = 2 * time.Second
	recorder.reportFirst = 10 * time.Millisecond
	recorder.reportMax = 50 * time.Millisecond

	if _, _, err := recorder.SetFolder(folderID); err != nil {
		h.t.Fatalf("SetFolder: %v", err)
	}
	recorder.free = func(string) (uint64, error) {
		h.mu.Lock()
		defer h.mu.Unlock()

		return h.free, nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	h.recorder = recorder
}

// Recording serves the relay from whichever recorder runs now.
func (h *harness) Recording(key string) (relay.Recording, bool) {
	h.mu.Lock()
	recorder := h.recorder

	missed := h.misses > 0
	if missed {
		h.misses--
	}
	h.mu.Unlock()

	if recorder == nil || missed {
		return nil, false
	}

	return recorder.Recording(key)
}

// viewer is an app's relay session on the source.
type viewer struct {
	h       *harness
	session string
}

// viewer opens a relay session as an app does.
func (h *harness) viewer() *viewer {
	h.t.Helper()

	raw, err := h.grant(context.Background(), idOne)
	if err != nil {
		h.t.Fatal(err)
	}

	response, err := http.Post(h.lan+"/v1/relay/sessions", "application/json",
		strings.NewReader(`{"grant":"`+raw+`"}`))
	if err != nil {
		h.t.Fatal(err)
	}
	defer response.Body.Close()

	var body struct {
		RelayURL string `json:"relay_url"`
	}

	if err := json.NewDecoder(response.Body).Decode(&body); err != nil || body.RelayURL == "" {
		h.t.Fatalf("relay session: %d %v", response.StatusCode, err)
	}

	return &viewer{h: h, session: body.RelayURL}
}

// liveAnswer is the answer of POST live.
type liveAnswer struct {
	status    int
	HLSURL    string `json:"hls_url"`
	Recording struct {
		ID         string  `json:"id"`
		StartedAt  string  `json:"started_at"`
		LiveEdgeAt string  `json:"live_edge_at"`
		Duration   float64 `json:"duration"`
	} `json:"recording"`
}

func (v *viewer) live() liveAnswer {
	v.h.t.Helper()

	return v.post(`{"stream_id":"4021"}`)
}

// post is POST live with body.
func (v *viewer) post(body string) liveAnswer {
	v.h.t.Helper()

	response, err := http.Post(v.session+"/live", "application/json", strings.NewReader(body))
	if err != nil {
		v.h.t.Fatal(err)
	}
	defer response.Body.Close()

	answer := liveAnswer{status: response.StatusCode}
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		v.h.t.Fatal(err)
	}

	return answer
}

// get reads url whole.
func (h *harness) get(url string) (int, string) {
	h.t.Helper()

	response, err := http.Get(url)
	if err != nil {
		h.t.Fatal(err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		h.t.Fatal(err)
	}

	return response.StatusCode, string(body)
}

// firstPacket is the number of the provider packet body starts with.
func firstPacket(t *testing.T, body string) int {
	t.Helper()

	if len(body) < 188 {
		t.Fatalf("body of %d bytes holds no packet", len(body))
	}

	n, err := strconv.Atoi(body[4:14])
	if err != nil {
		t.Fatalf("packet number: %v", err)
	}

	return n
}

// run starts the recorder; halt stops it, as the worker's end does.
func (h *harness) run() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	recorder := h.recorder

	go func() {
		defer close(done)

		recorder.Run(ctx, h.relay)
	}()

	h.stop = func() {
		cancel()
		<-done
	}
}

func (h *harness) halt() {
	if h.stop != nil {
		h.stop()
		h.stop = nil
	}
}

// grant is the cloud's relay-grant route.
func (h *harness) grant(context.Context, string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.grantStatus != 0 {
		return "", &cloud.StatusError{Status: h.grantStatus}
	}

	h.grants++
	now := time.Now().Unix()

	payload, err := json.Marshal(map[string]any{
		"v": 1, "kid": "k1", "wid": workerID, "kind": "relay", "src": sourceID,
		"host": h.provider.url, "iat": now, "exp": now + 60, "jti": "grant-" + strconv.Itoa(h.grants),
	})
	if err != nil {
		return "", err
	}

	segment := base64.RawURLEncoding.EncodeToString(payload)

	return segment + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(h.key, []byte(segment))), nil
}

// report is the cloud's report route; reportStatus, when set, answers it.
func (h *harness) report(_ context.Context, id string, report cloud.RecordingReport) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.reportStatus != 0 {
		h.refused++

		return &cloud.StatusError{Status: h.reportStatus}
	}

	h.reports = append(h.reports, report)

	return nil
}

// index is the upload of the recordings folder.
func (h *harness) index(context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.indexed++

	return nil
}

// setPlaying opens or ends the playback of a finished file.
func (h *harness) setPlaying(playing bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.playing = playing
}

// reported is the statuses the cloud took, in order.
func (h *harness) reported() []cloud.RecordingReport {
	h.mu.Lock()
	defer h.mu.Unlock()

	return slices.Clone(h.reports)
}

// schedule sets one slot that starts now and lasts length.
func (h *harness) schedule(length time.Duration) {
	h.t.Helper()

	if err := h.recorder.SetSchedule([]Entry{entry(idOne, time.Now(), length)}); err != nil {
		h.t.Fatalf("SetSchedule: %v", err)
	}
}

// item is a copy of the recording's record.
func (h *harness) item() state.Recording {
	h.recorder.mu.Lock()
	defer h.recorder.mu.Unlock()

	if item := h.recorder.store.Find(idOne); item != nil {
		return *item
	}

	return state.Recording{}
}

// keepSegments watches the recording, so its segments outlive the slot.
func (h *harness) keepSegments() {
	(&feed{recorder: h.recorder, id: idOne}).Watch()
}

func (h *harness) segments() int {
	return len(h.recorder.segments(idOne))
}

func (h *harness) eventually(what string, check func() bool) {
	h.t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out waiting for %s; recording %+v; log:\n%s", what, h.item(), h.logs)
		}

		time.Sleep(5 * time.Millisecond)
	}
}

// assertNoLogin fails when the login is in the log or in a state file.
func (h *harness) assertNoLogin() {
	h.t.Helper()

	raw, err := os.ReadFile(filepath.Join(h.stateDir, state.RecordingsFileName))
	if err != nil {
		h.t.Fatal(err)
	}

	for _, secret := range []string{username, password} {
		if strings.Contains(string(raw), secret) {
			h.t.Errorf("the state file holds %q", secret)
		}

		if strings.Contains(h.logs.String(), secret) {
			h.t.Errorf("the log holds %q:\n%s", secret, h.logs)
		}
	}
}
