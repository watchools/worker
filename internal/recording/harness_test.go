package recording

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/transcode"
)

const (
	workerID = "9d2f6c1e-4b7a-4c55-9e0d-2a8b3f71c6d4"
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
	// cut ends the streams open now.
	cut chan struct{}
}

func newProvider(t *testing.T) *provider {
	t.Helper()

	p := &provider{cut: make(chan struct{})}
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

func (p *provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	status, cut := p.status, p.cut

	if status == 0 && !strings.HasSuffix(r.URL.Path, ".ts") {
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
	for burst := 400; ; burst = 2 {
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
	// The recorder owns the descriptor it passed; the fake reads a copy of it,
	// as a child process would.
	fd, err := dupFile(stdin)
	if err != nil {
		return nil, err
	}

	_ = stdin.Close()

	dir := filepath.Dir(args[len(args)-1])
	process := &fakeProcess{done: make(chan struct{}), stdin: fd}

	go func() {
		defer close(process.done)
		defer fd.Close()

		list := "#EXTM3U\n"
		chunk := make([]byte, 188*packetsPerSegment)

		for i := 0; ; i++ {
			n, err := io.ReadFull(fd, chunk)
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

	mu sync.Mutex
	// kind and username answer /relay-credentials; grantStatus, when set,
	// refuses every grant request.
	grantStatus int
	grants      int
	free        uint64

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
	}

	keys := []state.CloudKey{{Kid: "k1", Pub: base64.RawURLEncoding.EncodeToString(public)}}
	h.relay = relay.New(relay.Config{
		Verifier: grant.NewVerifier(workerID, func() []state.CloudKey { return keys }, time.Now),
		Policy:   relay.Policy{AllowLAN: true},
		Logger:   log.New(h.logs, "", 0),
		Credentials: func(context.Context, string) (relay.CloudCredential, error) {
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
	})
	recorder.tick = 5 * time.Millisecond
	recorder.diskEvery = 20 * time.Millisecond
	recorder.retryFirst = 10 * time.Millisecond
	recorder.retryMax = 50 * time.Millisecond
	recorder.grace = 2 * time.Second
	recorder.free = func(string) (uint64, error) {
		h.mu.Lock()
		defer h.mu.Unlock()

		return h.free, nil
	}

	h.recorder = recorder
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
