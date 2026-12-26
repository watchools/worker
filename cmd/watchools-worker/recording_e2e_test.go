package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	e2eWorkerID    = "9d2f6c1e-4b7a-4c55-9e0d-2a8b3f71c6d4"
	e2eSourceID    = "3b8e1f40-7c2d-4a9e-b5f1-6d0c2e8a4f17"
	e2eFolderID    = "1f6a2c94-0b7e-4d35-9c81-a4e7d2b60f59"
	e2eRecordingID = "d4c1b7a2-93e5-4f06-8a1d-2c7b9e50f3a8"
	e2eUsername    = "viewer-name"
	e2ePassword    = "viewer-secret"
)

// lockedBuffer collects the worker's log while it runs.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// flushed sends every write of a live stream on at once.
type flushed struct {
	w http.ResponseWriter
}

func (f flushed) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if err != nil {
		return n, err
	}

	return n, http.NewResponseController(f.w).Flush()
}

// e2eFakes are a cloud that records one slot and a provider whose one channel
// is a live test picture.
type e2eFakes struct {
	cloud    *httptest.Server
	provider *httptest.Server
	key      ed25519.PrivateKey

	mu       sync.Mutex
	streams  int
	polls    int
	acked    string
	indexed  []string
	reports  []map[string]any
	finished chan struct{}
}

func newE2EFakes(t *testing.T) *e2eFakes {
	t.Helper()

	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}

	f := &e2eFakes{key: private, finished: make(chan struct{})}

	f.provider = httptest.NewServer(http.HandlerFunc(f.stream))
	t.Cleanup(f.provider.Close)

	mux := http.NewServeMux()
	answer := func(pattern string, body func(r *http.Request) any) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			answered := body(r)
			if answered == nil {
				w.WriteHeader(http.StatusNoContent)

				return
			}

			w.Header().Set("Content-Type", "application/json")

			if err := json.NewEncoder(w).Encode(answered); err != nil {
				t.Errorf("answer %s: %v", r.URL.Path, err)
			}
		})
	}

	keys := []map[string]string{
		{"kid": "k1", "pub": base64.RawURLEncoding.EncodeToString(public)},
	}

	answer("POST /worker/pair/start", func(*http.Request) any {
		return map[string]any{"device_code": "device", "user_code": "ABCD-EFGH", "expires_in": 900, "interval": 1}
	})
	answer("POST /worker/pair/token", func(*http.Request) any {
		return map[string]any{
			"worker_id": e2eWorkerID, "token": "worker-token", "cloud_keys": keys,
			"server_time": time.Now().Unix(), "poll_after": 1,
		}
	})
	answer("POST /worker/poll", func(r *http.Request) any { return f.poll(t, r, keys) })
	answer("POST /worker/commands/{id}/ack", func(r *http.Request) any {
		body := decodeBody(t, r)

		f.mu.Lock()
		defer f.mu.Unlock()

		f.acked, _ = body["status"].(string)

		return nil
	})
	answer("PUT /worker/tree", func(*http.Request) any { return nil })
	answer("POST /worker/index", func(r *http.Request) any {
		body := decodeBody(t, r)
		items, _ := body["items"].([]any)

		f.mu.Lock()
		defer f.mu.Unlock()

		for _, item := range items {
			entry, _ := item.(map[string]any)
			hash, _ := entry["path_hash"].(string)
			f.indexed = append(f.indexed, hash)
		}

		return map[string]any{"items": []any{}}
	})
	answer("POST /worker/recordings/{id}/relay-grant", func(*http.Request) any {
		return map[string]any{"grant": f.grant(t)}
	})
	answer("POST /worker/relay-credentials", func(*http.Request) any {
		return map[string]any{
			"credential": map[string]any{
				"kind": "xtream", "base_url": f.provider.URL,
				"username": e2eUsername, "password": e2ePassword,
			},
			"max_connections": 1,
		}
	})
	answer("POST /worker/recordings/{id}/report", func(r *http.Request) any {
		body := decodeBody(t, r)

		f.mu.Lock()
		defer f.mu.Unlock()

		f.reports = append(f.reports, body)
		if body["status"] != "recording" {
			close(f.finished)
		}

		return nil
	})

	f.cloud = httptest.NewServer(mux)
	t.Cleanup(f.cloud.Close)

	return f
}

func decodeBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()

	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Errorf("decode %s: %v", r.URL.Path, err)
	}

	return body
}

// poll sends the schedule once, then names the folder of the announced
// directory.
func (f *e2eFakes) poll(t *testing.T, r *http.Request, keys []map[string]string) any {
	body := decodeBody(t, r)

	f.mu.Lock()
	defer f.mu.Unlock()

	f.polls++

	commands := []any{}

	if f.polls == 1 {
		now := time.Now().UTC().Truncate(time.Second)
		commands = append(commands, map[string]any{
			"id":   "c1",
			"type": "set_recordings",
			"payload": map[string]any{"recordings": []any{map[string]any{
				"id": e2eRecordingID, "source_id": e2eSourceID, "source_kind": "xtream",
				"channel_ref": "4021", "title": "The Invented Hour",
				"starts_at": now.Format(time.RFC3339), "ends_at": now.Add(5 * time.Second).Format(time.RFC3339),
			}}},
		})
	}

	answered := map[string]any{
		"commands": commands, "cloud_keys": keys, "server_time": time.Now().Unix(), "poll_after": 1,
	}

	if _, announced := body["recordings"]; announced {
		answered["recordings_folder_id"] = e2eFolderID
	}

	return answered
}

// grant signs a relay grant for the provider, as the cloud does.
func (f *e2eFakes) grant(t *testing.T) string {
	now := time.Now().Unix()

	payload, err := json.Marshal(map[string]any{
		"v": 1, "kid": "k1", "wid": e2eWorkerID, "kind": "relay", "src": e2eSourceID,
		"host": f.provider.URL, "iat": now, "exp": now + 60, "jti": "grant-1",
	})
	if err != nil {
		t.Errorf("grant: %v", err)
	}

	segment := base64.RawURLEncoding.EncodeToString(payload)

	return segment + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(f.key, []byte(segment)))
}

// stream is the provider's channel: MPEG-TS at the pace it plays, until the
// worker hangs up.
func (f *e2eFakes) stream(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/live/"+e2eUsername+"/"+e2ePassword+"/4021.ts" {
		w.WriteHeader(http.StatusNotFound)

		return
	}

	f.mu.Lock()
	f.streams++
	f.mu.Unlock()

	w.Header().Set("Content-Type", "video/mp2t")

	source := exec.CommandContext(r.Context(), "ffmpeg", "-hide_banner", "-loglevel", "quiet",
		"-re", "-f", "lavfi", "-i", "testsrc=size=160x90:rate=10",
		"-re", "-f", "lavfi", "-i", "sine=sample_rate=44100",
		"-c:v", "mpeg2video", "-g", "10", "-c:a", "mp2", "-flush_packets", "1", "-f", "mpegts", "pipe:1")
	source.Stdout = flushed{w: w}

	// The worker hanging up kills the source, which is how every run ends.
	_ = source.Run()
}

func TestTheBuiltWorkerRecordsASlotIntoAFileFFprobeReads(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("stopping the worker needs an interrupt signal")
	}

	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}

	binary := filepath.Join(t.TempDir(), "watchools-worker")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	fakes := newE2EFakes(t)
	media, recordings, stateDir := t.TempDir(), t.TempDir(), t.TempDir()
	logs := &lockedBuffer{}

	worker := exec.Command(binary, "run",
		"--cloud", fakes.cloud.URL, "--state", stateDir, "--root", media,
		"--recordings-root", recordings, "--listen", "127.0.0.1:0", "--relay-allow-lan")
	worker.Stdout, worker.Stderr = logs, logs

	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}

	exited := make(chan error, 1)
	go func() { exited <- worker.Wait() }()

	stopped := false

	t.Cleanup(func() {
		if !stopped {
			_ = worker.Process.Kill()
			<-exited
		}
	})

	select {
	case <-fakes.finished:
	case <-time.After(60 * time.Second):
		t.Fatalf("no final report; log:\n%s", logs.String())
	}

	if err := worker.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}

	err := <-exited
	stopped = true

	if err != nil {
		t.Fatalf("the worker ended with %v; log:\n%s", err, logs.String())
	}

	fakes.mu.Lock()
	defer fakes.mu.Unlock()

	report := fakes.reports[len(fakes.reports)-1]
	hash, _ := report["path_hash"].(string)

	if report["status"] != "done" || report["folder_id"] != e2eFolderID || hash == "" || fakes.acked != "done" {
		t.Fatalf("report = %v, ack = %q; log:\n%s", report, fakes.acked, logs.String())
	}

	if len(fakes.indexed) == 0 || fakes.indexed[len(fakes.indexed)-1] != hash {
		t.Errorf("indexed %v, the report names %s", fakes.indexed, hash)
	}

	if fakes.streams != 1 {
		t.Errorf("%d upstream connections", fakes.streams)
	}

	files, err := filepath.Glob(filepath.Join(recordings, "*.mkv"))
	if err != nil || len(files) != 1 {
		t.Fatalf("files = %v, %v", files, err)
	}

	probed, err := exec.Command("ffprobe", "-v", "error",
		"-show_entries", "stream=codec_name:format=duration", "-of", "default=noprint_wrappers=1", files[0]).CombinedOutput()
	if err != nil {
		t.Fatalf("ffprobe: %v\n%s", err, probed)
	}

	t.Logf("%s:\n%s", filepath.Base(files[0]), probed)

	for _, want := range []string{"codec_name=mpeg2video", "codec_name=mp2", "duration="} {
		if !strings.Contains(string(probed), want) {
			t.Errorf("ffprobe says nothing of %s:\n%s", want, probed)
		}
	}

	assertNoLoginOnDisk(t, stateDir, logs.String())
}

func assertNoLoginOnDisk(t *testing.T, stateDir, logged string) {
	t.Helper()

	texts := map[string]string{"the log": logged}

	err := filepath.WalkDir(stateDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}

		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()

		raw, err := io.ReadAll(file)
		texts[path] = string(raw)

		return err
	})
	if err != nil {
		t.Fatal(err)
	}

	for name, text := range texts {
		if strings.Contains(text, e2eUsername) || strings.Contains(text, e2ePassword) {
			t.Errorf("%s holds the login", name)
		}
	}
}
