package runner

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/watchools/worker/internal/admin"
	"github.com/watchools/worker/internal/capability"
	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/version"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// fakeCloudflaredEnv, when set to a directory, turns the test binary into a
// fake cloudflared: it records its argv and TUNNEL_TOKEN in <dir>/start and
// serves /ready on the --metrics address, 200 once <dir>/ready exists.
const fakeCloudflaredEnv = "WATCHOOLS_FAKE_CLOUDFLARED"

func TestMain(m *testing.M) {
	if dir := os.Getenv(fakeCloudflaredEnv); dir != "" {
		os.Exit(fakeCloudflared(dir))
	}

	os.Exit(m.Run())
}

func fakeCloudflared(dir string) int {
	args := os.Args[1:]
	record := strings.Join(args, " ") + "\nTUNNEL_TOKEN=" + os.Getenv("TUNNEL_TOKEN") + "\n"

	if err := os.WriteFile(filepath.Join(dir, "start"), []byte(record), 0o600); err != nil {
		return 3
	}

	metrics := args[len(args)-2]

	listener, err := net.Listen("tcp", metrics)
	if err != nil {
		return 4
	}

	_ = http.Serve(listener, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = os.WriteFile(filepath.Join(dir, "probed"), nil, 0o600)

		if _, err := os.Stat(filepath.Join(dir, "ready")); err == nil {
			w.WriteHeader(http.StatusOK)

			return
		}

		w.WriteHeader(http.StatusServiceUnavailable)
	}))

	return 5
}

// useFakeCloudflared points the runner at the fake and returns its directory.
func (h *harness) useFakeCloudflared() string {
	h.t.Helper()

	binary, err := os.Executable()
	if err != nil {
		h.t.Fatalf("Executable: %v", err)
	}

	dir := h.t.TempDir()
	h.t.Setenv(fakeCloudflaredEnv, dir)
	h.config.Cloudflared = binary

	return dir
}

func fileExists(path string) bool {
	_, err := os.Stat(path)

	return err == nil
}

// remoteURL is the url of the poll's remote endpoint, empty when it has none.
func remoteURL(poll map[string]any) string {
	endpoints, _ := poll["endpoints"].([]any)

	for _, raw := range endpoints {
		endpoint, _ := raw.(map[string]any)
		if endpoint["transport"] == "remote" {
			url, _ := endpoint["url"].(string)

			return url
		}
	}

	return ""
}

type ack struct {
	id     string
	status string
	detail string
}

type upload struct {
	folderID string
	scanID   string
	items    []map[string]any
	done     bool
}

// fakeCloud is a stateful cloud: it pairs with canned /pair/token answers,
// accepts only the token it issued last, hands out queued command batches
// one per poll and records acks and index uploads.
type fakeCloud struct {
	t   *testing.T
	url string

	mu          sync.Mutex
	tokenReplay []string
	issued      int
	validToken  string
	workerID    string
	serverTime  int64
	pollStatus  []int
	batches     [][]map[string]any
	polls       []map[string]any
	pollAuth    []string
	acks        []ack
	uploads     []upload
	startNames  []string
	startLANs   [][]any
	requestLogs []string
	// tunnel, when set, is the {token, hostname} every poll answer carries.
	tunnel map[string]string
	// remoteAccess, when set, is the remote_access every poll answer carries.
	remoteAccess *bool
	// webOrigins, when set, is the web_origins every poll answer carries.
	webOrigins []string
	// recordingsFolder, when set, answers every poll that announces a
	// recordings directory.
	recordingsFolder string
	// trees records each PUT /tree body; treeStatus answers it (0 is 204).
	trees      []map[string]any
	treeStatus int
	// deletes counts DELETE /worker; deleteStatus answers it (0 is 204,
	// which also forgets the token).
	deletes      int
	deleteStatus int

	// event receives the path of each request once it has been answered.
	event chan string
}

func newFakeCloud(t *testing.T) *fakeCloud {
	t.Helper()

	fake := &fakeCloud{
		t:          t,
		workerID:   "9d2f6c1e-4b7a-4c55-9e0d-2a8b3f71c6d4",
		serverTime: time.Now().Unix() + 3600,
		event:      make(chan string, 1024),
	}

	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	fake.url = server.URL + "/api/v1"

	return fake
}

func (f *fakeCloud) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer func() {
		f.event <- r.URL.Path
	}()

	raw, _ := io.ReadAll(r.Body)

	var body map[string]any
	_ = json.Unmarshal(raw, &body)

	f.mu.Lock()
	defer f.mu.Unlock()

	f.requestLogs = append(f.requestLogs, string(raw))

	path := strings.TrimPrefix(r.URL.Path, "/api/v1/worker")
	if path == "/pair/start" || path == "/pair/token" {
		f.pair(w, path, body)

		return
	}

	if f.validToken == "" || r.Header.Get("Authorization") != "Bearer "+f.validToken {
		reply(w, http.StatusUnauthorized, `{"message":"Unauthenticated."}`)

		return
	}

	switch {
	case path == "/poll":
		f.poll(w, r, body)
	case path == "/index":
		f.index(w, body)
	case path == "/tree" && r.Method == http.MethodPut:
		f.trees = append(f.trees, body)

		if f.treeStatus != 0 {
			reply(w, f.treeStatus, `{"message":"Not Found"}`)

			return
		}

		w.WriteHeader(http.StatusNoContent)
	case path == "" && r.Method == http.MethodDelete:
		f.deletes++

		if f.deleteStatus != 0 {
			reply(w, f.deleteStatus, `{"message":"Server Error"}`)

			return
		}

		f.validToken = ""
		w.WriteHeader(http.StatusNoContent)
	case strings.HasPrefix(path, "/commands/") && strings.HasSuffix(path, "/ack"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/commands/"), "/ack")
		detail, _ := body["detail"].(string)
		status, _ := body["status"].(string)
		f.acks = append(f.acks, ack{id: id, status: status, detail: detail})
		w.WriteHeader(http.StatusNoContent)
	default:
		f.t.Errorf("unexpected request %s", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeCloud) pair(w http.ResponseWriter, path string, body map[string]any) {
	if path == "/pair/start" {
		name, _ := body["name"].(string)
		f.startNames = append(f.startNames, name)
		lan, _ := body["lan"].([]any)
		f.startLANs = append(f.startLANs, lan)
		reply(w, http.StatusOK, `{"device_code":"device-code-secret","user_code":"ABCD-EFGH","expires_in":900,"interval":5}`)

		return
	}

	if len(f.tokenReplay) > 0 {
		next := f.tokenReplay[0]
		f.tokenReplay = f.tokenReplay[1:]
		reply(w, http.StatusBadRequest, next)

		return
	}

	f.issued++
	f.validToken = fmt.Sprintf("worker-token-secret-%d", f.issued)
	reply(w, http.StatusOK, fmt.Sprintf(
		`{"worker_id":%q,"token":%q,"cloud_keys":[{"kid":"k1","pub":"p1"}],"server_time":%d,"poll_after":10}`,
		f.workerID,
		f.validToken,
		f.serverTime,
	))
}

func (f *fakeCloud) poll(w http.ResponseWriter, r *http.Request, body map[string]any) {
	f.polls = append(f.polls, body)
	f.pollAuth = append(f.pollAuth, r.Header.Get("Authorization"))

	if len(f.pollStatus) > 0 {
		status := f.pollStatus[0]
		f.pollStatus = f.pollStatus[1:]

		if status != http.StatusOK {
			reply(w, status, `{"error":"protocol_too_old","required_protocol":2}`)

			return
		}
	}

	commands := []map[string]any{}
	if len(f.batches) > 0 {
		commands = f.batches[0]
		f.batches = f.batches[1:]
	}

	answer := map[string]any{
		"commands": commands,
		"cloud_keys": []map[string]string{
			{"kid": "k2", "pub": "p2"},
		},
		"server_time": f.serverTime,
		"poll_after":  10,
	}

	if f.tunnel != nil {
		answer["tunnel"] = f.tunnel
	}

	if f.remoteAccess != nil {
		answer["remote_access"] = *f.remoteAccess
	}

	if _, announced := body["recordings"]; announced && f.recordingsFolder != "" {
		answer["recordings_folder_id"] = f.recordingsFolder
	}

	if f.webOrigins != nil {
		answer["web_origins"] = f.webOrigins
	}

	encoded, _ := json.Marshal(answer)
	reply(w, http.StatusOK, string(encoded))
}

func (f *fakeCloud) index(w http.ResponseWriter, body map[string]any) {
	got := upload{}
	got.folderID, _ = body["folder_id"].(string)
	got.scanID, _ = body["scan_id"].(string)
	got.done, _ = body["done"].(bool)

	items, _ := body["items"].([]any)
	for _, item := range items {
		entry, _ := item.(map[string]any)
		got.items = append(got.items, entry)
	}

	f.uploads = append(f.uploads, got)
	reply(w, http.StatusOK, `{"items":[]}`)
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// polled copies the polls and their Authorization headers under the lock: a
// poll the runner abandoned at cancel can still be in the handler after Run
// returns, appending to both.
func (f *fakeCloud) polled() ([]map[string]any, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]map[string]any(nil), f.polls...), append([]string(nil), f.pollAuth...)
}

// waitFor blocks until done reports true after a request, or fails the test.
func (f *fakeCloud) waitFor(done func(*fakeCloud) bool) {
	f.t.Helper()

	timeout := time.After(10 * time.Second)

	for {
		f.mu.Lock()
		finished := done(f)
		f.mu.Unlock()

		if finished {
			return
		}

		select {
		case <-f.event:
		case <-timeout:
			f.t.Fatalf("timed out waiting on the fake cloud")
		}
	}
}

// syncBuffer is a log sink safe to read while the runner writes.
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

type harness struct {
	t      *testing.T
	cloud  *fakeCloud
	config Config
	logs   *syncBuffer
	port   int

	waitMu sync.Mutex
	waits  []time.Duration
}

func newHarness(t *testing.T, roots ...string) *harness {
	t.Helper()

	h := &harness{
		t:     t,
		cloud: newFakeCloud(t),
		logs:  &syncBuffer{},
		port:  freePort(t),
	}

	h.config = Config{
		CloudURL:  h.cloud.url,
		Roots:     roots,
		StateDir:  t.TempDir(),
		Listen:    fmt.Sprintf("127.0.0.1:%d", h.port),
		Advertise: fmt.Sprintf("127.0.0.1:%d", h.port),
		Name:      "Test Mac",
		Logger:    log.New(h.logs, "", 0),
		Wait:      h.wait,
		Probe: func(context.Context) capability.Capability {
			return capability.Capability{OS: "testos", Depth: capability.DepthShort}
		},
	}

	return h
}

// wait records d and returns almost at once, so the runner's real cadence
// is visible without the test sleeping through it.
func (h *harness) wait(ctx context.Context, d time.Duration) error {
	h.waitMu.Lock()
	h.waits = append(h.waits, d)
	h.waitMu.Unlock()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Millisecond):
		return nil
	}
}

func (h *harness) recordedWaits() []time.Duration {
	h.waitMu.Lock()
	defer h.waitMu.Unlock()

	return append([]time.Duration{}, h.waits...)
}

// start runs the runner until the returned stop is called, which returns
// Run's error.
func (h *harness) start() func() error {
	h.t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)

	go func() {
		result <- New(h.config).Run(ctx)
	}()

	return func() error {
		cancel()

		select {
		case err := <-result:
			return err
		case <-time.After(10 * time.Second):
			h.t.Fatalf("Run did not return after cancel")

			return nil
		}
	}
}

func (h *harness) state() *state.State {
	h.t.Helper()

	st, err := state.Load(h.config.StateDir)
	if err != nil {
		h.t.Fatalf("state.Load: %v", err)
	}

	return st
}

func (h *harness) ping() map[string]any {
	h.t.Helper()

	response, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/v1/ping", h.port))
	if err != nil {
		h.t.Fatalf("ping: %v", err)
	}
	defer response.Body.Close()

	var body map[string]any
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		h.t.Fatalf("decode ping: %v", err)
	}

	return body
}

func freePort(t *testing.T) int {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()

	return port
}

func mkdir(t *testing.T, path string) string {
	t.Helper()

	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	return path
}

// fakeFFProbe puts an ffprobe on PATH that records its arguments and
// answers with a fixed matroska probe.
func fakeFFProbe(t *testing.T) string {
	t.Helper()

	if runtime.GOOS == "windows" {
		t.Skip("the fake ffprobe is a shell script")
	}

	bin := t.TempDir()
	argsFile := filepath.Join(bin, "args")
	script := "#!/bin/sh\n" +
		"for a in \"$@\"; do printf '%s\\n' \"$a\" >> '" + argsFile + "'; done\n" +
		"printf '%s' '{\"format\":{\"format_name\":\"matroska,webm\",\"duration\":\"12.5\"}," +
		"\"streams\":[{\"codec_type\":\"video\",\"codec_name\":\"h264\",\"width\":640,\"height\":360}]}'\n"

	if err := os.WriteFile(filepath.Join(bin, "ffprobe"), []byte(script), 0o755); err != nil {
		t.Fatalf("write fake ffprobe: %v", err)
	}

	t.Setenv("PATH", bin)

	return argsFile
}

func setFolders(id string, folders ...state.Folder) map[string]any {
	return map[string]any{
		"id":   id,
		"type": "set_folders",
		"payload": map[string]any{
			"folders": folders,
		},
	}
}

func TestRunPairsAppliesCommandsAndServes(t *testing.T) {
	// 1. A root with one film, and four folders that only look like they are in it.
	argsFile := fakeFFProbe(t)
	base := t.TempDir()
	root := mkdir(t, filepath.Join(base, "media"))
	movies := mkdir(t, filepath.Join(root, "Movies"))
	if err := os.WriteFile(filepath.Join(movies, "Heat.mkv"), []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	outside := t.TempDir()
	mkdir(t, filepath.Join(base, "x"))
	sibling := mkdir(t, root+"x")
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	h := newHarness(t, root)
	h.config.Prober = scan.NewFFProbe()
	h.cloud.tokenReplay = []string{
		`{"error":"authorization_pending","interval":5}`,
		`{"error":"slow_down","interval":10}`,
	}
	h.cloud.batches = [][]map[string]any{{
		setFolders("c-outside", state.Folder{ID: "f-out", Path: outside}),
		setFolders("c-dotdot", state.Folder{ID: "f-dd", Path: root + "/../x"}),
		setFolders("c-link", state.Folder{ID: "f-link", Path: filepath.Join(root, "link")}),
		setFolders("c-sibling", state.Folder{ID: "f-sib", Path: sibling}),
		setFolders("c-inside", state.Folder{ID: "f-in", Path: movies}),
		{"id": "c-scan", "type": "scan", "payload": map[string]any{"folder_id": "f-in"}},
		{"id": "c-revoke", "type": "revoke", "payload": map[string]any{}},
		{"id": "c-unknown", "type": "transcode", "payload": nil},
	}}

	// 2. Run until every command is acked.
	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.acks) == 8
	})

	ping := h.ping()
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// 3. Pairing honoured the cloud's intervals and logged only the code.
	logs := h.logs.String()
	if !strings.Contains(logs, "Pair code: ABCD-EFGH\n") || !strings.Contains(logs, "Settings > Workers") {
		t.Fatalf("logs = %q, want the pair code and where to approve it", logs)
	}

	if strings.Contains(logs, "device-code-secret") || strings.Contains(logs, "worker-token-secret") {
		t.Fatalf("logs leak a secret: %q", logs)
	}

	waits := h.recordedWaits()
	if fmt.Sprint(waits[:3]) != fmt.Sprint([]time.Duration{5 * time.Second, 5 * time.Second, 10 * time.Second}) {
		t.Fatalf("pairing waits = %v, want [5s 5s 10s]", waits[:3])
	}

	// 4. Each command acked in order with the right status.
	want := []struct{ id, status string }{
		{"c-outside", "failed"},
		{"c-dotdot", "failed"},
		{"c-link", "failed"},
		{"c-sibling", "failed"},
		{"c-inside", "done"},
		{"c-scan", "done"},
		{"c-revoke", "done"},
		{"c-unknown", "unsupported"},
	}

	for i, got := range h.cloud.acks {
		if got.id != want[i].id || got.status != want[i].status {
			t.Fatalf("ack %d = %+v, want %s %s", i, got, want[i].id, want[i].status)
		}

		if got.status == "failed" && (got.detail == "" || strings.Contains(got.detail, "secret")) {
			t.Fatalf("ack %d detail = %q", i, got.detail)
		}
	}

	// 5. set_folders and scan each uploaded the full folder under a fresh scan id.
	if len(h.cloud.uploads) != 2 {
		t.Fatalf("uploads = %+v, want 2", h.cloud.uploads)
	}

	for _, got := range h.cloud.uploads {
		if got.folderID != "f-in" || !got.done || !uuidPattern.MatchString(got.scanID) || len(got.items) != 1 {
			t.Fatalf("upload = %+v", got)
		}

		item := got.items[0]
		if item["rel_path"] != "Heat.mkv" || item["container"] != "matroska" || item["duration"] != 12.5 {
			t.Fatalf("item = %v", item)
		}
	}

	if h.cloud.uploads[0].scanID == h.cloud.uploads[1].scanID {
		t.Fatalf("two scans shared scan id %s", h.cloud.uploads[0].scanID)
	}

	// 6. ffprobe got the path after `--`.
	raw, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("read ffprobe args: %v", err)
	}

	args := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(args) < 2 || args[len(args)-2] != "--" || !strings.HasSuffix(args[len(args)-1], "Heat.mkv") {
		t.Fatalf("ffprobe args = %q, want the path after --", args)
	}

	// 7. The poll reported the advertised endpoint and the probed capability.
	polls, auths := h.cloud.polled()
	poll := polls[0]
	endpoints, _ := poll["endpoints"].([]any)
	capabilityBody, _ := poll["capability"].(map[string]any)
	wantURL := fmt.Sprintf("http://127.0.0.1:%d", h.port)

	if len(endpoints) != 1 || fmt.Sprint(endpoints[0]) != fmt.Sprintf("map[transport:lan url:%s]", wantURL) ||
		capabilityBody["os"] != "testos" || auths[0] != "Bearer worker-token-secret-1" {
		t.Fatalf("poll = %v auth %q", poll, auths[0])
	}

	// 8. State holds the last token, the polled keys, the clock offset and the valid folder only.
	st := h.state()
	resolvedMovies, _ := filepath.EvalSymlinks(movies)

	if st.Token != "worker-token-secret-1" || st.WorkerID != h.cloud.workerID ||
		len(st.CloudKeys) != 1 || st.CloudKeys[0].Kid != "k2" ||
		st.ClockOffset < 3598 || st.ClockOffset > 3602 ||
		len(st.Folders) != 1 || st.Folders[0].ID != "f-in" || st.Folders[0].Path != resolvedMovies {
		t.Fatalf("state = %+v", st)
	}

	// 9. The LAN server answered as the paired worker.
	if ping["worker_id"] != h.cloud.workerID {
		t.Fatalf("ping = %v", ping)
	}
}

func TestSetFoldersRefusesEveryPathOutsideTheRoots(t *testing.T) {
	base := t.TempDir()
	root := mkdir(t, filepath.Join(base, "media"))
	mkdir(t, filepath.Join(root, "in"))
	mkdir(t, filepath.Join(base, "x"))
	mkdir(t, root+"x")
	outside := t.TempDir()

	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	cases := []struct {
		path string
		ok   bool
	}{
		{root, true},
		{filepath.Join(root, "in"), true},
		{filepath.Join(root, "in") + "/", true},
		{outside, false},
		{root + "/../x", false},
		{filepath.Join(root, "link"), false},
		{root + "x", false},
		{"in", false},
		{filepath.Join(root, "missing"), false},
	}

	for _, tc := range cases {
		_, err := resolveInside(tc.path, []string{root})
		if (err == nil) != tc.ok {
			t.Fatalf("resolveInside(%q) err = %v, want ok %v", tc.path, err, tc.ok)
		}
	}
}

func TestAPathOutsideTheRootsIsRefusedBeforeAnyFilesystemCall(t *testing.T) {
	root := mkdir(t, filepath.Join(t.TempDir(), "media"))
	existing := t.TempDir()
	missing := filepath.Join(t.TempDir(), "missing")

	// 1. Record every filesystem call made for a requested path.
	var touched []string

	evalSymlinks = func(path string) (string, error) {
		touched = append(touched, path)

		return filepath.EvalSymlinks(path)
	}
	statPath = func(path string) (os.FileInfo, error) {
		touched = append(touched, path)

		return os.Stat(path)
	}
	t.Cleanup(func() {
		evalSymlinks = filepath.EvalSymlinks
		statPath = os.Stat
	})

	// 2. Outside paths that exist and that do not are refused alike, untouched.
	_, existingErr := resolveInside(existing, []string{root})
	_, missingErr := resolveInside(missing, []string{root})

	if existingErr == nil || missingErr == nil || existingErr.Error() != missingErr.Error() {
		t.Fatalf("existing err = %v, missing err = %v; want one refusal text for both", existingErr, missingErr)
	}

	if existingErr.Error() != "path is outside the worker's roots" {
		t.Fatalf("err = %q, want the generic refusal", existingErr)
	}

	if len(touched) != 0 {
		t.Fatalf("a refused path reached the filesystem: %q", touched)
	}

	// 3. A path inside a root does go to the filesystem.
	if _, err := resolveInside(root, []string{root}); err != nil || len(touched) == 0 {
		t.Fatalf("resolveInside(root) err = %v, calls %q; want it resolved through the filesystem", err, touched)
	}
}

// originAllowed asks the LAN server for /v1/ping from origin and returns the
// Access-Control-Allow-Origin it answered.
func (h *harness) originAllowed(origin string) string {
	h.t.Helper()

	req, err := http.NewRequestWithContext(h.t.Context(), http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/v1/ping", h.port), nil)
	if err != nil {
		h.t.Fatalf("NewRequest: %v", err)
	}

	req.Header.Set("Origin", origin)

	response, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatalf("ping: %v", err)
	}
	defer response.Body.Close()

	return response.Header.Get("Access-Control-Allow-Origin")
}

func TestThePollsWebOriginsAndTheEnvOriginsReachTheLANServer(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.config.CORSOrigins = []string{
		"http://localhost:5173",
	}
	h.cloud.webOrigins = []string{
		"https://watchools.com",
	}

	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= 2
	})

	if got := h.originAllowed("https://watchools.com"); got != "https://watchools.com" {
		t.Errorf("poll origin: Access-Control-Allow-Origin = %q", got)
	}

	if got := h.originAllowed("http://localhost:5173"); got != "http://localhost:5173" {
		t.Errorf("env origin: Access-Control-Allow-Origin = %q", got)
	}

	if got := h.originAllowed("https://evil.example"); got != "" {
		t.Errorf("other origin: Access-Control-Allow-Origin = %q, want none", got)
	}

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestUnpairedPollWipesStateAndPairsAgain(t *testing.T) {
	root := t.TempDir()
	h := newHarness(t, root)

	old, _ := state.Load(h.config.StateDir)
	old.WorkerID = "old-worker"
	old.Token = "old-token-secret"
	old.CloudKeys = []state.CloudKey{
		{Kid: "old", Pub: "old"},
	}
	old.Folders = []state.Folder{
		{ID: "f-old", Path: root},
	}
	old.Roots = []string{root}
	if err := old.Save(); err != nil {
		t.Fatalf("save: %v", err)
	}

	h.cloud.workerID = "new-worker"

	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= 1
	})

	ping := h.ping()
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	st := h.state()
	if st.WorkerID != "new-worker" || st.Token != "worker-token-secret-1" || len(st.Folders) != 0 ||
		len(st.Roots) != 1 || st.Roots[0] != root || st.CloudKeys[0].Kid == "old" {
		t.Fatalf("state = %+v", st)
	}

	if !strings.Contains(h.logs.String(), "Pair code: ABCD-EFGH") || strings.Contains(h.logs.String(), "secret") {
		t.Fatalf("logs = %q", h.logs.String())
	}

	if ping["worker_id"] != "new-worker" {
		t.Fatalf("ping = %v, want the new worker", ping)
	}
}

func TestRunStopsOnAProtocolTheCloudRefuses(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.cloud.pollStatus = []int{http.StatusUpgradeRequired}

	err := New(h.config).Run(context.Background())

	var protocolErr *cloud.ProtocolError
	if !errors.As(err, &protocolErr) || protocolErr.Required != 2 {
		t.Fatalf("Run err = %v, want the cloud's required protocol 2", err)
	}
}

func TestRunBacksOffOnCloudFailures(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.cloud.tokenReplay = nil
	h.cloud.pollStatus = []int{
		http.StatusOK,
		http.StatusBadGateway,
		http.StatusBadGateway,
		http.StatusOK,
	}

	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= 5
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// The pairing wait, poll_after, then 1 s and 2 s of backoff, then poll_after again.
	waits := h.recordedWaits()
	want := []time.Duration{
		5 * time.Second,
		10 * time.Second,
		time.Second,
		2 * time.Second,
	}

	if len(waits) < 5 || fmt.Sprint(waits[:4]) != fmt.Sprint(want) || waits[4] != 10*time.Second {
		t.Fatalf("waits = %v, want %v then 10s", waits, want)
	}
}

// shortDir is a directory short enough for the ~104 byte socket path limit
// of macOS, which a nested t.TempDir() can exceed.
func shortDir(t *testing.T) string {
	t.Helper()

	dir, err := os.MkdirTemp("", "wr")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}

	t.Cleanup(func() {
		_ = os.Chmod(dir, 0o700)
		_ = os.RemoveAll(dir)
	})

	return dir
}

// adminClient dials the runner's admin socket, waiting for Run to bind it.
func (h *harness) adminClient() *admin.Client {
	h.t.Helper()

	deadline := time.Now().Add(10 * time.Second)

	for {
		client, err := admin.Dial(context.Background(), []string{h.config.Admin})
		if err == nil {
			return client
		}

		if time.Now().After(deadline) {
			h.t.Fatalf("admin socket never answered: %v", err)
		}

		time.Sleep(10 * time.Millisecond)
	}
}

// rawAdminStatus is the GET /status body, read without the admin Client.
func (h *harness) rawAdminStatus() string {
	h.t.Helper()

	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", h.config.Admin)
			},
		},
	}

	response, err := client.Get("http://admin/status")
	if err != nil {
		h.t.Fatalf("GET /status: %v", err)
	}
	defer response.Body.Close()

	raw, _ := io.ReadAll(response.Body)

	return string(raw)
}

func (h *harness) counts() (deletes, starts, polls int) {
	h.cloud.mu.Lock()
	defer h.cloud.mu.Unlock()

	return h.cloud.deletes, len(h.cloud.startNames), len(h.cloud.polls)
}

func TestUnpairOverTheAdminSocketLeavesTheWorkerDormantUntilPair(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	h := newHarness(t, root)
	h.config.Admin = filepath.Join(shortDir(t), "admin.sock")

	// 1. A paired, polling worker reports its phase and never a secret.
	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= 1
	})

	client := h.adminClient()

	status, err := client.Status(ctx)
	if err != nil || status.Phase != "paired" || status.Name != "Test Mac" || status.Protocol != version.Protocol ||
		fmt.Sprint(status.Roots) != fmt.Sprint([]string{root}) || status.Remote.State != admin.RemoteOff ||
		fmt.Sprint(status.LAN) != fmt.Sprintf("[http://127.0.0.1:%d]", h.port) {
		t.Fatalf("status = %+v, %v", status, err)
	}

	if raw := h.rawAdminStatus(); strings.Contains(raw, "token") || strings.Contains(raw, "secret") {
		t.Fatalf("status body = %s, want no token", raw)
	}

	// 2. Unpair deletes the worker in the cloud once and forgets the pairing.
	if err := client.Unpair(ctx); err != nil {
		t.Fatalf("Unpair: %v", err)
	}

	deletes, starts, _ := h.counts()
	if deletes != 1 || starts != 1 {
		t.Fatalf("deletes %d, pair starts %d; want 1 and 1", deletes, starts)
	}

	st := h.state()
	if st.Token != "" || st.WorkerID != "" || !st.Dormant || fmt.Sprint(st.Roots) != fmt.Sprint([]string{root}) {
		t.Fatalf("state = %+v, want a dormant state that kept the roots", st)
	}

	if _, err := client.PairCode(ctx); !errors.Is(err, admin.ErrDormant) {
		t.Fatalf("PairCode err = %v, want ErrDormant", err)
	}

	if ping := h.ping(); ping["error"] != "not_paired" {
		t.Fatalf("ping = %v, want not_paired", ping)
	}

	// 3. A dormant worker's unpair calls nobody.
	if err := client.Unpair(ctx); err != nil {
		t.Fatalf("second Unpair: %v", err)
	}

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// 4. A restart on the dormant state asks the cloud for no pair code.
	stop = h.start()
	client = h.adminClient()

	if status, err := client.Status(ctx); err != nil || status.Phase != "dormant" {
		t.Fatalf("status after restart = %+v, %v; want dormant", status, err)
	}

	if deletes, again, _ := h.counts(); deletes != 1 || again != starts {
		t.Fatalf("deletes %d, pair starts %d after restart; want 1 and %d", deletes, again, starts)
	}

	// 5. Pair ends dormancy, and the worker pairs and polls again.
	if err := client.Pair(ctx); err != nil {
		t.Fatalf("Pair: %v", err)
	}

	_, _, polls := h.counts()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) > polls
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if _, again, _ := h.counts(); again != starts+1 {
		t.Fatalf("pair starts = %d, want %d", again, starts+1)
	}

	if st := h.state(); st.Dormant || st.Token != "worker-token-secret-2" {
		t.Fatalf("state = %+v, want paired again", st)
	}
}

func TestAnUnpairTheCloudRefusesKeepsThePairing(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, t.TempDir())
	h.config.Admin = filepath.Join(shortDir(t), "admin.sock")
	h.cloud.deleteStatus = http.StatusInternalServerError

	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= 1
	})

	client := h.adminClient()

	err := client.Unpair(ctx)
	if err == nil || !strings.Contains(err.Error(), "unexpected status 500") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("Unpair err = %v, want the cloud's failure without a secret", err)
	}

	_, _, polls := h.counts()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) > polls
	})

	if status, err := client.Status(ctx); err != nil || status.Phase != "paired" {
		t.Fatalf("status = %+v, %v; want still paired", status, err)
	}

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if st := h.state(); st.Dormant || st.Token != "worker-token-secret-1" {
		t.Fatalf("state = %+v, want the pairing kept", st)
	}
}

func TestAnUnwritableAdminDirectoryIsLoggedAndTheWorkerServes(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes any directory")
	}

	dir := shortDir(t)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("chmod: %v", err)
	}

	h := newHarness(t, t.TempDir())
	h.config.Admin = filepath.Join(dir, "admin.sock")

	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= 1
	})

	ping := h.ping()
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if ping["worker_id"] != h.cloud.workerID {
		t.Fatalf("ping = %v, want the paired worker serving", ping)
	}

	if logs := h.logs.String(); !strings.Contains(logs, "admin socket") {
		t.Fatalf("logs = %q, want the bind failure", logs)
	}
}

func TestSelectAddressesKeepsPrivateIPv4OfUpInterfacesEnFirst(t *testing.T) {
	cidr := func(raw string) net.Addr {
		ip, network, err := net.ParseCIDR(raw)
		if err != nil {
			t.Fatalf("ParseCIDR %s: %v", raw, err)
		}

		network.IP = ip

		return network
	}

	nics := []nic{
		{name: "utun3", up: true, addrs: []net.Addr{cidr("10.8.0.2/24")}},
		{name: "lo0", up: true, loopback: true, addrs: []net.Addr{cidr("127.0.0.1/8")}},
		{name: "bridge0", up: false, addrs: []net.Addr{cidr("192.168.64.1/24")}},
		{name: "en0", up: true, addrs: []net.Addr{cidr("fe80::1/64"), cidr("192.168.1.20/24")}},
		{name: "wlan0", up: true, addrs: []net.Addr{cidr("172.20.0.5/16"), cidr("8.8.8.8/32")}},
		{name: "eth1", up: true, addrs: []net.Addr{cidr("172.15.0.1/16"), cidr("10.0.0.7/8")}},
	}

	got := selectAddresses(nics)
	want := []string{"192.168.1.20", "10.0.0.7", "172.20.0.5"}

	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("selectAddresses = %v, want %v", got, want)
	}
}

func TestSelectAddressesSkipsVirtualAndPointToPointInterfaces(t *testing.T) {
	cidr := func(raw string) net.Addr {
		ip, network, err := net.ParseCIDR(raw)
		if err != nil {
			t.Fatalf("ParseCIDR %s: %v", raw, err)
		}

		network.IP = ip

		return network
	}

	nics := []nic{
		{name: "docker0", up: true, addrs: []net.Addr{cidr("172.17.0.1/16")}},
		{name: "br-1a2b", up: true, addrs: []net.Addr{cidr("172.18.0.1/16")}},
		{name: "veth9", up: true, addrs: []net.Addr{cidr("172.19.0.2/16")}},
		{name: "vEthernet (WSL)", up: true, addrs: []net.Addr{cidr("172.28.0.1/20")}},
		{name: "tailscale0", up: true, addrs: []net.Addr{cidr("10.64.0.3/10")}},
		{name: "ppp0", up: true, pointToPoint: true, addrs: []net.Addr{cidr("10.9.0.2/32")}},
		{name: "en0", up: true, addrs: []net.Addr{cidr("192.168.1.20/24")}},
	}

	got := selectAddresses(nics)
	want := []string{"192.168.1.20"}

	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("selectAddresses = %v, want %v", got, want)
	}
}

func TestSelectAddressesFallsBackToABridgeWhenNothingElseHasAnAddress(t *testing.T) {
	cidr := func(raw string) net.Addr {
		ip, network, err := net.ParseCIDR(raw)
		if err != nil {
			t.Fatalf("ParseCIDR %s: %v", raw, err)
		}

		network.IP = ip

		return network
	}

	nics := []nic{
		{name: "vEthernet (External)", up: true, addrs: []net.Addr{cidr("192.168.1.40/24")}},
		{name: "ppp0", up: true, pointToPoint: true, addrs: []net.Addr{cidr("10.9.0.2/32")}},
		{name: "Ethernet", up: true},
	}

	got := selectAddresses(nics)
	want := []string{"192.168.1.40"}

	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("selectAddresses = %v, want %v", got, want)
	}
}

func TestLANEndpointsAdvertiseOverrides(t *testing.T) {
	got := lanEndpoints("nas.local:9000", 8737)

	if len(got) != 1 || got[0].Transport != cloud.TransportLAN || got[0].URL != "http://nas.local:9000" {
		t.Fatalf("lanEndpoints = %+v", got)
	}
}

func TestACloudTunnelIsReportedOnlyOnceCloudflaredIsReady(t *testing.T) {
	const (
		tunnelToken = "tunnel-token-secret"
		hostname    = "w-0123456789abcdef.watchools.com"
	)

	h := newHarness(t, t.TempDir())
	dir := h.useFakeCloudflared()
	h.cloud.tunnel = map[string]string{
		"token":    tunnelToken,
		"hostname": hostname,
	}

	stop := h.start()

	// 1. cloudflared runs and answers 503: no poll carries the remote yet.
	h.cloud.waitFor(func(*fakeCloud) bool {
		return fileExists(filepath.Join(dir, "probed"))
	})

	h.cloud.mu.Lock()
	before := append([]map[string]any{}, h.cloud.polls...)
	h.cloud.mu.Unlock()

	for i, poll := range before {
		if remoteURL(poll) != "" {
			t.Fatalf("poll %d reported %q before cloudflared was ready", i, remoteURL(poll))
		}
	}

	// 2. /ready answers 200: a later poll reports the tunnel host after the LAN.
	if err := os.WriteFile(filepath.Join(dir, "ready"), nil, 0o600); err != nil {
		t.Fatalf("write ready: %v", err)
	}

	h.cloud.waitFor(func(f *fakeCloud) bool {
		return remoteURL(f.polls[len(f.polls)-1]) != ""
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	polls, _ := h.cloud.polled()
	last := polls[len(polls)-1]
	endpoints, _ := last["endpoints"].([]any)
	first, _ := endpoints[0].(map[string]any)

	if remoteURL(last) != "https://"+hostname || first["transport"] != "lan" ||
		last["listen_port"] != float64(h.port) {
		t.Fatalf("poll = %v, want the LAN first, then https://%s, and listen_port %d", last, hostname, h.port)
	}

	// 3. The token reached cloudflared through its environment only, and
	// nowhere else.
	record, err := os.ReadFile(filepath.Join(dir, "start"))
	if err != nil {
		t.Fatalf("read start: %v", err)
	}

	argv, env, _ := strings.Cut(string(record), "\n")
	if strings.Contains(argv, tunnelToken) || env != "TUNNEL_TOKEN="+tunnelToken+"\n" {
		t.Fatalf("cloudflared start = %q, want the token in TUNNEL_TOKEN only", record)
	}

	saved, err := os.ReadFile(filepath.Join(h.config.StateDir, state.FileName))
	if err != nil {
		t.Fatalf("read state: %v", err)
	}

	if strings.Contains(string(saved), tunnelToken) || strings.Contains(h.logs.String(), tunnelToken) {
		t.Fatal("the tunnel token leaked into state.json or the log")
	}
}

func TestAnOwnerTunnelTokenRunsCloudflaredForTheConfiguredHost(t *testing.T) {
	h := newHarness(t, t.TempDir())
	dir := h.useFakeCloudflared()
	h.config.TunnelToken = "owner-tunnel-token-secret"
	h.config.RemoteHost = "media.example.com"

	if err := os.WriteFile(filepath.Join(dir, "ready"), nil, 0o600); err != nil {
		t.Fatalf("write ready: %v", err)
	}

	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) > 0 && remoteURL(f.polls[len(f.polls)-1]) != ""
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	polls, _ := h.cloud.polled()

	if got := remoteURL(polls[len(polls)-1]); got != "https://media.example.com" {
		t.Fatalf("remote = %q, want https://media.example.com", got)
	}

	record, err := os.ReadFile(filepath.Join(dir, "start"))
	if err != nil || !strings.Contains(string(record), "TUNNEL_TOKEN=owner-tunnel-token-secret\n") {
		t.Fatalf("cloudflared start = %q, %v; want the owner's token", record, err)
	}
}

func TestABareRemoteURLIsReportedWithoutCloudflared(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.config.RemoteHost = "media.example.com:8443"
	h.config.Cloudflared = filepath.Join(t.TempDir(), "cloudflared")

	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= 1
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	polls, _ := h.cloud.polled()

	if got := remoteURL(polls[0]); got != "https://media.example.com:8443" {
		t.Fatalf("first poll remote = %q, want https://media.example.com:8443", got)
	}

	if strings.Contains(h.logs.String(), "cloudflared") {
		t.Fatalf("logs = %q, want no cloudflared for an owner's reverse proxy", h.logs.String())
	}
}

// directRunner is a paired Runner over folders, driven without Run so a
// test can call the scan paths in order and read the index between them.
func (h *harness) directRunner(folders ...state.Folder) *Runner {
	h.t.Helper()

	const token = "direct-token-secret"

	h.cloud.mu.Lock()
	h.cloud.validToken = token
	h.cloud.mu.Unlock()

	r := New(h.config)
	r.state = &state.State{
		Token:   token,
		Roots:   h.config.Roots,
		Folders: folders,
	}

	if err := r.openRecordings(); err != nil {
		h.t.Fatalf("openRecordings: %v", err)
	}

	r.activate()

	return r
}

func TestAnotherPairingClosesTheServerItReplaces(t *testing.T) {
	const (
		folderID = "3c0d2b7e-5f6a-4e1d-8c9b-0a1b2c3d4e5f"
		workerID = "9d2f6c1e-4b7a-4c55-9e0d-2a8b3f71c6d4"
		kid      = "k-test"
	)

	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "Heat.mkv"), []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	// 1. A paired server with the film indexed.
	h := newHarness(t, root)
	h.config.Prober = &countingProber{}
	r := h.directRunner(state.Folder{ID: folderID, Path: root})
	r.state.WorkerID = workerID
	r.state.CloudKeys = []state.CloudKey{
		{Kid: kid, Pub: base64.RawURLEncoding.EncodeToString(pub)},
	}
	r.activate()
	t.Cleanup(r.closeServer)

	if err := r.scanFolders(t.Context(), r.state.Folders, scanCommanded); err != nil {
		t.Fatalf("scanFolders: %v", err)
	}

	// 2. A session on it.
	now := r.trust.now()
	sum := sha256.Sum256([]byte("Heat.mkv"))
	payload, err := json.Marshal(grant.Claims{
		V:        1,
		Kid:      kid,
		Wid:      workerID,
		Folder:   folderID,
		Item:     1,
		PathHash: hex.EncodeToString(sum[:]),
		Rev:      1,
		Kind:     grant.KindFile,
		IAT:      now.Unix(),
		EXP:      now.Unix() + 60,
		JTI:      "6f1c2f0e-8a52-4d3b-9a77-000000000001",
	})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	segment := base64.RawURLEncoding.EncodeToString(payload)
	raw := segment + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, []byte(segment)))
	body, _ := json.Marshal(map[string]string{"grant": raw})

	old := r.server
	opened := httptest.NewRecorder()
	old.ServeHTTP(opened, httptest.NewRequest(http.MethodPost, "/v1/sessions", bytes.NewReader(body)))

	var answer struct {
		SessionURL string `json:"session_url"`
	}

	if err := json.NewDecoder(opened.Body).Decode(&answer); err != nil || opened.Code != http.StatusCreated {
		t.Fatalf("POST /v1/sessions = %d (%v)", opened.Code, err)
	}

	streamPath := answer.SessionURL[strings.Index(answer.SessionURL, "/v1/"):]
	stream := func() int {
		recorder := httptest.NewRecorder()
		old.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, streamPath, nil))

		return recorder.Code
	}

	if code := stream(); code != http.StatusOK {
		t.Fatalf("stream before = %d, want 200", code)
	}

	// 3. A new pairing's server ends the old one's sessions (and ffmpeg).
	r.activate()

	if code := stream(); code != http.StatusNotFound {
		t.Fatalf("stream on the replaced server = %d, want 404", code)
	}
}

// countingProber counts Probe calls and reports no facts.
type countingProber struct {
	mu    sync.Mutex
	calls int
}

func (p *countingProber) Probe(context.Context, string) (*scan.Facts, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.calls++

	return &scan.Facts{Duration: 12.5, Container: "matroska"}, nil
}

func (p *countingProber) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.calls
}

func TestASecondScanOfAnUnchangedFileSkipsTheProber(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "Heat.mkv"), []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	prober := &countingProber{}
	h := newHarness(t, root)
	h.config.Prober = prober
	r := h.directRunner(state.Folder{ID: "f-in", Path: root})

	for range 2 {
		if err := r.scanFolders(t.Context(), r.state.Folders, scanCommanded); err != nil {
			t.Fatalf("scanFolders: %v", err)
		}
	}

	if prober.count() != 1 {
		t.Fatalf("prober calls = %d, want 1: the second scan must reuse the facts", prober.count())
	}

	last := h.cloud.uploads[len(h.cloud.uploads)-1]
	if len(h.cloud.uploads) != 2 || len(last.items) != 1 || last.items[0]["duration"] != 12.5 {
		t.Fatalf("uploads = %+v, want two with the reused duration", h.cloud.uploads)
	}
}

func TestTheRescanTimerUploadsWithoutAScanCommand(t *testing.T) {
	root := t.TempDir()
	movies := mkdir(t, filepath.Join(root, "Movies"))

	for name, body := range map[string]string{
		"Heat.mkv":    "film",
		"Heat.tr.srt": "1\n",
	} {
		if err := os.WriteFile(filepath.Join(movies, name), []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	h := newHarness(t, root)
	h.config.RescanInterval = time.Nanosecond
	h.cloud.batches = [][]map[string]any{{
		setFolders("c-folders", state.Folder{ID: "f-in", Path: movies}),
	}}

	// 1. set_folders uploads the film.
	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.uploads) >= 1
	})

	// 2. A film added later reaches the cloud through the timer alone.
	if err := os.WriteFile(filepath.Join(movies, "Ronin.mkv"), []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.uploads[len(f.uploads)-1].items) == 2
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// A request the runner abandoned at cancel can still be in the fake's
	// handler after Run returns, writing these under the lock.
	h.cloud.mu.Lock()
	defer h.cloud.mu.Unlock()

	if len(h.cloud.acks) != 1 || h.cloud.acks[0].id != "c-folders" {
		t.Fatalf("acks = %+v, want set_folders only: the later uploads came from the timer", h.cloud.acks)
	}

	first, last := h.cloud.uploads[0], h.cloud.uploads[len(h.cloud.uploads)-1]
	if first.folderID != "f-in" || len(first.items) != 1 || first.items[0]["rel_path"] != "Heat.mkv" ||
		last.folderID != "f-in" || !last.done || last.items[1]["rel_path"] != "Ronin.mkv" {
		t.Fatalf("uploads = %+v", h.cloud.uploads)
	}

	for _, body := range h.cloud.requestLogs {
		if strings.Contains(body, ".srt") {
			t.Fatalf("a sidecar name reached the cloud: %s", body)
		}
	}
}

func TestATimedRescanOfAnUnchangedFolderServesNewSidecarsButUploadsNothing(t *testing.T) {
	root := t.TempDir()
	film := filepath.Join(root, "Heat.mkv")
	if err := os.WriteFile(film, []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	h := newHarness(t, root)
	h.config.Prober = &countingProber{}
	r := h.directRunner(state.Folder{ID: "f-in", Path: root})

	// 1. The first scan uploads the film.
	if err := r.scanFolders(t.Context(), r.state.Folders, scanCommanded); err != nil {
		t.Fatalf("scanFolders: %v", err)
	}

	pathHash, _ := h.cloud.uploads[0].items[0]["path_hash"].(string)

	// 2. A sidecar appears: the timed rescan serves it and uploads nothing,
	// because the cloud's rows did not change.
	if err := os.WriteFile(filepath.Join(root, "Heat.tr.srt"), []byte("1\n"), 0o644); err != nil {
		t.Fatalf("write sidecar: %v", err)
	}

	if err := r.scanFolders(t.Context(), r.state.Folders, scanTimed); err != nil {
		t.Fatalf("timed scanFolders: %v", err)
	}

	entry, _ := r.index.Lookup("f-in", pathHash)
	if len(entry.Subtitles) != 1 || len(h.cloud.uploads) != 1 {
		t.Fatalf("subtitles %+v, uploads %d; want the sidecar served, no upload", entry.Subtitles, len(h.cloud.uploads))
	}

	// 3. The owner's scan command uploads even an unchanged folder.
	if status, detail, err := r.scanCommand(t.Context(), nil); err != nil || status != cloud.AckDone {
		t.Fatalf("scan command = %s %q %v, want done", status, detail, err)
	}

	if len(h.cloud.uploads) != 2 {
		t.Fatalf("uploads = %d, want the commanded scan uploaded", len(h.cloud.uploads))
	}

	// 4. A changed file makes the timed rescan upload again.
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(film, later, later); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	if err := r.scanFolders(t.Context(), r.state.Folders, scanTimed); err != nil {
		t.Fatalf("timed scanFolders: %v", err)
	}

	if len(h.cloud.uploads) != 3 || h.cloud.uploads[2].items[0]["mtime"] != float64(later.Unix()) {
		t.Fatalf("uploads = %+v, want a third with the new mtime", h.cloud.uploads)
	}
}

func TestATimedRescanUploadsAFolderWhoseLastUploadFailed(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "Heat.mkv"), []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	h := newHarness(t, root)
	r := h.directRunner(state.Folder{ID: "f-in", Path: root})

	// 1. The cloud refuses the upload of the first scan.
	h.cloud.mu.Lock()
	h.cloud.validToken = "another-token-secret"
	h.cloud.mu.Unlock()

	if err := r.scanFolders(t.Context(), r.state.Folders, scanCommanded); err == nil {
		t.Fatal("an upload the cloud refused must fail the scan")
	}

	// 2. The folder is unchanged, but the cloud never got it: the timer sends it.
	h.cloud.mu.Lock()
	h.cloud.validToken = r.state.Token
	h.cloud.mu.Unlock()

	if err := r.scanFolders(t.Context(), r.state.Folders, scanTimed); err != nil {
		t.Fatalf("timed scanFolders: %v", err)
	}

	if len(h.cloud.uploads) != 1 || len(h.cloud.uploads[0].items) != 1 {
		t.Fatalf("uploads = %+v, want the unsent folder uploaded", h.cloud.uploads)
	}
}

// gatedProber answers at once until armed; once armed, each Probe reports on
// entered and blocks until release closes or ctx ends.
type gatedProber struct {
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (p *gatedProber) Probe(ctx context.Context, _ string) (*scan.Facts, error) {
	if !p.armed.Load() {
		return &scan.Facts{Duration: 12.5}, nil
	}

	select {
	case p.entered <- struct{}{}:
	default:
	}

	select {
	case <-p.release:
		return &scan.Facts{Duration: 12.5}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestPollsGoOnWhileATimedRescanIsSlow(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "Heat.mkv"), []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	prober := &gatedProber{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}

	h := newHarness(t, root)
	h.config.Prober = prober
	h.config.RescanInterval = time.Nanosecond
	h.cloud.batches = [][]map[string]any{{
		setFolders("c-folders", state.Folder{ID: "f-in", Path: root}),
	}}

	// 1. set_folders uploads the film.
	stop := h.start()
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.uploads) >= 1
	})

	// 2. A new film makes the next timed rescan probe, and the probe hangs.
	prober.armed.Store(true)
	if err := os.WriteFile(filepath.Join(root, "Ronin.mkv"), []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	select {
	case <-prober.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no timed rescan probed the new film")
	}

	// 3. The poll loop keeps polling while the rescan hangs.
	h.cloud.mu.Lock()
	polled := len(h.cloud.polls)
	h.cloud.mu.Unlock()

	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= polled+3
	})

	h.cloud.mu.Lock()
	uploads := len(h.cloud.uploads)
	h.cloud.mu.Unlock()

	if uploads != 1 {
		t.Fatalf("uploads = %d, want none while the rescan hangs", uploads)
	}

	// 4. Released, the rescan uploads both films.
	close(prober.release)
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.uploads) >= 2
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if got := h.cloud.uploads[1]; len(got.items) != 2 {
		t.Fatalf("upload = %+v, want both films", got)
	}
}

func TestATimedRescanOfAFolderThatTurnedEmptyKeepsTheIndex(t *testing.T) {
	root := t.TempDir()
	film := filepath.Join(root, "Heat.mkv")
	if err := os.WriteFile(film, []byte("film"), 0o644); err != nil {
		t.Fatalf("write film: %v", err)
	}

	h := newHarness(t, root)
	r := h.directRunner(state.Folder{ID: "f-in", Path: root})

	// 1. The first scan indexes and uploads the film.
	if err := r.scanFolders(t.Context(), r.state.Folders, scanCommanded); err != nil {
		t.Fatalf("scanFolders: %v", err)
	}

	pathHash, _ := h.cloud.uploads[0].items[0]["path_hash"].(string)

	// 2. The folder reads empty, as an unmounted share does: a timed rescan
	// fails, uploads nothing and keeps serving the index.
	if err := os.Remove(film); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	if err := r.scanFolders(t.Context(), r.state.Folders, scanTimed); err == nil {
		t.Fatal("a timed rescan finding an indexed folder empty must fail")
	}

	if _, ok := r.index.Lookup("f-in", pathHash); !ok || len(h.cloud.uploads) != 1 {
		t.Fatalf("indexed %v, uploads %d; want the index kept and no upload", ok, len(h.cloud.uploads))
	}

	// 3. The owner's scan command trusts the disk and empties the folder.
	status, detail, err := r.scanCommand(t.Context(), json.RawMessage(`{"folder_id":"f-in"}`))
	if err != nil || status != cloud.AckDone {
		t.Fatalf("scan command = %s %q %v, want done", status, detail, err)
	}

	_, indexed := r.index.Lookup("f-in", pathHash)
	if indexed || len(h.cloud.uploads) != 2 || len(h.cloud.uploads[1].items) != 0 {
		t.Fatalf("indexed %v, uploads %+v; want the folder emptied and uploaded empty", indexed, h.cloud.uploads)
	}
}

// setRemoteAccess makes every later poll answer carry remote_access as
// allowed (nil drops the key) and returns how many polls the cloud had seen.
func (h *harness) setRemoteAccess(allowed *bool) int {
	h.cloud.mu.Lock()
	defer h.cloud.mu.Unlock()

	h.cloud.remoteAccess = allowed

	return len(h.cloud.polls)
}

func TestRemoteAccessFalseStopsTheTunnelAndTrueRestoresIt(t *testing.T) {
	h := newHarness(t, t.TempDir())
	dir := h.useFakeCloudflared()
	h.config.TunnelToken = "owner-tunnel-token-secret"
	h.config.RemoteHost = "media.example.com"

	if err := os.WriteFile(filepath.Join(dir, "ready"), nil, 0o600); err != nil {
		t.Fatalf("write ready: %v", err)
	}

	stop := h.start()

	// 1. No remote_access key: the owner's tunnel runs as before.
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) > 0 && remoteURL(f.polls[len(f.polls)-1]) == "https://media.example.com"
	})

	record, err := os.ReadFile(filepath.Join(dir, "start"))
	if err != nil {
		t.Fatalf("read start: %v", err)
	}

	args := strings.Fields(strings.SplitN(string(record), "\n", 2)[0])
	metrics := args[len(args)-2]

	// 2. remote_access false: cloudflared exits and the next poll reports no remote.
	off := false
	mark := h.setRemoteAccess(&off)

	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= mark+3
	})

	h.cloud.mu.Lock()
	for i, poll := range h.cloud.polls[mark+1:] {
		if remoteURL(poll) != "" {
			t.Errorf("poll %d after remote_access false reported %q", mark+1+i, remoteURL(poll))
		}
	}
	h.cloud.mu.Unlock()

	if conn, err := net.DialTimeout("tcp", metrics, time.Second); err == nil {
		_ = conn.Close()
		t.Fatalf("cloudflared still serves %s after remote_access false", metrics)
	}

	// 3. remote_access true: a new cloudflared starts and the remote comes back.
	if err := os.Remove(filepath.Join(dir, "start")); err != nil {
		t.Fatalf("remove start: %v", err)
	}

	on := true
	h.setRemoteAccess(&on)

	h.cloud.waitFor(func(f *fakeCloud) bool {
		return remoteURL(f.polls[len(f.polls)-1]) == "https://media.example.com"
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if !fileExists(filepath.Join(dir, "start")) {
		t.Fatal("remote_access true did not start cloudflared again")
	}
}

func TestRemoteAccessFalseDropsABareRemoteURLUntilAPollSaysTrue(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.config.RemoteHost = "media.example.com:8443"
	h.config.Cloudflared = filepath.Join(t.TempDir(), "cloudflared")

	off := false
	h.setRemoteAccess(&off)

	stop := h.start()

	// 1. The first poll goes out before any answer; every later one has no remote.
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= 3
	})

	// 2. An answer without the key leaves remote access off.
	mark := h.setRemoteAccess(nil)
	h.cloud.waitFor(func(f *fakeCloud) bool {
		return len(f.polls) >= mark+3
	})

	h.cloud.mu.Lock()
	for i, poll := range h.cloud.polls[1:] {
		if remoteURL(poll) != "" {
			t.Errorf("poll %d reported %q while remote access was off", i+1, remoteURL(poll))
		}
	}
	h.cloud.mu.Unlock()

	// 3. true brings the owner's reverse proxy back.
	on := true
	h.setRemoteAccess(&on)

	h.cloud.waitFor(func(f *fakeCloud) bool {
		return remoteURL(f.polls[len(f.polls)-1]) == "https://media.example.com:8443"
	})

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func TestRemoteAccessFalseOverridesACloudTunnel(t *testing.T) {
	r := New(Config{
		TunnelToken: "owner-tunnel-token-secret",
		RemoteHost:  "media.example.com",
		Logger:      log.New(io.Discard, "", 0),
	})
	provisioned := &cloud.Tunnel{
		Token:    "cloud-tunnel-token-secret",
		Hostname: "w-0123456789abcdef.watchools.com",
	}

	off, on := false, true

	r.applyRemoteAccess(&off)
	if token, host := r.pickRemote(provisioned); token != "" || host != "" {
		t.Fatalf("pickRemote = %q %q, want none while remote access is off", token, host)
	}

	r.applyRemoteAccess(nil)
	if token, host := r.pickRemote(nil); token != "" || host != "" {
		t.Fatalf("pickRemote = %q %q, want none: a missing key keeps it off", token, host)
	}

	r.applyRemoteAccess(&on)
	if token, host := r.pickRemote(provisioned); token != provisioned.Token || host != provisioned.Hostname {
		t.Fatalf("pickRemote = %q %q, want the cloud's tunnel", token, host)
	}
}
