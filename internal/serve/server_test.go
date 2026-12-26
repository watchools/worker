package serve

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime"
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

	"github.com/watchools/worker/internal/capability"
	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/transcode"
	"github.com/watchools/worker/internal/version"
)

const (
	workerID = "9d2f6c1e-4b7a-4c55-9e0d-2a8b3f71c6d4"
	folderID = "3c0d2b7e-5f6a-4e1d-8c9b-0a1b2c3d4e5f"
	movieRel = "Movies/Heat.1995.mkv"
)

type harness struct {
	t      *testing.T
	root   string
	movie  []byte
	index  *scan.Index
	server *Server
	http   *httptest.Server
	pub    ed25519.PublicKey
	priv   ed25519.PrivateKey
	kid    string

	encoders []capability.Encoder
	ffmpeg   *fakeFFmpeg
	live     *stubLive

	mu     sync.Mutex
	now    time.Time
	jti    int
	remote string
	// web is the web_origins list the last poll brought.
	web []string
}

// envOrigin is the WATCHOOLS_WORKER_CORS_ORIGINS entry every harness runs with.
const envOrigin = "http://localhost:5173"

// hardwareH264 is an encoder that passed its test encode.
var hardwareH264 = capability.Encoder{Name: "h264_videotoolbox", Codec: "h264", HW: true, FPS1080p: 300}

// newHarness serves on a machine with a hardware h264 encoder.
func newHarness(t *testing.T) *harness {
	t.Helper()

	return newHarnessWith(t, hardwareH264)
}

func newHarnessWith(t *testing.T, encoders ...capability.Encoder) *harness {
	t.Helper()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	sum := sha256.Sum256(pub)
	h := &harness{
		t:        t,
		root:     t.TempDir(),
		movie:    bytes.Repeat([]byte("0123456789"), 100),
		index:    scan.NewIndex(),
		pub:      pub,
		priv:     priv,
		kid:      hex.EncodeToString(sum[:])[:16],
		now:      time.Unix(1795900000, 0),
		encoders: encoders,
		ffmpeg:   newFakeFFmpeg(),
		live:     &stubLive{},
	}

	h.writeFile(movieRel, h.movie)
	h.rescan(nil)

	keys := []state.CloudKey{
		{Kid: h.kid, Pub: base64.RawURLEncoding.EncodeToString(pub)},
	}

	h.server = New(Config{
		WorkerID:   workerID,
		Index:      h.index,
		Verifier:   grant.NewVerifier(workerID, func() []state.CloudKey { return keys }, h.clock),
		Now:        h.clock,
		RemoteHost: h.remoteHost,
		Capability: capability.Capability{
			Encoders: h.encoders,
		},
		CacheRoot:  t.TempDir(),
		Start:      h.ffmpeg.start,
		Keyframes:  everySixSeconds,
		Live:       h.live,
		WebOrigins: h.webOrigins,
		CORSOrigins: []string{
			envOrigin,
		},
	})
	h.http = httptest.NewServer(h.server)
	t.Cleanup(h.http.Close)
	t.Cleanup(h.server.Close)

	return h
}

func (h *harness) clock() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.now
}

func (h *harness) remoteHost() string {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.remote
}

func (h *harness) webOrigins() []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.web
}

func (h *harness) setWebOrigins(origins ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.web = origins
}

func (h *harness) setRemoteHost(host string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.remote = host
}

func (h *harness) advance(d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.now = h.now.Add(d)
}

func (h *harness) writeFile(rel string, body []byte) {
	h.t.Helper()

	path := filepath.Join(h.root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		h.t.Fatalf("MkdirAll: %v", err)
	}

	if err := os.WriteFile(path, body, 0o644); err != nil {
		h.t.Fatalf("WriteFile: %v", err)
	}
}

// rescan indexes the root through the real scanner; facts may be nil.
func (h *harness) rescan(facts *scan.Facts) {
	h.t.Helper()

	items, err := scan.Scan(h.t.Context(), folderID, h.root, fixedProber{facts: facts}, nil)
	if err != nil {
		h.t.Fatalf("Scan: %v", err)
	}

	h.index.Put(folderID, h.root, items)
}

type fixedProber struct {
	facts *scan.Facts
}

func (p fixedProber) Probe(_ context.Context, _ string) (*scan.Facts, error) {
	return p.facts, nil
}

func pathHash(rel string) string {
	sum := sha256.Sum256([]byte(rel))

	return hex.EncodeToString(sum[:])
}

func (h *harness) claims(rel string) grant.Claims {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.jti++

	return grant.Claims{
		V:        1,
		Kid:      h.kid,
		Wid:      workerID,
		Folder:   folderID,
		Item:     1042,
		PathHash: pathHash(rel),
		Rev:      1,
		Kind:     "file",
		IAT:      h.now.Unix(),
		EXP:      h.now.Unix() + 60,
		JTI:      fmt.Sprintf("6f1c2f0e-8a52-4d3b-9a77-%012d", h.jti),
	}
}

func signWith(t *testing.T, priv ed25519.PrivateKey, claims grant.Claims) string {
	t.Helper()

	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	segment := base64.RawURLEncoding.EncodeToString(payload)

	return segment + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, []byte(segment)))
}

func (h *harness) sign(claims grant.Claims) string {
	return signWith(h.t, h.priv, claims)
}

func (h *harness) postSession(raw string) *http.Response {
	h.t.Helper()

	body, err := json.Marshal(map[string]string{"grant": raw})
	if err != nil {
		h.t.Fatalf("Marshal: %v", err)
	}

	resp, err := http.Post(h.http.URL+"/v1/sessions", "application/json", bytes.NewReader(body))
	if err != nil {
		h.t.Fatalf("POST /v1/sessions: %v", err)
	}

	h.t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

type sessionResponse struct {
	SessionURL string             `json:"session_url"`
	HLSURL     string             `json:"hls_url"`
	ExpiresAt  string             `json:"expires_at"`
	Subtitles  []subtitleResponse `json:"subtitles"`
}

type subtitleResponse struct {
	URL      string  `json:"url"`
	Language *string `json:"language"`
	Title    string  `json:"title"`
}

// openSession posts a fresh grant for rel and returns the session.
func (h *harness) openSession(rel string) sessionResponse {
	h.t.Helper()

	resp := h.postSession(h.sign(h.claims(rel)))
	if resp.StatusCode != http.StatusCreated {
		h.t.Fatalf("POST /v1/sessions = %d, want 201", resp.StatusCode)
	}

	var session sessionResponse
	if err := json.NewDecoder(resp.Body).Decode(&session); err != nil {
		h.t.Fatalf("decode session: %v", err)
	}

	return session
}

func (h *harness) do(method, url string, header map[string]string) *http.Response {
	h.t.Helper()

	req, err := http.NewRequestWithContext(h.t.Context(), method, url, nil)
	if err != nil {
		h.t.Fatalf("NewRequest: %v", err)
	}

	for name, value := range header {
		req.Header.Set(name, value)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, url, err)
	}

	h.t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

func assertNoStore(t *testing.T, resp *http.Response) {
	t.Helper()

	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q on %d, want no-store", got, resp.StatusCode)
	}
}

func assertStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()

	if resp.StatusCode != want {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d (%s), want %d", resp.StatusCode, body, want)
	}

	assertNoStore(t, resp)
}

func errorCode(t *testing.T, resp *http.Response) string {
	t.Helper()

	if got := resp.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("error Content-Type = %q, want application/json", got)
	}

	var body struct {
		Error string `json:"error"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode error body: %v", err)
	}

	if body.Error == "" {
		t.Fatal("error body has no error code")
	}

	return body.Error
}

func TestPingReportsIdentity(t *testing.T) {
	h := newHarness(t)

	resp := h.do(http.MethodGet, h.http.URL+"/v1/ping", nil)
	assertStatus(t, resp, http.StatusOK)

	var body struct {
		WorkerID string `json:"worker_id"`
		Protocol int    `json:"protocol"`
		Version  string `json:"version"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}

	if body.WorkerID != workerID || body.Protocol != version.Protocol || body.Version != version.Version {
		t.Fatalf("ping = %+v", body)
	}
}

func TestValidGrantOpensASessionThatServesARange(t *testing.T) {
	h := newHarness(t)

	session := h.openSession(movieRel)

	wantPrefix := h.http.URL + "/v1/s/"
	if !strings.HasPrefix(session.SessionURL, wantPrefix) || !strings.HasSuffix(session.SessionURL, "/stream") {
		t.Fatalf("session_url = %q, want %s<token>/stream", session.SessionURL, wantPrefix)
	}

	token := strings.TrimSuffix(strings.TrimPrefix(session.SessionURL, wantPrefix), "/stream")
	if raw, err := base64.RawURLEncoding.DecodeString(token); err != nil || len(raw) != 32 {
		t.Fatalf("token %q is not 32 random bytes in base64url", token)
	}

	resp := h.do(http.MethodGet, session.SessionURL, map[string]string{"Range": "bytes=0-99"})
	assertStatus(t, resp, http.StatusPartialContent)

	if got, want := resp.Header.Get("Content-Range"), fmt.Sprintf("bytes 0-99/%d", len(h.movie)); got != want {
		t.Fatalf("Content-Range = %q, want %q", got, want)
	}

	if got := resp.Header.Get("Content-Type"); got != "video/x-matroska" {
		t.Fatalf("Content-Type = %q", got)
	}

	etag := resp.Header.Get("ETag")
	if !strings.HasPrefix(etag, `"`) || !strings.HasSuffix(etag, `"`) || len(etag) < 3 {
		t.Fatalf("ETag = %q, want a strong quoted tag", etag)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if !bytes.Equal(body, h.movie[:100]) {
		t.Fatalf("body = %q, want the first 100 bytes", body)
	}

	conditional := h.do(http.MethodGet, session.SessionURL, map[string]string{"If-None-Match": etag})
	assertStatus(t, conditional, http.StatusNotModified)
}

func TestSessionURLIsHTTPSOnlyForTheRemoteHost(t *testing.T) {
	const remote = "w-0123456789abcdef.watchools.com"

	forged := map[string]string{
		"X-Forwarded-Proto": "https",
		"X-Forwarded-Host":  remote,
		"Forwarded":         "proto=https;host=" + remote,
	}

	cases := []struct {
		name   string
		remote string
		host   string
		header map[string]string
		want   string
	}{
		{"the remote host", remote, remote, nil, "https://" + remote},
		{"the remote host with a port", remote, remote + ":443", nil, "https://" + remote},
		{"the remote host in another case", remote, "W-0123456789ABCDEF.watchools.com", nil, "https://" + remote},
		{"a reverse proxy host with a port", "media.example.com:8443", "media.example.com", nil,
			"https://media.example.com:8443"},
		{"a LAN host claiming https", remote, "192.168.1.20:8737", forged, "http://192.168.1.20:8737"},
		{"a LAN host without a remote", "", "192.168.1.20:8737", nil, "http://192.168.1.20:8737"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.setRemoteHost(tc.remote)

			body, err := json.Marshal(map[string]string{"grant": h.sign(h.claims(movieRel))})
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, h.http.URL+"/v1/sessions",
				bytes.NewReader(body))
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}

			req.Host = tc.host
			for name, value := range tc.header {
				req.Header.Set(name, value)
			}

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("POST /v1/sessions: %v", err)
			}
			defer resp.Body.Close()

			assertStatus(t, resp, http.StatusCreated)

			var session sessionResponse
			if err := json.NewDecoder(resp.Body).Decode(&session); err != nil {
				t.Fatalf("decode session: %v", err)
			}

			token := strings.TrimSuffix(strings.TrimPrefix(session.SessionURL, tc.want+"/v1/s/"), "/stream")
			if session.SessionURL != tc.want+"/v1/s/"+token+"/stream" || token == "" || strings.Contains(token, "/") {
				t.Fatalf("session_url = %q, want %s/v1/s/<token>/stream", session.SessionURL, tc.want)
			}
		})
	}
}

func TestUnsatisfiableRangeIsStillNoStore(t *testing.T) {
	h := newHarness(t)
	session := h.openSession(movieRel)

	resp := h.do(http.MethodGet, session.SessionURL, map[string]string{"Range": "bytes=999999999-"})
	assertStatus(t, resp, http.StatusRequestedRangeNotSatisfiable)
}

func TestHeadReturnsTheLength(t *testing.T) {
	h := newHarness(t)
	session := h.openSession(movieRel)

	resp := h.do(http.MethodHead, session.SessionURL, nil)
	assertStatus(t, resp, http.StatusOK)

	if got := resp.Header.Get("Content-Length"); got != strconv.Itoa(len(h.movie)) {
		t.Fatalf("Content-Length = %q, want %d", got, len(h.movie))
	}

	if got := resp.Header.Get("Accept-Ranges"); got != "bytes" {
		t.Fatalf("Accept-Ranges = %q, want bytes", got)
	}
}

func TestSessionRejectsBadGrantsWith401(t *testing.T) {
	h := newHarness(t)

	_, attacker, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	unknownKid := h.claims(movieRel)
	unknownKid.Kid = "0000000000000000"

	otherWorker := h.claims(movieRel)
	otherWorker.Wid = "0b6e9c2a-1111-4222-8333-444455556666"

	expired := h.claims(movieRel)
	expired.IAT -= 600
	expired.EXP = expired.IAT + 60

	cases := map[string]struct {
		raw  string
		code string
	}{
		"forged signature": {signWith(t, attacker, h.claims(movieRel)), "bad_signature"},
		"unknown kid":      {h.sign(unknownKid), "unknown_key"},
		"other worker":     {h.sign(otherWorker), "wrong_worker"},
		"expired":          {h.sign(expired), "expired"},
		"not a grant":      {"garbage", "malformed_grant"},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			resp := h.postSession(tc.raw)
			assertStatus(t, resp, http.StatusUnauthorized)

			if code := errorCode(t, resp); code != tc.code {
				t.Fatalf("error = %q, want %q", code, tc.code)
			}
		})
	}
}

func TestSessionRejectsAReusedJTI(t *testing.T) {
	h := newHarness(t)
	raw := h.sign(h.claims(movieRel))

	assertStatus(t, h.postSession(raw), http.StatusCreated)

	resp := h.postSession(raw)
	assertStatus(t, resp, http.StatusUnauthorized)

	if code := errorCode(t, resp); code != "replayed" {
		t.Fatalf("error = %q, want replayed", code)
	}
}

func TestSessionRejectsAnUnknownPathHash(t *testing.T) {
	h := newHarness(t)

	resp := h.postSession(h.sign(h.claims("Movies/Not.Indexed.mkv")))
	assertStatus(t, resp, http.StatusNotFound)

	if code := errorCode(t, resp); code != "not_found" {
		t.Fatalf("error = %q, want not_found", code)
	}
}

func TestSessionRejectsABadRequestBody(t *testing.T) {
	h := newHarness(t)

	cases := map[string]struct {
		body   string
		status int
	}{
		"not json":   {"grant=x", http.StatusBadRequest},
		"no grant":   {`{}`, http.StatusBadRequest},
		"too large":  {`{"grant":"` + strings.Repeat("a", 17<<10) + `"}`, http.StatusRequestEntityTooLarge},
		"two values": {`{"grant":"a"}{"grant":"b"}`, http.StatusBadRequest},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			resp, err := http.Post(h.http.URL+"/v1/sessions", "application/json", strings.NewReader(tc.body))
			if err != nil {
				t.Fatalf("POST: %v", err)
			}
			defer resp.Body.Close()

			assertStatus(t, resp, tc.status)
			errorCode(t, resp)
		})
	}
}

func TestStreamRefusesAFileSwappedForASymlinkOutOfTheRoot(t *testing.T) {
	h := newHarness(t)
	session := h.openSession(movieRel)

	outside := filepath.Join(t.TempDir(), "secret.mkv")
	if err := os.WriteFile(outside, []byte("outside the root"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	moviePath := filepath.Join(h.root, filepath.FromSlash(movieRel))
	if err := os.Remove(moviePath); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	if err := os.Symlink(outside, moviePath); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	resp := h.do(http.MethodGet, session.SessionURL, nil)
	assertStatus(t, resp, http.StatusNotFound)

	body, _ := io.ReadAll(resp.Body)
	if bytes.Contains(body, []byte("outside the root")) {
		t.Fatal("served bytes from outside the root")
	}
}

func TestStreamRefusesASymlinkInsideTheRoot(t *testing.T) {
	h := newHarness(t)
	session := h.openSession(movieRel)

	h.writeFile("Movies/Other.mkv", []byte("another indexed-looking file"))

	moviePath := filepath.Join(h.root, filepath.FromSlash(movieRel))
	if err := os.Remove(moviePath); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	if err := os.Symlink("Other.mkv", moviePath); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	assertStatus(t, h.do(http.MethodGet, session.SessionURL, nil), http.StatusNotFound)
}

func TestStreamRefusesAFileReplacedByADirectory(t *testing.T) {
	h := newHarness(t)
	session := h.openSession(movieRel)

	moviePath := filepath.Join(h.root, filepath.FromSlash(movieRel))
	if err := os.Remove(moviePath); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	if err := os.Mkdir(moviePath, 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	assertStatus(t, h.do(http.MethodGet, session.SessionURL, nil), http.StatusNotFound)
}

func TestRescanThatDropsTheFileEndsTheSession(t *testing.T) {
	h := newHarness(t)
	session := h.openSession(movieRel)

	if err := os.Remove(filepath.Join(h.root, filepath.FromSlash(movieRel))); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	h.rescan(nil)

	assertStatus(t, h.do(http.MethodGet, session.SessionURL, nil), http.StatusNotFound)
}

// signForFolder signs a fresh grant for rel in folder.
func (h *harness) signForFolder(rel, folder string) string {
	claims := h.claims(rel)
	claims.Folder = folder

	return h.sign(claims)
}

func TestTheSameRelativePathInTwoFoldersServesEachFoldersOwnFile(t *testing.T) {
	h := newHarness(t)

	// 1. A second folder holding a different file under the same relative path.
	otherFolder := "7e4a1b2c-0d3e-4f5a-8b6c-9d0e1f2a3b4c"
	otherRoot := t.TempDir()
	otherMovie := bytes.Repeat([]byte("abcdefghij"), 100)
	otherPath := filepath.Join(otherRoot, filepath.FromSlash(movieRel))

	if err := os.MkdirAll(filepath.Dir(otherPath), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	if err := os.WriteFile(otherPath, otherMovie, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	items, err := scan.Scan(t.Context(), otherFolder, otherRoot, nil, nil)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}

	h.index.Put(otherFolder, otherRoot, items)

	// 2. Each grant streams the file of the folder it names.
	open := func(folder string) string {
		resp := h.postSession(h.signForFolder(movieRel, folder))
		assertStatus(t, resp, http.StatusCreated)

		var session sessionResponse
		if err := json.NewDecoder(resp.Body).Decode(&session); err != nil {
			t.Fatalf("decode session: %v", err)
		}

		return session.SessionURL
	}

	body := func(url string) []byte {
		resp := h.do(http.MethodGet, url, nil)
		assertStatus(t, resp, http.StatusOK)

		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}

		return got
	}

	first := open(folderID)
	second := open(otherFolder)

	if !bytes.Equal(body(first), h.movie) {
		t.Fatal("the first folder's grant streamed another folder's file")
	}

	if !bytes.Equal(body(second), otherMovie) {
		t.Fatal("the second folder's grant streamed another folder's file")
	}

	// 3. Dropping one folder leaves the other servable.
	h.index.Remove(otherFolder)

	if !bytes.Equal(body(first), h.movie) {
		t.Fatal("removing one folder broke the other folder's session")
	}

	assertStatus(t, h.do(http.MethodGet, second, nil), http.StatusNotFound)
	assertStatus(t, h.postSession(h.signForFolder(movieRel, otherFolder)), http.StatusNotFound)
}

func TestRevokedSessionsAre404(t *testing.T) {
	h := newHarness(t)

	first := h.sign(h.claims(movieRel))
	keep := h.openSession(movieRel)

	resp := h.postSession(first)
	assertStatus(t, resp, http.StatusCreated)

	var revoked sessionResponse
	if err := json.NewDecoder(resp.Body).Decode(&revoked); err != nil {
		t.Fatalf("decode: %v", err)
	}

	firstClaims := decodeClaims(t, first)
	h.server.RevokeJTI(firstClaims.JTI)

	assertStatus(t, h.do(http.MethodGet, revoked.SessionURL, nil), http.StatusNotFound)
	assertStatus(t, h.do(http.MethodGet, keep.SessionURL, nil), http.StatusOK)

	h.server.RevokeAll()

	assertStatus(t, h.do(http.MethodGet, keep.SessionURL, nil), http.StatusNotFound)
}

func decodeClaims(t *testing.T, raw string) grant.Claims {
	t.Helper()

	segment, _, _ := strings.Cut(raw, ".")

	payload, err := base64.RawURLEncoding.DecodeString(segment)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	var claims grant.Claims
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	return claims
}

func TestUnknownTokenIs404(t *testing.T) {
	h := newHarness(t)

	resp := h.do(http.MethodGet, h.http.URL+"/v1/s/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/stream", nil)
	assertStatus(t, resp, http.StatusNotFound)
	errorCode(t, resp)
}

func TestRevokeAllCutsAStreamInFlight(t *testing.T) {
	h := newHarness(t)

	// 1. Larger than the socket buffers on both ends, so the copy is still
	// running when the revoke lands.
	big := bytes.Repeat([]byte("0123456789abcdef"), 2<<20)
	h.writeFile("Movies/Big.mkv", big)
	h.rescan(nil)

	session := h.openSession("Movies/Big.mkv")
	resp := h.do(http.MethodGet, session.SessionURL, nil)
	assertStatus(t, resp, http.StatusOK)

	// 2. One chunk arrives, then the session is revoked.
	chunk := make([]byte, 32<<10)
	if _, err := io.ReadFull(resp.Body, chunk); err != nil {
		t.Fatalf("read the first chunk: %v", err)
	}

	h.server.RevokeAll()

	// 3. The rest of the body errors or ends short of Content-Length.
	rest, err := io.ReadAll(resp.Body)
	if err == nil && int64(len(chunk)+len(rest)) == resp.ContentLength {
		t.Fatalf("the whole %d bytes arrived after the session was revoked", resp.ContentLength)
	}
}

func TestEveryRouteIsNoStore(t *testing.T) {
	h := newHarness(t)

	assertStatus(t, h.do(http.MethodGet, h.http.URL+"/nope", nil), http.StatusNotFound)
	assertStatus(t, h.do(http.MethodDelete, h.http.URL+"/v1/ping", nil), http.StatusMethodNotAllowed)
}

func TestEveryAnswerIsNoSniff(t *testing.T) {
	h := newHarness(t)
	h.setWebOrigins(webOrigin)

	cases := map[string]*http.Response{
		"an ordinary route": h.do(http.MethodGet, h.http.URL+"/v1/ping", nil),
		"a mux 404":         h.do(http.MethodGet, h.http.URL+"/nope", nil),
		"a mux 405":         h.do(http.MethodDelete, h.http.URL+"/v1/ping", nil),
		"a CORS preflight": h.do(http.MethodOptions, h.http.URL+"/v1/relay/sessions", map[string]string{
			"Origin":                        webOrigin,
			"Access-Control-Request-Method": http.MethodPost,
		}),
	}

	for name, resp := range cases {
		if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("X-Content-Type-Options = %q on %s (%d), want nosniff", got, name, resp.StatusCode)
		}
	}
}

func TestSessionLifetimeFollowsTheDuration(t *testing.T) {
	cases := []struct {
		name     string
		duration float64
		want     time.Duration
	}{
		{"unknown duration gets the floor", 0, 6 * time.Hour},
		{"short film gets the floor", 2 * 3600, 6 * time.Hour},
		{"long film gets one and a half times", 10 * 3600, 15 * time.Hour},
		{"marathon is capped", 20 * 3600, 24 * time.Hour},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.rescan(&scan.Facts{Duration: tc.duration})

			start := h.clock()
			session := h.openSession(movieRel)

			want := start.Add(tc.want).UTC().Format(time.RFC3339)
			if session.ExpiresAt != want {
				t.Fatalf("expires_at = %q, want %q", session.ExpiresAt, want)
			}

			h.advance(tc.want - time.Second)
			assertStatus(t, h.do(http.MethodHead, session.SessionURL, nil), http.StatusOK)

			h.advance(time.Second)
			assertStatus(t, h.do(http.MethodHead, session.SessionURL, nil), http.StatusNotFound)
		})
	}
}

// writeSidecars writes rel -> body below the root and rescans.
func (h *harness) writeSidecars(files map[string][]byte) {
	h.t.Helper()

	for rel, body := range files {
		h.writeFile(rel, body)
	}

	h.rescan(nil)
}

// subtitleBase is the session URL without /stream: the prefix of its
// subtitle URLs.
func subtitleBase(session sessionResponse) string {
	return strings.TrimSuffix(session.SessionURL, "/stream")
}

func assertTextBody(t *testing.T, resp *http.Response, wantType, wantBody string) {
	t.Helper()

	assertStatus(t, resp, http.StatusOK)

	mediaType, params, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != wantType || params["charset"] != "utf-8" {
		t.Fatalf("Content-Type = %q, want %s with charset utf-8", resp.Header.Get("Content-Type"), wantType)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if string(body) != wantBody {
		t.Fatalf("body = %q, want %q", body, wantBody)
	}
}

func TestSessionListsSubtitlesOnTheSessionBase(t *testing.T) {
	const remote = "w-0123456789abcdef.watchools.com"

	h := newHarness(t)
	h.writeSidecars(map[string][]byte{
		"Movies/Heat.1995.Commentary.vtt": []byte("WEBVTT\n"),
		"Movies/Heat.1995.tr.srt":         []byte("1\n"),
		"Movies/Other.srt":                []byte("not this film's"),
	})

	// 1. On the LAN the subtitles sit on the session's http base.
	session := h.openSession(movieRel)
	base := subtitleBase(session)

	if len(session.Subtitles) != 2 {
		t.Fatalf("subtitles = %+v, want two", session.Subtitles)
	}

	first, second := session.Subtitles[0], session.Subtitles[1]
	if first.URL != base+"/subs/0" || first.Language != nil || first.Title != "Commentary" {
		t.Fatalf("subtitles[0] = %+v, want %s/subs/0, no language, Commentary", first, base)
	}

	if second.URL != base+"/subs/1" || second.Language == nil || *second.Language != "tr" || second.Title != "SRT" {
		t.Fatalf("subtitles[1] = %+v, want %s/subs/1, tr, SRT", second, base)
	}

	// 2. Through the remote host they are https on that host, like session_url.
	h.setRemoteHost(remote)

	body, err := json.Marshal(map[string]string{"grant": h.sign(h.claims(movieRel))})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, h.http.URL+"/v1/sessions",
		bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}

	req.Host = remote

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/sessions: %v", err)
	}
	defer resp.Body.Close()

	assertStatus(t, resp, http.StatusCreated)

	var remoteSession sessionResponse
	if err := json.NewDecoder(resp.Body).Decode(&remoteSession); err != nil {
		t.Fatalf("decode session: %v", err)
	}

	remoteBase := subtitleBase(remoteSession)
	if !strings.HasPrefix(remoteBase, "https://"+remote+"/v1/s/") || len(remoteSession.Subtitles) != 2 ||
		remoteSession.Subtitles[0].URL != remoteBase+"/subs/0" {
		t.Fatalf("remote session = %+v, want subtitles on https://%s", remoteSession, remote)
	}
}

func TestASessionWithoutSidecarsListsAnEmptyArray(t *testing.T) {
	h := newHarness(t)

	resp := h.postSession(h.sign(h.claims(movieRel)))
	assertStatus(t, resp, http.StatusCreated)

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	if !bytes.Contains(body, []byte(`"subtitles":[]`)) {
		t.Fatalf("session = %s, want an empty subtitles array", body)
	}
}

func TestSubtitlesAreServedAsUTF8Text(t *testing.T) {
	h := newHarness(t)

	// "Karşı" in cp1254 (ş 0xFE, ı 0xFD), and "şı" in UTF-16LE with its BOM.
	const vtt = "WEBVTT\n\n00:01.000 --> 00:02.000\nşı\n"

	h.writeSidecars(map[string][]byte{
		"Movies/Heat.1995.en.srt": []byte("1\nKar\xfe\xfd\n"),
		"Movies/Heat.1995.tr.srt": []byte("1\nMerhaba dünya\n"),
		"Movies/Heat.1995.uk.srt": {0xff, 0xfe, 0x5f, 0x01, 0x31, 0x01},
		"Movies/Heat.1995.vtt":    []byte(vtt),
	})

	base := subtitleBase(h.openSession(movieRel))

	assertTextBody(t, h.do(http.MethodGet, base+"/subs/0", nil), "text/plain", "1\nKarşı\n")
	assertTextBody(t, h.do(http.MethodGet, base+"/subs/1", nil), "text/plain", "1\nMerhaba dünya\n")
	assertTextBody(t, h.do(http.MethodGet, base+"/subs/2", nil), "text/plain", "şı")
	assertTextBody(t, h.do(http.MethodGet, base+"/subs/3", nil), "text/vtt", vtt)

	for _, n := range []string{"4", "9", "-1", "01", "abc"} {
		resp := h.do(http.MethodGet, base+"/subs/"+n, nil)
		assertStatus(t, resp, http.StatusNotFound)
		errorCode(t, resp)
	}
}

func TestSubtitlesNeedALiveSession(t *testing.T) {
	h := newHarness(t)
	h.writeSidecars(map[string][]byte{
		"Movies/Heat.1995.tr.srt": []byte("1\n"),
	})

	// 1. Expired.
	expired := subtitleBase(h.openSession(movieRel))
	assertStatus(t, h.do(http.MethodGet, expired+"/subs/0", nil), http.StatusOK)

	h.advance(sessionFloor)
	assertStatus(t, h.do(http.MethodGet, expired+"/subs/0", nil), http.StatusNotFound)

	// 2. Revoked.
	revoked := subtitleBase(h.openSession(movieRel))
	assertStatus(t, h.do(http.MethodGet, revoked+"/subs/0", nil), http.StatusOK)

	h.server.RevokeAll()
	assertStatus(t, h.do(http.MethodGet, revoked+"/subs/0", nil), http.StatusNotFound)

	// 3. Never issued.
	unknown := h.http.URL + "/v1/s/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/subs/0"
	assertStatus(t, h.do(http.MethodGet, unknown, nil), http.StatusNotFound)
}

func TestARescanAddingASidecarDoesNotShiftAnOpenSessionsSubtitles(t *testing.T) {
	h := newHarness(t)
	h.writeSidecars(map[string][]byte{
		"Movies/Heat.1995.tr.srt": []byte("1\nTurkish\n"),
	})

	// 1. The session lists tr at subs/0.
	base := subtitleBase(h.openSession(movieRel))
	assertTextBody(t, h.do(http.MethodGet, base+"/subs/0", nil), "text/plain", "1\nTurkish\n")

	// 2. A rescan finds a sidecar that sorts first; the open session still
	// serves the file it listed, and knows no position it never listed.
	h.writeSidecars(map[string][]byte{
		"Movies/Heat.1995.en.srt": []byte("1\nEnglish\n"),
	})

	assertTextBody(t, h.do(http.MethodGet, base+"/subs/0", nil), "text/plain", "1\nTurkish\n")
	assertStatus(t, h.do(http.MethodGet, base+"/subs/1", nil), http.StatusNotFound)

	// 3. A session opened after the rescan lists the new order.
	fresh := subtitleBase(h.openSession(movieRel))
	assertTextBody(t, h.do(http.MethodGet, fresh+"/subs/0", nil), "text/plain", "1\nEnglish\n")
}

func TestSubtitleSwappedForASymlinkOutOfTheRootIsRefused(t *testing.T) {
	h := newHarness(t)
	h.writeSidecars(map[string][]byte{
		"Movies/Heat.1995.tr.srt": []byte("1\n"),
	})

	base := subtitleBase(h.openSession(movieRel))

	outside := filepath.Join(t.TempDir(), "secret.srt")
	if err := os.WriteFile(outside, []byte("outside the root"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	sidecar := filepath.Join(h.root, "Movies", "Heat.1995.tr.srt")
	if err := os.Remove(sidecar); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	if err := os.Symlink(outside, sidecar); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	resp := h.do(http.MethodGet, base+"/subs/0", nil)
	assertStatus(t, resp, http.StatusNotFound)

	body, _ := io.ReadAll(resp.Body)
	if bytes.Contains(body, []byte("outside the root")) {
		t.Fatal("served bytes from outside the root")
	}
}

func TestASidecarPathLeavingTheRootOrNotASubtitleIsRefused(t *testing.T) {
	h := newHarness(t)

	secret := filepath.Join(filepath.Dir(h.root), "secret.srt")
	if err := os.WriteFile(secret, []byte("outside the root"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	h.index.Put(folderID, h.root, []scan.Item{
		{
			PathHash: pathHash(movieRel),
			RawRel:   movieRel,
			Size:     int64(len(h.movie)),
			Subtitles: []scan.Sidecar{
				{RawRel: "../secret.srt", Title: "SRT"},
				{RawRel: movieRel, Title: "MKV"},
			},
		},
	})

	base := subtitleBase(h.openSession(movieRel))

	for _, n := range []string{"0", "1"} {
		resp := h.do(http.MethodGet, base+"/subs/"+n, nil)
		assertStatus(t, resp, http.StatusNotFound)

		body, _ := io.ReadAll(resp.Body)
		if bytes.Contains(body, []byte("outside the root")) || bytes.Contains(body, h.movie[:20]) {
			t.Fatalf("subs/%s served a file that is not an indexed subtitle", n)
		}
	}
}

// fakeRun is one process the fake ffmpeg started; the test writes its files.
type fakeRun struct {
	args  []string
	input *os.File
	start int
	dir   string
	// out is an extraction's output file, empty for an HLS run.
	out string

	once   sync.Once
	done   chan struct{}
	err    error
	mu     sync.Mutex
	killed bool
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

	r.exit(fmt.Errorf("signal: killed"))
}

func (r *fakeRun) exit(err error) {
	r.once.Do(func() {
		r.err = err
		close(r.done)
	})
}

func (r *fakeRun) wasKilled() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.killed
}

func (r *fakeRun) write(t *testing.T, name, body string) {
	t.Helper()

	if err := os.WriteFile(filepath.Join(r.dir, name), []byte(body), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

// fakeFFmpeg is the injected transcode.Starter.
type fakeFFmpeg struct {
	mu      sync.Mutex
	runs    int
	started chan *fakeRun
}

func newFakeFFmpeg() *fakeFFmpeg {
	return &fakeFFmpeg{started: make(chan *fakeRun, 64)}
}

func (f *fakeFFmpeg) start(args []string, input *os.File) (transcode.Process, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	run := &fakeRun{
		args:  args,
		input: input,
		done:  make(chan struct{}),
	}

	// An extraction's first output follows -f webvtt; an encode or a remux
	// writes beside its last argument.
	for at, arg := range args {
		switch arg {
		case "-start_number", "-segment_start_number":
			run.start, _ = strconv.Atoi(args[at+1])
		case "webvtt":
			if run.out == "" && args[at-1] == "-f" {
				run.out = args[at+1]
			}
		}
	}

	run.dir = filepath.Dir(args[len(args)-1])

	f.runs++
	f.started <- run

	return run, nil
}

func (f *fakeFFmpeg) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.runs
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

// everySixSeconds is the keyframe reader of a movie keyed every 6 s.
func everySixSeconds(context.Context, *os.File, string) ([]float64, error) {
	keyframes := []float64{}

	for at := 0; at < 7200; at += transcode.SegmentSeconds {
		keyframes = append(keyframes, float64(at))
	}

	return keyframes, nil
}

// movieFacts is a 2 hour 4K HEVC file with an AAC track, a text and an image
// subtitle.
func movieFacts() *scan.Facts {
	return &scan.Facts{
		Duration:     7200,
		Container:    "matroska,webm",
		VideoCodec:   "hevc",
		Width:        3840,
		Height:       2160,
		Bitrate:      40_000_000,
		VideoProfile: "Main 10",
		BitDepth:     10,
		VideoRange:   scan.RangeHDR10,
		FrameRate:    23.976,
		AudioStreams: []scan.AudioStream{
			{Index: 1, Codec: "aac", Channels: 6, Language: "eng", Default: true},
		},
		SubtitleStreams: []scan.SubtitleStream{
			{Index: 2, Codec: "subrip", Language: "tur"},
			{Index: 3, Codec: "hdmv_pgs_subtitle", Language: "eng"},
		},
	}
}

func transcodePlay() *grant.Play {
	return &grant.Play{
		Mode:    grant.ModeTranscode,
		Segment: grant.SegmentTS,
		Video: grant.PlayVideo{
			Codec:  grant.VideoH264,
			Height: 720,
			Kbps:   3600,
		},
		Audio: grant.PlayAudio{
			Index:    1,
			Codec:    grant.AudioAAC,
			Channels: 2,
			Kbps:     192,
		},
		Subs: []int{2, 3},
	}
}

func remuxPlay() *grant.Play {
	play := transcodePlay()
	play.Mode = grant.ModeRemux
	play.Video = grant.PlayVideo{Codec: grant.VideoCopy}

	return play
}

// postStream posts a fresh stream grant for the movie with play.
func (h *harness) postStream(play *grant.Play) *http.Response {
	h.t.Helper()

	claims := h.claims(movieRel)
	claims.Kind = grant.KindStream
	claims.Play = play

	return h.postSession(h.sign(claims))
}

func (h *harness) openStream(play *grant.Play) sessionResponse {
	h.t.Helper()

	resp := h.postStream(play)
	assertStatus(h.t, resp, http.StatusCreated)

	var session sessionResponse
	if err := json.NewDecoder(resp.Body).Decode(&session); err != nil {
		h.t.Fatalf("decode session: %v", err)
	}

	return session
}

// getAsync GETs url on its own goroutine.
func (h *harness) getAsync(url string) <-chan *http.Response {
	answers := make(chan *http.Response, 1)

	go func() {
		req, err := http.NewRequestWithContext(h.t.Context(), http.MethodGet, url, nil)
		if err != nil {
			answers <- nil

			return
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			answers <- nil

			return
		}

		answers <- resp
	}()

	return answers
}

func awaitResponse(t *testing.T, answers <-chan *http.Response) *http.Response {
	t.Helper()

	select {
	case resp := <-answers:
		if resp == nil {
			t.Fatal("the request failed")
		}

		t.Cleanup(func() { _ = resp.Body.Close() })

		return resp
	case <-time.After(5 * time.Second):
		t.Fatal("the request never answered")

		return nil
	}
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	return string(body)
}

func TestAStreamGrantOpensAnHLSSession(t *testing.T) {
	h := newHarness(t)
	h.rescan(movieFacts())

	// 1. The answer adds the master playlist and the embedded text subtitle.
	session := h.openStream(transcodePlay())
	base := strings.TrimSuffix(session.SessionURL, "/stream")

	if session.HLSURL != base+"/master.m3u8" {
		t.Fatalf("hls_url = %q, want %s/master.m3u8", session.HLSURL, base)
	}

	if len(session.Subtitles) != 1 {
		t.Fatalf("subtitles = %+v, want the text stream only", session.Subtitles)
	}

	embedded := session.Subtitles[0]
	if embedded.URL != base+"/vtt/0.vtt" || embedded.Language == nil || *embedded.Language != "tur" ||
		embedded.Title != "VTT" {
		t.Fatalf("subtitles[0] = %+v, want %s/vtt/0.vtt, tur, VTT", embedded, base)
	}

	// 2. One variant, with its codecs.
	master := h.do(http.MethodGet, session.HLSURL, nil)
	assertStatus(t, master, http.StatusOK)

	if got := master.Header.Get("Content-Type"); got != "application/vnd.apple.mpegurl" {
		t.Fatalf("master Content-Type = %q", got)
	}

	body := readBody(t, master)
	if strings.Count(body, "#EXT-X-STREAM-INF:") != 1 || !strings.Contains(body, `CODECS="avc1.640028,mp4a.40.2"`) {
		t.Fatalf("master =\n%s\nwant one variant with CODECS", body)
	}

	// 3. The variant lists 1200 segments of the two hours.
	variant := readBody(t, h.do(http.MethodGet, base+"/v.m3u8", nil))
	if strings.Count(variant, "#EXTINF:") != 1200 || !strings.Contains(variant, "seg/1199.ts\n#EXT-X-ENDLIST") {
		t.Fatalf("variant has %d segments, want 1200", strings.Count(variant, "#EXTINF:"))
	}

	if h.ffmpeg.count() != 0 {
		t.Fatalf("playlists started %d runs, want none", h.ffmpeg.count())
	}
}

func TestASegmentIsServedOnceTheNextOneExists(t *testing.T) {
	h := newHarness(t)
	h.rescan(movieFacts())
	base := strings.TrimSuffix(h.openStream(transcodePlay()).SessionURL, "/stream")

	answers := h.getAsync(base + "/seg/0.ts")
	run := h.ffmpeg.next(t)

	if run.start != 0 || run.input == nil {
		t.Fatalf("run start %d, input %v; want 0 and the item file", run.start, run.input)
	}

	run.write(t, "0.ts", "segment zero")

	select {
	case <-answers:
		t.Fatal("seg/0.ts answered before 1.ts existed")
	case <-time.After(300 * time.Millisecond):
	}

	run.write(t, "1.ts", "partial")

	resp := awaitResponse(t, answers)
	assertStatus(t, resp, http.StatusOK)

	if got := resp.Header.Get("Content-Type"); got != "video/mp2t" {
		t.Fatalf("segment Content-Type = %q", got)
	}

	if body := readBody(t, resp); body != "segment zero" {
		t.Fatalf("seg/0.ts = %q", body)
	}
}

func TestASegmentFarAheadRestartsTheEncoder(t *testing.T) {
	h := newHarness(t)
	h.rescan(movieFacts())
	base := strings.TrimSuffix(h.openStream(remuxPlay()).SessionURL, "/stream")

	first := h.getAsync(base + "/seg/0.ts")
	run := h.ffmpeg.next(t)
	run.write(t, "0.ts", "0")
	run.write(t, "1.ts", "1")
	assertStatus(t, awaitResponse(t, first), http.StatusOK)

	_ = h.getAsync(base + "/seg/40.ts")
	restarted := h.ffmpeg.next(t)

	if restarted.start != 40 || !run.wasKilled() {
		t.Fatalf("restart at %d, first killed %v; want 40 and a kill", restarted.start, run.wasKilled())
	}
}

func TestSegmentNamesAreCanonicalIntegers(t *testing.T) {
	h := newHarness(t)
	h.rescan(movieFacts())
	base := strings.TrimSuffix(h.openStream(transcodePlay()).SessionURL, "/stream")

	for _, name := range []string{
		"..%2Fstate.json",
		"..%2F..%2Fstate.json",
		"01.ts",
		"+1.ts",
		"-1.ts",
		"1",
		"1.m4s",
		"abc.ts",
		"1200.ts",
	} {
		resp := h.do(http.MethodGet, base+"/seg/"+name, nil)
		assertStatus(t, resp, http.StatusNotFound)
		errorCode(t, resp)
	}

	for _, path := range []string{"/init.mp4", "/vtt/1.vtt", "/vtt/00.vtt", "/vtt/0.srt"} {
		assertStatus(t, h.do(http.MethodGet, base+path, nil), http.StatusNotFound)
	}

	if h.ffmpeg.count() != 0 {
		t.Fatalf("refused names started %d runs", h.ffmpeg.count())
	}
}

func TestHeadOnARenditionFileStartsNoFFmpeg(t *testing.T) {
	h := newHarness(t)
	h.rescan(movieFacts())

	play := remuxPlay()
	play.Segment = grant.SegmentFMP4
	base := strings.TrimSuffix(h.openStream(play).SessionURL, "/stream")

	for _, path := range []string{"/seg/0.m4s", "/init.mp4", "/vtt/0.vtt"} {
		resp := h.do(http.MethodHead, base+path, nil)
		assertStatus(t, resp, http.StatusMethodNotAllowed)

		if got := resp.Header.Get("Allow"); got != http.MethodGet {
			t.Fatalf("HEAD %s Allow = %q, want GET", path, got)
		}
	}

	// The playlists are text the session already holds: HEAD stays cheap.
	assertStatus(t, h.do(http.MethodHead, base+"/master.m3u8", nil), http.StatusOK)

	if h.ffmpeg.count() != 0 {
		t.Fatalf("HEAD started %d runs, want none", h.ffmpeg.count())
	}
}

func TestAnEmbeddedSubtitleIsServedAsWebVTT(t *testing.T) {
	h := newHarness(t)
	h.rescan(movieFacts())
	base := strings.TrimSuffix(h.openStream(remuxPlay()).SessionURL, "/stream")

	answers := h.getAsync(base + "/vtt/0.vtt")
	run := h.ffmpeg.next(t)

	if err := os.WriteFile(run.out, []byte("WEBVTT\n"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	run.exit(nil)

	assertTextBody(t, awaitResponse(t, answers), "text/vtt", "WEBVTT\n")
}

func TestRevokeKillsTheEncoder(t *testing.T) {
	h := newHarness(t)
	h.rescan(movieFacts())

	open := func() (string, *fakeRun) {
		base := strings.TrimSuffix(h.openStream(remuxPlay()).SessionURL, "/stream")
		_ = h.getAsync(base + "/seg/0.ts")

		return base, h.ffmpeg.next(t)
	}

	// 1. One jti.
	base, run := open()
	sessions := h.server.sessions
	sessions.mu.Lock()

	var jti string
	for _, found := range sessions.byToken {
		jti = found.jti
	}

	sessions.mu.Unlock()
	h.server.RevokeJTI(jti)

	if !run.wasKilled() {
		t.Fatal("RevokeJTI left ffmpeg running")
	}

	assertStatus(t, h.do(http.MethodGet, base+"/master.m3u8", nil), http.StatusNotFound)

	// 2. Every session.
	_, run = open()
	h.server.RevokeAll()

	if !run.wasKilled() {
		t.Fatal("RevokeAll left ffmpeg running")
	}

	// 3. The worker stopping.
	_, run = open()
	h.server.Close()

	if !run.wasKilled() {
		t.Fatal("Close left ffmpeg running")
	}
}

func TestATranscodeOverTheCapIsBusy(t *testing.T) {
	h := newHarnessWith(t, capability.Encoder{Name: "libx264", Codec: "h264", FPS1080p: 120})
	h.rescan(movieFacts())

	h.openStream(transcodePlay())

	resp := h.postStream(transcodePlay())
	assertStatus(t, resp, http.StatusServiceUnavailable)

	if code := errorCode(t, resp); code != "busy" {
		t.Fatalf("error = %q, want busy", code)
	}

	// A remux takes no transcode slot.
	h.openStream(remuxPlay())
}

func TestAStreamGrantThatCannotPlayIs409(t *testing.T) {
	h := newHarnessWith(t)

	cases := []struct {
		name  string
		facts *scan.Facts
		play  *grant.Play
		code  string
	}{
		{"unknown facts", nil, remuxPlay(), "unknown_facts"},
		{"no encoder", movieFacts(), transcodePlay(), "no_encoder"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h.rescan(tc.facts)

			resp := h.postStream(tc.play)
			assertStatus(t, resp, http.StatusConflict)

			if code := errorCode(t, resp); code != tc.code {
				t.Fatalf("error = %q, want %s", code, tc.code)
			}
		})
	}
}

func TestAFileSessionStreamsTheOriginalAndMeasuresSpeed(t *testing.T) {
	h := newHarness(t)
	h.rescan(movieFacts())

	direct := grant.Play{
		Mode:    grant.ModeDirect,
		Segment: grant.SegmentTS,
		Video:   grant.PlayVideo{Codec: grant.VideoCopy},
		Audio:   grant.PlayAudio{Index: 1, Codec: grant.AudioCopy},
	}

	sessions := map[string]sessionResponse{
		"file grant":          h.openSession(movieRel),
		"direct stream grant": h.openStream(&direct),
	}

	for name, session := range sessions {
		t.Run(name, func(t *testing.T) {
			base := strings.TrimSuffix(session.SessionURL, "/stream")

			if session.HLSURL != "" {
				t.Fatalf("hls_url = %q, want none", session.HLSURL)
			}

			stream := h.do(http.MethodGet, session.SessionURL, nil)
			assertStatus(t, stream, http.StatusOK)

			if body := readBody(t, stream); body != string(h.movie) {
				t.Fatal("the stream is not the original file")
			}

			speed := h.do(http.MethodGet, base+"/speed?bytes=1048576", nil)
			assertStatus(t, speed, http.StatusOK)

			if body := readBody(t, speed); len(body) != 1<<20 {
				t.Fatalf("speed body = %d bytes, want 1 MiB", len(body))
			}

			for _, query := range []string{"", "?bytes=0", "?bytes=01", "?bytes=10485761", "?bytes=abc"} {
				resp := h.do(http.MethodGet, base+"/speed"+query, nil)
				assertStatus(t, resp, http.StatusBadRequest)
				errorCode(t, resp)
			}

			assertStatus(t, h.do(http.MethodGet, base+"/master.m3u8", nil), http.StatusNotFound)
			assertStatus(t, h.do(http.MethodGet, base+"/seg/0.ts", nil), http.StatusNotFound)
		})
	}

	if h.ffmpeg.count() != 0 {
		t.Fatalf("file sessions started %d runs", h.ffmpeg.count())
	}
}

func TestAFileSessionAnswerHasNoHLSURL(t *testing.T) {
	h := newHarness(t)

	body := readBody(t, h.postSession(h.sign(h.claims(movieRel))))
	if strings.Contains(body, "hls_url") {
		t.Fatalf("file session = %s, want no hls_url key", body)
	}
}

func TestSpeedNeedsALiveSession(t *testing.T) {
	h := newHarness(t)

	unknown := h.http.URL + "/v1/s/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA/speed?bytes=1"
	assertStatus(t, h.do(http.MethodGet, unknown, nil), http.StatusNotFound)
}

func (h *harness) relayClaims() grant.Claims {
	claims := h.claims(movieRel)
	claims.Kind = grant.KindRelay
	claims.Folder, claims.PathHash, claims.Item, claims.Rev = "", "", 0, 0
	claims.Src = "3b8e1f40-7c2d-4a9e-b5f1-6d0c2e8a4f17"
	claims.Host = "http://panel.example.test:8080"

	return claims
}

func (h *harness) postRelay(raw string) *http.Response {
	h.t.Helper()

	body, err := json.Marshal(map[string]any{
		"grant": raw,
		"credential": map[string]string{
			"kind":     "xtream",
			"base_url": "http://panel.example.test:8080",
			"username": "demo",
			"password": "demo",
		},
		"user_agent": "VLC/3.0.20 LibVLC/3.0.20",
	})
	if err != nil {
		h.t.Fatalf("Marshal: %v", err)
	}

	resp, err := http.Post(h.http.URL+"/v1/relay/sessions", "application/json", bytes.NewReader(body))
	if err != nil {
		h.t.Fatalf("POST /v1/relay/sessions: %v", err)
	}

	h.t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

func TestARelayGrantOpensNoPlaybackSession(t *testing.T) {
	h := newHarness(t)

	resp := h.postSession(h.sign(h.relayClaims()))
	assertStatus(t, resp, http.StatusForbidden)

	if code := errorCode(t, resp); code != "wrong_kind" {
		t.Fatalf("error = %q, want wrong_kind", code)
	}
}

func TestTheRelayRoutesAreMountedBehindTheSameGuarantees(t *testing.T) {
	h := newHarness(t)
	h.setWebOrigins(webOrigin)

	// 1. A file grant on the relay route is the wrong kind.
	wrong := h.postRelay(h.sign(h.claims(movieRel)))
	assertStatus(t, wrong, http.StatusForbidden)

	if code := errorCode(t, wrong); code != "wrong_kind" {
		t.Fatalf("error = %q, want wrong_kind", code)
	}

	// 2. A relay grant opens a relay session on the request origin.
	resp := h.postRelay(h.sign(h.relayClaims()))
	assertStatus(t, resp, http.StatusCreated)

	var answer struct {
		RelayURL string `json:"relay_url"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		t.Fatalf("decode: %v", err)
	}

	if !strings.HasPrefix(answer.RelayURL, h.http.URL+"/v1/r/") {
		t.Fatalf("relay_url = %q, want it on %s", answer.RelayURL, h.http.URL)
	}

	// 3. The live routes reach the configured live handler, CORS and
	// no-store included.
	live := h.do(http.MethodPost, answer.RelayURL+"/live", map[string]string{"Origin": webOrigin})
	assertStatus(t, live, http.StatusAccepted)
	assertAllowed(t, live, webOrigin)

	// 4. Revoking every session ends the relay sessions, and their live
	// channels, too.
	h.server.RevokeAll()
	assertStatus(t, h.do(http.MethodDelete, answer.RelayURL, nil), http.StatusNotFound)

	if calls := h.live.recorded(); !slices.Equal(calls, []string{"start", "end"}) {
		t.Fatalf("live calls = %v, want start then end", calls)
	}
}

// stubLive is the live handler of the harness; it records its calls.
type stubLive struct {
	mu    sync.Mutex
	calls []string
}

func (l *stubLive) record(call string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.calls = append(l.calls, call)
}

func (l *stubLive) recorded() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.calls)
}

func (l *stubLive) Start(w http.ResponseWriter, _ *http.Request, _ *relay.Session) {
	l.record("start")
	w.WriteHeader(http.StatusAccepted)
}

func (l *stubLive) Stop(w http.ResponseWriter, _ *http.Request, _ *relay.Session) {
	l.record("stop")
	w.WriteHeader(http.StatusNoContent)
}

func (l *stubLive) Serve(w http.ResponseWriter, _ *http.Request, _ *relay.Session) {
	l.record("serve")
	w.WriteHeader(http.StatusOK)
}

func (l *stubLive) End(*relay.Session) {
	l.record("end")
}

func TestAServerRunsAndClosesTheTranscodeManagerItIsGiven(t *testing.T) {
	transcodes := transcode.NewManager(transcode.Config{
		CacheRoot: t.TempDir(),
	})

	server := New(Config{
		CacheRoot:  t.TempDir(),
		Transcodes: transcodes,
	})

	if server.transcodes != transcodes {
		t.Fatal("the server built its own transcode manager")
	}

	server.Close()

	if _, ok := transcodes.TakeSlot(); ok {
		t.Fatal("a slot was free after the server closed its transcode manager")
	}
}

func TestDeleteEndsAPlaybackSessionAndFreesItsTranscodeSlot(t *testing.T) {
	h := newHarnessWith(t, capability.Encoder{Name: "libx264", Codec: "h264", FPS1080p: 120})
	h.rescan(movieFacts())

	session := h.openStream(transcodePlay())
	base := strings.TrimSuffix(session.SessionURL, "/stream")
	_ = h.getAsync(base + "/seg/0.ts")
	run := h.ffmpeg.next(t)

	assertStatus(t, h.do(http.MethodDelete, base, nil), http.StatusNoContent)

	if !run.wasKilled() {
		t.Fatal("DELETE left ffmpeg running")
	}

	assertStatus(t, h.do(http.MethodGet, base+"/master.m3u8", nil), http.StatusNotFound)
	assertStatus(t, h.do(http.MethodDelete, base, nil), http.StatusNotFound)

	// The slot is free: the one libx264 transcode can open again.
	h.openStream(transcodePlay())
}

func TestDeleteOfAnUnknownOrExpiredPlaybackSessionIs404(t *testing.T) {
	h := newHarness(t)
	session := h.openSession(movieRel)
	base := strings.TrimSuffix(session.SessionURL, "/stream")

	assertStatus(t, h.do(http.MethodDelete, h.http.URL+"/v1/s/unknown", nil), http.StatusNotFound)

	h.advance(sessionCeiling)
	assertStatus(t, h.do(http.MethodDelete, base, nil), http.StatusNotFound)
}

func TestAFileIsPlayingWhileASessionOfItWasUsedLately(t *testing.T) {
	h := newHarness(t)

	playing := func() bool { return h.server.Playing(folderID, pathHash(movieRel), time.Minute) }
	if playing() {
		t.Fatal("playing before any session")
	}

	opened := h.openSession(movieRel)
	if !playing() {
		t.Error("an opened session is not playing")
	}

	h.advance(2 * time.Minute)

	if playing() {
		t.Error("playing though nothing was asked for two minutes")
	}

	resp := h.do(http.MethodGet, opened.SessionURL, nil)
	assertStatus(t, resp, http.StatusOK)

	if !playing() {
		t.Error("a streamed session is not playing")
	}
}
