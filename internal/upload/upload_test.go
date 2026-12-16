package upload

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
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/state"
)

const workerID = "9d2f6c1e-4b7a-4c55-9e0d-2a8b3f71c6d4"

// harness is one worker process serving the upload routes on root; a
// restart is a second harness on the same root and keys.
type harness struct {
	t    *testing.T
	root string
	priv ed25519.PrivateKey
	kid  string
	keys []state.CloudKey

	mu        sync.Mutex
	now       time.Time
	jti       int
	completed int
	free      uint64

	store *Store
	http  *httptest.Server
}

func newHarness(t *testing.T) *harness {
	t.Helper()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	sum := sha256.Sum256(pub)
	h := &harness{
		t:    t,
		root: t.TempDir(),
		priv: priv,
		kid:  hex.EncodeToString(sum[:])[:16],
		now:  time.Unix(1795900000, 0),
		free: 1 << 40,
	}
	h.keys = []state.CloudKey{
		{
			Kid: h.kid,
			Pub: base64.RawURLEncoding.EncodeToString(pub),
		},
	}

	h.start()

	return h
}

// start opens the store on root and serves it, as a worker start does.
func (h *harness) start() {
	h.t.Helper()

	store, err := Open(StoreConfig{
		Root:      h.root,
		Now:       h.clock,
		Completed: h.complete,
		Free:      h.freeSpace,
	})
	if err != nil {
		h.t.Fatalf("Open: %v", err)
	}

	h.serve(store)
}

// serve mounts the routes for store, nil being uploads off.
func (h *harness) serve(store *Store) {
	mux := http.NewServeMux()
	Mount(mux, Config{
		Store:    store,
		Verifier: grant.NewVerifier(workerID, func() []state.CloudKey { return h.keys }, h.clock),
	})

	h.store = store
	h.http = httptest.NewServer(mux)
	h.t.Cleanup(h.http.Close)
}

// restart drops the running server and starts another on the same root.
func (h *harness) restart() {
	h.http.Close()
	h.start()
}

func (h *harness) clock() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.now
}

func (h *harness) advance(d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.now = h.now.Add(d)
}

func (h *harness) complete() {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.completed++
}

func (h *harness) completions() int {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.completed
}

func (h *harness) freeSpace(string) (uint64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.free, nil
}

func (h *harness) claims(name string, size int64) grant.Claims {
	h.mu.Lock()
	h.jti++
	jti := fmt.Sprintf("00000000-0000-4000-8000-%012d", h.jti)
	now := h.now
	h.mu.Unlock()

	return grant.Claims{
		V:    1,
		Kid:  h.kid,
		Wid:  workerID,
		Kind: grant.KindUpload,
		Name: name,
		Size: size,
		IAT:  now.Unix(),
		EXP:  now.Unix() + 60,
		JTI:  jti,
	}
}

func (h *harness) sign(claims grant.Claims) string {
	payload, err := json.Marshal(claims)
	if err != nil {
		h.t.Fatalf("marshal claims: %v", err)
	}

	segment := base64.RawURLEncoding.EncodeToString(payload)

	return segment + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(h.priv, []byte(segment)))
}

func (h *harness) postGrant(raw string) *http.Response {
	h.t.Helper()

	body, _ := json.Marshal(map[string]string{
		"grant": raw,
	})

	resp, err := http.Post(h.http.URL+"/v1/uploads", "application/json", bytes.NewReader(body))
	if err != nil {
		h.t.Fatalf("POST /v1/uploads: %v", err)
	}

	h.t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

type created struct {
	UploadURL string `json:"upload_url"`
	Token     string `json:"token"`
}

func (h *harness) create(name string, size int64) created {
	h.t.Helper()

	resp := h.postGrant(h.sign(h.claims(name, size)))
	assertStatus(h.t, resp, http.StatusCreated)

	var answer created
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		h.t.Fatalf("decode 201: %v", err)
	}

	if !strings.HasPrefix(answer.UploadURL, h.http.URL+"/v1/uploads/") || answer.Token == "" {
		h.t.Fatalf("201 = %+v", answer)
	}

	return answer
}

// rebase points an upload_url minted by an earlier server at the current one.
func (h *harness) rebase(upload created) string {
	path := upload.UploadURL[strings.Index(upload.UploadURL, "/v1/uploads/"):]

	return h.http.URL + path
}

func (h *harness) head(upload created, token string) *http.Response {
	h.t.Helper()

	request, _ := http.NewRequest(http.MethodHead, h.rebase(upload), nil)
	request.Header.Set("Authorization", "Bearer "+token)

	return h.send(request)
}

func (h *harness) patch(upload created, offset int64, chunk []byte) *http.Response {
	h.t.Helper()

	request, _ := http.NewRequest(http.MethodPatch, h.rebase(upload), bytes.NewReader(chunk))
	request.Header.Set("Authorization", "Bearer "+upload.Token)
	request.Header.Set("Content-Type", "application/offset+octet-stream")
	request.Header.Set("Upload-Offset", strconv.FormatInt(offset, 10))

	return h.send(request)
}

func (h *harness) send(request *http.Request) *http.Response {
	h.t.Helper()

	resp, err := http.DefaultClient.Do(request)
	if err != nil {
		h.t.Fatalf("%s %s: %v", request.Method, request.URL.Path, err)
	}

	h.t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

func assertStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()

	if resp.StatusCode != want {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want %d; body %s", resp.StatusCode, want, body)
	}
}

func assertError(t *testing.T, resp *http.Response, status int, code string) {
	t.Helper()

	assertStatus(t, resp, status)

	var body struct {
		Error string `json:"error"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body.Error != code {
		t.Fatalf("error = %q (%v), want %q", body.Error, err, code)
	}
}

func assertOffset(t *testing.T, resp *http.Response, want int64) {
	t.Helper()

	if got := resp.Header.Get("Upload-Offset"); got != strconv.FormatInt(want, 10) {
		t.Fatalf("Upload-Offset = %q, want %d", got, want)
	}
}

func (h *harness) readRoot(name string) []byte {
	h.t.Helper()

	body, err := os.ReadFile(filepath.Join(h.root, name))
	if err != nil {
		h.t.Fatalf("read %s: %v", name, err)
	}

	return body
}

func (h *harness) partials() []string {
	h.t.Helper()

	entries, err := os.ReadDir(filepath.Join(h.root, PartialDir))
	if err != nil {
		h.t.Fatalf("read %s: %v", PartialDir, err)
	}

	var names []string
	for _, entry := range entries {
		if entry.Name() != sessionsFile {
			names = append(names, entry.Name())
		}
	}

	return names
}

func TestAThreeChunkUploadInterruptedAfterTheSecondResumesAfterARestart(t *testing.T) {
	h := newHarness(t)
	chunks := [][]byte{
		bytes.Repeat([]byte("a"), 10),
		bytes.Repeat([]byte("b"), 10),
		bytes.Repeat([]byte("c"), 7),
	}
	upload := h.create("Heat (1995).mkv", 27)

	head := h.head(upload, upload.Token)
	assertStatus(t, head, http.StatusOK)
	assertOffset(t, head, 0)

	for i, chunk := range chunks[:2] {
		resp := h.patch(upload, int64(i*10), chunk)
		assertStatus(t, resp, http.StatusNoContent)
		assertOffset(t, resp, int64((i+1)*10))
	}

	// The worker stops here; the session and the bytes written survive it.
	h.restart()

	head = h.head(upload, upload.Token)
	assertStatus(t, head, http.StatusOK)
	assertOffset(t, head, 20)

	if got := head.Header.Get("Upload-Length"); got != "27" {
		t.Errorf("Upload-Length = %q, want 27", got)
	}

	resp := h.patch(upload, 20, chunks[2])
	assertStatus(t, resp, http.StatusNoContent)
	assertOffset(t, resp, 27)

	if got, want := h.readRoot("Heat (1995).mkv"), bytes.Join(chunks, nil); !bytes.Equal(got, want) {
		t.Errorf("uploaded file = %q, want %q", got, want)
	}

	if partials := h.partials(); len(partials) != 0 {
		t.Errorf("partials left: %v", partials)
	}

	if h.completions() != 1 {
		t.Errorf("completions = %d, want 1", h.completions())
	}

	// A finished upload is gone: its URL answers nothing more.
	assertError(t, h.patch(upload, 27, nil), http.StatusNotFound, "not_found")
}

func TestNamesAreSanitisedIntoOneBaseNameInsideTheRoot(t *testing.T) {
	long := strings.Repeat("a", 296) + ".mkv"
	turkish := strings.Repeat("ş", 150) + ".mkv"

	tests := []struct {
		name string
		want string
	}{
		{name: "../x", want: "_x"},
		{name: "a/b", want: "a_b"},
		{name: `a\b:c*?.mkv`, want: "a_b_c__.mkv"},
		{name: "CON", want: "_CON"},
		{name: "con.mkv", want: "_con.mkv"},
		{name: "LPT1.srt", want: "_LPT1.srt"},
		{name: "a\x00b.mkv", want: "a_b.mkv"},
		{name: "x\x7fy\n.mkv", want: "x_y_.mkv"},
		{name: "movie. ", want: "movie"},
		{name: "..", want: "upload"},
		{name: "", want: "upload"},
		{name: "\xff\xfe.mkv", want: "_.mkv"},
		{name: long, want: strings.Repeat("a", 251) + ".mkv"},
		{name: turkish, want: strings.Repeat("ş", 125) + ".mkv"},
		{name: "a." + strings.Repeat("x", 300), want: ("a." + strings.Repeat("x", 300))[:255]},
	}

	for _, test := range tests {
		t.Run(strconv.Quote(test.name), func(t *testing.T) {
			got := sanitiseName(test.name)
			if got != test.want {
				t.Errorf("sanitiseName(%q) = %q, want %q", test.name, got, test.want)
			}

			if len(got) > maxNameBytes {
				t.Errorf("sanitiseName(%q) is %d bytes", test.name, len(got))
			}
		})
	}
}

func TestAnUploadNamedOutOfTheRootLandsInsideIt(t *testing.T) {
	h := newHarness(t)
	upload := h.create("../escape.mkv", 3)

	assertStatus(t, h.patch(upload, 0, []byte("abc")), http.StatusNoContent)

	if got := h.readRoot("_escape.mkv"); string(got) != "abc" {
		t.Errorf("file = %q", got)
	}

	if _, err := os.Lstat(filepath.Join(filepath.Dir(h.root), "escape.mkv")); err == nil {
		t.Error("a file was written next to the root")
	}
}

func TestASymlinkPlantedAtTheTargetIsNotFollowed(t *testing.T) {
	h := newHarness(t)
	outside := filepath.Join(t.TempDir(), "victim.mkv")

	if err := os.WriteFile(outside, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(outside, filepath.Join(h.root, "film.mkv")); err != nil {
		t.Fatal(err)
	}

	upload := h.create("film.mkv", 3)
	assertStatus(t, h.patch(upload, 0, []byte("new")), http.StatusNoContent)

	if got, _ := os.ReadFile(outside); string(got) != "keep" {
		t.Errorf("the link's target became %q", got)
	}

	if info, err := os.Lstat(filepath.Join(h.root, "film.mkv")); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Errorf("the planted link was replaced: %v", err)
	}

	if got := h.readRoot("film (1).mkv"); string(got) != "new" {
		t.Errorf("film (1).mkv = %q", got)
	}
}

func TestASecondUploadOfTheSameNameIsSuffixed(t *testing.T) {
	h := newHarness(t)

	for _, body := range []string{"one", "two", "333"} {
		upload := h.create("clip.mp4", 3)
		assertStatus(t, h.patch(upload, 0, []byte(body)), http.StatusNoContent)
	}

	for name, want := range map[string]string{
		"clip.mp4":     "one",
		"clip (1).mp4": "two",
		"clip (2).mp4": "333",
	} {
		if got := h.readRoot(name); string(got) != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

func TestThePartialIsInvisibleToTheScanUntilRenamed(t *testing.T) {
	h := newHarness(t)
	upload := h.create("Alien.mkv", 6)

	assertStatus(t, h.patch(upload, 0, []byte("abc")), http.StatusNoContent)

	items, err := scan.Scan(context.Background(), "folder", h.root, nil, nil)
	if err != nil || len(items) != 0 {
		t.Fatalf("scan mid-upload = %+v, %v; want no item", items, err)
	}

	assertStatus(t, h.patch(upload, 3, []byte("def")), http.StatusNoContent)

	items, err = scan.Scan(context.Background(), "folder", h.root, nil, nil)
	if err != nil || len(items) != 1 || items[0].RawRel != "Alien.mkv" {
		t.Fatalf("scan after upload = %+v, %v; want Alien.mkv", items, err)
	}
}

func TestAPatchRefusals(t *testing.T) {
	tests := []struct {
		name   string
		offset int64
		chunk  []byte
		header map[string]string
		status int
		code   string
	}{
		{
			name:   "past the size",
			chunk:  []byte("0123456789X"),
			status: http.StatusRequestedRangeNotSatisfiable,
			code:   "past_size",
		},
		{
			name:   "offset ahead of the bytes on disk",
			offset: 4,
			chunk:  []byte("ab"),
			status: http.StatusConflict,
			code:   "offset_mismatch",
		},
		{
			name:   "non-canonical offset",
			chunk:  []byte("ab"),
			header: map[string]string{"Upload-Offset": "+0"},
			status: http.StatusBadRequest,
			code:   "invalid_offset",
		},
		{
			name:   "wrong content type",
			chunk:  []byte("ab"),
			header: map[string]string{"Content-Type": "application/octet-stream"},
			status: http.StatusUnsupportedMediaType,
			code:   "unsupported_media_type",
		},
		{
			name:   "another token",
			chunk:  []byte("ab"),
			header: map[string]string{"Authorization": "Bearer not-the-token"},
			status: http.StatusNotFound,
			code:   "not_found",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t)
			upload := h.create("film.mkv", 10)

			request, _ := http.NewRequest(http.MethodPatch, upload.UploadURL, bytes.NewReader(test.chunk))
			request.Header.Set("Authorization", "Bearer "+upload.Token)
			request.Header.Set("Content-Type", "application/offset+octet-stream")
			request.Header.Set("Upload-Offset", strconv.FormatInt(test.offset, 10))

			for key, value := range test.header {
				request.Header.Set(key, value)
			}

			assertError(t, h.send(request), test.status, test.code)

			head := h.head(upload, upload.Token)
			assertStatus(t, head, http.StatusOK)
			assertOffset(t, head, 0)
		})
	}
}

// chunked sends chunk with no declared length, as cloudflared forwards a
// request to the origin unless the tunnel disables chunked encoding.
func (h *harness) chunked(upload created, offset int64, chunk string) *http.Response {
	h.t.Helper()

	request, _ := http.NewRequest(http.MethodPatch, h.rebase(upload), io.MultiReader(strings.NewReader(chunk)))
	request.ContentLength = -1
	request.Header.Set("Authorization", "Bearer "+upload.Token)
	request.Header.Set("Content-Type", "application/offset+octet-stream")
	request.Header.Set("Upload-Offset", strconv.FormatInt(offset, 10))

	return h.send(request)
}

func TestAChunkOverTheCapIsRefused(t *testing.T) {
	h := newHarness(t)
	upload := h.create("film.mkv", 2*MaxChunk)

	assertError(t, h.patch(upload, 0, make([]byte, MaxChunk+1)), http.StatusRequestEntityTooLarge, "chunk_too_large")
}

func TestAChunkOfUnknownLengthIsTakenUpToTheUploadSize(t *testing.T) {
	h := newHarness(t)
	upload := h.create("film.mkv", 10)

	first := h.chunked(upload, 0, "abcd")
	assertStatus(t, first, http.StatusNoContent)
	assertOffset(t, first, 4)

	last := h.chunked(upload, 4, "efghij")
	assertStatus(t, last, http.StatusNoContent)
	assertOffset(t, last, 10)

	if got := h.completions(); got != 1 {
		t.Fatalf("completions = %d, want 1", got)
	}
}

func TestAChunkOfUnknownLengthPastTheUploadSizeKeepsWhatFits(t *testing.T) {
	h := newHarness(t)
	upload := h.create("film.mkv", 4)

	overrun := h.chunked(upload, 0, "abcdef")
	assertError(t, overrun, http.StatusRequestEntityTooLarge, "chunk_too_large")
	assertOffset(t, overrun, 4)

	if got := h.completions(); got != 0 {
		t.Fatalf("completions = %d, want 0 for a chunk that ran past the size", got)
	}
}

func TestAHeadWithoutTheTokenIs404(t *testing.T) {
	h := newHarness(t)
	upload := h.create("film.mkv", 10)

	assertStatus(t, h.head(upload, ""), http.StatusNotFound)
	assertStatus(t, h.head(upload, upload.Token+"x"), http.StatusNotFound)
}

func TestTheGrantMustBeAnUnspentUploadGrantForThisWorker(t *testing.T) {
	tests := []struct {
		name   string
		change func(*grant.Claims)
		status int
		code   string
	}{
		{
			name: "a file grant",
			change: func(c *grant.Claims) {
				c.Kind = grant.KindFile
				c.Name, c.Size = "", 0
				c.Folder, c.PathHash = "3c0d2b7e-5f6a-4e1d-8c9b-0a1b2c3d4e5f", "ab"
			},
			status: http.StatusForbidden,
			code:   "wrong_kind",
		},
		{
			name:   "another worker",
			change: func(c *grant.Claims) { c.Wid = "00000000-0000-4000-8000-000000000000" },
			status: http.StatusUnauthorized,
			code:   "wrong_worker",
		},
		{
			name:   "expired",
			change: func(c *grant.Claims) { c.IAT, c.EXP = c.IAT-600, c.EXP-600 },
			status: http.StatusUnauthorized,
			code:   "expired",
		},
		{
			name:   "no size",
			change: func(c *grant.Claims) { c.Size = 0 },
			status: http.StatusUnauthorized,
			code:   "malformed_grant",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t)
			claims := h.claims("film.mkv", 10)
			test.change(&claims)

			assertError(t, h.postGrant(h.sign(claims)), test.status, test.code)
		})
	}

	t.Run("spent", func(t *testing.T) {
		h := newHarness(t)
		raw := h.sign(h.claims("film.mkv", 10))

		assertStatus(t, h.postGrant(raw), http.StatusCreated)
		assertError(t, h.postGrant(raw), http.StatusUnauthorized, "replayed")
	})
}

func TestUploadsOffAnswer404OnEveryRoute(t *testing.T) {
	h := newHarness(t)
	h.http.Close()
	h.serve(nil)

	assertError(t, h.postGrant(h.sign(h.claims("film.mkv", 10))), http.StatusNotFound, "uploads_off")

	upload := created{
		UploadURL: h.http.URL + "/v1/uploads/abc",
		Token:     "token",
	}
	assertStatus(t, h.head(upload, upload.Token), http.StatusNotFound)
	assertError(t, h.patch(upload, 0, []byte("a")), http.StatusNotFound, "uploads_off")
}

func TestTooLittleFreeSpaceRefusesTheUpload(t *testing.T) {
	h := newHarness(t)
	h.mu.Lock()
	h.free = 9
	h.mu.Unlock()

	assertError(t, h.postGrant(h.sign(h.claims("film.mkv", 10))), http.StatusInsufficientStorage, "insufficient_storage")

	if partials := h.partials(); len(partials) != 0 {
		t.Errorf("partials = %v", partials)
	}
}

func TestOpenWithoutAnInjectedFreeChecksTheRealVolume(t *testing.T) {
	root := t.TempDir()

	store, err := Open(StoreConfig{Root: root})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if store.free == nil {
		t.Fatal("Open left the free space unchecked")
	}

	if free, err := store.free(root); err != nil || free == 0 {
		t.Fatalf("free(%s) = %d, %v; want the volume's free bytes", root, free, err)
	}

	if _, _, err := store.create("huge.mkv", math.MaxInt64); !errors.Is(err, errNoSpace) {
		t.Errorf("create of an upload larger than any volume = %v, want errNoSpace", err)
	}
}

func TestAnExpiredSessionAndAStrayPartialAreCleanedAtStart(t *testing.T) {
	h := newHarness(t)
	upload := h.create("film.mkv", 10)
	assertStatus(t, h.patch(upload, 0, []byte("abc")), http.StatusNoContent)

	stray := filepath.Join(h.root, PartialDir, "stray.part")
	if err := os.WriteFile(stray, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	h.advance(SessionLifetime + time.Second)
	h.restart()

	if partials := h.partials(); len(partials) != 0 {
		t.Errorf("partials after start = %v", partials)
	}

	assertStatus(t, h.head(upload, upload.Token), http.StatusNotFound)
}

func TestTheSessionFileHoldsNoToken(t *testing.T) {
	h := newHarness(t)
	upload := h.create("film.mkv", 10)

	raw, err := os.ReadFile(filepath.Join(h.root, PartialDir, sessionsFile))
	if err != nil {
		t.Fatal(err)
	}

	if bytes.Contains(raw, []byte(upload.Token)) {
		t.Error("the session file holds the bearer token")
	}
}
