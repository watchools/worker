package relay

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
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/state"
)

const (
	workerID = "9d2f6c1e-4b7a-4c55-9e0d-2a8b3f71c6d4"
	sourceID = "3b8e1f40-7c2d-4a9e-b5f1-6d0c2e8a4f17"
	// otherSourceID is a second source of the same login.
	otherSourceID = "5d0a2c61-8e4f-4b1a-a7c3-2f9e6b1d0c48"
	panel         = "http://panel.example.test:8080"

	// The login is invented and distinct enough that a log line carrying it
	// cannot pass unnoticed.
	username = "relayuser-7f3a"
	password = "relaypass-91c2"
	agent    = "VLC/3.0.20 LibVLC/3.0.20"

	// cloudToken is the worker token the relay-credentials call carries.
	cloudToken = "wt-relay-0c9d7e2a"
)

// fakeCloud is the cloud's relay-credentials route: it records each call and
// answers with status and body.
type fakeCloud struct {
	mu     sync.Mutex
	calls  []cloudCall
	status int
	body   string
}

type cloudCall struct {
	method string
	path   string
	auth   string
	grant  string
}

func (f *fakeCloud) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Grant string `json:"grant"`
	}

	_ = json.NewDecoder(r.Body).Decode(&body)

	f.mu.Lock()
	f.calls = append(f.calls, cloudCall{
		method: r.Method,
		path:   r.URL.Path,
		auth:   r.Header.Get("Authorization"),
		grant:  body.Grant,
	})
	status, answer := f.status, f.body
	f.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, answer)
}

func (f *fakeCloud) answer(status int, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.status, f.body = status, body
}

func (f *fakeCloud) received() []cloudCall {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]cloudCall{}, f.calls...)
}

// cloudXtream is the cloud's 200 answer for the test login, limited to
// maxConnections.
func cloudXtream(base string, maxConnections int) string {
	return fmt.Sprintf(`{"credential":{"kind":"xtream","base_url":%q,"username":%q,"password":%q,"user_agent":%q},`+
		`"max_connections":%d}`, base, username, password, agent, maxConnections)
}

// cloudCredentials adapts the cloud client to the relay, as the server wires
// it.
func cloudCredentials(client *cloud.Client) CredentialSource {
	return func(ctx context.Context, raw string) (CloudCredential, error) {
		answer, maxConnections, err := client.RelayCredentials(ctx, raw)
		if err != nil {
			return CloudCredential{}, err
		}

		return CloudCredential{
			Credential: Credential{
				Kind:        SourceKind(answer.Kind),
				BaseURL:     answer.BaseURL,
				Username:    answer.Username,
				Password:    answer.Password,
				PlaylistURL: answer.PlaylistURL,
			},
			UserAgent:      answer.UserAgent,
			MaxConnections: maxConnections,
		}, nil
	}
}

// upstreamRequest is what the fake provider saw.
type upstreamRequest struct {
	host   string
	path   string
	query  url.Values
	header http.Header
}

type harness struct {
	t        *testing.T
	priv     ed25519.PrivateKey
	kid      string
	relay    *Relay
	http     *httptest.Server
	upstream *httptest.Server
	net      *fakeNet
	logs     *bytes.Buffer
	live     *recordingLive
	// cloud answers the relay-credentials call of cloudClient, which a
	// protocol 4 test wires in with withCloud.
	cloud       *fakeCloud
	cloudClient *cloud.Client

	mu       sync.Mutex
	now      time.Time
	jti      int
	requests []upstreamRequest
	// respond, when set, answers the upstream request instead of the default.
	respond func(w http.ResponseWriter, r *http.Request)
}

func newHarness(t *testing.T) *harness {
	t.Helper()

	live := &recordingLive{}
	h := newHarnessWith(t, func(*harness) LiveHandler { return live })
	h.live = live

	return h
}

// newHarnessWith serves the live routes with the handler live builds on the
// harness's network; nil is the relay's own default.
func newHarnessWith(t *testing.T, live func(h *harness) LiveHandler) *harness {
	t.Helper()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	sum := sha256.Sum256(pub)
	h := &harness{
		t:    t,
		priv: priv,
		kid:  hex.EncodeToString(sum[:])[:16],
		logs: &bytes.Buffer{},
		now:  time.Unix(1795900000, 0),
	}

	h.upstream = httptest.NewServer(http.HandlerFunc(h.serveUpstream))
	t.Cleanup(h.upstream.Close)

	h.net = newFakeNet(t, h.upstream, map[string]string{
		"panel.example.test":   publicIP,
		"epg.example.test":     publicIP,
		"private.example.test": "10.0.0.7",
	})

	keys := []state.CloudKey{
		{Kid: h.kid, Pub: base64.RawURLEncoding.EncodeToString(pub)},
	}

	h.cloud = &fakeCloud{status: http.StatusOK, body: cloudXtream(panel, 1)}
	cloudServer := httptest.NewServer(h.cloud)
	t.Cleanup(cloudServer.Close)

	h.cloudClient = &cloud.Client{
		BaseURL: cloudServer.URL + "/api/v1",
		HTTP: &http.Client{
			Timeout: 5 * time.Second,
		},
		Token: func() string {
			return cloudToken
		},
	}

	config := Config{
		Verifier: grant.NewVerifier(workerID, func() []state.CloudKey { return keys }, h.clock),
		Policy:   h.net.policy(false),
		Now:      h.clock,
		Logger:   log.New(h.logs, "", 0),
	}

	if live != nil {
		config.Live = live(h)
	}

	h.relay = New(config)

	mux := http.NewServeMux()
	h.relay.Mount(mux)
	h.http = httptest.NewServer(mux)
	t.Cleanup(h.http.Close)
	t.Cleanup(h.relay.CloseAll)

	return h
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

// setRespond changes what the upstream answers from its next request on. A connection
// of an earlier request may still be served, so the write takes the lock its read takes.
func (h *harness) setRespond(respond http.HandlerFunc) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.respond = respond
}

func (h *harness) serveUpstream(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	h.requests = append(h.requests, upstreamRequest{
		host:   r.Host,
		path:   r.URL.Path,
		query:  r.URL.Query(),
		header: r.Header.Clone(),
	})
	respond := h.respond
	h.mu.Unlock()

	if respond != nil {
		respond(w, r)

		return
	}

	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"from":"`+r.Host+r.URL.Path+`"}`)
}

func (h *harness) seen() []upstreamRequest {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]upstreamRequest{}, h.requests...)
}

func (h *harness) claims() grant.Claims {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.jti++

	return grant.Claims{
		V:    1,
		Kid:  h.kid,
		Wid:  workerID,
		Src:  sourceID,
		Host: panel,
		Kind: grant.KindRelay,
		IAT:  h.now.Unix(),
		EXP:  h.now.Unix() + 60,
		JTI:  fmt.Sprintf("4a7c9e21-5b3d-4f8a-9c6e-%012d", h.jti),
	}
}

func (h *harness) sign(claims grant.Claims) string {
	payload, err := json.Marshal(claims)
	if err != nil {
		h.t.Fatalf("Marshal: %v", err)
	}

	segment := base64.RawURLEncoding.EncodeToString(payload)

	return segment + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(h.priv, []byte(segment)))
}

func xtream() map[string]any {
	return map[string]any{
		"kind":     "xtream",
		"base_url": panel,
		"username": username,
		"password": password,
	}
}

func m3u(guide string) map[string]any {
	credential := map[string]any{
		"kind":         "m3u",
		"playlist_url": panel + "/get.php?type=m3u_plus&token=list-token-5d1e",
	}

	if guide != "" {
		credential["guide_url"] = guide
	}

	return credential
}

func (h *harness) post(body any) *http.Response {
	h.t.Helper()

	raw, err := json.Marshal(body)
	if err != nil {
		h.t.Fatalf("Marshal: %v", err)
	}

	resp, err := http.Post(h.http.URL+"/v1/relay/sessions", "application/json", bytes.NewReader(raw))
	if err != nil {
		h.t.Fatalf("POST /v1/relay/sessions: %v", err)
	}

	h.t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

// open opens a relay session for credential and returns its relay_url.
func (h *harness) open(credential map[string]any) string {
	h.t.Helper()

	resp := h.post(map[string]any{
		"grant":      h.sign(h.claims()),
		"credential": credential,
		"user_agent": agent,
	})
	assertStatus(h.t, resp, http.StatusCreated)

	var answer struct {
		RelayURL string `json:"relay_url"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		h.t.Fatalf("decode: %v", err)
	}

	return answer.RelayURL
}

// withCloud makes the relay speak protocol 4: a grant alone opens a session
// with the login the fake cloud answers.
func (h *harness) withCloud() *harness {
	h.relay.credentials = cloudCredentials(h.cloudClient)

	return h
}

// openGrant opens a protocol 4 session with claims alone and returns its
// relay_url and pass_url.
func (h *harness) openGrant(claims grant.Claims) (string, string) {
	h.t.Helper()

	resp := h.post(map[string]any{
		"grant": h.sign(claims),
	})
	assertStatus(h.t, resp, http.StatusCreated)

	var answer struct {
		RelayURL string `json:"relay_url"`
		PassURL  string `json:"pass_url"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		h.t.Fatalf("decode: %v", err)
	}

	return answer.RelayURL, answer.PassURL
}

// heldConnections is how many provider connections every login holds now.
func (h *harness) heldConnections() int {
	h.relay.limits.mu.Lock()
	defer h.relay.limits.mu.Unlock()

	held := 0
	for _, n := range h.relay.limits.open {
		held += n
	}

	return held
}

func (h *harness) do(method, target string) *http.Response {
	h.t.Helper()

	req, err := http.NewRequestWithContext(h.t.Context(), method, target, nil)
	if err != nil {
		h.t.Fatalf("NewRequest: %v", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, target, err)
	}

	h.t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

func api(relayURL, path string) string {
	return relayURL + "/api?path=" + url.QueryEscape(path)
}

func assertStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()

	if resp.StatusCode != want {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d (%s), want %d", resp.StatusCode, body, want)
	}
}

func assertError(t *testing.T, resp *http.Response, status int, code string) {
	t.Helper()

	assertStatus(t, resp, status)

	var body struct {
		Error string `json:"error"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode error: %v", err)
	}

	if body.Error != code {
		t.Fatalf("error = %q, want %q", body.Error, code)
	}
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	return string(body)
}

// recordingLive stands in for the live handler and records its calls.
type recordingLive struct {
	mu    sync.Mutex
	calls []string
}

func (l *recordingLive) record(call string, session *Session) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.calls = append(l.calls, call+" "+session.ID())
}

func (l *recordingLive) Start(w http.ResponseWriter, _ *http.Request, session *Session) {
	l.record("start", session)
	w.WriteHeader(http.StatusAccepted)
}

func (l *recordingLive) Stop(w http.ResponseWriter, _ *http.Request, session *Session) {
	l.record("stop", session)
	w.WriteHeader(http.StatusNoContent)
}

func (l *recordingLive) Serve(w http.ResponseWriter, r *http.Request, session *Session) {
	l.record("serve "+r.PathValue("rest"), session)
	w.WriteHeader(http.StatusOK)
}

func (l *recordingLive) End(session *Session) {
	l.record("end", session)
}

func (l *recordingLive) recorded() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string{}, l.calls...)
}

func TestARelayGrantOpensASessionOnTheRequestOrigin(t *testing.T) {
	h := newHarness(t)

	relayURL := h.open(xtream())

	token, ok := strings.CutPrefix(relayURL, h.http.URL+"/v1/r/")
	if !ok || len(token) != 43 || strings.ContainsAny(token, "/?#") {
		t.Fatalf("relay_url = %q, want %s/v1/r/<43 char token>", relayURL, h.http.URL)
	}
}

func TestAFileOrStreamGrantIsRefusedWithWrongKind(t *testing.T) {
	h := newHarness(t)

	for _, kind := range []grant.Kind{
		grant.KindFile,
		grant.KindStream,
	} {
		claims := h.claims()
		claims.Kind = kind
		claims.Src, claims.Host = "", ""
		claims.Folder = "3c0d2b7e-5f6a-4e1d-8c9b-0a1b2c3d4e5f"
		claims.PathHash = strings.Repeat("ab", 32)

		if kind == grant.KindStream {
			claims.Play = &grant.Play{
				Mode:    grant.ModeDirect,
				Segment: grant.SegmentTS,
				Video:   grant.PlayVideo{Codec: grant.VideoCopy},
				Audio:   grant.PlayAudio{Codec: grant.AudioCopy},
			}
		}

		resp := h.post(map[string]any{
			"grant":      h.sign(claims),
			"credential": xtream(),
		})
		assertError(t, resp, http.StatusForbidden, "wrong_kind")
	}
}

func TestABadGrantIsA401(t *testing.T) {
	h := newHarness(t)
	raw := h.sign(h.claims())

	h.open(map[string]any{
		"kind":     "xtream",
		"base_url": panel,
		"username": username,
		"password": password,
	})

	first := h.post(map[string]any{"grant": raw, "credential": xtream()})
	assertStatus(t, first, http.StatusCreated)

	replayed := h.post(map[string]any{"grant": raw, "credential": xtream()})
	assertError(t, replayed, http.StatusUnauthorized, "replayed")

	// Change one signature character well inside the segment: the last ones
	// carry the zero top bits of the Ed25519 scalar, so overwriting them can
	// leave the signature as it was.
	at := len(raw) - 20
	swap := byte('A')

	if raw[at] == swap {
		swap = 'B'
	}

	tamperedGrant := raw[:at] + string(swap) + raw[at+1:]
	tampered := h.post(map[string]any{"grant": tamperedGrant, "credential": xtream()})
	assertError(t, tampered, http.StatusUnauthorized, "bad_signature")
}

func TestACredentialForAnotherHostIsRefused(t *testing.T) {
	h := newHarness(t)

	for _, base := range []string{
		"http://other.example.test:8080",
		"https://panel.example.test:8080",
		"http://panel.example.test:8081",
		"http://panel.example.test",
	} {
		credential := xtream()
		credential["base_url"] = base

		resp := h.post(map[string]any{"grant": h.sign(h.claims()), "credential": credential})
		assertError(t, resp, http.StatusForbidden, "wrong_host")
	}

	resp := h.post(map[string]any{"grant": h.sign(h.claims()), "credential": m3u("")})
	assertStatus(t, resp, http.StatusCreated)

	other := m3u("")
	other["playlist_url"] = "http://lists.example.test/get.php"

	resp = h.post(map[string]any{"grant": h.sign(h.claims()), "credential": other})
	assertError(t, resp, http.StatusForbidden, "wrong_host")

	if len(h.seen()) != 0 {
		t.Fatalf("opening sessions fetched upstream: %v", h.seen())
	}
}

func TestAGrantAnsweredWrongHostIsNotSpent(t *testing.T) {
	h := newHarness(t)
	raw := h.sign(h.claims())

	other := xtream()
	other["base_url"] = "http://other.example.test:8080"

	resp := h.post(map[string]any{"grant": raw, "credential": other})
	assertError(t, resp, http.StatusForbidden, "wrong_host")

	// The same grant still opens a session for the host it names, once.
	resp = h.post(map[string]any{"grant": raw, "credential": xtream()})
	assertStatus(t, resp, http.StatusCreated)

	resp = h.post(map[string]any{"grant": raw, "credential": xtream()})
	assertError(t, resp, http.StatusUnauthorized, "replayed")
}

func TestTheHostCompareIsCanonical(t *testing.T) {
	h := newHarness(t)

	for _, base := range []string{
		"HTTP://Panel.Example.Test:8080",
		"http://panel.example.test:8080/",
		"http://panel.example.test:8080/c/",
	} {
		credential := xtream()
		credential["base_url"] = base

		resp := h.post(map[string]any{"grant": h.sign(h.claims()), "credential": credential})
		assertStatus(t, resp, http.StatusCreated)
	}

	claims := h.claims()
	claims.Host = "https://panel.example.test"

	credential := xtream()
	credential["base_url"] = "https://panel.example.test:443"

	resp := h.post(map[string]any{"grant": h.sign(claims), "credential": credential})
	assertStatus(t, resp, http.StatusCreated)
}

func TestABadSessionBodyIsRefusedBeforeTheGrantIsSpent(t *testing.T) {
	h := newHarness(t)
	raw := h.sign(h.claims())

	without := func(key string) map[string]any {
		credential := xtream()
		delete(credential, key)

		return credential
	}

	userinfo := xtream()
	userinfo["base_url"] = "http://u:p@panel.example.test:8080"

	notHTTP := xtream()
	notHTTP["base_url"] = "ftp://panel.example.test:8080"

	badGuide := m3u("file:///etc/passwd")

	cases := map[string]map[string]any{
		"no credential":   {"grant": raw},
		"no password":     {"grant": raw, "credential": without("password")},
		"no username":     {"grant": raw, "credential": without("username")},
		"no base_url":     {"grant": raw, "credential": without("base_url")},
		"unknown kind":    {"grant": raw, "credential": map[string]any{"kind": "plex"}},
		"no playlist_url": {"grant": raw, "credential": map[string]any{"kind": "m3u"}},
		"userinfo":        {"grant": raw, "credential": userinfo},
		"ftp":             {"grant": raw, "credential": notHTTP},
		"guide not http":  {"grant": raw, "credential": badGuide},
		"agent newline":   {"grant": raw, "credential": xtream(), "user_agent": "VLC\r\nX-Evil: 1"},
		"agent too long":  {"grant": raw, "credential": xtream(), "user_agent": strings.Repeat("a", 513)},
	}

	for name, body := range cases {
		resp := h.post(body)
		if resp.StatusCode != http.StatusBadRequest && resp.StatusCode != http.StatusUnprocessableEntity {
			t.Errorf("%s: status = %d, want 400 or 422", name, resp.StatusCode)
		}
	}

	resp := h.post(map[string]any{"grant": raw, "credential": xtream()})
	assertStatus(t, resp, http.StatusCreated)
}

func TestTheAPIRouteAppendsTheLoginFromMemoryAndNeverLogsIt(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(xtream())

	resp := h.do(http.MethodGet, api(relayURL, "player_api.php?action=get_live_streams&category_id=7"))
	assertStatus(t, resp, http.StatusOK)

	if body := readAll(t, resp); body != `{"from":"panel.example.test:8080/player_api.php"}` {
		t.Fatalf("body = %q, want the upstream answer", body)
	}

	if got := resp.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want the upstream type", got)
	}

	seen := h.seen()
	if len(seen) != 1 {
		t.Fatalf("upstream saw %d requests, want 1", len(seen))
	}

	query := seen[0].query
	if query.Get("username") != username || query.Get("password") != password ||
		query.Get("action") != "get_live_streams" || query.Get("category_id") != "7" {
		t.Fatalf("upstream query = %v, want the path query plus the session login", query)
	}

	if seen[0].header.Get("User-Agent") != agent {
		t.Fatalf("User-Agent = %q, want the session's", seen[0].header.Get("User-Agent"))
	}

	for _, name := range []string{
		"Cookie",
		"Authorization",
	} {
		if seen[0].header.Get(name) != "" {
			t.Fatalf("upstream got a %s header", name)
		}
	}

	xmltv := h.do(http.MethodGet, api(relayURL, "/xmltv.php"))
	assertStatus(t, xmltv, http.StatusOK)

	logs := h.logs.String()
	for _, secret := range []string{
		username,
		password,
		"get_live_streams",
		"player_api",
		"panel.example.test",
		strings.TrimPrefix(relayURL, h.http.URL+"/v1/r/"),
	} {
		if strings.Contains(logs, secret) {
			t.Fatalf("logs carry %q:\n%s", secret, logs)
		}
	}
}

func TestALoginInThePathIsReplacedByTheSessions(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(xtream())

	resp := h.do(http.MethodGet, api(relayURL, "player_api.php?username=other&password=other&action=x"))
	assertStatus(t, resp, http.StatusOK)

	query := h.seen()[0].query
	if query["username"][0] != username || len(query["username"]) != 1 || len(query["password"]) != 1 ||
		query.Get("password") != password {
		t.Fatalf("upstream query = %v, want only the session login", query)
	}
}

func TestTheAPIRouteFetchesOnlyThePanelScripts(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(xtream())

	for _, path := range []string{
		"",
		"get.php?type=m3u",
		"../player_api.php",
		"/c/player_api.php",
		"//private.example.test/player_api.php",
		"http://private.example.test/player_api.php",
		"player_api.php#x",
		"live/u/p/1.ts",
	} {
		resp := h.do(http.MethodGet, api(relayURL, path))
		assertError(t, resp, http.StatusBadRequest, "invalid_path")
	}

	if missing := h.do(http.MethodGet, relayURL+"/api"); missing.StatusCode != http.StatusBadRequest {
		t.Fatalf("no path: status = %d, want 400", missing.StatusCode)
	}

	if len(h.seen()) != 0 {
		t.Fatalf("refused paths reached upstream: %v", h.seen())
	}
}

func TestAnXtreamBasePathIsKept(t *testing.T) {
	h := newHarness(t)

	credential := xtream()
	credential["base_url"] = panel + "/c/"
	relayURL := h.open(credential)

	resp := h.do(http.MethodGet, api(relayURL, "player_api.php"))
	assertStatus(t, resp, http.StatusOK)

	if path := h.seen()[0].path; path != "/c/player_api.php" {
		t.Fatalf("upstream path = %q, want /c/player_api.php", path)
	}
}

func TestPlaylistAndGuideFetchTheM3UURLs(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(m3u("http://epg.example.test/guide.xml.gz"))

	playlist := h.do(http.MethodGet, relayURL+"/playlist")
	assertStatus(t, playlist, http.StatusOK)

	guide := h.do(http.MethodGet, relayURL+"/guide")
	assertStatus(t, guide, http.StatusOK)

	seen := h.seen()
	if len(seen) != 2 || seen[0].host != "panel.example.test:8080" || seen[0].path != "/get.php" ||
		seen[0].query.Get("token") != "list-token-5d1e" || seen[1].host != "epg.example.test" ||
		seen[1].path != "/guide.xml.gz" {
		t.Fatalf("upstream saw %+v, want the playlist then the guide", seen)
	}

	if strings.Contains(h.logs.String(), "list-token-5d1e") {
		t.Fatalf("logs carry the playlist token:\n%s", h.logs.String())
	}

	// An Xtream route on an M3U session, and the reverse, are not there.
	assertError(t, h.do(http.MethodGet, api(relayURL, "player_api.php")), http.StatusNotFound, "not_found")

	xtreamURL := h.open(xtream())
	assertError(t, h.do(http.MethodGet, xtreamURL+"/playlist"), http.StatusNotFound, "not_found")

	noGuide := h.open(m3u(""))
	assertError(t, h.do(http.MethodGet, noGuide+"/guide"), http.StatusNotFound, "not_found")
}

func TestAGuideOnAPrivateHostIsBlocked(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(m3u("http://private.example.test/guide.xml"))

	assertError(t, h.do(http.MethodGet, relayURL+"/guide"), http.StatusForbidden, "blocked_address")

	if len(h.net.dials()) != 0 {
		t.Fatalf("dialed %v for a private guide host", h.net.dials())
	}
}

func TestAllowLANOpensTheProvidersHostForEveryRouteAndNoOther(t *testing.T) {
	h := newHarness(t)
	h.net.hosts["panel.example.test"] = "10.0.0.7"
	h.relay.client = h.net.policy(true).Client()
	h.relay.bound = h.net.policy(true).BoundClient()

	// The provider's own host on the home network is fetched, whichever
	// route asks.
	own := h.open(m3u("http://panel.example.test:8080/guide.xml"))

	assertStatus(t, h.do(http.MethodGet, own+"/playlist"), http.StatusOK)
	assertStatus(t, h.do(http.MethodGet, own+"/guide"), http.StatusOK)
	assertStatus(t, h.do(http.MethodGet, api(h.open(xtream()), "player_api.php")), http.StatusOK)

	// A guide on another host that resolves to a private address is not.
	dialed := len(h.net.dials())
	foreign := h.open(m3u("http://private.example.test/guide.xml"))

	assertError(t, h.do(http.MethodGet, foreign+"/guide"), http.StatusForbidden, "blocked_address")

	if got := h.net.dials(); len(got) != dialed {
		t.Fatalf("dialed %v for a guide on another private host", got[dialed:])
	}
}

func TestTheAPIAndPlaylistRoutesStayOnTheBoundHost(t *testing.T) {
	h := newHarness(t)
	xtreamURL := h.open(xtream())
	m3uURL := h.open(m3u("http://epg.example.test/guide.xml"))

	h.setRespond(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Host == "panel.example.test:8080" && r.URL.Query().Get("hop") == "same":
			http.Redirect(w, r, "/c"+r.URL.Path, http.StatusFound)
		case r.Host == "panel.example.test:8080" && !strings.HasPrefix(r.URL.Path, "/c/"):
			http.Redirect(w, r, "http://epg.example.test/elsewhere", http.StatusFound)
		default:
			_, _ = io.WriteString(w, "from "+r.Host+r.URL.Path)
		}
	})

	assertError(t, h.do(http.MethodGet, api(xtreamURL, "player_api.php")), http.StatusForbidden, "blocked_redirect")
	assertError(t, h.do(http.MethodGet, m3uURL+"/playlist"), http.StatusForbidden, "blocked_redirect")

	for _, req := range h.seen() {
		if req.host == "epg.example.test" {
			t.Fatalf("a bound route followed a redirect to %s", req.host)
		}
	}

	same := h.do(http.MethodGet, api(xtreamURL, "player_api.php?hop=same"))
	assertStatus(t, same, http.StatusOK)

	if body := readAll(t, same); body != "from panel.example.test:8080/c/player_api.php" {
		t.Fatalf("same-host redirect body = %q", body)
	}

	// The guide may live anywhere public, so its redirects stay free.
	h.setRespond(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "epg.example.test" {
			http.Redirect(w, r, "http://panel.example.test:8080/c/guide.xml", http.StatusFound)

			return
		}

		_, _ = io.WriteString(w, "guide")
	})

	assertStatus(t, h.do(http.MethodGet, m3uURL+"/guide"), http.StatusOK)
}

func TestAnUpstreamErrorIsNamedNotForwarded(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(xtream())

	h.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "panel says "+username, http.StatusForbidden)
	})

	resp := h.do(http.MethodGet, api(relayURL, "player_api.php"))
	assertError(t, resp, http.StatusBadGateway, "upstream_status")
}

func TestAnUpstreamOverTheCapIsTooLarge(t *testing.T) {
	h := newHarness(t)
	h.relay.maxBytes = 1024
	relayURL := h.open(xtream())

	h.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "2048")
		_, _ = w.Write(bytes.Repeat([]byte("x"), 2048))
	})

	assertError(t, h.do(http.MethodGet, api(relayURL, "player_api.php")), http.StatusBadGateway, "too_large")

	// Without a length the cap cuts the stream: the client never gets a
	// complete answer.
	h.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		for range 4 {
			_, _ = w.Write(bytes.Repeat([]byte("x"), 1024))
			w.(http.Flusher).Flush()
		}
	})

	resp := h.do(http.MethodGet, api(relayURL, "player_api.php"))
	assertStatus(t, resp, http.StatusOK)

	body, err := io.ReadAll(resp.Body)
	if err == nil || len(body) > 1024 {
		t.Fatalf("read %d bytes, err %v; want a cut at the 1024 byte cap", len(body), err)
	}
}

func TestAnUpstreamWithinTheCapStreamsThrough(t *testing.T) {
	h := newHarness(t)
	h.relay.maxBytes = 1024
	relayURL := h.open(xtream())

	h.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("y"), 1024))
	})

	resp := h.do(http.MethodGet, api(relayURL, "player_api.php"))
	assertStatus(t, resp, http.StatusOK)

	if body := readAll(t, resp); len(body) != 1024 {
		t.Fatalf("read %d bytes, want all 1024", len(body))
	}
}

func TestAnUpstreamThatNeverSendsHeadersAnswersATimeout(t *testing.T) {
	h := newHarness(t)
	h.relay.headerTimeout = 50 * time.Millisecond
	relayURL := h.open(xtream())

	h.setRespond(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})

	assertError(t, h.do(http.MethodGet, api(relayURL, "player_api.php")), http.StatusGatewayTimeout,
		"upstream_timeout")
}

// streamInChunks answers with count chunks, pause apart, each flushed.
func streamInChunks(count int, pause time.Duration) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		for i := range count {
			if i > 0 {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(pause):
				}
			}

			_, _ = w.Write(bytes.Repeat([]byte("z"), 128))
			w.(http.Flusher).Flush()
		}
	}
}

func TestABodyThatKeepsMovingOutlastsTheIdleTimeout(t *testing.T) {
	h := newHarness(t)
	h.relay.idleTimeout = 300 * time.Millisecond
	relayURL := h.open(xtream())

	// Six chunks 100 ms apart run for over 500 ms, longer than the idle
	// timeout, and never pause for it.
	h.setRespond(streamInChunks(6, 100*time.Millisecond))

	resp := h.do(http.MethodGet, api(relayURL, "player_api.php"))
	assertStatus(t, resp, http.StatusOK)

	if body := readAll(t, resp); len(body) != 6*128 {
		t.Fatalf("read %d bytes, want all %d", len(body), 6*128)
	}
}

func TestABodyThatStallsLongerThanTheIdleTimeoutIsCut(t *testing.T) {
	h := newHarness(t)
	h.relay.idleTimeout = 100 * time.Millisecond
	relayURL := h.open(xtream())

	h.setRespond(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("z"), 128))
		w.(http.Flusher).Flush()

		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})

	// The cut may land before the first byte reaches the client (no answer at
	// all) or after it (a short body with an error); a clean answer is the
	// one outcome that must not happen.
	resp, err := http.Get(api(relayURL, "player_api.php"))
	if err == nil {
		t.Cleanup(func() { _ = resp.Body.Close() })

		if _, err = io.ReadAll(resp.Body); err == nil {
			t.Fatal("a stalled body ended cleanly, want a cut answer")
		}
	}
}

func TestAWholeBodyIsNotCappedByTheHeaderTimeout(t *testing.T) {
	h := newHarness(t)
	h.relay.headerTimeout = 100 * time.Millisecond
	relayURL := h.open(xtream())

	// Headers arrive at once; the body runs past the header timeout.
	h.setRespond(streamInChunks(4, 80*time.Millisecond))

	resp := h.do(http.MethodGet, api(relayURL, "player_api.php"))
	assertStatus(t, resp, http.StatusOK)

	if body := readAll(t, resp); len(body) != 4*128 {
		t.Fatalf("read %d bytes, want all %d", len(body), 4*128)
	}
}

func TestDeleteEndsTheSessionAndItsLiveStream(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(xtream())

	assertStatus(t, h.do(http.MethodDelete, relayURL), http.StatusNoContent)
	assertError(t, h.do(http.MethodGet, api(relayURL, "player_api.php")), http.StatusNotFound, "not_found")
	assertError(t, h.do(http.MethodDelete, relayURL), http.StatusNotFound, "not_found")

	calls := h.live.recorded()
	if len(calls) != 1 || !strings.HasPrefix(calls[0], "end ") {
		t.Fatalf("live calls = %v, want one end", calls)
	}
}

func TestASessionLastsSixHours(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(xtream())

	h.advance(6*time.Hour - time.Second)
	assertStatus(t, h.do(http.MethodGet, api(relayURL, "player_api.php")), http.StatusOK)

	h.advance(time.Second)
	assertError(t, h.do(http.MethodGet, api(relayURL, "player_api.php")), http.StatusNotFound, "not_found")

	if calls := h.live.recorded(); len(calls) != 1 || !strings.HasPrefix(calls[0], "end ") {
		t.Fatalf("live calls = %v, want one end for the expired session", calls)
	}
}

// fakeTimers stands in for time.AfterFunc: a test fires a timer itself.
type fakeTimers struct {
	mu     sync.Mutex
	timers []*fakeTimer
}

type fakeTimer struct {
	after   time.Duration
	fire    func()
	stopped bool
}

func (f *fakeTimers) afterFunc(d time.Duration, fire func()) func() bool {
	timer := &fakeTimer{after: d, fire: fire}

	f.mu.Lock()
	f.timers = append(f.timers, timer)
	f.mu.Unlock()

	return func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()

		stopped := !timer.stopped
		timer.stopped = true

		return stopped
	}
}

func (f *fakeTimers) all() []*fakeTimer {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]*fakeTimer{}, f.timers...)
}

func (f *fakeTimers) isStopped(timer *fakeTimer) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return timer.stopped
}

func TestAnAbandonedSessionIsPurgedAtItsExpiry(t *testing.T) {
	h := newHarness(t)
	timers := &fakeTimers{}
	h.relay.afterFunc = timers.afterFunc

	h.open(xtream())

	armed := timers.all()
	if len(armed) != 1 || armed[0].after != SessionLifetime {
		t.Fatalf("timers = %+v, want one at the session lifetime", armed)
	}

	// No request comes; the expiry alone drops the session and its login.
	h.advance(SessionLifetime)
	armed[0].fire()

	h.relay.mu.Lock()
	left := len(h.relay.byToken)
	h.relay.mu.Unlock()

	if left != 0 {
		t.Fatalf("%d sessions left after the expiry", left)
	}

	if calls := h.live.recorded(); len(calls) != 1 || !strings.HasPrefix(calls[0], "end ") {
		t.Fatalf("live calls = %v, want one end for the expired session", calls)
	}

	// A session that ends first stops its timer, so the timer holds no login.
	relayURL := h.open(xtream())
	assertStatus(t, h.do(http.MethodDelete, relayURL), http.StatusNoContent)

	if armed = timers.all(); len(armed) != 2 || !timers.isStopped(armed[1]) {
		t.Fatal("DELETE left the session's expiry timer armed")
	}

	armed[1].fire()

	if calls := h.live.recorded(); len(calls) != 2 {
		t.Fatalf("live calls = %v, want no second end from a stopped timer", calls)
	}
}

func TestTheLiveRoutesReachTheLiveHandler(t *testing.T) {
	h := newHarness(t)
	relayURL := h.open(xtream())

	assertStatus(t, h.do(http.MethodPost, relayURL+"/live"), http.StatusAccepted)
	assertStatus(t, h.do(http.MethodGet, relayURL+"/live/3/seg/7.ts"), http.StatusOK)
	assertStatus(t, h.do(http.MethodDelete, relayURL+"/live"), http.StatusNoContent)

	calls := h.live.recorded()
	if len(calls) != 3 || !strings.HasPrefix(calls[0], "start ") || !strings.HasPrefix(calls[1], "serve 3/seg/7.ts ") ||
		!strings.HasPrefix(calls[2], "stop ") {
		t.Fatalf("live calls = %v, want start, serve 3/seg/7.ts, stop", calls)
	}

	assertError(t, h.do(http.MethodPost, h.http.URL+"/v1/r/unknown/live"), http.StatusNotFound, "not_found")
}

func TestWithoutALiveHandlerTheLiveRoutesAreNotImplemented(t *testing.T) {
	h := newHarnessWith(t, nil)
	relayURL := h.open(xtream())

	assertError(t, h.do(http.MethodPost, relayURL+"/live"), http.StatusNotImplemented, "not_implemented")
	assertError(t, h.do(http.MethodDelete, relayURL+"/live"), http.StatusNotImplemented, "not_implemented")
	assertError(t, h.do(http.MethodGet, relayURL+"/live/0/master.m3u8"), http.StatusNotImplemented,
		"not_implemented")
}

func TestRevokeEndsTheSessionsOfAGrantOrAll(t *testing.T) {
	h := newHarness(t)
	first := h.claims()
	second := h.claims()

	open := func(claims grant.Claims) string {
		resp := h.post(map[string]any{"grant": h.sign(claims), "credential": xtream()})
		assertStatus(t, resp, http.StatusCreated)

		var answer struct {
			RelayURL string `json:"relay_url"`
		}

		_ = json.NewDecoder(resp.Body).Decode(&answer)

		return answer.RelayURL
	}

	firstURL := open(first)
	secondURL := open(second)

	h.relay.RevokeJTI(first.JTI)
	assertError(t, h.do(http.MethodGet, api(firstURL, "player_api.php")), http.StatusNotFound, "not_found")
	assertStatus(t, h.do(http.MethodGet, api(secondURL, "player_api.php")), http.StatusOK)

	h.relay.CloseAll()
	assertError(t, h.do(http.MethodGet, api(secondURL, "player_api.php")), http.StatusNotFound, "not_found")

	if calls := h.live.recorded(); len(calls) != 2 {
		t.Fatalf("live calls = %v, want an end per session", calls)
	}
}

func TestAGrantAloneOpensASessionWithTheCloudsLogin(t *testing.T) {
	h := newHarness(t).withCloud()
	raw := h.sign(h.claims())

	resp := h.post(map[string]any{"grant": raw})
	assertStatus(t, resp, http.StatusCreated)

	var answer struct {
		RelayURL string `json:"relay_url"`
		PassURL  string `json:"pass_url"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		t.Fatalf("decode: %v", err)
	}

	if !strings.HasPrefix(answer.RelayURL, h.http.URL+"/v1/r/") || answer.PassURL != answer.RelayURL+"/pass" {
		t.Fatalf("answer = %+v, want relay_url and pass_url = relay_url/pass", answer)
	}

	// 1. The worker posted the grant to the cloud under its own token.
	calls := h.cloud.received()
	if len(calls) != 1 || calls[0].method != http.MethodPost || calls[0].path != "/api/v1/worker/relay-credentials" ||
		calls[0].auth != "Bearer "+cloudToken || calls[0].grant != raw {
		t.Fatalf("cloud calls = %+v, want one POST relay-credentials with the grant and the worker token", calls)
	}

	// 2. The session fetches with the cloud's login and user agent.
	assertStatus(t, h.do(http.MethodGet, api(answer.RelayURL, "player_api.php")), http.StatusOK)

	seen := h.seen()
	if len(seen) != 1 || seen[0].query.Get("username") != username || seen[0].query.Get("password") != password ||
		seen[0].header.Get("User-Agent") != agent {
		t.Fatalf("upstream saw %+v, want the cloud's login and user agent", seen)
	}

	// 3. A replay is refused by the worker's own jti check, even when the
	// cloud answers it.
	assertError(t, h.post(map[string]any{"grant": raw}), http.StatusUnauthorized, "replayed")

	for _, secret := range []string{
		username,
		password,
		raw,
		"panel.example.test",
	} {
		if strings.Contains(h.logs.String(), secret) {
			t.Fatalf("logs carry %q:\n%s", secret, h.logs.String())
		}
	}
}

func TestAGrantAloneNeedsTheCloudsAnswer(t *testing.T) {
	cases := []struct {
		status int
		body   string
		want   int
		code   string
	}{
		{http.StatusUnauthorized, `{"code":"invalid_grant"}`, http.StatusUnauthorized, "invalid_grant"},
		{http.StatusForbidden, `{"code":"wrong_worker"}`, http.StatusForbidden, "wrong_worker"},
		{http.StatusNotFound, `{"code":"source_gone"}`, http.StatusNotFound, "source_gone"},
		{http.StatusConflict, `{"code":"grant_used"}`, http.StatusConflict, "grant_used"},
		{http.StatusConflict, `{"code":"host_changed"}`, http.StatusConflict, "host_changed"},
		{http.StatusConflict, `{"code":"worker_outdated"}`, http.StatusConflict, "worker_outdated"},
		{http.StatusUnauthorized, `{"message":"Unauthenticated."}`, http.StatusBadGateway, "cloud_unavailable"},
		{http.StatusInternalServerError, `{}`, http.StatusBadGateway, "cloud_unavailable"},
		{http.StatusOK, `{"credential":{"kind":"plex"},"max_connections":1}`, http.StatusBadGateway,
			"cloud_unavailable"},
		{http.StatusOK, `not json`, http.StatusBadGateway, "cloud_unavailable"},
	}

	for _, tc := range cases {
		h := newHarness(t).withCloud()
		h.cloud.answer(tc.status, tc.body)
		raw := h.sign(h.claims())

		assertError(t, h.post(map[string]any{"grant": raw}), tc.want, tc.code)

		// The refused grant's jti stays unspent on the worker.
		h.cloud.answer(http.StatusOK, cloudXtream(panel, 1))
		assertStatus(t, h.post(map[string]any{"grant": raw}), http.StatusCreated)
	}
}

func TestACloudLoginForAnotherHostIsWrongHost(t *testing.T) {
	h := newHarness(t).withCloud()
	h.cloud.answer(http.StatusOK, cloudXtream("http://other.example.test:8080", 1))

	assertError(t, h.post(map[string]any{"grant": h.sign(h.claims())}), http.StatusForbidden, "wrong_host")
}

func TestABadGrantAloneNeverReachesTheCloud(t *testing.T) {
	h := newHarness(t).withCloud()

	claims := h.claims()
	claims.Kind = grant.KindFile
	claims.Src, claims.Host = "", ""
	claims.Folder = "3c0d2b7e-5f6a-4e1d-8c9b-0a1b2c3d4e5f"
	claims.PathHash = strings.Repeat("ab", 32)

	assertError(t, h.post(map[string]any{"grant": h.sign(claims)}), http.StatusForbidden, "wrong_kind")
	assertError(t, h.post(map[string]any{"grant": "not.a-grant"}), http.StatusUnauthorized, "malformed_grant")
	assertError(t, h.post(map[string]any{"grant": h.sign(h.claims()), "user_agent": agent}), http.StatusBadRequest,
		"invalid_request")

	if calls := h.cloud.received(); len(calls) != 0 {
		t.Fatalf("cloud calls = %+v, want none for a grant the worker refuses", calls)
	}
}

func TestACredentialNeverPrintsItsSecrets(t *testing.T) {
	credential := Credential{
		Kind:     SourceXtream,
		BaseURL:  panel,
		Username: username,
		Password: password,
	}

	for _, format := range []string{
		"%v",
		"%+v",
		"%#v",
		"%s",
	} {
		if printed := fmt.Sprintf(format, credential); strings.Contains(printed, password) ||
			strings.Contains(printed, username) {
			t.Fatalf("%s prints %q", format, printed)
		}
	}
}
