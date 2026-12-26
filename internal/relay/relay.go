package relay

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/watchools/worker/internal/grant"
)

const (
	// MaxBytes caps one relayed API, playlist or guide answer: 64 MiB.
	MaxBytes = 64 << 20

	// Timeout is how long a relayed request waits for the upstream's answer
	// headers, and how long a body may stall with no byte read. A body that
	// keeps moving has no total deadline.
	Timeout = 30 * time.Second

	// SessionLifetime is how long a relay session, and the credential it
	// holds, lives in memory.
	SessionLifetime = 6 * time.Hour

	// maxSessionBody bounds POST /v1/relay/sessions: a grant, a credential
	// and a user agent.
	maxSessionBody = 16 << 10

	// maxUserAgent bounds the user agent the app names for the provider.
	maxUserAgent = 512

	tokenBytes = 32
	idBytes    = 8
)

// SourceKind is the kind of IPTV source a relay session fetches for.
type SourceKind string

const (
	SourceXtream SourceKind = "xtream"
	SourceM3U    SourceKind = "m3u"
)

// xtreamScripts are the only panel paths the api route fetches.
var xtreamScripts = []string{
	"player_api.php",
	"xmltv.php",
}

// Credential is the provider login the app sends once, in the body of the
// relay-session POST. It lives in the session's memory only: never on disk,
// never in a log line, and String and GoString print the kind alone so a
// stray %v cannot leak it.
type Credential struct {
	Kind SourceKind `json:"kind"`
	// BaseURL, Username and Password are an Xtream panel's.
	BaseURL  string `json:"base_url,omitempty"`
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
	// PlaylistURL is an M3U source's list; GuideURL its optional XMLTV guide,
	// which may live on any public host.
	PlaylistURL string `json:"playlist_url,omitempty"`
	GuideURL    string `json:"guide_url,omitempty"`
}

func (c Credential) String() string {
	return "relay.Credential{" + string(c.Kind) + "}"
}

func (c Credential) GoString() string {
	return c.String()
}

// Session is one open relay session. Its token is the only key to it and
// never appears in a log line; ID names it there instead.
type Session struct {
	id         string
	token      string
	jti        string
	source     string
	credential Credential
	// base is the Xtream panel URL, or the M3U playlist URL, parsed at open;
	// guide is the M3U guide URL, nil when there is none.
	base      *url.URL
	guide     *url.URL
	userAgent string
	url       string
	expires   time.Time
	// stopExpiry disarms the expiry timer, which holds the session and so
	// its credential; Relay.mu guards setting it.
	stopExpiry func() bool
	// ended is set before the live handler's End runs, so a live start that
	// resolved the session just before it ended can refuse to open a channel
	// nobody will stop.
	ended atomic.Bool

	// limits counts the stream connections of loginKey, which this session
	// may hold at most maxConnections of (0 caps nothing: a protocol 3
	// session names no limit).
	limits         *loginLimits
	loginKey       string
	maxConnections int
	// hold is the session's one stream upstream, nil when none runs;
	// holdMu serializes the takeovers of it.
	holdMu sync.Mutex
	hold   atomic.Pointer[streamHold]
}

// Ended reports whether the session has ended. It turns true before
// LiveHandler.End is called and never turns back.
func (s *Session) Ended() bool {
	return s.ended.Load()
}

// ID is the session's internal id, the only name a log line may use.
func (s *Session) ID() string {
	return s.id
}

// Credential is the provider login the session was opened with.
func (s *Session) Credential() Credential {
	return s.credential
}

// UserAgent is the user agent every upstream request of the session sends.
func (s *Session) UserAgent() string {
	return s.userAgent
}

// URL is the session's relay_url, <origin>/v1/r/<token>.
func (s *Session) URL() string {
	return s.url
}

// LiveHandler serves the live routes of a relay session: POST and DELETE
// /v1/r/{token}/live and GET /v1/r/{token}/live/{rest...}. The relay has
// already resolved the token; End is called once when the session ends
// (DELETE, revoke, expiry or shutdown) and must stop its upstream.
type LiveHandler interface {
	Start(w http.ResponseWriter, r *http.Request, session *Session)
	Stop(w http.ResponseWriter, r *http.Request, session *Session)
	Serve(w http.ResponseWriter, r *http.Request, session *Session)
	End(session *Session)
}

// notImplemented is the LiveHandler of a relay without live streams.
type notImplemented struct{}

func (notImplemented) Start(w http.ResponseWriter, _ *http.Request, _ *Session) {
	writeError(w, http.StatusNotImplemented, "not_implemented")
}

func (notImplemented) Stop(w http.ResponseWriter, _ *http.Request, _ *Session) {
	writeError(w, http.StatusNotImplemented, "not_implemented")
}

func (notImplemented) Serve(w http.ResponseWriter, _ *http.Request, _ *Session) {
	writeError(w, http.StatusNotImplemented, "not_implemented")
}

func (notImplemented) End(*Session) {}

// CloudCredential is the cloud's answer for a relay grant posted alone
// (protocol 4): the source's login, the user agent its provider expects, and
// how many stream connections the login allows (0 is the default, 1).
type CloudCredential struct {
	Credential     Credential
	UserAgent      string
	MaxConnections int
}

// CredentialSource trades a relay grant for its CloudCredential at the cloud.
// A refusal error carries the cloud's code through a RefusalCode() string
// method; any other error is the cloud being unreachable.
type CredentialSource func(ctx context.Context, grant string) (CloudCredential, error)

// cloudRefusal is the cloud refusing a grant, as cloud.RelayRefusal is.
type cloudRefusal interface {
	error
	RefusalCode() string
}

// refusalStatus is the status the app gets for each code a cloud refusal
// carries.
var refusalStatus = map[string]int{
	"invalid_grant":   http.StatusUnauthorized,
	"wrong_worker":    http.StatusForbidden,
	"source_gone":     http.StatusNotFound,
	"grant_used":      http.StatusConflict,
	"host_changed":    http.StatusConflict,
	"worker_outdated": http.StatusConflict,
}

// Config wires a Relay.
type Config struct {
	Verifier *grant.Verifier
	Policy   Policy
	// Now is the session clock; nil is time.Now.
	Now func() time.Time
	// Logger takes one line per session opened, ended or failed fetch, naming
	// the session id and the source id only; nil discards them.
	Logger *log.Logger
	// Base is the origin a relay_url is built on; nil is http://<request Host>.
	Base func(r *http.Request) string
	// Live serves the live routes; nil answers them 501 not_implemented.
	Live LiveHandler
	// Recordings are the channels a live pass-through serves from disk; nil
	// records none. Live takes its own.
	Recordings Recordings
	// Credentials fetches the login of a session opened with a grant alone;
	// nil refuses such a body 400 invalid_request, as protocol 3 did.
	Credentials CredentialSource
}

// Relay is the worker's relay: it opens relay sessions and fetches for them.
// It is safe for concurrent use.
type Relay struct {
	verifier *grant.Verifier
	// client fetches the M3U guide, which may live on any public host, and
	// keeps no idle connection, since one session's LAN verdict must not ride
	// into another's fetch; bound fetches the api and playlist routes, which
	// never leave the grant's host.
	client *http.Client
	bound  *http.Client
	// policy builds each pass-through's own client, whose connections the
	// stream tracks.
	policy      Policy
	now         func() time.Time
	log         *log.Logger
	base        func(r *http.Request) string
	live        LiveHandler
	recordings  Recordings
	credentials CredentialSource
	limits      *loginLimits
	maxBytes    int64
	// headerTimeout bounds the wait for the upstream's response headers;
	// idleTimeout bounds one wait for the next body bytes.
	headerTimeout time.Duration
	idleTimeout   time.Duration
	// afterFunc arms a session's expiry and returns its stop; tests replace
	// time.AfterFunc here.
	afterFunc func(d time.Duration, fire func()) func() bool

	mu      sync.Mutex
	byToken map[string]*Session
}

// New builds the Relay for config.
func New(config Config) *Relay {
	r := &Relay{
		verifier:      config.Verifier,
		client:        config.Policy.SharedClient(),
		bound:         config.Policy.BoundClient(),
		policy:        config.Policy,
		now:           config.Now,
		log:           config.Logger,
		base:          config.Base,
		live:          config.Live,
		recordings:    config.Recordings,
		credentials:   config.Credentials,
		limits:        newLoginLimits(),
		maxBytes:      MaxBytes,
		headerTimeout: Timeout,
		idleTimeout:   Timeout,
		afterFunc: func(d time.Duration, fire func()) func() bool {
			return time.AfterFunc(d, fire).Stop
		},
		byToken: map[string]*Session{},
	}

	if r.now == nil {
		r.now = time.Now
	}

	if r.log == nil {
		r.log = log.New(io.Discard, "", 0)
	}

	if r.base == nil {
		r.base = func(req *http.Request) string { return "http://" + req.Host }
	}

	if r.live == nil {
		r.live = notImplemented{}
	}

	return r
}

// Mount registers the relay routes on mux:
//
//	POST   /v1/relay/sessions {grant, credential, user_agent} -> 201 {relay_url, pass_url} (protocol 3)
//	POST   /v1/relay/sessions {grant}   -> 201 {relay_url, pass_url}, the login from the cloud (protocol 4)
//	DELETE /v1/r/{token}                -> 204
//	GET    /v1/r/{token}/api?path=      -> player_api.php or xmltv.php of an Xtream session
//	GET    /v1/r/{token}/playlist       -> an M3U session's playlist
//	GET    /v1/r/{token}/guide          -> an M3U session's guide
//	POST|DELETE /v1/r/{token}/live, GET /v1/r/{token}/live/{rest...} -> the LiveHandler
//	GET    /v1/r/{token}/pass/{kind}/{stream} -> an Xtream stream's provider bytes, unencoded
func (r *Relay) Mount(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/relay/sessions", r.openSession)
	mux.HandleFunc("DELETE /v1/r/{token}", r.endSession)
	mux.HandleFunc("GET /v1/r/{token}/api", r.withSession(r.api))
	mux.HandleFunc("GET /v1/r/{token}/playlist", r.withSession(r.playlist))
	mux.HandleFunc("GET /v1/r/{token}/guide", r.withSession(r.guide))
	mux.HandleFunc("POST /v1/r/{token}/live", r.withSession(r.live.Start))
	mux.HandleFunc("DELETE /v1/r/{token}/live", r.withSession(r.live.Stop))
	mux.HandleFunc("GET /v1/r/{token}/live/{rest...}", r.withSession(r.live.Serve))
	mux.HandleFunc("GET /v1/r/{token}/pass/{kind}/{stream}", r.withSession(r.pass))
}

// CloseAll ends every relay session, dropping every credential.
func (r *Relay) CloseAll() {
	r.mu.Lock()
	dropped := slices.Collect(maps.Values(r.byToken))
	clear(r.byToken)
	r.mu.Unlock()

	r.ended(dropped)
}

// RevokeJTI ends the relay sessions opened with the grant jti.
func (r *Relay) RevokeJTI(jti string) {
	r.mu.Lock()

	var dropped []*Session

	for token, session := range r.byToken {
		if session.jti == jti {
			dropped = append(dropped, session)
			delete(r.byToken, token)
		}
	}

	r.mu.Unlock()

	r.ended(dropped)
}

// sessionRequest is the body of POST /v1/relay/sessions.
type sessionRequest struct {
	Grant      string      `json:"grant"`
	Credential *Credential `json:"credential"`
	UserAgent  string      `json:"user_agent"`
}

// login is what a session fetches as: the checked credential, its user agent
// and its connection limit (0 caps nothing).
type login struct {
	credential     Credential
	userAgent      string
	base           *url.URL
	guide          *url.URL
	maxConnections int
}

func (r *Relay) openSession(w http.ResponseWriter, req *http.Request) {
	// 1. Read and check the body before the grant is verified, so a body the
	// app got wrong does not spend the grant's jti.
	body, status, code := readSessionRequest(w, req, r.credentials != nil)
	if code != "" {
		writeError(w, status, code)

		return
	}

	var sent *login

	if body.Credential != nil {
		base, guide, ok := checkCredential(*body.Credential)
		if !ok || !validUserAgent(body.UserAgent) {
			writeError(w, http.StatusUnprocessableEntity, "invalid_credential")

			return
		}

		sent = &login{credential: *body.Credential, userAgent: body.UserAgent, base: base, guide: guide}
	}

	// 2. Check the grant, take its login and spend it.
	claims, held, status, code := r.admit(req.Context(), body.Grant, sent)
	if code != "" {
		writeError(w, status, code)

		return
	}

	// 3. Hold the credential in memory under a fresh token.
	now := r.now()
	token := base64.RawURLEncoding.EncodeToString(randomBytes(tokenBytes))
	session := r.newSession(claims, held)
	session.token = token
	session.url = r.base(req) + "/v1/r/" + token
	session.expires = now.Add(SessionLifetime)

	r.store(session, now)
	r.log.Printf("Relay session %s opened for source %s.", session.id, session.source)

	writeJSON(w, http.StatusCreated, map[string]string{
		"relay_url": session.url,
		"pass_url":  session.url + "/pass",
	})
}

// admit checks the relay grant raw, takes the login the app sent (held) or,
// when it sent none, the cloud's, and spends the grant; on failure it returns
// the status and code to answer.
func (r *Relay) admit(ctx context.Context, raw string, held *login) (grant.Claims, login, int, string) {
	// 1. Check the grant without spending it; only a relay grant opens a relay
	// session.
	claims, err := r.verifier.Check(raw, grant.KindRelay)
	if err != nil {
		status := http.StatusUnauthorized
		if errors.Is(err, grant.ErrKind) {
			status = http.StatusForbidden
		}

		return grant.Claims{}, login{}, status, grant.ErrorCode(err)
	}

	// 2. A grant alone (protocol 4) is traded at the cloud for its source's
	// login, so the app never holds it.
	if held == nil {
		fetched, status, code := r.cloudLogin(ctx, raw)
		if code != "" {
			r.log.Printf("Relay grant for source %s refused: %s.", claims.Src, code)

			return grant.Claims{}, login{}, status, code
		}

		held = &fetched
	}

	// 3. The credential must be for the provider host the cloud signed; the
	// guide alone may live elsewhere, under the dial policy. A grant turned
	// away here is still unspent, so the app can retry it with the right host.
	if claimed, ok := canonicalHost(claims.Host); !ok || claimed != hostOf(held.base) {
		return grant.Claims{}, login{}, http.StatusForbidden, "wrong_host"
	}

	// 4. Spend the jti last: a grant opens one session, and a replay stops here.
	if err := r.verifier.Spend(claims); err != nil {
		return grant.Claims{}, login{}, http.StatusUnauthorized, grant.ErrorCode(err)
	}

	return claims, *held, 0, ""
}

// newSession is a session holding held, in no table and with no token.
func (r *Relay) newSession(claims grant.Claims, held login) *Session {
	return &Session{
		id:             hex.EncodeToString(randomBytes(idBytes)),
		jti:            claims.JTI,
		source:         claims.Src,
		credential:     held.credential,
		base:           held.base,
		guide:          held.guide,
		userAgent:      held.userAgent,
		limits:         r.limits,
		loginKey:       loginKey(held.credential, held.base),
		maxConnections: held.maxConnections,
	}
}

// cloudLogin fetches the login of raw, a checked relay grant, from the cloud;
// on failure it returns the status and code to answer. A cloud refusal keeps
// its code; an unreachable cloud or an answer the relay would refuse from the
// app is 502 cloud_unavailable. A login that names no limit gets one
// connection.
func (r *Relay) cloudLogin(ctx context.Context, raw string) (login, int, string) {
	answer, err := r.credentials(ctx, raw)
	if err != nil {
		if refusal, ok := errors.AsType[cloudRefusal](err); ok {
			if status, known := refusalStatus[refusal.RefusalCode()]; known {
				return login{}, status, refusal.RefusalCode()
			}
		}

		return login{}, http.StatusBadGateway, "cloud_unavailable"
	}

	base, guide, ok := checkCredential(answer.Credential)
	if !ok || !validUserAgent(answer.UserAgent) {
		return login{}, http.StatusBadGateway, "cloud_unavailable"
	}

	return login{
		credential:     answer.Credential,
		userAgent:      answer.UserAgent,
		base:           base,
		guide:          guide,
		maxConnections: max(answer.MaxConnections, 1),
	}, 0, ""
}

// readSessionRequest returns the body, or the status and error code to
// answer. grantAlone admits a body with no credential and no user agent, a
// protocol 4 open.
func readSessionRequest(w http.ResponseWriter, req *http.Request, grantAlone bool) (sessionRequest, int, string) {
	decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxSessionBody))

	var body sessionRequest

	if err := decoder.Decode(&body); err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			return sessionRequest{}, http.StatusRequestEntityTooLarge, "request_too_large"
		}

		return sessionRequest{}, http.StatusBadRequest, "invalid_request"
	}

	if decoder.Decode(&struct{}{}) != io.EOF || body.Grant == "" ||
		(body.Credential == nil && (!grantAlone || body.UserAgent != "")) {
		return sessionRequest{}, http.StatusBadRequest, "invalid_request"
	}

	return body, 0, ""
}

// checkCredential parses the URL the session fetches from (the panel or the
// playlist) and the guide, nil when there is none; ok is false for a
// credential that misses a field or names a URL the relay would refuse.
func checkCredential(credential Credential) (*url.URL, *url.URL, bool) {
	switch credential.Kind {
	case SourceXtream:
		base, ok := fetchURL(credential.BaseURL)
		if !ok || credential.Username == "" || credential.Password == "" {
			return nil, nil, false
		}

		base.RawQuery, base.Fragment = "", ""

		return base, nil, true
	case SourceM3U:
		playlist, ok := fetchURL(credential.PlaylistURL)
		if !ok {
			return nil, nil, false
		}

		if credential.GuideURL == "" {
			return playlist, nil, true
		}

		guide, ok := fetchURL(credential.GuideURL)

		return playlist, guide, ok
	}

	return nil, nil, false
}

// fetchURL parses an absolute http(s) URL without userinfo, which the
// client would turn into an Authorization header.
func fetchURL(raw string) (*url.URL, bool) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.User != nil || parsed.Hostname() == "" {
		return nil, false
	}

	parsed.Scheme = strings.ToLower(parsed.Scheme)

	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, false
	}

	return parsed, true
}

func validUserAgent(agent string) bool {
	return len(agent) <= maxUserAgent && !strings.ContainsFunc(agent, unicode.IsControl)
}

// canonicalHost is the backend's SourceCredential::canonicalHost of raw:
// lowercase scheme and host, the default port elided, no userinfo or path.
func canonicalHost(raw string) (string, bool) {
	parsed, ok := fetchURL(raw)
	if !ok {
		return "", false
	}

	return hostOf(parsed), true
}

// hostOf is the canonical scheme://host[:port] of a parsed fetch URL.
func hostOf(parsed *url.URL) string {
	host := strings.ToLower(parsed.Hostname())
	port := parsed.Port()

	if (parsed.Scheme == "http" && port == "80") || (parsed.Scheme == "https" && port == "443") {
		port = ""
	}

	if port != "" {
		host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}

	return parsed.Scheme + "://" + host
}

func (r *Relay) store(session *Session, now time.Time) {
	r.mu.Lock()

	var dropped []*Session

	for token, existing := range r.byToken {
		if !now.Before(existing.expires) {
			dropped = append(dropped, existing)
			delete(r.byToken, token)
		}
	}

	r.byToken[session.token] = session
	session.stopExpiry = r.afterFunc(session.expires.Sub(now), func() { r.expire(session) })
	r.mu.Unlock()

	r.ended(dropped)
}

// expire ends session at its expiry, so an abandoned one does not keep its
// login in memory until some later request finds it.
func (r *Relay) expire(session *Session) {
	r.mu.Lock()

	current := r.byToken[session.token] == session
	if current {
		delete(r.byToken, session.token)
	}

	r.mu.Unlock()

	if current {
		r.ended([]*Session{
			session,
		})
	}
}

// find returns the live session for token; an expired one is dropped.
func (r *Relay) find(token string) (*Session, bool) {
	now := r.now()

	r.mu.Lock()

	session, ok := r.byToken[token]
	if ok && !now.Before(session.expires) {
		delete(r.byToken, token)
		r.mu.Unlock()

		r.ended([]*Session{
			session,
		})

		return nil, false
	}

	r.mu.Unlock()

	return session, ok
}

// ended disarms each session's expiry, tells the live handler and closes a
// pass-through, outside the table lock, since stopping an upstream may wait.
func (r *Relay) ended(sessions []*Session) {
	for _, session := range sessions {
		session.stopExpiry()
		session.ended.Store(true)
		r.live.End(session)
		session.stopStream()
		r.log.Printf("Relay session %s ended.", session.id)
	}
}

func (r *Relay) endSession(w http.ResponseWriter, req *http.Request) {
	token := req.PathValue("token")

	r.mu.Lock()
	session, ok := r.byToken[token]
	delete(r.byToken, token)
	r.mu.Unlock()

	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	r.ended([]*Session{
		session,
	})

	if !r.now().Before(session.expires) {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// withSession resolves the path token to a live session, answering 404
// itself for an unknown, ended or expired one.
func (r *Relay) withSession(
	handle func(w http.ResponseWriter, req *http.Request, session *Session),
) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		session, ok := r.find(req.PathValue("token"))
		if !ok {
			writeError(w, http.StatusNotFound, "not_found")

			return
		}

		handle(w, req, session)
	}
}

// api fetches player_api.php or xmltv.php from the session's panel with the
// login appended from memory: the app sends the path and query only.
func (r *Relay) api(w http.ResponseWriter, req *http.Request, session *Session) {
	if session.credential.Kind != SourceXtream {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	target, ok := apiTarget(session, req.URL.Query().Get("path"))
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_path")

		return
	}

	r.fetch(w, req, session, r.bound, "api", target)
}

// apiTarget is the panel URL for a path such as
// `player_api.php?action=get_live_streams`, its login replaced by the
// session's; ok is false for any other script, host or form.
func apiTarget(session *Session, raw string) (*url.URL, bool) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "" || parsed.Host != "" || parsed.User != nil || parsed.Opaque != "" ||
		parsed.Fragment != "" || strings.Contains(raw, "#") {
		return nil, false
	}

	script := strings.TrimPrefix(parsed.Path, "/")
	if !slices.Contains(xtreamScripts, script) {
		return nil, false
	}

	query := parsed.Query()
	query.Set("username", session.credential.Username)
	query.Set("password", session.credential.Password)

	target := *session.base
	target.Path = strings.TrimSuffix(target.Path, "/") + "/" + script
	target.RawPath = ""
	target.RawQuery = query.Encode()

	return &target, true
}

func (r *Relay) playlist(w http.ResponseWriter, req *http.Request, session *Session) {
	if session.credential.Kind != SourceM3U {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	target := *session.base
	r.fetch(w, req, session, r.bound, "playlist", &target)
}

func (r *Relay) guide(w http.ResponseWriter, req *http.Request, session *Session) {
	if session.guide == nil {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	target := *session.guide
	r.fetch(w, req, session, r.client, "guide", &target)
}

// fetch streams target to w through client, under the dial policy, the byte
// cap and two deadlines: one until the upstream's headers arrive, then an idle
// one that runs only while a body read waits. There is no total deadline, so a
// large answer over a slow link arrives whole. A failure answers its code and
// logs the route and the code, never the error itself: a url.Error carries the
// URL, login included.
func (r *Relay) fetch(
	w http.ResponseWriter,
	req *http.Request,
	session *Session,
	client *http.Client,
	route string,
	target *url.URL,
) {
	// 1. Build the upstream request from nothing the client sent but the
	// method, so no header of the browser reaches the provider. The provider's
	// host is the one a home-network address may be dialed for, on every route.
	ctx, cancel := context.WithCancelCause(WithLANHost(req.Context(), session.base.Hostname()))
	defer cancel(nil)

	upstream, err := http.NewRequestWithContext(ctx, req.Method, target.String(), nil)
	if err != nil {
		r.fail(w, session, route, http.StatusBadGateway, "upstream_failed")

		return
	}

	if session.userAgent != "" {
		upstream.Header.Set("User-Agent", session.userAgent)
	}

	// 2. Fetch, giving the upstream the header timeout to answer; refuse a
	// status or a declared length the relay will not pass.
	headerTimer := time.AfterFunc(r.headerTimeout, func() { cancel(errHeaderTimeout) })
	resp, err := client.Do(upstream)

	headerTimer.Stop()

	if err != nil {
		status, code := fetchError(ctx, err)
		r.fail(w, session, route, status, code)

		return
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		r.fail(w, session, route, http.StatusBadGateway, "upstream_status")

		return
	}

	if resp.ContentLength > r.maxBytes {
		r.fail(w, session, route, http.StatusBadGateway, "too_large")

		return
	}

	// 3. Stream the body through. Past the cap, on a read error or when the
	// body stalls, the answer is cut so the client never takes a partial body
	// for a whole one.
	if contentType := resp.Header.Get("Content-Type"); contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}

	w.WriteHeader(http.StatusOK)

	body := &idleReader{
		body:    resp.Body,
		timeout: r.idleTimeout,
		timer:   time.AfterFunc(r.idleTimeout, func() { cancel(errIdleTimeout) }),
	}
	defer body.timer.Stop()

	copied, err := io.Copy(w, io.LimitReader(body, r.maxBytes))
	if err == nil && copied == r.maxBytes {
		if n, _ := body.Read(make([]byte, 1)); n > 0 {
			err = errTooLarge
		}
	}

	if err != nil {
		r.log.Printf("Relay session %s: %s stream cut.", session.id, route)

		panic(http.ErrAbortHandler)
	}
}

var (
	errTooLarge = errors.New("relay: answer over the cap")

	// errHeaderTimeout and errIdleTimeout are the causes a fetch's context is
	// cancelled with when the upstream sends no headers, or stalls a body.
	errHeaderTimeout = errors.New("relay: upstream sent no headers in time")
	errIdleTimeout   = errors.New("relay: upstream body stalled")
)

// idleReader runs timer for as long as a Read on body waits. The timer is
// stopped between reads, so a slow client of the relay, which is not the
// upstream's stall, never trips it.
type idleReader struct {
	body    io.Reader
	timeout time.Duration
	timer   *time.Timer
}

func (i *idleReader) Read(p []byte) (int, error) {
	i.timer.Reset(i.timeout)
	n, err := i.body.Read(p)
	i.timer.Stop()

	return n, err
}

func (r *Relay) fail(w http.ResponseWriter, session *Session, route string, status int, code string) {
	r.log.Printf("Relay session %s: %s fetch failed: %s.", session.id, route, code)
	writeError(w, status, code)
}

// fetchError maps a failed fetch to its answer.
func fetchError(ctx context.Context, err error) (int, string) {
	switch {
	case errors.Is(err, ErrBlockedAddress):
		return http.StatusForbidden, "blocked_address"
	case errors.Is(err, ErrRefusedRequest):
		return http.StatusForbidden, "refused_request"
	case errors.Is(err, ErrBlockedRedirect):
		return http.StatusForbidden, "blocked_redirect"
	case errors.Is(err, ErrTooManyRedirects):
		return http.StatusBadGateway, "too_many_redirects"
	case errors.Is(context.Cause(ctx), errHeaderTimeout):
		return http.StatusGatewayTimeout, "upstream_timeout"
	default:
		return http.StatusBadGateway, "upstream_unreachable"
	}
}

// randomBytes is n bytes from crypto/rand. rand.Read never returns an error
// and crashes the program if the source fails.
func randomBytes(n int) []byte {
	raw := make([]byte, n)
	_, _ = rand.Read(raw)

	return raw
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"error": code})
}
