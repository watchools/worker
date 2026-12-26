// Package serve is the worker's LAN server: it turns a cloud-signed grant
// into a session and streams the granted file's bytes to the app.
package serve

import (
	"bytes"
	cryptorand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/encoding/unicode"
	"golang.org/x/text/transform"

	"github.com/watchools/worker/internal/capability"
	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/transcode"
	"github.com/watchools/worker/internal/upload"
	"github.com/watchools/worker/internal/version"
)

// maxSessionBody bounds POST /v1/sessions; a grant is a few hundred bytes.
const maxSessionBody = 16 << 10

// maxSubtitleBytes bounds the sidecar a subtitle request reads into memory
// to convert it. Text subtitles run to a few MB; an ASS file with embedded
// fonts can be larger, and a bigger file is refused rather than buffered.
const maxSubtitleBytes = 32 << 20

// errNotServable covers every reason an indexed entry cannot be opened as
// the file that was scanned; the client sees a 404 either way.
var errNotServable = errors.New("entry is not servable")

// errSessionEnded is what a stream's Read returns once its session was
// revoked or expired.
var errSessionEnded = errors.New("session ended")

// Config wires a Server.
type Config struct {
	WorkerID string
	// Index is the worker's own scan; the server opens nothing else.
	Index    *scan.Index
	Verifier *grant.Verifier
	// Now is the clock for session lifetimes and expires_at. The runner
	// passes the cloud-offset clock it gives the Verifier, so expires_at
	// reads on the cloud's time. Nil means time.Now.
	Now func() time.Time
	// RemoteHost returns the public host (host or host:port) the worker is
	// reachable on through a tunnel or the owner's reverse proxy, empty when
	// there is none. It is read per session request, so it must be safe for
	// concurrent use. Nil means none.
	RemoteHost func() string
	// Capability is the machine's measured capability: its encoders decide
	// which video transcodes a stream grant may run and how many at once.
	Capability capability.Capability
	// CacheRoot is the directory HLS segments are written below.
	CacheRoot string
	// Start runs ffmpeg for a stream session; nil runs the one on PATH.
	Start transcode.Starter
	// Keyframes reads a remuxed item's keyframes; nil runs the ffprobe on
	// PATH.
	Keyframes transcode.KeyframeReader
	// Transcodes runs the stream sessions' transcodes, its slots shared with
	// whatever else the caller handed it to (the relay's live channels); the
	// server closes it on Close. Nil builds one from Capability, CacheRoot,
	// Start, Keyframes and Now.
	Transcodes *transcode.Manager
	// RelayAllowLAN is the owner's relay-allow-lan: a relay session's fetches
	// to its own provider host may reach the home network.
	RelayAllowLAN bool
	// Live serves the relay's live channels; nil answers their routes 501.
	Live relay.LiveHandler
	// Recordings are the channels the relay serves from disk; nil records
	// none.
	Recordings relay.Recordings
	// RelayCredentials trades a relay grant posted alone (protocol 4) for its
	// source's login at the cloud; nil refuses such a session open.
	RelayCredentials relay.CredentialSource
	// Logger takes the relay's lines, which name session and source ids
	// only; nil discards them.
	Logger *log.Logger
	// WebOrigins is the web_origins list of the last poll answer, read per
	// request, so it must be safe for concurrent use. Nil means none.
	WebOrigins func() []string
	// CORSOrigins are the owner's WATCHOOLS_WORKER_CORS_ORIGINS, allowed
	// beside WebOrigins.
	CORSOrigins []string
	// Uploads is the store of the owner's uploads root; nil (no
	// --upload-root) answers every upload route 404 uploads_off.
	Uploads *upload.Store
}

// Server is the LAN http.Handler:
//
//	GET  /v1/ping                -> 200 {worker_id, protocol, version}
//	POST /v1/sessions {grant}    -> 201 {session_url, hls_url?, expires_at, subtitles}, https only
//	                                through the remote host; 401 {error} for a grant
//	                                that fails verification; 404 {error} for an unindexed folder and path_hash;
//	                                409 {error} for a stream grant this item or machine cannot play;
//	                                503 {error: busy} when every transcode slot is taken
//	                                403 {error: wrong_kind} for a relay grant
//	DELETE /v1/s/{token}         -> 204, the session ended and its ffmpeg killed; 404 {error} otherwise
//	GET|HEAD /v1/s/{token}/stream -> the file through http.ServeContent; 404 {error} otherwise
//	GET|HEAD /v1/s/{token}/subs/{n} -> the n-th sidecar of the session's video as UTF-8 text;
//	                                404 {error} otherwise
//	GET|HEAD /v1/s/{token}/speed?bytes=n -> n random bytes (1..10 MiB), any session
//	GET|HEAD /v1/s/{token}/{master.m3u8,v.m3u8} -> the playlists of a remux or transcode session
//	GET /v1/s/{token}/{init.mp4,seg/{n}.{ts|m4s},vtt/{i}.vtt}
//	                             -> the files of that rendition; HEAD on them is 405, since
//	                                answering it would start ffmpeg
//	POST /v1/relay/sessions, /v1/r/{token}/... -> the relay's routes (relay.Relay.Mount)
//	POST /v1/uploads, HEAD|PATCH /v1/uploads/{id} -> the upload routes (upload.Mount)
//
// Every response, errors and 416 included, carries Cache-Control: no-store
// and, for an allowed Origin, the CORS headers; OPTIONS is answered 204. The
// server writes no log line and the relay's name ids only, so neither a
// grant, a token nor a credential can leak into one. It is safe for
// concurrent use.
type Server struct {
	workerID   string
	index      *scan.Index
	verifier   *grant.Verifier
	now        func() time.Time
	remoteHost func() string
	sessions   *sessions
	transcodes *transcode.Manager
	relay      *relay.Relay
	cors       cors
	mux        *http.ServeMux
}

// New builds the Server for config.
func New(config Config) *Server {
	now := config.Now
	if now == nil {
		now = time.Now
	}

	transcodes := config.Transcodes
	if transcodes == nil {
		transcodes = transcode.NewManager(transcode.Config{
			Encoders:  config.Capability.Encoders,
			CacheRoot: config.CacheRoot,
			Start:     config.Start,
			Keyframes: config.Keyframes,
			Now:       now,
		})
	}

	s := &Server{
		workerID:   config.WorkerID,
		index:      config.Index,
		verifier:   config.Verifier,
		now:        now,
		remoteHost: config.RemoteHost,
		sessions:   newSessions(),
		transcodes: transcodes,
		cors: cors{
			web:   config.WebOrigins,
			extra: config.CORSOrigins,
		},
		mux: http.NewServeMux(),
	}

	s.relay = relay.New(relay.Config{
		Verifier:    config.Verifier,
		Policy:      relay.Policy{AllowLAN: config.RelayAllowLAN},
		Now:         now,
		Logger:      config.Logger,
		Base:        s.sessionBase,
		Live:        config.Live,
		Recordings:  config.Recordings,
		Credentials: config.RelayCredentials,
	})
	s.relay.Mount(s.mux)

	upload.Mount(s.mux, upload.Config{
		Store:    config.Uploads,
		Verifier: config.Verifier,
		Base:     s.sessionBase,
	})

	s.mux.HandleFunc("GET /v1/ping", s.ping)
	s.mux.HandleFunc("POST /v1/sessions", s.openSession)
	s.mux.HandleFunc("DELETE /v1/s/{token}", s.endSession)
	s.mux.HandleFunc("GET /v1/s/{token}/stream", s.stream)
	s.mux.HandleFunc("GET /v1/s/{token}/subs/{n}", s.subtitle)
	s.mux.HandleFunc("GET /v1/s/{token}/speed", s.speed)
	s.mux.HandleFunc("GET /v1/s/{token}/master.m3u8", s.masterPlaylist)
	s.mux.HandleFunc("GET /v1/s/{token}/"+transcode.MediaName, s.mediaPlaylist)
	s.mux.HandleFunc("GET /v1/s/{token}/"+transcode.InitName, s.initSegment)
	s.mux.HandleFunc("GET /v1/s/{token}/seg/{name}", s.segment)
	s.mux.HandleFunc("GET /v1/s/{token}/vtt/{name}", s.embeddedSubtitle)

	// A GET route answers HEAD too, which here would start ffmpeg for a
	// response without a body.
	for _, path := range []string{
		"/v1/s/{token}/" + transcode.InitName,
		"/v1/s/{token}/seg/{name}",
		"/v1/s/{token}/vtt/{name}",
	} {
		s.mux.HandleFunc("HEAD "+path, headNotAllowed)
	}

	return s
}

// ServeHTTP routes r with the no-store and CORS guarantees applied to every
// answer, the mux's own 404 and 405 included.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	writer := &noStoreWriter{ResponseWriter: w}

	if s.cors.apply(writer, r) {
		return
	}

	s.mux.ServeHTTP(writer, r)
}

// Relay is the server's relay, which the recorder opens its channels on so
// they count against the same logins.
func (s *Server) Relay() *relay.Relay {
	return s.relay
}

// Playing reports whether a session is serving the file of folderID and
// pathHash, or did within idle.
func (s *Server) Playing(folderID, pathHash string, idle time.Duration) bool {
	return s.sessions.playing(folderID, pathHash, s.now(), idle)
}

// RevokeAll ends every session (the cloud's revoke command without a jti),
// killing the ffmpeg of each and dropping every relay credential.
func (s *Server) RevokeAll() {
	s.sessions.revokeAll()
	s.relay.CloseAll()
}

// Close ends every session and kills every ffmpeg, then refuses stream
// sessions; the worker calls it on exit and when a pairing ends. A request
// waiting for a segment answers at once.
func (s *Server) Close() {
	s.transcodes.Close()
	s.sessions.revokeAll()
	s.relay.CloseAll()
}

// RevokeJTI ends the sessions, relay sessions included, opened with the
// grant jti.
func (s *Server) RevokeJTI(jti string) {
	s.sessions.revokeJTI(jti)
	s.relay.RevokeJTI(jti)
}

func (s *Server) ping(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"worker_id": s.workerID,
		"protocol":  version.Protocol,
		"version":   version.Version,
	})
}

func (s *Server) openSession(w http.ResponseWriter, r *http.Request) {
	// 1. Read a bounded body holding exactly one {grant} object.
	raw, status, code := readGrant(w, r)
	if code != "" {
		writeError(w, status, code)

		return
	}

	// 2. Verify; this spends the jti, so a replay of the same grant is a 401.
	// A relay grant opens a relay session only.
	claims, err := s.verifier.Verify(raw, grant.KindFile, grant.KindStream)
	if err != nil {
		status := http.StatusUnauthorized
		if errors.Is(err, grant.ErrKind) {
			status = http.StatusForbidden
		}

		writeError(w, status, grant.ErrorCode(err))

		return
	}

	// 3. The grant may only name a file this worker indexed itself.
	entry, ok := s.index.Lookup(claims.Folder, claims.PathHash)
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	// 4. A remux or transcode stream grant gets its HLS rendition; a direct
	// one is a file session.
	now := s.now()
	expires := now.Add(sessionLifetime(entry.Duration)).Truncate(time.Second)

	var hls *transcode.Session

	if claims.Kind == grant.KindStream && claims.Play.Mode != grant.ModeDirect {
		hls, err = s.transcodes.Open(r.Context(), transcode.Params{
			Play:    *claims.Play,
			Facts:   entry.Facts,
			Open:    s.itemOpener(claims.Folder, claims.PathHash),
			Expires: expires,
		})
		if err != nil {
			status, code := renditionError(err)
			writeError(w, status, code)

			return
		}
	}

	// 5. Open the session; the token is the only credential for the stream,
	// its rendition and its subtitles, which share the session URL's origin.
	token := s.sessions.open(session{
		folderID:  claims.Folder,
		pathHash:  claims.PathHash,
		jti:       claims.JTI,
		expires:   expires,
		subtitles: entry.Subtitles,
		hls:       hls,
	}, now)
	base := s.sessionBase(r) + "/v1/s/" + token
	answer := sessionAnswer{
		SessionURL: base + "/stream",
		ExpiresAt:  expires.UTC().Format(time.RFC3339),
		Subtitles:  subtitleAnswers(base, entry.Subtitles),
	}

	if hls != nil {
		answer.HLSURL = base + "/master.m3u8"
		answer.Subtitles = append(answer.Subtitles, embeddedAnswers(base, hls.Subtitles())...)
	}

	writeJSON(w, http.StatusCreated, answer)
}

// renditionError maps a refused rendition to its answer: 503 busy when the
// transcode slots are taken, 409 for a play this item or machine cannot
// produce, 500 for a cache directory that cannot be used.
func renditionError(err error) (int, string) {
	switch {
	case errors.Is(err, transcode.ErrBusy):
		return http.StatusServiceUnavailable, "busy"
	case errors.Is(err, transcode.ErrUnknownFacts):
		return http.StatusConflict, "unknown_facts"
	case errors.Is(err, transcode.ErrNoEncoder):
		return http.StatusConflict, "no_encoder"
	case errors.Is(err, transcode.ErrInvalidSpec):
		return http.StatusConflict, "unplayable"
	default:
		return http.StatusInternalServerError, "cache_unavailable"
	}
}

// itemOpener opens the session's item for one ffmpeg run, resolved through
// the current index and confined to its folder root like a stream. The path
// is what Windows hands ffmpeg, which has no fd passing there.
func (s *Server) itemOpener(folderID, pathHash string) func() (*os.File, string, error) {
	return func() (*os.File, string, error) {
		entry, ok := s.index.Lookup(folderID, pathHash)
		if !ok {
			return nil, "", errNotServable
		}

		file, _, err := openEntry(entry)
		if err != nil {
			return nil, "", err
		}

		return file, filepath.Join(entry.Root, filepath.FromSlash(entry.RawRel)), nil
	}
}

// sessionAnswer is the 201 body of POST /v1/sessions.
type sessionAnswer struct {
	SessionURL string `json:"session_url"`
	// HLSURL is the master playlist of a remux or transcode session, absent
	// otherwise.
	HLSURL    string           `json:"hls_url,omitempty"`
	ExpiresAt string           `json:"expires_at"`
	Subtitles []subtitleAnswer `json:"subtitles"`
}

// embeddedAnswers lists the rendition's embedded text subtitles after the
// sidecars as <base>/vtt/<i>.vtt, i being the position the vtt route
// resolves; the title is the format served, as a sidecar's falls back to its
// extension.
func embeddedAnswers(base string, streams []scan.SubtitleStream) []subtitleAnswer {
	answers := make([]subtitleAnswer, 0, len(streams))

	for i, stream := range streams {
		answer := subtitleAnswer{
			URL:   base + "/vtt/" + strconv.Itoa(i) + ".vtt",
			Title: "VTT",
		}

		if stream.Language != "" {
			answer.Language = &stream.Language
		}

		answers = append(answers, answer)
	}

	return answers
}

// subtitleAnswer lists one sidecar by URL only: its file name never leaves
// the worker.
type subtitleAnswer struct {
	URL string `json:"url"`
	// Language is null when the file name carries none.
	Language *string `json:"language"`
	Title    string  `json:"title"`
}

// subtitleAnswers lists sidecars as <base>/subs/<n>, n being the position
// the subtitle route resolves; an entry without sidecars gives [].
func subtitleAnswers(base string, sidecars []scan.Sidecar) []subtitleAnswer {
	answers := make([]subtitleAnswer, 0, len(sidecars))

	for n, sidecar := range sidecars {
		answer := subtitleAnswer{
			URL:   base + "/subs/" + strconv.Itoa(n),
			Title: sidecar.Title,
		}

		if sidecar.Language != "" {
			answer.Language = &sidecar.Language
		}

		answers = append(answers, answer)
	}

	return answers
}

// sessionBase is the origin a session URL is built on: https://<remote host>
// when the request's Host names the remote host (ports aside, any case),
// else http://<request Host>. The scheme never comes from a request header:
// a forwarding header is set by whoever sends the request.
func (s *Server) sessionBase(r *http.Request) string {
	if s.remoteHost != nil {
		if remote := s.remoteHost(); remote != "" && strings.EqualFold(hostname(r.Host), hostname(remote)) {
			return "https://" + remote
		}
	}

	return "http://" + r.Host
}

// hostname is host without its port.
func hostname(host string) string {
	if name, _, err := net.SplitHostPort(host); err == nil {
		return name
	}

	return host
}

// readGrant returns the grant text, or the status and error code to answer.
func readGrant(w http.ResponseWriter, r *http.Request) (string, int, string) {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxSessionBody))

	var body struct {
		Grant string `json:"grant"`
	}

	if err := decoder.Decode(&body); err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			return "", http.StatusRequestEntityTooLarge, "request_too_large"
		}

		return "", http.StatusBadRequest, "invalid_request"
	}

	if decoder.Decode(&struct{}{}) != io.EOF || body.Grant == "" {
		return "", http.StatusBadRequest, "invalid_request"
	}

	return body.Grant, 0, ""
}

// endSession ends a playback session at once: the player is done with it,
// so its ffmpeg is killed and its transcode slot freed without waiting for
// the idle sweep.
func (s *Server) endSession(w http.ResponseWriter, r *http.Request) {
	if !s.sessions.end(r.PathValue("token"), s.now()) {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	// 1. The token names a live session; the session names a folder and a
	// path_hash.
	found, ok := s.sessions.find(r.PathValue("token"), s.now())
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	// 2. Resolve them through the current index, never the request.
	entry, ok := s.index.Lookup(found.folderID, found.pathHash)
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	// 3. Open it confined to its folder root.
	file, info, err := openEntry(entry)
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}
	defer file.Close()

	// 4. Explicit type and strong validator, then ranges, HEAD and
	// conditionals are ServeContent's. The reader re-checks the session on
	// every Read, so a revoke ends a stream already under way.
	token := r.PathValue("token")
	live := &liveReader{
		file: file,
		alive: func() bool {
			_, ok := s.sessions.find(token, s.now())

			return ok
		},
	}

	w.Header().Set("Content-Type", scan.ContentType(entry.RawRel))
	w.Header().Set("ETag", fmt.Sprintf(`"%x-%x"`, info.Size(), info.ModTime().UnixNano()))
	http.ServeContent(w, r, "", info.ModTime(), live)
}

// liveReader is the ReadSeeker ServeContent copies from. Seek is the file's,
// so range serving is untouched; Read fails once alive reports false, which
// aborts the response mid-body and the client sees a short read.
type liveReader struct {
	file  io.ReadSeeker
	alive func() bool
}

func (l *liveReader) Read(p []byte) (int, error) {
	if !l.alive() {
		return 0, errSessionEnded
	}

	return l.file.Read(p)
}

func (l *liveReader) Seek(offset int64, whence int) (int64, error) {
	return l.file.Seek(offset, whence)
}

// subtitle serves the n-th sidecar of a live session's video as UTF-8 text.
func (s *Server) subtitle(w http.ResponseWriter, r *http.Request) {
	// 1. The token names a live session whose video is still indexed, exactly
	// as for the stream; the entry gives the folder root.
	found, ok := s.sessions.find(r.PathValue("token"), s.now())
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	entry, ok := s.index.Lookup(found.folderID, found.pathHash)
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	// 2. n picks a sidecar from the list the session answer gave, not the
	// current index, so a rescan cannot shift a listed position; the request
	// never names a path.
	sidecar, ok := sidecarAt(found.subtitles, r.PathValue("n"))
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	// 3. Open it confined to the folder root and convert it to UTF-8.
	body, info, err := readSidecar(entry, sidecar)
	if err != nil {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	w.Header().Set("Content-Type", scan.SubtitleContentType(sidecar.RawRel))
	http.ServeContent(w, r, "", info.ModTime(), bytes.NewReader(body))
}

// sidecarAt returns sidecars[n] for n in canonical decimal form only, so
// "01" and "+1" are not other names for the same subtitle.
func sidecarAt(sidecars []scan.Sidecar, raw string) (scan.Sidecar, bool) {
	n, ok := transcode.ParseIndex(raw)
	if !ok || n >= len(sidecars) {
		return scan.Sidecar{}, false
	}

	return sidecars[n], true
}

// numberedName parses "<n><extension>" with n canonical.
func numberedName(name, extension string) (int, bool) {
	raw, ok := strings.CutSuffix(name, extension)
	if !ok {
		return 0, false
	}

	return transcode.ParseIndex(raw)
}

// headNotAllowed answers HEAD on a rendition file, which only a GET serves.
func headNotAllowed(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Allow", http.MethodGet)
	writeError(w, http.StatusMethodNotAllowed, "method_not_allowed")
}

// maxSpeedBytes bounds a speed probe: 10 MiB.
const maxSpeedBytes = 10 << 20

// speed answers n random bytes for the app to time the link; random so no
// compression on the way shortens it. Any live session may ask.
func (s *Server) speed(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.sessions.find(r.PathValue("token"), s.now()); !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	n, ok := transcode.ParseIndex(r.URL.Query().Get("bytes"))
	if !ok || n < 1 || n > maxSpeedBytes {
		writeError(w, http.StatusBadRequest, "invalid_request")

		return
	}

	var seed [32]byte
	_, _ = cryptorand.Read(seed[:])

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(n))
	w.WriteHeader(http.StatusOK)

	if r.Method == http.MethodHead {
		return
	}

	// A client that hangs up ends the copy; there is nothing left to answer.
	_, _ = io.CopyN(w, mathrand.NewChaCha8(seed), int64(n))
}

// rendition returns the live session's HLS rendition, answering 404 itself
// for an unknown, expired or revoked token, a file session, or an item the
// index dropped.
func (s *Server) rendition(w http.ResponseWriter, r *http.Request) (*transcode.Session, bool) {
	found, ok := s.sessions.find(r.PathValue("token"), s.now())
	if !ok || found.hls == nil {
		writeError(w, http.StatusNotFound, "not_found")

		return nil, false
	}

	if _, ok := s.index.Lookup(found.folderID, found.pathHash); !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return nil, false
	}

	return found.hls, true
}

func (s *Server) masterPlaylist(w http.ResponseWriter, r *http.Request) {
	if hls, ok := s.rendition(w, r); ok {
		servePlaylist(w, r, hls.Master())
	}
}

func (s *Server) mediaPlaylist(w http.ResponseWriter, r *http.Request) {
	if hls, ok := s.rendition(w, r); ok {
		servePlaylist(w, r, hls.Media())
	}
}

func servePlaylist(w http.ResponseWriter, r *http.Request, playlist string) {
	w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
	http.ServeContent(w, r, "", time.Time{}, strings.NewReader(playlist))
}

func (s *Server) initSegment(w http.ResponseWriter, r *http.Request) {
	hls, ok := s.rendition(w, r)
	if !ok {
		return
	}

	file, err := hls.Init(r.Context())
	serveRenditionFile(w, r, file, err, "video/mp4")
}

// segment serves seg/<n><extension>, the extension being the session's own;
// the name is parsed to an integer and never used as a path.
func (s *Server) segment(w http.ResponseWriter, r *http.Request) {
	hls, ok := s.rendition(w, r)
	if !ok {
		return
	}

	n, ok := numberedName(r.PathValue("name"), hls.Extension())
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	contentType := "video/mp2t"
	if hls.Extension() != ".ts" {
		contentType = "video/mp4"
	}

	file, err := hls.Segment(r.Context(), n)
	serveRenditionFile(w, r, file, err, contentType)
}

// embeddedSubtitle serves vtt/<i>.vtt, the i-th embedded text subtitle the
// session answer listed.
func (s *Server) embeddedSubtitle(w http.ResponseWriter, r *http.Request) {
	hls, ok := s.rendition(w, r)
	if !ok {
		return
	}

	i, ok := numberedName(r.PathValue("name"), ".vtt")
	if !ok {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	file, err := hls.Subtitle(r.Context(), i)
	serveRenditionFile(w, r, file, err, "text/vtt; charset=utf-8")
}

// serveRenditionFile serves a rendition file, or the answer for why there is
// none.
func serveRenditionFile(w http.ResponseWriter, r *http.Request, file *os.File, err error, contentType string) {
	switch {
	case err == nil:
		defer file.Close()

		w.Header().Set("Content-Type", contentType)
		http.ServeContent(w, r, "", time.Time{}, file)
	case errors.Is(err, transcode.ErrBusy):
		writeError(w, http.StatusServiceUnavailable, "busy")
	case errors.Is(err, transcode.ErrFailed):
		writeError(w, http.StatusBadGateway, "transcode_failed")
	case r.Context().Err() != nil:
		// The client is gone; nothing reads the answer.
	default:
		writeError(w, http.StatusNotFound, "not_found")
	}
}

// readSidecar reads a sidecar below the entry's root as UTF-8. A file that
// is not valid UTF-8 is decoded as UTF-16 when it starts with a UTF-16 byte
// order mark, else as Windows-1254, the usual legacy encoding of Turkish
// subtitles; mpv would otherwise show it broken.
func readSidecar(entry scan.Entry, sidecar scan.Sidecar) ([]byte, fs.FileInfo, error) {
	if !scan.IsSubtitle(sidecar.RawRel) {
		return nil, nil, errNotServable
	}

	file, info, err := openInRoot(entry.FolderID, entry.Root, sidecar.RawRel)
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()

	if info.Size() > maxSubtitleBytes {
		return nil, nil, errNotServable
	}

	raw, err := io.ReadAll(io.LimitReader(file, maxSubtitleBytes))
	if err != nil {
		return nil, nil, fmt.Errorf("read in folder %s: %w", entry.FolderID, err)
	}

	if utf8.Valid(raw) {
		return raw, info, nil
	}

	decoded, _, err := transform.Bytes(unicode.BOMOverride(charmap.Windows1254.NewDecoder()), raw)
	if err != nil {
		return nil, nil, fmt.Errorf("decode in folder %s: %w", entry.FolderID, err)
	}

	return decoded, info, nil
}

// openEntry opens entry.RawRel below entry.Root as the regular video file
// the scanner indexed.
func openEntry(entry scan.Entry) (*os.File, fs.FileInfo, error) {
	if !scan.IsVideo(entry.RawRel) {
		return nil, nil, errNotServable
	}

	return openInRoot(entry.FolderID, entry.Root, entry.RawRel)
}

// openInRoot opens rawRel below rootPath as a regular file. os.Root refuses
// .. and symlinks that leave the root; the Lstat and SameFile checks also
// refuse a symlink inside it, and a file swapped between the two calls,
// because the scanner never indexes links. folderID only labels errors.
func openInRoot(folderID, rootPath, rawRel string) (*os.File, fs.FileInfo, error) {
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, nil, fmt.Errorf("open folder %s: %w", folderID, err)
	}
	defer root.Close()

	name := filepath.FromSlash(rawRel)

	linked, err := root.Lstat(name)
	if err != nil {
		return nil, nil, fmt.Errorf("lstat in folder %s: %w", folderID, err)
	}

	// Refuse before Open: opening a FIFO or device would block or misbehave.
	if !linked.Mode().IsRegular() {
		return nil, nil, errNotServable
	}

	file, err := root.Open(name)
	if err != nil {
		return nil, nil, fmt.Errorf("open in folder %s: %w", folderID, err)
	}

	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(linked, info) {
		_ = file.Close()

		return nil, nil, errNotServable
	}

	return file, info, nil
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"error": code})
}

// noStoreWriter sets Cache-Control: no-store as the header goes out, which
// is the only point that covers every path: http.ServeContent deletes the
// header on its own error answers (416 among them) since Go 1.23. It sets
// X-Content-Type-Options: nosniff at the same point, because the relay copies
// the provider's Content-Type through and a browser must not guess another.
type noStoreWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *noStoreWriter) WriteHeader(status int) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if status >= http.StatusOK {
		w.wroteHeader = true
	}

	w.ResponseWriter.WriteHeader(status)
}

func (w *noStoreWriter) Write(body []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}

	return w.ResponseWriter.Write(body)
}

// ReadFrom keeps the underlying writer's sendfile path for ServeContent's
// copy, which a plain wrapper would hide.
func (w *noStoreWriter) ReadFrom(src io.Reader) (int64, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}

	return io.Copy(w.ResponseWriter, src)
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *noStoreWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
