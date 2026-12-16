// Package upload takes resumable uploads into the owner's opt-in uploads
// root. A cloud-signed upload grant opens a session; its bytes are appended
// chunk by chunk to a file in a staging directory the scanner skips, and the
// finished file is renamed into the root under a name the worker chose. The
// sessions survive a restart, so an interrupted upload resumes from the offset
// HEAD reports. No media root is ever written: the uploads root is its own
// directory.
package upload

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/watchools/worker/internal/grant"
)

const (
	// PartialDir is the staging directory below the uploads root. Its dot
	// name keeps the scanner out of it, so a partial is never indexed.
	PartialDir = ".partial"

	// MaxChunk bounds one PATCH body: 32 MiB, well under the 100 MB a
	// Cloudflare tunnel lets a request carry.
	MaxChunk = 32 << 20

	// SessionLifetime is how long an upload session may take from its grant
	// to its last byte; past it the session and its partial are dropped.
	SessionLifetime = 24 * time.Hour

	// OffsetHeader carries the byte offset of a PATCH, and of HEAD's answer.
	OffsetHeader = "Upload-Offset"

	// ChunkType is the only Content-Type a PATCH body may carry.
	ChunkType = "application/offset+octet-stream"

	sessionsFile  = "sessions.json"
	partialSuffix = ".part"

	// maxNameBytes is the longest base name the common file systems take.
	maxNameBytes = 255
	// maxExtensionBytes is the longest tail after the last dot still kept as
	// an extension when a name is shortened.
	maxExtensionBytes = 16
	// maxSuffix is the highest " (n)" tried for a name already taken.
	maxSuffix    = 999
	fallbackName = "upload"

	tokenBytes   = 32
	idBytes      = 16
	maxGrantBody = 16 << 10
)

// The failures a session operation answers with; each maps to one status.
var (
	errNotFound  = errors.New("upload: no such session")
	errOffset    = errors.New("upload: offset does not match the bytes received")
	errPastSize  = errors.New("upload: chunk runs past the upload size")
	errNoSpace   = errors.New("upload: not enough free space")
	errShortBody = errors.New("upload: chunk ended early")
	errOverrun   = errors.New("upload: chunk of unknown length ran past what fits")
	errNoName    = errors.New("upload: every suffixed name is taken")
)

// illegalNameRunes are replaced in a requested name: path separators and the
// characters Windows refuses in a name.
const illegalNameRunes = `/\:*?"<>|`

// reservedNames are the device names Windows refuses as a file name's stem in
// any case and with any extension.
var reservedNames = []string{
	"CON", "PRN", "AUX", "NUL",
	"COM0", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9", "COM¹", "COM²", "COM³",
	"LPT0", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9", "LPT¹", "LPT²", "LPT³",
}

// StoreConfig wires a Store.
type StoreConfig struct {
	// Root is the uploads root, an existing directory that is no media root.
	Root string
	// Now is the session clock; nil is time.Now.
	Now func() time.Time
	// Completed is called once a finished upload was renamed into Root, off
	// the store's lock; nil calls nothing.
	Completed func()
	// Free reports the bytes free to this process on the volume of a path; a
	// session whose size exceeds it is refused. Nil reads the real volume.
	Free func(path string) (uint64, error)
}

// record is one upload session as sessions.json keeps it. The token itself
// is never stored, only its sha256.
type record struct {
	ID        string `json:"id"`
	TokenHash string `json:"token_hash"`
	// Name is the sanitised base name the finished file is given, before a
	// collision suffix.
	Name string `json:"name"`
	Size int64  `json:"size"`
	// Expires is unix seconds on the store's clock.
	Expires int64 `json:"expires"`
}

// Store holds the upload sessions of one uploads root. Every file operation
// goes through os.Root, so neither a name nor a planted link reaches outside
// it. It is safe for concurrent use.
type Store struct {
	path      string
	now       func() time.Time
	completed func()
	free      func(path string) (uint64, error)

	// mu guards sessions, busy and every write of sessions.json, and makes
	// the choice of a finished file's name and its rename one step.
	mu       sync.Mutex
	sessions map[string]record
	// busy holds the sessions a PATCH is writing, which a second PATCH on the
	// same session may not interleave with.
	busy map[string]bool
}

// Open opens the store of config.Root: it creates the staging directory,
// reloads the sessions a previous run left, and drops the expired ones, the
// ones whose partial is gone and every stray file in the staging directory.
// A sessions file that does not decode is an error rather than silently
// replaced, as the state file is.
func Open(config StoreConfig) (*Store, error) {
	s := &Store{
		path:      config.Root,
		now:       config.Now,
		completed: config.Completed,
		free:      config.Free,
		sessions:  map[string]record{},
		busy:      map[string]bool{},
	}

	if s.now == nil {
		s.now = time.Now
	}

	if s.free == nil {
		s.free = freeSpace
	}

	root, err := os.OpenRoot(s.path)
	if err != nil {
		return nil, fmt.Errorf("open the uploads root: %w", err)
	}
	defer root.Close()

	// 1. The staging directory, a real one: a link in its place is refused.
	if err := root.Mkdir(PartialDir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("create %s: %w", PartialDir, err)
	}

	if info, err := root.Lstat(PartialDir); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%s in the uploads root is not a directory", PartialDir)
	}

	// 2. The sessions of the previous run.
	raw, err := root.ReadFile(filepath.Join(PartialDir, sessionsFile))
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, fmt.Errorf("read the upload sessions: %w", err)
	default:
		var records []record
		if err := json.Unmarshal(raw, &records); err != nil {
			return nil, fmt.Errorf("decode the upload sessions: %w", err)
		}

		for _, kept := range records {
			s.sessions[kept.ID] = kept
		}
	}

	// 3. Keep only the live sessions whose partial is still there, then clear
	// what no live session owns.
	now := s.now()
	for id, kept := range s.sessions {
		info, err := root.Lstat(partialName(id))
		if expired(kept, now) || err != nil || !info.Mode().IsRegular() {
			delete(s.sessions, id)
		}
	}

	if err := s.removeStrays(root); err != nil {
		return nil, err
	}

	if err := s.persist(root); err != nil {
		return nil, err
	}

	return s, nil
}

// removeStrays removes every file in the staging directory that is neither
// the sessions file nor a live session's partial: the partials of dropped
// sessions and the temp files of an interrupted save. The caller holds mu or
// owns s alone.
func (s *Store) removeStrays(root *os.Root) error {
	dir, err := root.Open(PartialDir)
	if err != nil {
		return fmt.Errorf("open %s: %w", PartialDir, err)
	}
	defer dir.Close()

	entries, err := dir.ReadDir(-1)
	if err != nil {
		return fmt.Errorf("list %s: %w", PartialDir, err)
	}

	for _, entry := range entries {
		id, isPartial := strings.CutSuffix(entry.Name(), partialSuffix)
		_, live := s.sessions[id]

		if entry.IsDir() || entry.Name() == sessionsFile || (isPartial && live) {
			continue
		}

		if err := root.Remove(filepath.Join(PartialDir, entry.Name())); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove a stale partial: %w", err)
		}
	}

	return nil
}

// create opens a session for an upload of size bytes named name (sanitised
// here) and returns its id and bearer token. The partial is created empty
// with O_EXCL, so an id can never reuse a file already there.
func (s *Store) create(name string, size int64) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	root, err := os.OpenRoot(s.path)
	if err != nil {
		return "", "", fmt.Errorf("open the uploads root: %w", err)
	}
	defer root.Close()

	// 1. Expired sessions give their space back before this one is judged.
	s.dropExpired(root)

	if err := s.checkSpace(size); err != nil {
		return "", "", err
	}

	// 2. The empty partial, then the session that owns it.
	id := randomText(idBytes, hex.EncodeToString)
	token := randomText(tokenBytes, base64.RawURLEncoding.EncodeToString)

	file, err := root.OpenFile(partialName(id), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", "", fmt.Errorf("create the partial: %w", err)
	}

	if err := file.Close(); err != nil {
		return "", "", fmt.Errorf("close the partial: %w", err)
	}

	s.sessions[id] = record{
		ID:        id,
		TokenHash: hashToken(token),
		Name:      sanitiseName(name),
		Size:      size,
		Expires:   s.now().Add(SessionLifetime).Unix(),
	}

	// 3. A session that cannot be saved would not survive a restart: undo it.
	if err := s.persist(root); err != nil {
		delete(s.sessions, id)
		_ = root.Remove(partialName(id))

		return "", "", err
	}

	return id, token, nil
}

// checkSpace refuses a session of size bytes the uploads volume cannot hold.
func (s *Store) checkSpace(size int64) error {
	free, err := s.free(s.path)
	if err != nil {
		return fmt.Errorf("read the free space: %w", err)
	}

	if free < uint64(size) {
		return errNoSpace
	}

	return nil
}

// dropExpired forgets the expired sessions and removes their partials; the
// caller's next save records it. A partial that cannot be removed now is a
// stray the next Open removes. The caller holds mu.
func (s *Store) dropExpired(root *os.Root) {
	now := s.now()

	for id, kept := range s.sessions {
		if expired(kept, now) && !s.busy[id] {
			delete(s.sessions, id)
			_ = root.Remove(partialName(id))
		}
	}
}

// lookup returns the live session id whose token is token. An unknown id, a
// wrong token and an expired session are one answer, errNotFound. The caller
// holds mu.
func (s *Store) lookup(id, token string) (record, error) {
	found, ok := s.sessions[id]
	if !ok || expired(found, s.now()) {
		return record{}, errNotFound
	}

	if subtle.ConstantTimeCompare([]byte(found.TokenHash), []byte(hashToken(token))) != 1 {
		return record{}, errNotFound
	}

	return found, nil
}

// offset returns how many bytes of session id are on disk, and its size.
func (s *Store) offset(id, token string) (int64, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	found, err := s.lookup(id, token)
	if err != nil {
		return 0, 0, err
	}

	root, err := os.OpenRoot(s.path)
	if err != nil {
		return 0, 0, fmt.Errorf("open the uploads root: %w", err)
	}
	defer root.Close()

	info, err := root.Lstat(partialName(id))
	if err != nil || !info.Mode().IsRegular() {
		return 0, 0, errNotFound
	}

	return info.Size(), found.Size, nil
}

// append writes length bytes of body at offset of session id and returns the
// offset after them; the bytes are synced before it returns, so the offset
// survives a crash. The chunk that brings the partial to its size finishes the
// upload. A body that ends early still counts what arrived: the error wraps
// errShortBody and the offset is the new one. A length of -1 takes the body to
// its end, up to MaxChunk and the size left; one with more than that keeps
// what fits and answers errOverrun, without finishing the upload.
func (s *Store) append(id, token string, offset, length int64, body io.Reader) (int64, error) {
	// 1. One PATCH at a time per session; a second one is told to re-read the
	// offset.
	found, err := s.claim(id, token)
	if err != nil {
		return 0, err
	}
	defer s.release(id)

	unknown := length < 0
	if unknown {
		length = min(MaxChunk, max(found.Size-offset, 0))
	} else if offset+length > found.Size {
		return 0, errPastSize
	}

	// 2. The partial as created: a regular file, never a link put in its place.
	file, err := s.openPartial(id)
	if err != nil {
		return 0, err
	}

	written, err := writeAt(file, offset, length, unknown, body)
	if err != nil {
		return written, err
	}

	// 3. The last byte renames the file into the root.
	if written == found.Size {
		return written, s.finish(found)
	}

	return written, nil
}

// claim marks session id busy for one PATCH.
func (s *Store) claim(id, token string) (record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	found, err := s.lookup(id, token)
	if err != nil {
		return record{}, err
	}

	if s.busy[id] {
		return record{}, errOffset
	}

	s.busy[id] = true

	return found, nil
}

func (s *Store) release(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.busy, id)
}

// openPartial opens session id's partial for writing. The Lstat and SameFile
// checks refuse a link or another file swapped in between the two calls.
func (s *Store) openPartial(id string) (*os.File, error) {
	root, err := os.OpenRoot(s.path)
	if err != nil {
		return nil, fmt.Errorf("open the uploads root: %w", err)
	}
	defer root.Close()

	linked, err := root.Lstat(partialName(id))
	if err != nil || !linked.Mode().IsRegular() {
		return nil, errNotFound
	}

	file, err := root.OpenFile(partialName(id), os.O_WRONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("open the partial: %w", err)
	}

	info, err := file.Stat()
	if err != nil || !os.SameFile(linked, info) {
		_ = file.Close()

		return nil, errNotFound
	}

	return file, nil
}

// writeAt appends length bytes of body to file, which must hold exactly
// offset bytes, syncs and closes it, and returns the offset reached. When
// unknown, length is a cap: the body is read to its end, and one longer than
// the cap answers errOverrun after the bytes that fit.
func writeAt(file *os.File, offset, length int64, unknown bool, body io.Reader) (int64, error) {
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()

		return 0, fmt.Errorf("stat the partial: %w", err)
	}

	if info.Size() != offset {
		_ = file.Close()

		return 0, errOffset
	}

	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		_ = file.Close()

		return 0, fmt.Errorf("seek the partial: %w", err)
	}

	var (
		copied  int64
		copyErr error
	)

	if unknown {
		copied, copyErr = io.Copy(file, io.LimitReader(body, length))
	} else {
		copied, copyErr = io.CopyN(file, body, length)
	}

	syncErr := file.Sync()
	closeErr := file.Close()
	written := offset + copied

	switch {
	case syncErr != nil:
		return written, fmt.Errorf("sync the partial: %w", syncErr)
	case closeErr != nil:
		return written, fmt.Errorf("close the partial: %w", closeErr)
	case copyErr != nil:
		return written, fmt.Errorf("%w: %w", errShortBody, copyErr)
	case unknown && copied == length && hasMore(body):
		return written, errOverrun
	}

	return written, nil
}

// hasMore reports whether body holds another byte after what was read.
func hasMore(body io.Reader) bool {
	var probe [1]byte

	_, err := io.ReadFull(body, probe[:])

	return err == nil
}

// finish renames the complete partial of found into the root under the first
// free name among found.Name, "<stem> (1)<ext>" ... and ends the session. A
// name is free when nothing, not even a dangling link, is there, so a planted
// link is never replaced or followed. A rename that fails keeps the session:
// a zero-length PATCH at the full offset finishes it again.
func (s *Store) finish(found record) error {
	if err := s.renameIntoRoot(found); err != nil {
		return err
	}

	if s.completed != nil {
		s.completed()
	}

	return nil
}

func (s *Store) renameIntoRoot(found record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	root, err := os.OpenRoot(s.path)
	if err != nil {
		return fmt.Errorf("open the uploads root: %w", err)
	}
	defer root.Close()

	// 1. The first name nothing occupies.
	target := ""

	for n := 0; n <= maxSuffix && target == ""; n++ {
		candidate := suffixedName(found.Name, n)

		_, err := root.Lstat(candidate)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			target = candidate
		case err != nil:
			return fmt.Errorf("check the upload name: %w", err)
		}
	}

	if target == "" {
		return errNoName
	}

	// 2. Move it in, then forget the session.
	if err := root.Rename(partialName(found.ID), target); err != nil {
		return fmt.Errorf("move the upload into the root: %w", err)
	}

	delete(s.sessions, found.ID)

	return s.persist(root)
}

// persist writes sessions.json atomically: a temp file beside it is written,
// synced and renamed over it, as the state file is. The caller holds mu or
// owns s alone.
func (s *Store) persist(root *os.Root) error {
	records := slices.SortedFunc(maps.Values(s.sessions), func(a, b record) int {
		return strings.Compare(a.ID, b.ID)
	})

	raw, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the upload sessions: %w", err)
	}

	temp := filepath.Join(PartialDir, sessionsFile+"."+randomText(8, hex.EncodeToString)+".tmp")

	file, err := root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create the upload sessions: %w", err)
	}

	_, writeErr := file.Write(raw)
	syncErr := file.Sync()
	closeErr := file.Close()

	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = root.Remove(temp)

		return fmt.Errorf("write the upload sessions: %w", err)
	}

	if err := root.Rename(temp, filepath.Join(PartialDir, sessionsFile)); err != nil {
		_ = root.Remove(temp)

		return fmt.Errorf("replace the upload sessions: %w", err)
	}

	return nil
}

func partialName(id string) string {
	return filepath.Join(PartialDir, id+partialSuffix)
}

func expired(kept record, now time.Time) bool {
	return !now.Before(time.Unix(kept.Expires, 0))
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))

	return hex.EncodeToString(sum[:])
}

// randomText is n random bytes in encode's text form.
func randomText(n int, encode func([]byte) string) string {
	raw := make([]byte, n)
	_, _ = rand.Read(raw)

	return encode(raw)
}

// sanitiseName turns a requested file name into one base name safe on every
// file system the worker runs on: invalid UTF-8, control characters, path
// separators and the characters Windows refuses become "_"; leading dots
// (which would hide the file from the scanner) and trailing dots and spaces
// (which Windows drops) go; a Windows device name gets a "_" prefix; the
// result is cut to 255 bytes on a rune boundary, its extension kept. Nothing
// left is "upload".
func sanitiseName(raw string) string {
	name := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || strings.ContainsRune(illegalNameRunes, r) {
			return '_'
		}

		return r
	}, strings.ToValidUTF8(raw, "_"))

	name = strings.TrimRight(strings.TrimLeft(name, "."), ". ")

	stem, _, _ := strings.Cut(name, ".")
	if slices.Contains(reservedNames, strings.ToUpper(strings.TrimRight(stem, " "))) {
		name = "_" + name
	}

	name = strings.TrimRight(fitName(name, ""), ". ")
	if name == "" {
		return fallbackName
	}

	return name
}

// suffixedName is name for n 0, else "<stem> (n)<ext>", cut to fit.
func suffixedName(name string, n int) string {
	if n == 0 {
		return name
	}

	return fitName(name, " ("+strconv.Itoa(n)+")")
}

// fitName inserts suffix between name's stem and extension and cuts the stem
// so the whole stays within maxNameBytes.
func fitName(name, suffix string) string {
	stem, extension := splitExtension(name)
	budget := maxNameBytes - len(extension) - len(suffix)

	if len(stem) > budget {
		stem = stem[:budget]
		for !utf8.ValidString(stem) {
			stem = stem[:len(stem)-1]
		}
	}

	return stem + suffix + extension
}

// splitExtension splits name at its last dot when what follows is short
// enough to be an extension.
func splitExtension(name string) (string, string) {
	dot := strings.LastIndexByte(name, '.')
	if dot <= 0 || len(name)-dot > maxExtensionBytes {
		return name, ""
	}

	return name[:dot], name[dot:]
}

// Config wires the upload routes.
type Config struct {
	// Store is the uploads root's store; nil is uploads off, which every
	// upload route answers 404 uploads_off.
	Store    *Store
	Verifier *grant.Verifier
	// Base is the origin an upload_url is built on; nil is
	// http://<request Host>.
	Base func(r *http.Request) string
}

// Mount adds the upload routes to mux:
//
//	POST  /v1/uploads {grant} -> 201 {upload_url, token}; 401 or 403 {error} for a grant that
//	                             fails verification; 507 insufficient_storage
//	HEAD  /v1/uploads/{id}    -> 200 with Upload-Offset and Upload-Length (Bearer token)
//	PATCH /v1/uploads/{id}    -> 204 with the new Upload-Offset (Bearer token); 409 offset_mismatch,
//	                             416 past_size, 411, 413, 415
//
// An unknown id, a wrong token and an expired session are 404 not_found.
func Mount(mux *http.ServeMux, config Config) {
	if config.Store == nil {
		for _, route := range []string{
			"POST /v1/uploads",
			"HEAD /v1/uploads/{id}",
			"PATCH /v1/uploads/{id}",
		} {
			mux.HandleFunc(route, uploadsOff)
		}

		return
	}

	h := &handler{
		store:    config.Store,
		verifier: config.Verifier,
		base:     config.Base,
	}

	mux.HandleFunc("POST /v1/uploads", h.open)
	mux.HandleFunc("HEAD /v1/uploads/{id}", h.head)
	mux.HandleFunc("PATCH /v1/uploads/{id}", h.patch)
}

func uploadsOff(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "uploads_off")
}

type handler struct {
	store    *Store
	verifier *grant.Verifier
	base     func(r *http.Request) string
}

// open spends an upload grant for a new session.
func (h *handler) open(w http.ResponseWriter, r *http.Request) {
	// 1. A bounded body holding exactly one {grant} object.
	raw, status, code := readGrant(w, r)
	if code != "" {
		writeError(w, status, code)

		return
	}

	// 2. Verify; this spends the jti, so a replay is a 401. Only an upload
	// grant opens an upload.
	claims, err := h.verifier.Verify(raw, grant.KindUpload)
	if err != nil {
		status := http.StatusUnauthorized
		if errors.Is(err, grant.ErrKind) {
			status = http.StatusForbidden
		}

		writeError(w, status, grant.ErrorCode(err))

		return
	}

	// 3. The session; its token is the only credential for its URL.
	id, token, err := h.store.create(claims.Name, claims.Size)
	switch {
	case errors.Is(err, errNoSpace):
		writeError(w, http.StatusInsufficientStorage, "insufficient_storage")

		return
	case err != nil:
		writeError(w, http.StatusInternalServerError, "upload_failed")

		return
	}

	base := "http://" + r.Host
	if h.base != nil {
		base = h.base(r)
	}

	writeJSON(w, http.StatusCreated, map[string]string{
		"upload_url": base + "/v1/uploads/" + id,
		"token":      token,
	})
}

func (h *handler) head(w http.ResponseWriter, r *http.Request) {
	offset, size, err := h.store.offset(r.PathValue("id"), bearer(r))
	if err != nil {
		writeStoreError(w, err)

		return
	}

	w.Header().Set(OffsetHeader, strconv.FormatInt(offset, 10))
	w.Header().Set("Upload-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
}

func (h *handler) patch(w http.ResponseWriter, r *http.Request) {
	// 1. The chunk's framing: its type, its offset in canonical decimal, and a
	// declared length within the cap.
	if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != ChunkType {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type")

		return
	}

	offset, ok := parseOffset(r.Header.Get(OffsetHeader))
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_offset")

		return
	}

	// A length of -1 is a chunked body: cloudflared forwards a tunnel request
	// that way, so the store takes it up to the cap instead.
	if r.ContentLength > MaxChunk {
		writeError(w, http.StatusRequestEntityTooLarge, "chunk_too_large")

		return
	}

	// 2. Append; a body cut short, or a chunked one that ran past what fits,
	// still moves the offset by what was kept.
	written, err := h.store.append(r.PathValue("id"), bearer(r), offset, r.ContentLength, r.Body)
	switch {
	case errors.Is(err, errShortBody):
		w.Header().Set(OffsetHeader, strconv.FormatInt(written, 10))
		writeError(w, http.StatusBadRequest, "incomplete_body")

		return
	case errors.Is(err, errOverrun):
		w.Header().Set(OffsetHeader, strconv.FormatInt(written, 10))
		writeError(w, http.StatusRequestEntityTooLarge, "chunk_too_large")

		return
	}

	if err != nil {
		writeStoreError(w, err)

		return
	}

	w.Header().Set(OffsetHeader, strconv.FormatInt(written, 10))
	w.WriteHeader(http.StatusNoContent)
}

// writeStoreError answers a session failure.
func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, "not_found")
	case errors.Is(err, errOffset):
		writeError(w, http.StatusConflict, "offset_mismatch")
	case errors.Is(err, errPastSize):
		writeError(w, http.StatusRequestedRangeNotSatisfiable, "past_size")
	default:
		writeError(w, http.StatusInternalServerError, "upload_failed")
	}
}

// bearer is the request's Bearer token, empty without one.
func bearer(r *http.Request) string {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")

	return token
}

// parseOffset accepts a non-negative offset in canonical decimal only.
func parseOffset(raw string) (int64, bool) {
	offset, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || offset < 0 || strconv.FormatInt(offset, 10) != raw {
		return 0, false
	}

	return offset, true
}

// readGrant returns the grant text, or the status and error code to answer.
func readGrant(w http.ResponseWriter, r *http.Request) (string, int, string) {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxGrantBody))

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

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"error": code})
}
