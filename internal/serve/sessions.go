package serve

import (
	"crypto/rand"
	"encoding/base64"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/transcode"
)

const (
	tokenBytes = 32

	sessionFloor   = 6 * time.Hour
	sessionCeiling = 24 * time.Hour
)

// session is one opened grant. It holds the folder and the path_hash, not a
// path, so the file is resolved through the index on every request and a
// rescan that drops the file ends the session.
type session struct {
	folderID string
	pathHash string
	jti      string
	expires  time.Time
	// used is when the session last served a request or a read of one.
	used time.Time
	// subtitles are the video's sidecars as the session answer listed them:
	// subs/{n} serves subtitles[n], so a rescan that adds or drops a sidecar
	// cannot make a listed position serve another file.
	subtitles []scan.Sidecar
	// hls is the HLS rendition of a remux or transcode stream grant, nil for
	// a file grant and a direct one. Dropping the session closes it, which
	// kills its ffmpeg.
	hls *transcode.Session
}

// sessions is the in-memory session table, keyed by bearer token. A restart
// forgets every session by design. It is safe for concurrent use.
type sessions struct {
	mu      sync.Mutex
	byToken map[string]session
}

func newSessions() *sessions {
	return &sessions{byToken: map[string]session{}}
}

// closeRenditions closes the HLS renditions of dropped sessions. It runs
// after the table lock is released, since a close waits for ffmpeg to exit.
func closeRenditions(dropped []session) {
	for _, gone := range dropped {
		if gone.hls != nil {
			gone.hls.Close()
		}
	}
}

// sessionLifetime is one and a half times the running time, so a paused or
// rewound film keeps playing, between a 6 hour floor and a 24 hour cap.
// durationSeconds is 0 when unknown.
func sessionLifetime(durationSeconds float64) time.Duration {
	lifetime := time.Duration(durationSeconds * 1.5 * float64(time.Second))

	return min(max(lifetime, sessionFloor), sessionCeiling)
}

// open stores opened under a fresh random token and returns the token.
// Expired sessions are swept here, so the table never outgrows the live ones.
func (s *sessions) open(opened session, now time.Time) string {
	token := randomToken()

	s.mu.Lock()

	dropped := []session{}

	for key, existing := range s.byToken {
		if !now.Before(existing.expires) {
			dropped = append(dropped, existing)
			delete(s.byToken, key)
		}
	}

	opened.used = now
	s.byToken[token] = opened
	s.mu.Unlock()

	closeRenditions(dropped)

	return token
}

// find returns the live session for token; an expired one is dropped.
func (s *sessions) find(token string, now time.Time) (session, bool) {
	s.mu.Lock()

	found, ok := s.byToken[token]
	if !ok {
		s.mu.Unlock()

		return session{}, false
	}

	if !now.Before(found.expires) {
		delete(s.byToken, token)
		s.mu.Unlock()

		closeRenditions([]session{
			found,
		})

		return session{}, false
	}

	found.used = now
	s.byToken[token] = found
	s.mu.Unlock()

	return found, true
}

// playing reports whether a live session of the file was used within idle.
func (s *sessions) playing(folderID, pathHash string, now time.Time, idle time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, open := range s.byToken {
		if open.folderID == folderID && open.pathHash == pathHash &&
			now.Before(open.expires) && now.Sub(open.used) < idle {
			return true
		}
	}

	return false
}

// end drops the live session for token and closes its rendition; false for
// an unknown or expired token, which is dropped too.
func (s *sessions) end(token string, now time.Time) bool {
	s.mu.Lock()
	found, ok := s.byToken[token]
	delete(s.byToken, token)
	s.mu.Unlock()

	if !ok {
		return false
	}

	closeRenditions([]session{
		found,
	})

	return now.Before(found.expires)
}

func (s *sessions) revokeAll() {
	s.mu.Lock()
	dropped := slices.Collect(maps.Values(s.byToken))
	clear(s.byToken)
	s.mu.Unlock()

	closeRenditions(dropped)
}

func (s *sessions) revokeJTI(jti string) {
	s.mu.Lock()

	dropped := []session{}

	for token, existing := range s.byToken {
		if existing.jti == jti {
			dropped = append(dropped, existing)
			delete(s.byToken, token)
		}
	}

	s.mu.Unlock()

	closeRenditions(dropped)
}

// randomToken returns 32 bytes from crypto/rand in base64url. rand.Read
// never returns an error and crashes the program if the source fails.
func randomToken() string {
	raw := make([]byte, tokenBytes)
	_, _ = rand.Read(raw)

	return base64.RawURLEncoding.EncodeToString(raw)
}
