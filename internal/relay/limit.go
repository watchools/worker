package relay

import (
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
)

// Why a session could not take a stream upstream.
var (
	errLoginBusy    = errors.New("relay: login at its connection limit")
	errSessionEnded = errors.New("relay: session ended")
)

// loginLimits counts the stream connections the relay holds open to each
// provider login, across every session and source of that login: a panel
// that allows one connection answers a second with 509 or drops the first.
// Only stream upstreams (a live channel, a pass-through) count; a list, an
// API or a guide fetch is short and never refused. It is safe for concurrent
// use.
type loginLimits struct {
	mu sync.Mutex
	// open maps a loginKey to its open connections; a login at 0 leaves.
	open map[string]int
}

func newLoginLimits() *loginLimits {
	return &loginLimits{
		open: map[string]int{},
	}
}

// take counts one more connection of key, unless key already holds limit;
// a limit of 0 or less caps nothing but still counts, so a protocol 3 web
// session, which names no limit, is seen by the capped sessions of its login.
func (l *loginLimits) take(key string, limit int) (*loginSlot, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if limit > 0 && l.open[key] >= limit {
		return nil, false
	}

	l.open[key]++

	return &loginSlot{limits: l, key: key}, true
}

func (l *loginLimits) held(key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.open[key]
}

// loginSlot is one counted connection; release gives it back once, however
// often it is called.
type loginSlot struct {
	limits *loginLimits
	key    string
	once   sync.Once
}

func (s *loginSlot) release() {
	s.once.Do(func() {
		s.limits.mu.Lock()
		defer s.limits.mu.Unlock()

		s.limits.open[s.key]--

		if s.limits.open[s.key] <= 0 {
			delete(s.limits.open, s.key)
		}
	})
}

// loginKey names the login a session streams as: the canonical host of its
// panel or playlist and its username. An M3U list carries no username field;
// an Xtream get.php list names it in the query, so the list and the panel of
// one login share a key. The key holds the username, so it is never logged.
func loginKey(credential Credential, base *url.URL) string {
	username := credential.Username
	if credential.Kind == SourceM3U {
		username = base.Query().Get("username")
	}

	return hostOf(base) + "\x00" + username
}

// streamHold is a session's hold on its one stream upstream and the login
// connection it counts. A session holds one stream at a time: a new one
// stops the one it replaces and takes its connection over.
type streamHold struct {
	session *Session
	// keys name the channel streamed, as Channel.Key does for a recording of
	// it; one may hold the login, so they are never logged.
	keys []string
	slot atomic.Pointer[loginSlot]
	// stop closes the upstream and returns once it is closed.
	stop func()
}

// takeStream makes a new stream, closed by stop, the session's only one. The
// stream it replaces is stopped after its connection was taken over, so a
// one-connection login switches without a moment in which another session
// could take the connection; with none to take over, the login is counted
// anew, errLoginBusy when it is at its limit. errSessionEnded once the
// session ended, whose end stopped what it held.
func (s *Session) takeStream(keys []string, stop func()) (*streamHold, error) {
	s.holdMu.Lock()
	defer s.holdMu.Unlock()

	// 1. The relay turns Ended true before stopStream takes holdMu: either
	// this check sees the end, or the end stops the stream stored here.
	if s.Ended() {
		return nil, errSessionEnded
	}

	// 2. Take the connection over, then close the upstream that held it.
	var slot *loginSlot

	if previous := s.hold.Load(); previous != nil {
		slot = previous.slot.Swap(nil)
		previous.stop()
	}

	// 3. Count a new connection when nothing was handed over.
	if slot == nil {
		taken, ok := s.limits.take(s.loginKey, s.maxConnections)
		if !ok {
			return nil, errLoginBusy
		}

		slot = taken
	}

	hold := &streamHold{session: s, keys: keys, stop: stop}
	hold.slot.Store(slot)
	s.hold.Store(hold)

	return hold, nil
}

// holdRecorded makes a stream served from a recording, closed by stop, the
// session's only one; it holds no connection of the login.
func (s *Session) holdRecorded(stop func()) (*streamHold, error) {
	s.holdMu.Lock()
	defer s.holdMu.Unlock()

	if s.Ended() {
		return nil, errSessionEnded
	}

	s.stopHeld()

	hold := &streamHold{session: s, stop: stop}
	s.hold.Store(hold)

	return hold, nil
}

// dropStream closes the stream the session holds and gives its connection
// back.
func (s *Session) dropStream() {
	s.holdMu.Lock()
	defer s.holdMu.Unlock()

	s.stopHeld()
}

// stopHeld is dropStream with holdMu held.
func (s *Session) stopHeld() {
	previous := s.hold.Load()
	if previous == nil {
		return
	}

	slot := previous.slot.Swap(nil)
	previous.stop()

	if slot != nil {
		slot.release()
	}

	s.hold.CompareAndSwap(previous, nil)
}

// release gives the stream's connection back, unless a newer stream took it
// over, once the upstream is closed. It is safe to call more than once and
// takes no lock a takeover holds, since a takeover waits on the stop that
// leads here.
func (h *streamHold) release() {
	if slot := h.slot.Swap(nil); slot != nil {
		slot.release()
	}

	h.session.hold.CompareAndSwap(h, nil)
}

// stopStream closes the stream the session holds; the relay calls it once
// the session ended.
func (s *Session) stopStream() {
	s.holdMu.Lock()
	hold := s.hold.Load()
	s.holdMu.Unlock()

	if hold != nil {
		hold.stop()
	}
}
