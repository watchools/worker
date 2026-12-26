package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"time"
)

// captureHeadBytes is how much of a captured channel is read, to see that it
// is MPEG-TS, before the stream is handed out.
const captureHeadBytes = 64 << 10

// ErrBusy is a login with no free connection.
var ErrBusy = errors.New("relay: login at its connection limit")

// ErrBadEntry is a playlist entry at an address the relay does not open.
var ErrBadEntry = errors.New("relay: the playlist entry is not a stream address")

// GrantError is a relay grant that opened nothing; Code is what an app would
// have been answered.
type GrantError struct {
	Code string
}

func (e *GrantError) Error() string {
	return "relay: grant refused: " + e.Code
}

// DialError is a channel that could not be opened. Code is what an app would
// have been answered and Status the provider's answer, 0 when it gave none.
// It never carries the URL, which holds the login.
type DialError struct {
	Code   string
	Status int
}

func (e *DialError) Error() string {
	return "relay: channel not opened: " + e.Code
}

// Channel is one channel of a session's source: the upstream URLs it is tried
// at, which hold the login and are never logged.
type Channel struct {
	targets []*url.URL
	key     string
}

// Key names the channel across sessions: the same channel asked for by two
// sessions has one key. It may hold the login.
func (c Channel) Key() string {
	return c.key
}

// Redeem spends a relay grant the worker asked for itself, as an app's grant
// is spent, and returns the session holding the source's login in memory.
// The session has no token, so no request can reach it. A failure is a
// *GrantError.
func (r *Relay) Redeem(ctx context.Context, raw string) (*Session, error) {
	if r.credentials == nil {
		return nil, &GrantError{Code: "cloud_unavailable"}
	}

	claims, held, _, code := r.admit(ctx, raw, nil)
	if code != "" {
		return nil, &GrantError{Code: code}
	}

	return r.newSession(claims, held), nil
}

// Source is the source id of the session's grant.
func (s *Session) Source() string {
	return s.source
}

// Channel is the channel ref names of the session's source: a stream id of an
// Xtream source, an entry's id of an M3U one, whose list is read to find its
// address. ErrNoEntry is a list without it; no error carries an address.
func (r *Relay) Channel(ctx context.Context, session *Session, ref string) (Channel, error) {
	if !ValidChannelRef(string(session.credential.Kind), ref) {
		return Channel{}, errors.New("the channel reference is no channel id")
	}

	switch session.credential.Kind {
	case SourceXtream:
		targets := xtreamLiveTargets(session, ref)

		return Channel{targets: targets, key: targets[0].String()}, nil
	case SourceM3U:
		id, err := strconv.ParseUint(ref, 10, 64)
		if err != nil {
			return Channel{}, errors.New("the channel reference is no channel id")
		}

		address, whole, err := r.lookUp(ctx, session, id)
		if err != nil {
			return Channel{}, err
		}

		if address == "" {
			return Channel{}, ErrNoEntry
		}

		entry, ok := fetchURL(address)
		if !ok {
			return Channel{}, ErrBadEntry
		}

		entry.Fragment = ""

		return Channel{targets: []*url.URL{entry}, key: entryKey(session.source, whole, id)}, nil
	}

	return Channel{}, errors.New("the source is of no known kind")
}

// entryKey is the key of an entry of an M3U source, named by id: its own, the
// same however the token in its address rotates, or with whole the hash of its
// whole address. The two never match, since one entry's own id can be the
// whole address of another.
func entryKey(source string, whole bool, id uint64) string {
	named := "own"
	if whole {
		named = "whole"
	}

	return source + "\x00" + named + "\x00" + strconv.FormatUint(id, 10)
}

// entryKeys are the keys a recording of the live entry at address may have:
// its own id's, and its whole address's, which names it in a list where the
// id is shared.
func entryKeys(source string, address string) []string {
	address = entryAddress(address)

	id, live := entryID(address)
	if !live {
		return nil
	}

	return []string{
		entryKey(source, false, id),
		entryKey(source, true, hash52(address)),
	}
}

// Claim counts one connection of the session's login for channel until
// release is called, ErrBusy when the login has none free.
// Viewers who stream this very channel give their upstream up first: they are
// served from the recording when they ask again.
func (r *Relay) Claim(session *Session, channel Channel) (release func(), err error) {
	r.yield(channel.Key())

	hold, err := session.takeStream([]string{channel.Key()}, func() {})
	if errors.Is(err, errLoginBusy) {
		return nil, ErrBusy
	}

	if err != nil {
		return nil, err
	}

	return hold.release, nil
}

// yield closes every session's stream of the channel key.
func (r *Relay) yield(key string) {
	r.mu.Lock()
	sessions := slices.Collect(maps.Values(r.byToken))
	r.mu.Unlock()

	for _, session := range sessions {
		// The connection is taken back here and not left to the stream's
		// handler: one writing to a player that stopped reading does not
		// return.
		session.holdMu.Lock()
		if hold := session.hold.Load(); hold != nil && slices.Contains(hold.keys, key) {
			session.stopHeld()
		}
		session.holdMu.Unlock()
	}
}

// Dial opens channel under the rules of a live channel and returns its
// MPEG-TS, an HLS upstream read through its segments. The stream ends with
// ctx. A failure is a *DialError. The caller holds the login's connection
// (Claim).
func (r *Relay) Dial(ctx context.Context, session *Session, channel Channel) (io.ReadCloser, error) {
	ch := newChannel(r.policy)
	stopWatch := context.AfterFunc(ctx, func() { ch.cancel(errStopped) })

	timer := time.AfterFunc(r.headerTimeout, func() { ch.cancel(errOpenTimeout) })
	defer timer.Stop()

	body, head, failure := fetchTargets(
		WithLANHost(ch.ctx, session.base.Hostname()),
		session,
		ch,
		channel.targets,
		captureHeadBytes,
	)
	if failure != nil {
		stopWatch()
		ch.finish()

		return nil, &DialError{Code: failure.code, Status: failure.upstream}
	}

	return &captured{
		Reader: io.MultiReader(bytes.NewReader(head), body),
		close: func() error {
			stopWatch()
			ch.cancel(errStopped)
			err := body.Close()
			ch.finish()

			return err
		},
	}, nil
}

// captured is a channel's stream as Dial hands it out.
type captured struct {
	io.Reader
	close func() error
}

func (c *captured) Close() error {
	return c.close()
}
