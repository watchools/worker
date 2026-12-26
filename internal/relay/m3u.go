package relay

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// An M3U channel has no id of its own, so the app computes one from the
// entry's address and names the channel by it; this is that computation, kept
// in step with the app's.

const (
	// channelIDLimit is above every M3U channel id.
	channelIDLimit = 1 << 52
	// maxStemDigits is the longest file name that is taken as a number.
	maxStemDigits = 15
	// maxLineBytes bounds one line of a list.
	maxLineBytes = 1 << 20
)

// filmExtensions mark an entry that is a film or an episode, not a channel.
var filmExtensions = []string{"mp4", "mkv", "avi", "mov", "m4v", "wmv", "flv", "webm"}

// ErrNoEntry is a list that holds no live entry of a channel reference.
var ErrNoEntry = errors.New("relay: the playlist has no such channel")

// ValidChannelRef reports whether ref names a channel of a source of kind: an
// Xtream stream id, or an M3U entry's id below 2^52, decimal both.
func ValidChannelRef(kind string, ref string) bool {
	if !validStreamID(ref) {
		return false
	}

	if SourceKind(kind) != SourceM3U {
		return true
	}

	id, err := strconv.ParseUint(ref, 10, 64)

	return err == nil && id < channelIDLimit
}

// hash52 is the low 52 bits of the 64-bit FNV-1a of text.
func hash52(text string) uint64 {
	sum := fnv.New64a()
	// A hash takes every write.
	_, _ = io.WriteString(sum, text)

	return sum.Sum64() & (channelIDLimit - 1)
}

// entryAddress is the address a list's line holds, without the headers a
// Kodi list appends after a pipe.
func entryAddress(line string) string {
	address, _, _ := strings.Cut(strings.TrimSpace(line), "|")

	return address
}

// entryID is the id of the entry at address, live false for a film or an
// episode. An id two entries of a list share is not theirs: see findEntry.
func entryID(address string) (id uint64, live bool) {
	bare := address
	if end := strings.IndexAny(bare, "?#"); end >= 0 {
		bare = bare[:end]
	}

	path := bare
	if _, rest, ok := strings.Cut(bare, "://"); ok {
		_, path, _ = strings.Cut(rest, "/")
	}

	segments := slices.DeleteFunc(strings.Split(path, "/"), func(segment string) bool { return segment == "" })

	var first, last string
	if len(segments) > 0 {
		first, last = strings.ToLower(segments[0]), segments[len(segments)-1]
	}

	stem, extension := last, ""
	if dot := strings.LastIndexByte(last, '.'); dot >= 0 {
		stem, extension = last[:dot], strings.ToLower(last[dot+1:])
	}

	if (len(segments) > 1 && (first == "movie" || first == "series")) || slices.Contains(filmExtensions, extension) {
		return 0, false
	}

	if len(stem) <= maxStemDigits && validStreamID(stem) {
		number, err := strconv.ParseUint(stem, 10, 64)
		if err == nil {
			return number, true
		}
	}

	return hash52(bare), true
}

// findEntry reads the M3U list and returns the address of the live entry id
// names, "" when none, whole set when id is the hash of that whole address.
// Entries of different addresses that would share an id are each named so
// instead, so the whole list is read before an id counts as found. Only two
// numbers are kept per id.
func findEntry(list io.Reader, id uint64) (address string, whole bool, err error) {
	type first struct {
		full   uint64
		shared bool
	}

	var (
		byID, byWhole string
		wholeOf       uint64
		entry         bool
	)

	ids := map[uint64]first{}

	lines := bufio.NewScanner(list)
	lines.Buffer(nil, maxLineBytes)

	for n := 0; lines.Scan(); n++ {
		line := strings.TrimSpace(lines.Text())
		if n == 0 {
			line = strings.TrimSpace(strings.TrimPrefix(line, "\ufeff"))
		}

		switch {
		case line == "":
			continue
		case strings.HasPrefix(line, "#"):
			const marker = "#EXTINF:"

			entry = entry || (len(line) >= len(marker) && strings.EqualFold(line[:len(marker)], marker))

			continue
		case !entry:
			continue
		}

		entry = false

		address := entryAddress(line)

		own, live := entryID(address)
		if address == "" || !live {
			continue
		}

		full := hash52(address)

		if known, ok := ids[own]; !ok {
			ids[own] = first{full: full}
		} else if known.full != full {
			ids[own] = first{full: known.full, shared: true}
		}

		if own == id && byID == "" {
			byID = address
		}

		if full == id {
			byWhole, wholeOf = address, own
		}
	}

	if err := lines.Err(); err != nil {
		return "", false, err
	}

	if known, ok := ids[id]; ok && !known.shared {
		return byID, false, nil
	}

	if byWhole != "" && ids[wholeOf].shared {
		return byWhole, true, nil
	}

	return "", false, nil
}

// lookUp reads the M3U list of session, as the playlist route fetches it, and
// returns the entry id names as findEntry does. The address lives in memory
// only, and no error carries it or the list's.
func (r *Relay) lookUp(ctx context.Context, session *Session, id uint64) (string, bool, error) {
	ctx, cancel := context.WithCancelCause(WithLANHost(ctx, session.base.Hostname()))
	defer cancel(nil)

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, session.base.String(), nil)
	if err != nil {
		return "", false, errors.New("the playlist could not be asked for")
	}

	if session.userAgent != "" {
		request.Header.Set("User-Agent", session.userAgent)
	}

	headerTimer := time.AfterFunc(r.headerTimeout, func() { cancel(errHeaderTimeout) })
	resp, err := r.bound.Do(request)

	headerTimer.Stop()

	if err != nil {
		_, code := fetchError(ctx, err)

		return "", false, fmt.Errorf("the playlist could not be read: %s", code)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return "", false, fmt.Errorf("the playlist was answered %d", resp.StatusCode)
	}

	body := &idleReader{
		body:    resp.Body,
		timeout: r.idleTimeout,
		timer:   time.AfterFunc(r.idleTimeout, func() { cancel(errIdleTimeout) }),
	}
	defer body.timer.Stop()

	// One byte past the cap tells a list over it from one of just that size.
	capped := &io.LimitedReader{R: body, N: r.maxBytes + 1}

	address, whole, err := findEntry(capped, id)

	switch {
	case capped.N == 0:
		return "", false, errors.New("the playlist is over the size the relay reads")
	case err != nil:
		return "", false, errors.New("the playlist was cut")
	}

	return address, whole, nil
}
