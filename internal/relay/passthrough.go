package relay

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/watchools/worker/internal/scan"
)

// The Xtream stream kinds pass-through builds URLs for: a live channel's
// MPEG-TS, a film and an episode.
const (
	passLive   = "live"
	passMovie  = "movie"
	passSeries = "series"
)

// passHeaders are the answer headers a player needs to play and seek; no
// other provider header reaches it.
var passHeaders = []string{
	"Content-Type",
	"Content-Length",
	"Content-Range",
	"Accept-Ranges",
}

// pass answers GET /v1/r/{token}/pass/{kind}/{stream}: the Xtream stream
// {kind}/{id}.{ext} of the session's panel, its bytes as the provider sends
// them, for a player that decodes them itself. The worker builds the provider
// URL from the session's login, so the player's URL and traffic carry none.
// kind is live (ext ts) or movie or series (a video extension the scanner
// indexes); id is ASCII digits. A Range is forwarded for a film or an
// episode, never for a live channel. The stream holds the session's login
// connection while it runs and takes it over from the session's previous
// stream; 503 provider_busy when the login has no free connection. Fetches
// stay on the panel's host, under the dial policy, with the header and idle
// timeouts of the other routes and no byte cap.
func (r *Relay) pass(w http.ResponseWriter, req *http.Request, session *Session) {
	// 1. Build the provider URL; only an Xtream session has one per id.
	kind := req.PathValue("kind")
	if session.credential.Kind != SourceXtream || !slices.Contains([]string{passLive, passMovie, passSeries}, kind) {
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	target, ok := passTarget(session, kind, req.PathValue("stream"))
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_stream")

		return
	}

	// A live channel that is being recorded comes from the recording.
	if kind == passLive {
		if recording, ok := recordingOf(r.recordings, []string{target.String()}); ok {
			r.passRecorded(w, req, session, recording)

			return
		}
	}

	// 2. Take the session's stream. A takeover or the session's end cancels
	// the fetch and closes its connections at once, even while a write to a
	// player that stopped reading still blocks this handler.
	ctx, cancel := context.WithCancelCause(WithLANHost(req.Context(), session.base.Hostname()))
	defer cancel(nil)

	conns := &connSet{}

	hold, err := session.takeStream([]string{target.String()}, func() {
		cancel(errReplaced)
		conns.closeConns()
	})

	// A recording published while the connection was taken may have found no
	// stream of this session to stop, or may hold the connection itself, so
	// it is looked for again.
	if kind == passLive {
		if recording, ok := recordingOf(r.recordings, []string{target.String()}); ok {
			if err == nil {
				hold.release()
			}

			r.passRecorded(w, req, session, recording)

			return
		}
	}

	switch {
	case errors.Is(err, errLoginBusy):
		r.fail(w, session, "pass", http.StatusServiceUnavailable, "provider_busy")

		return
	case err != nil:
		writeError(w, http.StatusNotFound, "not_found")

		return
	}

	// The connections close before the login's connection is given back,
	// on every return and on the abort panic.
	defer func() {
		conns.closeConns()
		hold.release()
	}()

	// 3. Fetch with the session's user agent and nothing the player sent but
	// a film's Range.
	resp, status, code := r.passFetch(ctx, cancel, tracked(r.policy, conns).BoundClient(), req, session, kind,
		target)
	if code != "" {
		r.fail(w, session, "pass", status, code)

		return
	}
	defer resp.Body.Close()

	// 4. Stream the bytes through as they arrive. A cut or a stall aborts the
	// answer, so the player never takes a partial body for a whole one.
	for _, name := range passHeaders {
		if value := resp.Header.Get(name); value != "" {
			w.Header().Set(name, value)
		}
	}

	w.WriteHeader(resp.StatusCode)

	body := &idleReader{
		body:    resp.Body,
		timeout: r.idleTimeout,
		timer:   time.AfterFunc(r.idleTimeout, func() { cancel(errIdleTimeout) }),
	}
	defer body.timer.Stop()

	if _, err := io.Copy(flushWriter{w: w, controller: http.NewResponseController(w)}, body); err != nil {
		r.log.Printf("Relay session %s: pass stream cut.", session.id)

		panic(http.ErrAbortHandler)
	}
}

// passFetch sends the pass-through request and returns the provider's answer,
// or the status and code to answer instead; the caller closes the body.
func (r *Relay) passFetch(
	ctx context.Context,
	cancel context.CancelCauseFunc,
	client *http.Client,
	req *http.Request,
	session *Session,
	kind string,
	target *url.URL,
) (*http.Response, int, string) {
	upstream, err := http.NewRequestWithContext(ctx, req.Method, target.String(), nil)
	if err != nil {
		return nil, http.StatusBadGateway, "upstream_failed"
	}

	if session.userAgent != "" {
		upstream.Header.Set("User-Agent", session.userAgent)
	}

	if rangeHeader := req.Header.Get("Range"); rangeHeader != "" && kind != passLive {
		upstream.Header.Set("Range", rangeHeader)
	}

	headerTimer := time.AfterFunc(r.headerTimeout, func() { cancel(errHeaderTimeout) })
	resp, err := client.Do(upstream)

	headerTimer.Stop()

	if err != nil {
		status, code := fetchError(ctx, err)

		return nil, status, code
	}

	switch {
	case resp.StatusCode == providerBusy:
		_ = resp.Body.Close()

		return nil, http.StatusServiceUnavailable, "provider_busy"
	case resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent:
		_ = resp.Body.Close()

		return nil, http.StatusBadGateway, "upstream_status"
	}

	return resp, 0, ""
}

// passTarget is the panel URL of stream, `<id>.<ext>`, of kind; ok is false
// for an id that is not ASCII digits, a live extension other than ts, or a
// film or episode extension the scanner does not index.
func passTarget(session *Session, kind string, stream string) (*url.URL, bool) {
	id, extension, found := strings.Cut(stream, ".")
	if !found || strings.Contains(extension, ".") || !validStreamID(id) {
		return nil, false
	}

	valid := extension == "ts"
	if kind != passLive {
		valid = scan.IsVideo(stream)
	}

	if !valid {
		return nil, false
	}

	return xtreamStreamURL(session, kind, stream), true
}

// flushWriter flushes every write, so a live channel's bytes reach the player
// as they arrive rather than once a buffer fills.
type flushWriter struct {
	w          http.ResponseWriter
	controller *http.ResponseController
}

func (f flushWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if err != nil {
		return n, err
	}

	return n, f.controller.Flush()
}
