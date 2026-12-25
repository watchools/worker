package relay

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// movie is the body of the test film: 4 KiB that differ byte by byte.
var movie = func() []byte {
	body := make([]byte, 4096)
	for i := range body {
		body[i] = byte(i * 7)
	}

	return body
}()

// passHarness is a protocol 4 harness whose relay counts its upstream
// connections, and whose panel serves the test film and a live channel.
func passHarness(t *testing.T) (*harness, *connCounter) {
	t.Helper()

	h := newHarness(t).withCloud()
	conns := &connCounter{}
	h.relay.policy.Dial = conns.wrap(h.relay.policy.Dial)
	h.setRespond(servePanelStreams)

	return h, conns
}

func servePanelStreams(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/live/") {
		w.Header().Set("Content-Type", "video/x-matroska")
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(movie))

		return
	}

	serveChannel(w, r)
}

// passGet GETs target with header and leaves the body to the caller.
func (h *harness) passGet(ctx context.Context, target string, header map[string]string) *http.Response {
	h.t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		h.t.Fatalf("NewRequest: %v", err)
	}

	for name, value := range header {
		req.Header.Set(name, value)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatalf("GET %s: %v", target, err)
	}

	h.t.Cleanup(func() { _ = resp.Body.Close() })

	return resp
}

func TestPassThroughStreamsTheProviderBytesUnmodified(t *testing.T) {
	h, _ := passHarness(t)
	relayURL, passURL := h.openGrant(h.claims())

	// 1. A range of a film arrives as the provider sent it.
	resp := h.passGet(t.Context(), passURL+"/movie/77.mkv", map[string]string{
		"Range":         "bytes=100-199",
		"Cookie":        "a=b",
		"Authorization": "Bearer x",
	})
	assertStatus(t, resp, http.StatusPartialContent)

	if body := readAll(t, resp); body != string(movie[100:200]) {
		t.Fatalf("body = %d bytes, want bytes 100-199 of the film", len(body))
	}

	if got := resp.Header.Get("Content-Range"); got != "bytes 100-199/4096" {
		t.Fatalf("Content-Range = %q", got)
	}

	if resp.Header.Get("Content-Type") != "video/x-matroska" || resp.Header.Get("Accept-Ranges") != "bytes" {
		t.Fatalf("headers = %v, want the provider's type and ranges", resp.Header)
	}

	// 2. The worker built the URL with the session's login and user agent,
	// and sent nothing else the player did.
	seen := h.seen()
	if len(seen) != 1 || seen[0].path != "/movie/"+username+"/"+password+"/77.mkv" ||
		seen[0].header.Get("Range") != "bytes=100-199" || seen[0].header.Get("User-Agent") != agent ||
		seen[0].header.Get("Cookie") != "" || seen[0].header.Get("Authorization") != "" {
		t.Fatalf("upstream saw %+v, want the film with the range and the session's user agent", seen)
	}

	// 3. The whole film without a range.
	whole := h.passGet(t.Context(), passURL+"/series/88.mkv", nil)
	assertStatus(t, whole, http.StatusOK)

	if body := readAll(t, whole); body != string(movie) {
		t.Fatalf("body = %d bytes, want the whole film", len(body))
	}

	// 4. Nothing of the login reaches the player or a log line.
	for _, answer := range []*http.Response{
		resp,
		whole,
	} {
		for name, values := range answer.Header {
			for _, value := range values {
				if strings.Contains(value, username) || strings.Contains(value, password) {
					t.Fatalf("header %s carries the login", name)
				}
			}
		}
	}

	eventually(t, "the login's connection back", func() bool { return h.heldConnections() == 0 })
	assertCleanLogs(t, h, relayURL)
}

// assertCleanLogs fails when the relay's log carries the login, the panel or
// the token.
func assertCleanLogs(t *testing.T, h *harness, relayURL string) {
	t.Helper()

	for _, secret := range []string{
		username,
		password,
		"panel.example.test",
		strings.TrimPrefix(relayURL, h.http.URL+"/v1/r/"),
	} {
		if strings.Contains(h.logs.String(), secret) {
			t.Fatalf("logs carry %q:\n%s", secret, h.logs.String())
		}
	}
}

func TestPassThroughOfALiveChannelForwardsNoRange(t *testing.T) {
	h, _ := passHarness(t)
	_, passURL := h.openGrant(h.claims())

	resp := h.passGet(t.Context(), passURL+"/live/"+streamID+".ts", map[string]string{
		"Range": "bytes=0-",
	})
	assertStatus(t, resp, http.StatusOK)

	head := make([]byte, 188)
	if _, err := io.ReadFull(resp.Body, head); err != nil || !bytes.Equal(head, tsPacket(0)) {
		t.Fatalf("first packet = %v (%v), want the channel's", head[:4], err)
	}

	seen := h.seen()
	if len(seen) != 1 || seen[0].path != "/live/"+username+"/"+password+"/"+streamID+".ts" ||
		seen[0].header.Get("Range") != "" {
		t.Fatalf("upstream saw %+v, want the channel without a range", seen)
	}
}

func TestPassThroughRefusesWhatItCannotBuild(t *testing.T) {
	h, _ := passHarness(t)
	_, passURL := h.openGrant(h.claims())

	for _, rest := range []string{
		"live/12a.ts",
		"live/1234",
		"live/1234.",
		"live/1234.m3u8",
		"live/1234.mkv",
		"movie/77.m3u8",
		"movie/77.mk%2Fv",
		"movie/.mkv",
		"movie/77.verylongext",
		"series/77..mkv",
	} {
		assertError(t, h.do(http.MethodGet, passURL+"/"+rest), http.StatusBadRequest, "invalid_stream")
	}

	if resp := h.do(http.MethodGet, passURL+"/radio/1.ts"); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("an unknown kind: status = %d, want 404", resp.StatusCode)
	}

	m3uURL := h.open(m3u(""))
	assertError(t, h.do(http.MethodGet, m3uURL+"/pass/live/1.ts"), http.StatusNotFound, "not_found")

	if len(h.seen()) != 0 || h.heldConnections() != 0 {
		t.Fatalf("a refused pass-through fetched %v", h.seen())
	}
}

func TestPassThroughHoldsTheLoginForItsDuration(t *testing.T) {
	h, conns := passHarness(t)
	_, first := h.openGrant(h.claims())
	_, second := h.openGrant(grantFor(h, otherSourceID))

	ctx, cancel := context.WithCancel(t.Context())
	resp := h.passGet(ctx, first+"/live/"+streamID+".ts", nil)
	assertStatus(t, resp, http.StatusOK)

	if _, err := io.ReadFull(resp.Body, make([]byte, 4*188)); err != nil {
		t.Fatalf("read the channel: %v", err)
	}

	if held := h.heldConnections(); held != 1 {
		t.Fatalf("held = %d while the stream runs, want 1", held)
	}

	// Another source of the login is busy, whichever route it asks.
	assertError(t, h.do(http.MethodGet, second+"/live/5678.ts"), http.StatusServiceUnavailable, "provider_busy")

	if open, most := conns.counts(); open != 1 || most != 1 {
		t.Fatalf("upstream connections: %d open, %d at once; want 1 and never 2", open, most)
	}

	// The player hangs up: the connection and the login come back.
	cancel()

	eventually(t, "the login's connection back", func() bool { return h.heldConnections() == 0 })
	eventually(t, "the upstream closed", func() bool {
		open, _ := conns.counts()

		return open == 0
	})

	assertStatus(t, h.passGet(t.Context(), second+"/movie/77.mkv", nil), http.StatusOK)
}

func TestANewPassStreamOfTheSessionTakesOverItsSlot(t *testing.T) {
	h, conns := passHarness(t)
	_, passURL := h.openGrant(h.claims())

	// 1. The first stream stays open, as a player's old connection does
	// while it opens the next one to seek.
	first := h.passGet(t.Context(), passURL+"/live/"+streamID+".ts", nil)
	assertStatus(t, first, http.StatusOK)

	if _, err := io.ReadFull(first.Body, make([]byte, 188)); err != nil {
		t.Fatalf("read the first stream: %v", err)
	}

	// 2. The next one takes the session's connection over.
	began := time.Now()
	second := h.passGet(t.Context(), passURL+"/movie/77.mkv", map[string]string{"Range": "bytes=10-19"})
	assertStatus(t, second, http.StatusPartialContent)

	if took := time.Since(began); took > 3*time.Second {
		t.Fatalf("the takeover took %s, want under 3 s", took)
	}

	if body := readAll(t, second); body != string(movie[10:20]) {
		t.Fatalf("body = %q, want bytes 10-19", body)
	}

	if _, err := io.Copy(io.Discard, first.Body); err == nil {
		t.Fatal("the replaced stream ended cleanly, want it cut")
	}

	if _, most := conns.counts(); most != 1 {
		t.Fatalf("%d upstream connections at once, want never 2", most)
	}

	eventually(t, "the login's connection back", func() bool { return h.heldConnections() == 0 })
}

func TestPassThroughGivesTheLoginBackHoweverItEnds(t *testing.T) {
	h, conns := passHarness(t)
	h.relay.headerTimeout = 100 * time.Millisecond
	h.relay.idleTimeout = 100 * time.Millisecond
	relayURL, passURL := h.openGrant(h.claims())
	target := passURL + "/movie/77.mkv"

	assertFree := func(when string) {
		t.Helper()

		eventually(t, "the login's connection back "+when, func() bool { return h.heldConnections() == 0 })
		eventually(t, "the upstream closed "+when, func() bool {
			open, _ := conns.counts()

			return open == 0
		})
	}

	// 1. Refusals are named, never forwarded.
	h.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "panel says "+username, http.StatusForbidden)
	})
	assertError(t, h.do(http.MethodGet, target), http.StatusBadGateway, "upstream_status")
	assertFree("after an upstream error")

	h.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(providerBusy)
	})
	assertError(t, h.do(http.MethodGet, target), http.StatusServiceUnavailable, "provider_busy")
	assertFree("after a busy panel")

	// 2. No headers in time.
	h.setRespond(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	assertError(t, h.do(http.MethodGet, target), http.StatusGatewayTimeout, "upstream_timeout")
	assertFree("after the header timeout")

	// 3. The upstream cuts its body short: the answer is aborted.
	h.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "4096")
		_, _ = w.Write(movie[:100])
	})

	if _, err := io.ReadAll(h.passGet(t.Context(), target, nil).Body); err == nil {
		t.Fatal("a cut upstream body ended cleanly, want an aborted answer")
	}

	assertFree("after an aborted answer")

	// 4. The body stalls.
	h.setRespond(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(movie[:100])
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})

	resp, err := http.Get(target)
	if err == nil {
		t.Cleanup(func() { _ = resp.Body.Close() })

		if _, err = io.ReadAll(resp.Body); err == nil {
			t.Fatal("a stalled body ended cleanly, want a cut answer")
		}
	}

	assertFree("after the idle timeout")

	// 5. The session ends under a running stream.
	h.setRespond(servePanelStreams)
	stream := h.passGet(t.Context(), passURL+"/live/"+streamID+".ts", nil)
	assertStatus(t, stream, http.StatusOK)

	assertStatus(t, h.do(http.MethodDelete, relayURL), http.StatusNoContent)
	assertFree("after the session ended")

	if _, err := io.Copy(io.Discard, stream.Body); err == nil {
		t.Fatal("a stream of an ended session ended cleanly, want it cut")
	}

	assertCleanLogs(t, h, relayURL)
}

func TestPassThroughRefusesARedirectOffTheHost(t *testing.T) {
	h, _ := passHarness(t)
	_, passURL := h.openGrant(h.claims())

	h.setRespond(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "panel.example.test:8080" {
			http.Redirect(w, r, "http://epg.example.test/film.mkv", http.StatusFound)

			return
		}

		servePanelStreams(w, r)
	})

	assertError(t, h.do(http.MethodGet, passURL+"/movie/77.mkv"), http.StatusForbidden, "blocked_redirect")

	for _, req := range h.seen() {
		if req.host == "epg.example.test" {
			t.Fatal("pass-through followed a redirect to another host")
		}
	}

	if held := h.heldConnections(); held != 0 {
		t.Fatalf("held = %d after a refused redirect, want 0", held)
	}
}
