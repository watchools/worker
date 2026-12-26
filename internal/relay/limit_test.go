package relay

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/watchools/worker/internal/grant"
)

func TestLoginLimitsCountEachLoginUpToItsLimit(t *testing.T) {
	limits := newLoginLimits()

	first, ok := limits.take("a", 1)
	if !ok {
		t.Fatal("the first connection of a login was refused")
	}

	if _, ok := limits.take("a", 1); ok {
		t.Fatal("a second connection of a one-connection login was given")
	}

	other, ok := limits.take("b", 1)
	if !ok {
		t.Fatal("another login was refused for the first login's connection")
	}

	// A release frees the connection once, however often it is called.
	first.release()
	first.release()

	if limits.held("a") != 0 {
		t.Fatalf("held = %d after the release, want 0", limits.held("a"))
	}

	again, ok := limits.take("a", 2)
	if !ok {
		t.Fatal("a released connection was not given again")
	}

	if _, ok := limits.take("a", 2); !ok {
		t.Fatal("a two-connection login was refused its second connection")
	}

	// A limit of 0 caps nothing, yet counts, so a capped session of the same
	// login sees the connection.
	for range 3 {
		if _, ok := limits.take("a", 0); !ok {
			t.Fatal("an uncapped take was refused")
		}
	}

	if limits.held("a") != 5 {
		t.Fatalf("held = %d, want 5", limits.held("a"))
	}

	other.release()
	again.release()

	if limits.held("b") != 0 || limits.held("a") != 4 {
		t.Fatalf("held = %d and %d, want 0 and 4", limits.held("b"), limits.held("a"))
	}
}

func TestTheLoginKeyIsTheCanonicalHostAndUsername(t *testing.T) {
	parse := func(raw string) *url.URL {
		parsed, ok := fetchURL(raw)
		if !ok {
			t.Fatalf("fetchURL(%q) failed", raw)
		}

		return parsed
	}

	xtreamKey := loginKey(Credential{Kind: SourceXtream, Username: "u1"}, parse("HTTP://Panel.Example.Test:80/c/"))
	if xtreamKey != loginKey(Credential{Kind: SourceXtream, Username: "u1"}, parse("http://panel.example.test")) {
		t.Fatal("two spellings of one panel are two logins")
	}

	if xtreamKey == loginKey(Credential{Kind: SourceXtream, Username: "u2"}, parse("http://panel.example.test")) {
		t.Fatal("two usernames on one panel are one login")
	}

	// An M3U list names its login in the query, as an Xtream get.php does.
	list := func(raw string) string {
		return loginKey(Credential{Kind: SourceM3U}, parse(raw))
	}

	if list("http://panel.example.test/get.php?username=u1&password=p") != xtreamKey {
		t.Fatal("an M3U list of an Xtream login is another login than the panel's")
	}

	if list("http://panel.example.test/get.php?username=u2") == xtreamKey ||
		list("http://lists.example.test/a.m3u") == list("http://panel.example.test/a.m3u") {
		t.Fatal("lists of other logins or hosts share a key")
	}
}

// liveCloudHarness is a live harness speaking protocol 4 for a
// one-connection login.
func liveCloudHarness(t *testing.T, setups ...func(lh *liveHarness)) *liveHarness {
	t.Helper()

	lh := newLiveHarness(t, setups...)
	lh.withCloud()

	return lh
}

func TestTwoSessionsOfOneLoginNeverHoldTwoLiveUpstreams(t *testing.T) {
	lh := liveCloudHarness(t)

	// Two sources of one login: the same panel host and username.
	first, _ := lh.openGrant(lh.claims())
	second, _ := lh.openGrant(grantFor(lh.harness, otherSourceID))

	lh.switchTo(first, streamID)
	lh.lastRun().readBytes(t, 2*headBytes)

	assertError(t, lh.postLive(second, map[string]string{"stream_id": "5678"}), http.StatusServiceUnavailable,
		"provider_busy")

	if open, most := lh.conns.counts(); open != 1 || most != 1 {
		t.Fatalf("upstream connections: %d open, %d at once; want 1 and never 2", open, most)
	}

	if seen := lh.seen(); len(seen) != 1 || len(lh.ffmpeg.started()) != 1 {
		t.Fatalf("upstream saw %d requests and %d ffmpeg runs, want the first channel's only", len(seen),
			len(lh.ffmpeg.started()))
	}

	// Once the first session lets go, the second takes the connection.
	assertStatus(t, lh.do(http.MethodDelete, first+"/live"), http.StatusNoContent)

	if held := lh.heldConnections(); held != 0 {
		t.Fatalf("held = %d after DELETE live, want 0", held)
	}

	lh.switchTo(second, "5678")

	if held := lh.heldConnections(); held != 1 {
		t.Fatalf("held = %d, want the second session's 1", held)
	}

	lh.assertClean(first)
}

func TestAGuideOrAPIFetchDuringLiveIsNotRefused(t *testing.T) {
	lh := liveCloudHarness(t)

	first, _ := lh.openGrant(lh.claims())
	second, _ := lh.openGrant(grantFor(lh.harness, otherSourceID))

	lh.switchTo(first, streamID)

	lh.setRespond(nil)

	for _, relayURL := range []string{
		first,
		second,
	} {
		assertStatus(t, lh.do(http.MethodGet, api(relayURL, "xmltv.php")), http.StatusOK)
		assertStatus(t, lh.do(http.MethodGet, api(relayURL, "player_api.php?action=get_live_streams")),
			http.StatusOK)
	}

	if held := lh.heldConnections(); held != 1 {
		t.Fatalf("held = %d, want the channel's 1 alone", held)
	}
}

func TestAChannelSwitchOnAOneConnectionLoginKeepsItsSlot(t *testing.T) {
	lh := liveCloudHarness(t)
	relayURL, _ := lh.openGrant(lh.claims())

	lh.switchTo(relayURL, streamID)
	lh.lastRun().readBytes(t, 2*headBytes)

	began := time.Now()
	second := lh.switchTo(relayURL, "5678")

	if took := time.Since(began); took > 3*time.Second {
		t.Fatalf("the switch took %s, want under 3 s", took)
	}

	if second != relayURL+"/live/1/master.m3u8" {
		t.Fatalf("hls_url = %q, want live/1", second)
	}

	if held := lh.heldConnections(); held != 1 {
		t.Fatalf("held = %d, want 1", held)
	}

	if open, most := lh.conns.counts(); open != 1 || most != 1 {
		t.Fatalf("upstream connections: %d open, %d at once; want 1 and never 2", open, most)
	}
}

func TestALiveChannelGivesItsLoginSlotBackHoweverItEnds(t *testing.T) {
	lh := liveCloudHarness(t)
	relayURL, _ := lh.openGrant(lh.claims())

	assertFree := func(when string) {
		t.Helper()

		eventually(t, "the login's connection back "+when, func() bool { return lh.heldConnections() == 0 })
	}

	// 1. An upstream error, and a busy panel.
	lh.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	assertError(t, lh.postLive(relayURL, map[string]string{"stream_id": streamID}), http.StatusBadGateway,
		"upstream_status")
	assertFree("after an upstream error")

	lh.setRespond(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(providerBusy)
	})
	assertError(t, lh.postLive(relayURL, map[string]string{"stream_id": streamID}), http.StatusServiceUnavailable,
		"provider_busy")
	assertFree("after a busy panel")

	// 2. The client hangs up while the channel opens.
	stalled := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}
	lh.setRespond(stalled)

	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, relayURL+"/live",
		strings.NewReader(`{"stream_id":"`+streamID+`"}`))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}

	time.AfterFunc(100*time.Millisecond, cancel)

	if resp, err := http.DefaultClient.Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("a cancelled POST live answered %d", resp.StatusCode)
	}

	assertFree("after the client hung up")

	// 3. The open times out.
	lh.handle.openTimeout = 100 * time.Millisecond
	assertError(t, lh.postLive(relayURL, map[string]string{"stream_id": streamID}), http.StatusGatewayTimeout,
		"upstream_timeout")
	assertFree("after the open timed out")

	// 4. The channel idles.
	lh.setRespond(serveChannel)
	lh.switchTo(relayURL, streamID)
	lh.advance(LiveIdleAfter)
	lh.handle.sweep()
	assertFree("after the idle stop")

	// 5. The session ends.
	lh.switchTo(relayURL, streamID)
	assertStatus(t, lh.do(http.MethodDelete, relayURL), http.StatusNoContent)
	assertFree("after the session ended")
}

func TestALiveRedirectToAnotherHostIsRefused(t *testing.T) {
	lh := newLiveHarness(t)
	relayURL := lh.open(xtream())

	lh.setRespond(func(w http.ResponseWriter, r *http.Request) {
		if r.Host == "panel.example.test:8080" {
			http.Redirect(w, r, "http://epg.example.test/ch.ts", http.StatusFound)

			return
		}

		serveChannel(w, r)
	})

	assertError(t, lh.postLive(relayURL, map[string]string{"stream_id": streamID}), http.StatusForbidden,
		"blocked_redirect")

	for _, req := range lh.seen() {
		if req.host == "epg.example.test" {
			t.Fatal("a live channel followed a redirect to another host")
		}
	}

	if len(lh.ffmpeg.started()) != 0 {
		t.Fatal("ffmpeg started on a redirected channel")
	}

	// A redirect on the panel's own host still plays.
	lh.setRespond(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/moved/") {
			http.Redirect(w, r, "/moved"+r.URL.Path, http.StatusFound)

			return
		}

		serveChannel(w, r)
	})

	lh.switchTo(relayURL, streamID)
}

func TestAWebRelaySessionIsNeverRefusedForItsLogin(t *testing.T) {
	lh := liveCloudHarness(t)

	// Two protocol 3 sessions carry their login themselves and no limit.
	first := lh.open(xtream())
	second := lh.open(xtream())

	lh.switchTo(first, streamID)
	lh.switchTo(second, "5678")

	if held := lh.heldConnections(); held != 2 {
		t.Fatalf("held = %d, want both web channels counted", held)
	}

	// A protocol 4 session of the login sees them.
	phone, _ := lh.openGrant(lh.claims())
	assertError(t, lh.postLive(phone, map[string]string{"stream_id": "9"}), http.StatusServiceUnavailable,
		"provider_busy")

	lh.assertClean(phone)
}

// grantFor is a relay grant of another source on the test panel.
func grantFor(h *harness, source string) grant.Claims {
	claims := h.claims()
	claims.Src = source

	return claims
}

func TestAClaimTakesTheConnectionBackFromAViewerWhoseHandlerIsStuck(t *testing.T) {
	limits := newLoginLimits()
	session := func() *Session {
		return &Session{limits: limits, loginKey: "panel.test\x00viewer", maxConnections: 1}
	}
	channel := Channel{targets: []*url.URL{{Scheme: "http", Host: "panel.test", Path: "/live/1.ts"}}}

	// The viewer's handler never comes back to release what it holds, as one
	// writing to a player that stopped reading.
	viewer := session()
	if _, err := viewer.takeStream(channel.Key(), func() {}); err != nil {
		t.Fatalf("takeStream: %v", err)
	}

	relay := &Relay{byToken: map[string]*Session{"viewer": viewer}}

	release, err := relay.Claim(session(), channel)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	defer release()
}
