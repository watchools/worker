package recording

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/watchools/worker/internal/state"
)

func TestViewersReadTheStartAndTheLiveEdgeOverTheRecordingsOneUpstream(t *testing.T) {
	h := newHarness(t)
	h.schedule(time.Hour)
	h.run()
	h.eventually("the recording to grow", func() bool { return h.segments() > 40 })

	// 1. One viewer plays from the start: the same channel, no upstream.
	answer := h.viewer().live()
	if answer.status != http.StatusOK || answer.Recording.ID != idOne || answer.Recording.Duration < 40 ||
		answer.Recording.StartedAt == "" || answer.Recording.LiveEdgeAt == "" {
		t.Fatalf("POST live = %+v", answer)
	}

	base := strings.TrimSuffix(answer.HLSURL, "master.m3u8")
	status, playlist := h.get(base + "index.m3u8")

	for _, want := range []string{
		"#EXT-X-PLAYLIST-TYPE:EVENT", "#EXT-X-MEDIA-SEQUENCE:0", "#EXT-X-PROGRAM-DATE-TIME:", "seg/0.ts", "seg/40.ts",
	} {
		if status != http.StatusOK || !strings.Contains(playlist, want) {
			t.Fatalf("playlist %d misses %q:\n%s", status, want, playlist)
		}
	}

	if strings.Contains(playlist, "#EXT-X-ENDLIST") {
		t.Error("a running recording's playlist has ended")
	}

	_, start := h.get(base + "seg/0.ts")
	if got := firstPacket(t, start); got != 0 {
		t.Errorf("seg/0.ts starts at packet %d", got)
	}

	// 2. Another, of an app that uses the pass-through, gets the live edge.
	edge := h.viewer()

	response, err := http.Get(edge.session + "/pass/live/4021.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	chunk := make([]byte, 188*packetsPerSegment)
	if _, err := io.ReadFull(response.Body, chunk); err != nil {
		t.Fatalf("pass: %v", err)
	}

	if got := firstPacket(t, string(chunk)); got < 40*packetsPerSegment {
		t.Errorf("the pass-through starts at packet %d, not at the live edge", got)
	}

	if response.Header.Get("Content-Type") != "video/mp2t" {
		t.Errorf("Content-Type = %q", response.Header.Get("Content-Type"))
	}

	if opened, open, maxOpen := h.provider.counts(); opened != 1 || open != 1 || maxOpen != 1 {
		t.Errorf("upstreams: opened %d, open %d, at once %d", opened, open, maxOpen)
	}
}

func TestAViewerWatchingAsTheSlotEndsKeepsTheRecording(t *testing.T) {
	h := newHarness(t)
	h.schedule(800 * time.Millisecond)
	h.run()
	h.eventually("the recording to grow", func() bool { return h.segments() > 2 })

	viewer := h.viewer()
	base := strings.TrimSuffix(viewer.live().HLSURL, "master.m3u8")

	h.eventually("the slot to be done", func() bool { return h.item().Phase == state.PhaseDone })

	status, playlist := h.get(base + "index.m3u8")
	if status != http.StatusOK || !strings.HasSuffix(playlist, "#EXT-X-ENDLIST\n") {
		t.Fatalf("playlist after the end: %d\n%s", status, playlist)
	}

	if status, _ := h.get(base + "seg/0.ts"); status != http.StatusOK {
		t.Errorf("seg/0.ts after the end = %d", status)
	}

	// The next ask for the channel is live again.
	if _, ok := h.Recording(h.provider.url + "/live/" + username + "/" + password + "/4021.ts"); ok {
		t.Error("a finished recording is still served in place of its channel")
	}
}

func TestAViewerOfTheChannelGivesItsUpstreamToTheRecording(t *testing.T) {
	h := newHarness(t)
	viewer := h.viewer()

	response, err := http.Get(viewer.session + "/pass/live/4021.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	h.schedule(time.Hour)
	h.run()

	// The login allows one connection, which the viewer holds until now.
	h.eventually("the recording", func() bool { return h.segments() > 1 })

	if _, err := io.Copy(io.Discard, response.Body); err == nil {
		t.Error("the viewer's pass-through ended as if whole")
	}

	h.eventually("one upstream", func() bool {
		_, open, _ := h.provider.counts()

		return open == 1
	})
}
