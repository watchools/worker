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

// miss makes the next lookup of a recording find none, as one made just before
// the recording was published.
func (h *harness) miss() {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.misses = 1
}

func TestAViewerWhoAsksAsTheRecordingStartsOpensNoUpstreamOfItsOwn(t *testing.T) {
	h := newHarness(t)
	h.schedule(time.Hour)
	h.run()
	h.eventually("segments", func() bool { return h.segments() > 0 })

	// 1. The HLS player.
	viewer := h.viewer()
	h.miss()

	if answer := viewer.live(); answer.status != http.StatusOK || answer.Recording.ID != idOne {
		t.Errorf("POST live = %+v", answer)
	}

	// 2. The pass-through.
	edge := h.viewer()
	h.miss()

	response, err := http.Get(edge.session + "/pass/live/4021.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		t.Errorf("pass = %d", response.StatusCode)
	}

	if opened, _, _ := h.provider.counts(); opened != 1 {
		t.Errorf("the provider was asked %d times", opened)
	}
}

func TestASecondRecordingOfTheChannelLeavesTheFirstOnesViewersAlone(t *testing.T) {
	h := newHarness(t)
	now := time.Now()
	first, second := entry(idOne, now, time.Hour), entry(idTwo, now, time.Hour)

	if err := h.recorder.SetSchedule([]Entry{first, second}); err != nil {
		t.Fatal(err)
	}

	h.run()
	h.eventually("one of them to grow", func() bool {
		return len(h.recorder.segments(idOne))+len(h.recorder.segments(idTwo)) > 0
	})
	h.eventually("the other to wait", func() bool {
		return strings.Contains(h.logs.String(), "another recording of this channel is running")
	})

	if answer := h.viewer().live(); answer.status != http.StatusOK || answer.Recording.ID == "" {
		t.Errorf("POST live = %+v", answer)
	}

	if _, _, maxOpen := h.provider.counts(); maxOpen != 1 {
		t.Errorf("%d upstreams at once", maxOpen)
	}
}

func TestASwitchToThePassThroughKeepsTheOldLivePlaylist(t *testing.T) {
	h := newHarness(t)
	// Ordinary live reads 2 MiB of a channel before it starts ffmpeg.
	h.provider.first = 12000
	viewer := h.viewer()

	answer := viewer.live()
	if answer.status != http.StatusOK {
		t.Fatalf("POST live = %+v", answer)
	}

	response, err := http.Get(viewer.session + "/pass/live/4021.ts")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	old := strings.TrimSuffix(answer.HLSURL, "master.m3u8") + "index.m3u8"
	if status, body := h.get(old); status != http.StatusOK {
		t.Errorf("the replaced channel's playlist = %d %s", status, body)
	}
}

func TestARecordingABrowserCannotPlayIsConvertedAsItIsServed(t *testing.T) {
	h := newHarness(t)
	h.audio = "mp2"
	h.schedule(time.Hour)
	h.run()
	h.eventually("segments", func() bool { return h.segments() > 5 })

	answer := h.viewer().live()
	if answer.status != http.StatusOK || answer.Recording.ID != idOne {
		t.Fatalf("POST live = %+v", answer)
	}

	base := strings.TrimSuffix(answer.HLSURL, "master.m3u8")

	if _, playlist := h.get(base + "index.m3u8"); !strings.Contains(playlist, "seg/5.ts") ||
		!strings.Contains(playlist, "#EXT-X-MEDIA-SEQUENCE:0") {
		t.Errorf("the playlist is not the whole recording:\n%s", playlist)
	}

	status, body := h.get(base + "seg/0.ts")
	args, rest, _ := strings.Cut(body, "\n")

	if status != http.StatusOK || !strings.Contains(args, "-c:v copy -c:a aac -ac 2") ||
		!strings.Contains(args, "-copyts") || firstPacket(t, rest) != 0 {
		t.Errorf("seg/0.ts = %d, converted with %q", status, args)
	}
}

func TestASecondRecordingOfTheChannelStartsAsSoonAsTheFirstEnds(t *testing.T) {
	h := newHarness(t)
	now := time.Now()
	first := entry(idOne, now, 1500*time.Millisecond)
	second := entry(idTwo, now.Add(100*time.Millisecond), time.Hour)

	if err := h.recorder.SetSchedule([]Entry{first, second}); err != nil {
		t.Fatal(err)
	}

	// A wait that grew would outlast the test.
	h.recorder.retryMax = time.Hour
	h.run()
	h.eventually("the second one to grow", func() bool { return len(h.recorder.segments(idTwo)) > 0 })

	if got := strings.Count(h.logs.String(), "another recording of this channel is running"); got != 1 {
		t.Errorf("the wait was logged %d times", got)
	}
}
