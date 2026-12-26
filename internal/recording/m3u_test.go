package recording

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const userAgent = "InventedPlayer/1.0"

// listed is a list of live entries at the provider, each address holding the
// login as a panel's does.
func (h *harness) listed(paths ...string) {
	list := "#EXTM3U\n"
	for _, path := range paths {
		list += "#EXTINF:-1,An Invented Channel\n" + h.entry(path) + "\n"
	}

	h.provider.playlist(list)
}

func (h *harness) entry(path string) string {
	return h.provider.url + "/live/" + username + "/" + password + "/" + path
}

// record schedules channel ref of an M3U source from now on.
func (h *harness) recordM3U(ref string, length time.Duration) {
	h.t.Helper()

	recording := entry(idOne, time.Now(), length)
	recording.SourceKind, recording.ChannelRef = "m3u", ref

	if err := h.recorder.SetSchedule([]Entry{recording}); err != nil {
		h.t.Fatalf("SetSchedule: %v", err)
	}

	h.run()
}

func newM3UHarness(t *testing.T) *harness {
	t.Helper()

	h := newHarness(t)
	h.mu.Lock()
	defer h.mu.Unlock()

	h.m3u = true

	return h
}

// liveEntry is POST live for an M3U entry.
func (v *viewer) liveEntry(address string) liveAnswer {
	v.h.t.Helper()

	return v.post(`{"entry_url":"` + address + `"}`)
}

// assertNoAddress fails when an entry's address reached the disk or the log.
func (h *harness) assertNoAddress() {
	h.t.Helper()

	saved, err := os.ReadFile(filepath.Join(h.stateDir, "recordings.json"))
	if err != nil {
		h.t.Fatal(err)
	}

	for name, text := range map[string]string{"the state file": string(saved), "the log": h.logs.String()} {
		if strings.Contains(text, "token=") || strings.Contains(text, password) || strings.Contains(text, h.provider.url) {
			h.t.Errorf("%s holds an entry's address:\n%s", name, text)
		}
	}

	for _, report := range h.reported() {
		if report.Error != nil && strings.Contains(*report.Error, "http") {
			h.t.Errorf("a report holds an address: %s", *report.Error)
		}
	}
}

func TestAnM3UChannelIsFoundInTheListByItsIDAndRecorded(t *testing.T) {
	h := newM3UHarness(t)
	h.listed("788.ts?token=first", "789.ts?token=first")
	h.recordM3U("789", 600*time.Millisecond)
	h.eventually("the done report", func() bool { return len(h.reported()) == 2 })

	if got := h.reported()[1]; got.Status != "done" {
		t.Errorf("report = %+v", got)
	}

	if agent := h.provider.agent(); agent != userAgent {
		t.Errorf("the list was asked for as %q", agent)
	}

	h.assertNoAddress()
}

func TestAViewerFindsAnM3URecordingThoughTheTokenRotated(t *testing.T) {
	h := newM3UHarness(t)
	h.listed("789.ts?token=first")
	h.recordM3U("789", time.Hour)
	h.eventually("segments", func() bool { return h.segments() > 0 })

	answer := h.viewer().liveEntry(h.entry("789.ts?token=second"))
	if answer.status != http.StatusOK || answer.Recording.ID != idOne {
		t.Errorf("POST live = %+v", answer)
	}

	if opened, _, _ := h.provider.counts(); opened != 1 {
		t.Errorf("the provider was asked %d times", opened)
	}
}

func TestAViewerFindsARecordingOfASharedIDOnlyByItsOwnAddress(t *testing.T) {
	h := newM3UHarness(t)
	h.listed("play.php?id=1", "play.php?id=2")

	// hash52 of each whole address, which the harness' host decides.
	h.recordM3U(strconv.FormatUint(appHash(h.entry("play.php?id=1")), 10), time.Hour)
	h.eventually("segments", func() bool { return h.segments() > 0 })

	answer := h.viewer().liveEntry(h.entry("play.php?id=1"))
	if answer.status != http.StatusOK || answer.Recording.ID != idOne {
		t.Errorf("POST live of the recorded entry = %+v", answer)
	}

	if other := h.viewer().liveEntry(h.entry("play.php?id=2")); other.Recording.ID != "" {
		t.Errorf("the other entry got the recording: %+v", other)
	}
}

func TestAnM3UChannelThatIsNotInTheListFails(t *testing.T) {
	h := newM3UHarness(t)
	h.listed("788.ts")
	h.recordM3U("789", time.Hour)
	h.eventually("the failure", func() bool { return len(h.reported()) == 1 })

	got := h.reported()[0]
	if got.Status != "failed" || got.Error == nil || *got.Error != "the channel is not in the source's playlist" {
		t.Errorf("report = %+v", got)
	}
}

func TestAnEntryMissingWhenTheStreamIsReopenedIsLookedForUntilItIsBack(t *testing.T) {
	h := newM3UHarness(t)
	h.listed("789.ts?token=first")
	h.recordM3U("789", time.Hour)
	h.eventually("segments", func() bool { return h.segments() > 0 })

	// 1. The token expires: the stream is refused, so the list is read again,
	// and the channel is not in it.
	h.listed("788.ts")
	h.provider.answer(http.StatusForbidden)
	h.provider.cutStreams()
	h.eventually("the missing entry to be retried", func() bool {
		return strings.Count(h.logs.String(), "not in the source's playlist; trying again") > 1
	})

	// 2. It comes back with a new token.
	before := h.segments()
	h.listed("789.ts?token=second")
	h.provider.answer(0)
	h.eventually("the recording to go on", func() bool { return h.segments() > before })

	if got := h.item(); got.Phase != "recording" || got.Failure != "" {
		t.Errorf("item = %+v", got)
	}

	h.assertNoAddress()
}

func TestAnAddressAsAChannelReferenceIsRefusedAndNeverWritten(t *testing.T) {
	h := newM3UHarness(t)
	recording := entry(idOne, time.Now(), time.Hour)
	recording.SourceKind, recording.ChannelRef = "m3u", h.entry("789.ts?token=first")

	err := h.recorder.SetSchedule([]Entry{recording})
	if err == nil || strings.Contains(err.Error(), "token") {
		t.Fatalf("SetSchedule = %v", err)
	}

	h.assertNoAddress()
}

func TestAnEntryTheRelayCanNeverOpenFailsARecordingWithNothing(t *testing.T) {
	h := newM3UHarness(t)
	h.provider.playlist("#EXTINF:-1,An Invented Channel\nrtmp://cdn.example.test/live/789\n")
	h.recordM3U("789", time.Hour)
	h.eventually("the failure", func() bool { return len(h.reported()) == 1 })

	got := h.reported()[0]
	if got.Status != "failed" || got.Error == nil || *got.Error != "the channel's entry is not a stream address" {
		t.Errorf("report = %+v", got)
	}
}
