package relay

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestOnlyARecordingABrowserCannotPlayIsConvertedByTheRealProbe(t *testing.T) {
	for _, tool := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("no %s on PATH", tool)
		}
	}

	live := NewLive(LiveConfig{CacheRoot: t.TempDir()})

	for audio, converted := range map[string]bool{"aac": false, "mp2": true, "ac3": true} {
		segment := filepath.Join(t.TempDir(), "0.ts")
		generate := exec.CommandContext(t.Context(), "ffmpeg", "-v", "error",
			"-f", "lavfi", "-i", "testsrc=size=160x90:rate=25", "-f", "lavfi", "-i", "sine=sample_rate=48000",
			"-t", "1", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", audio, "-f", "mpegts", segment)

		if out, err := generate.CombinedOutput(); err != nil {
			t.Fatalf("generate %s: %v\n%s", audio, err, out)
		}

		ch := live.newChannel("session", 0)
		if failure := live.prepare(t.Context(), ch, segment); failure != nil {
			t.Fatalf("prepare %s: %+v", audio, failure)
		}

		if got := ch.conversion.Load() != nil; got != converted {
			t.Errorf("h264 with %s is converted: %v, want %v", audio, got, converted)
		}
	}
}

// oneSegment is a recording of a single segment.
type oneSegment string

func (o oneSegment) Timeline() Timeline {
	return Timeline{Segments: []Segment{{Path: string(o)}}}
}

func (o oneSegment) Watch() func() { return func() {} }

// sentWriter notes the slots still held when the answer's body is written.
type sentWriter struct {
	*httptest.ResponseRecorder
	slots *fakeSlots
	held  int
}

func (s *sentWriter) Write(p []byte) (int, error) {
	s.slots.mu.Lock()
	s.held = max(s.held, s.slots.taken-s.slots.released)
	s.slots.mu.Unlock()

	return s.ResponseRecorder.Write(p)
}

func TestAConvertedSegmentHoldsNoSlotWhileItIsSent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "0.ts")
	if err := os.WriteFile(path, []byte("segment"), 0o600); err != nil {
		t.Fatal(err)
	}

	slots := &fakeSlots{free: 1}
	live := NewLive(LiveConfig{
		CacheRoot: t.TempDir(),
		Slots:     slots,
		Convert: func(context.Context, []string, io.Reader) ([]byte, error) {
			return []byte("converted"), nil
		},
	})

	ch := live.newChannel("session", 0)
	ch.recording = oneSegment(path)
	ch.conversion.Store(&conversion{encodes: true})

	answer := &sentWriter{ResponseRecorder: httptest.NewRecorder(), slots: slots}
	request := httptest.NewRequest(http.MethodGet, "/seg/0.ts", nil)
	live.recordedSegment(answer, request, &Session{id: "session"}, ch, "seg/0.ts")

	if answer.Body.String() != "converted" || answer.held != 0 || slots.taken != 1 {
		t.Errorf("body %q, %d slots held while sent, %d taken", answer.Body, answer.held, slots.taken)
	}
}
