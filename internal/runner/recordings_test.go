package runner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/watchools/worker/internal/state"
)

const recordingsFolderID = "1f6a2c94-0b7e-4d35-9c81-a4e7d2b60f59"

func setRecordings(id string, entries ...map[string]any) map[string]any {
	if entries == nil {
		entries = []map[string]any{}
	}

	return map[string]any{
		"id":      id,
		"type":    "set_recordings",
		"payload": map[string]any{"recordings": entries},
	}
}

func upcoming(id string) map[string]any {
	start := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)

	return map[string]any{
		"id":          id,
		"source_id":   "3b8e1f40-7c2d-4a9e-b5f1-6d0c2e8a4f17",
		"source_kind": "xtream",
		"channel_ref": "4021",
		"title":       "The Invented Hour",
		"starts_at":   start.Format(time.RFC3339),
		"ends_at":     start.Add(time.Hour).Format(time.RFC3339),
	}
}

func TestTheFirstScheduleAnnouncesTheRecordingsFolderWhichNoSetFoldersRemoves(t *testing.T) {
	media := mkdir(t, filepath.Join(t.TempDir(), "media"))
	recordings := mkdir(t, filepath.Join(t.TempDir(), "recordings"))
	writeFile(t, filepath.Join(recordings, "show.mkv"), "video")

	h := newHarness(t, media, recordings)
	h.config.RecordingsRoot = recordings
	h.cloud.recordingsFolder = recordingsFolderID
	h.cloud.batches = [][]map[string]any{
		{},
		{setRecordings("c1", upcoming("d4c1b7a2-93e5-4f06-8a1d-2c7b9e50f3a8"))},
		{setFolders("c2", state.Folder{ID: "media", Path: media})},
		{{"id": "c3", "type": "scan", "payload": map[string]any{"folder_id": recordingsFolderID}}},
	}
	stop := h.start()

	h.cloud.waitFor(func(f *fakeCloud) bool { return len(f.acks) == 3 })

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	polls, _ := h.cloud.polled()
	if _, sent := polls[0]["recordings"]; sent {
		t.Error("the directory is announced before any schedule")
	}

	resolved, err := filepath.EvalSymlinks(recordings)
	if err != nil {
		t.Fatal(err)
	}

	announced, _ := json.Marshal(polls[2]["recordings"])
	if want, _ := json.Marshal(map[string]any{"path": resolved}); string(announced) != string(want) {
		t.Errorf("recordings = %s, want %s", announced, want)
	}

	h.cloud.mu.Lock()
	defer h.cloud.mu.Unlock()

	for _, got := range h.cloud.acks {
		if got.status != "done" {
			t.Errorf("ack %s = %s %q", got.id, got.status, got.detail)
		}
	}

	indexed := slices.ContainsFunc(h.cloud.uploads, func(u upload) bool {
		return u.folderID == recordingsFolderID && len(u.items) == 1
	})
	if !indexed {
		t.Errorf("uploads = %+v, the recordings folder was not indexed", h.cloud.uploads)
	}
}

func TestAWorkerWithoutARecordingsDirectorySaysSoAndAnnouncesNothing(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.cloud.batches = [][]map[string]any{
		{setRecordings("c1", upcoming("d4c1b7a2-93e5-4f06-8a1d-2c7b9e50f3a8"))},
		{},
	}
	stop := h.start()

	h.cloud.waitFor(func(f *fakeCloud) bool { return len(f.acks) == 1 && len(f.polls) > 2 })

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	polls, _ := h.cloud.polled()
	for _, poll := range polls {
		if _, sent := poll["recordings"]; sent {
			t.Fatal("a directory is announced without one")
		}
	}

	h.cloud.mu.Lock()
	defer h.cloud.mu.Unlock()

	if got := h.cloud.acks[0]; got.status != "failed" || got.detail == "" {
		t.Errorf("ack = %+v", got)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()

	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

func TestDeleteRecordingsIsAckedOnceTaken(t *testing.T) {
	h := newHarness(t, t.TempDir())
	h.cloud.batches = [][]map[string]any{
		{
			{"id": "c1", "type": "delete_recordings", "payload": map[string]any{
				"ids": []string{"d4c1b7a2-93e5-4f06-8a1d-2c7b9e50f3a8"},
			}},
			{"id": "c2", "type": "delete_recordings", "payload": map[string]any{}},
		},
	}
	stop := h.start()

	h.cloud.waitFor(func(f *fakeCloud) bool { return len(f.acks) == 2 })

	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	h.cloud.mu.Lock()
	defer h.cloud.mu.Unlock()

	if first, second := h.cloud.acks[0], h.cloud.acks[1]; first.status != "done" || second.status != "failed" {
		t.Errorf("acks = %+v", h.cloud.acks)
	}
}
