package state

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRecordingsSurviveALoadAfterSave(t *testing.T) {
	dir := t.TempDir()

	saved, err := LoadRecordings(dir)
	if err != nil {
		t.Fatalf("LoadRecordings: %v", err)
	}

	start := time.Date(2026, 12, 26, 20, 0, 0, 0, time.UTC)
	saved.Announced = true
	saved.FolderID = "folder"
	saved.Items = []*Recording{
		{
			ID:       "one",
			StartsAt: start,
			EndsAt:   start.Add(time.Hour),
			Phase:    PhaseRecording,
			Runs:     []Run{{Started: start}},
		},
	}

	if err := saved.Save(); err != nil {
		t.Fatalf("Save: %v", err)
	}

	loaded, err := LoadRecordings(dir)
	if err != nil {
		t.Fatalf("LoadRecordings: %v", err)
	}

	got := loaded.Find("one")
	if !loaded.Announced || loaded.FolderID != "folder" || got == nil {
		t.Fatalf("loaded = %+v", loaded)
	}

	if !got.EndsAt.Equal(start.Add(time.Hour)) || got.Phase != PhaseRecording || len(got.Runs) != 1 {
		t.Fatalf("recording = %+v", got)
	}
}

func TestACorruptRecordingsFileIsAnError(t *testing.T) {
	dir := t.TempDir()

	if err := os.WriteFile(filepath.Join(dir, RecordingsFileName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadRecordings(dir); err == nil {
		t.Fatal("LoadRecordings read a corrupt file")
	}
}
