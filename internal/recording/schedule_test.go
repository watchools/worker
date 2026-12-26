package recording

import (
	"testing"
	"time"

	"github.com/watchools/worker/internal/state"
)

const (
	idOne    = "d4c1b7a2-93e5-4f06-8a1d-2c7b9e50f3a8"
	idTwo    = "e7a9c3f1-2b48-4d6e-9f05-6a1c8d2e4b90"
	sourceID = "3b8e1f40-7c2d-4a9e-b5f1-6d0c2e8a4f17"
)

func entry(id string, start time.Time, length time.Duration) Entry {
	return Entry{
		ID:         id,
		SourceID:   sourceID,
		SourceKind: "xtream",
		ChannelRef: "4021",
		Title:      "The Invented Hour",
		StartsAt:   start,
		EndsAt:     start.Add(length),
	}
}

func loadStore(t *testing.T, dir string) *state.Recordings {
	t.Helper()

	store, err := state.LoadRecordings(dir)
	if err != nil {
		t.Fatalf("LoadRecordings: %v", err)
	}

	return store
}

func TestASetReplacesTheScheduleAndSurvivesARestart(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC().Truncate(time.Second)
	recorder := New(Config{Dir: t.TempDir(), Store: loadStore(t, dir)})

	if _, ok := recorder.Directory(); ok {
		t.Fatal("the directory is announced before any schedule")
	}

	err := recorder.SetSchedule([]Entry{entry(idOne, now.Add(time.Hour), time.Hour), entry(idTwo, now, time.Hour)})
	if err != nil {
		t.Fatalf("SetSchedule: %v", err)
	}

	if err := recorder.SetSchedule([]Entry{entry(idTwo, now, 2*time.Hour)}); err != nil {
		t.Fatalf("SetSchedule: %v", err)
	}

	store := loadStore(t, dir)
	if store.Find(idOne) != nil {
		t.Error("an upcoming recording left out of the set is still there")
	}

	if kept := store.Find(idTwo); kept == nil || !kept.EndsAt.Equal(now.Add(2*time.Hour)) || !store.Announced {
		t.Errorf("store = %+v, recording %+v", store, kept)
	}
}

func TestOnlyAnEntryLeftOutBeforeItsEndIsCancelled(t *testing.T) {
	now := time.Now().UTC()
	store := loadStore(t, t.TempDir())
	recorder := New(Config{Dir: t.TempDir(), Store: store})

	err := recorder.SetSchedule([]Entry{
		entry(idOne, now.Add(-time.Hour), 2*time.Hour),
		entry(idTwo, now.Add(-time.Hour), time.Hour-time.Second),
	})
	if err != nil {
		t.Fatalf("SetSchedule: %v", err)
	}

	store.Find(idOne).Phase = state.PhaseRecording
	store.Find(idTwo).Phase = state.PhaseRecording

	if err := recorder.SetSchedule(nil); err != nil {
		t.Fatalf("SetSchedule: %v", err)
	}

	if !store.Find(idOne).Cancelled {
		t.Error("a running recording left out before its end is not cancelled")
	}

	if store.Find(idTwo).Cancelled {
		t.Error("a recording whose end passed is cancelled")
	}
}

func TestAnEntryThatCannotBeCarriedOutIsNamedAndTheOthersKept(t *testing.T) {
	now := time.Now()
	store := loadStore(t, t.TempDir())
	recorder := New(Config{Store: store})

	bad := entry("../../etc", now, time.Hour)

	if err := recorder.SetSchedule([]Entry{bad, entry(idOne, now, time.Hour)}); err == nil {
		t.Fatal("an id that is no uuid was taken")
	}

	if store.Find(idOne) == nil || len(store.Items) != 1 {
		t.Fatalf("items = %+v", store.Items)
	}
}
