package recording

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/state"
)

// Delete notes that the cloud wants the recordings of ids gone. Run removes
// each once nobody records or watches it, then reports it deleted, also one
// this worker never had. An id that is no uuid is left out and named by the
// error.
func (r *Recorder) Delete(ids []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var problems []error

	for _, id := range ids {
		if !uuidPattern.MatchString(id) {
			problems = append(problems, errors.New("an id is no uuid"))

			continue
		}

		item := r.store.Find(id)
		if item == nil {
			item = &state.Recording{ID: id, Phase: state.PhaseDeleted}
			r.store.Items = append(r.store.Items, item)
		}

		item.Delete = true

		if item.File != "" && item.Dir != r.dir {
			r.log.Printf("Recording %s: its file is not in the recordings directory; it stays.", id)
		}
	}

	if err := r.store.Save(); err != nil {
		problems = append(problems, err)
	}

	r.poke()

	return errors.Join(problems...)
}

// deleteDue removes what the cloud asked for and nobody records or watches.
func (r *Recorder) deleteDue() {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, item := range r.store.Items {
		if !r.deletable(item) {
			continue
		}

		if err := r.remove(item); err != nil {
			r.postponed[item.ID] = time.Now().Add(r.retryMax)
			r.log.Printf("Recording %s: it could not be deleted: %v", item.ID, err)

			continue
		}

		item.Phase, item.Delete, item.Report = state.PhaseDeleted, false, reportDeleted
		item.File, item.Dir, item.Size = "", "", 0
		delete(r.tidied, item.ID)
		r.save()
	}
}

// deletable reports whether item is to be deleted and can be now. A file in a
// directory that is no longer the recordings one waits for it to be again.
// mu is held.
func (r *Recorder) deletable(item *state.Recording) bool {
	switch {
	case !item.Delete || r.active[item.ID] || r.watched(item.ID):
		return false
	case item.Phase == state.PhaseRecording || item.Phase == state.PhaseFinishing:
		return false
	case time.Now().Before(r.postponed[item.ID]):
		return false
	case item.File == "":
		return true
	case item.Dir != r.dir:
		return false
	}

	folder := r.store.FolderID

	return r.playing == nil || folder == "" || !r.playing(folder, scan.PathHash(item.File), r.watchIdle)
}

// remove deletes item's segments and its file. Only what this worker wrote
// goes: a regular file of the recorded size, under the recorded name in the
// recordings directory. Anything else under that name stays, the recorded
// file being gone already. mu is held.
func (r *Recorder) remove(item *state.Recording) error {
	if err := r.removeWork(item.ID); err != nil {
		return err
	}

	if item.File == "" {
		return nil
	}

	root, err := os.OpenRoot(r.dir)
	if err != nil {
		return fmt.Errorf("open the recordings directory: %w", err)
	}
	defer root.Close()

	info, err := root.Lstat(item.File)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("look at the file: %w", err)
	case !info.Mode().IsRegular() || info.Size() != item.Size:
		r.log.Printf("Recording %s: the file under its name is not the recorded one; it stays.", item.ID)

		return nil
	}

	return root.Remove(item.File)
}

// removeWork removes id's segments, never through a link that leads out of
// the recordings directory.
func (r *Recorder) removeWork(id string) error {
	if r.dir == "" {
		return nil
	}

	root, err := os.OpenRoot(r.dir)
	if err != nil {
		return fmt.Errorf("open the recordings directory: %w", err)
	}
	defer root.Close()

	return root.RemoveAll(filepath.Join(workDirName, id))
}
