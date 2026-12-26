// Package scan walks a library folder into indexable items and keeps the
// lookup table the LAN server serves from.
package scan

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"

	"golang.org/x/text/unicode/norm"
)

// Item is one video file found by Scan.
type Item struct {
	// PathHash is the hex sha256 of RawRel: the stable identity the cloud
	// and the grants use.
	PathHash string
	// RelPath is RawRel for display: NFC, invalid UTF-8 replaced.
	RelPath string
	// RawRel is the path below the folder root as the filesystem returned
	// it, slash separated. It is what the server opens.
	RawRel string
	Size   int64
	// MTime is the modification time in unix seconds.
	MTime int64
	// Facts is nil when unknown (no ffprobe, or ffprobe failed on the file).
	Facts *Facts
	// Subtitles are the sidecar subtitle files named after the video, in
	// lexical order. They reach the index, never the cloud upload.
	Subtitles []Sidecar
}

// Scan walks root and returns its video files in lexical order, each with
// its sidecar subtitles. It indexes regular files with an allowlisted
// extension only: symlinks, dot files and dot directories are skipped, and
// so is anything unreadable below the root. prober may be nil; a probe
// failure leaves that item's Facts nil because facts are optional metadata.
// previous is the folder's last scan: a file whose size and mtime are
// unchanged keeps its known Facts without a probe, so rescanning an unchanged
// folder costs stat calls only. A cancelled ctx or an unreadable root is an
// error. folderID only labels errors.
func Scan(ctx context.Context, folderID, root string, prober Prober, previous []Item) ([]Item, error) {
	// WalkDir does not follow a symlinked root, and an owner may well point a
	// root at one, so walk the resolved directory.
	walkRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, fmt.Errorf("scan folder %s: %w", folderID, err)
	}

	known := make(map[string]Item, len(previous))
	for _, item := range previous {
		known[item.RawRel] = item
	}

	items := []Item{}
	sidecars := map[string][]string{}

	err = filepath.WalkDir(walkRoot, func(path string, entry fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}

		isRoot := path == walkRoot
		if walkErr != nil {
			if isRoot {
				return walkErr
			}

			return skipEntry(entry)
		}

		isDotEntry := !isRoot && strings.HasPrefix(entry.Name(), ".")
		if isDotEntry || entry.Type()&fs.ModeSymlink != 0 {
			return skipEntry(entry)
		}

		if !entry.Type().IsRegular() {
			return nil
		}

		if IsSubtitle(entry.Name()) {
			return rememberSidecar(sidecars, walkRoot, path)
		}

		if !IsVideo(entry.Name()) {
			return nil
		}

		item, ok, err := buildItem(ctx, walkRoot, path, entry, prober, known)
		if err != nil {
			return err
		}

		if ok {
			items = append(items, item)
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("scan folder %s: %w", folderID, err)
	}

	attachSidecars(items, sidecars)

	return items, nil
}

// PathHash is the identity of the file at rawRel, a slash separated path
// below its folder's root.
func PathHash(rawRel string) string {
	sum := sha256.Sum256([]byte(rawRel))

	return hex.EncodeToString(sum[:])
}

// skipEntry drops a directory with its subtree, or a single file.
func skipEntry(entry fs.DirEntry) error {
	if entry != nil && entry.IsDir() {
		return filepath.SkipDir
	}

	return nil
}

// buildItem stats and probes one file, reusing the facts of its known entry
// when size and mtime match and that entry has facts: a failed probe is
// retried on the next scan. ok is false for a file that vanished between the
// walk and the stat.
func buildItem(
	ctx context.Context,
	root, path string,
	entry fs.DirEntry,
	prober Prober,
	known map[string]Item,
) (Item, bool, error) {
	info, err := entry.Info()
	if err != nil {
		return Item{}, false, nil
	}

	rel, err := filepath.Rel(root, path)
	if err != nil {
		return Item{}, false, fmt.Errorf("relative path of %s: %w", path, err)
	}

	raw := filepath.ToSlash(rel)

	item := Item{
		PathHash: PathHash(raw),
		RelPath:  displayPath(raw),
		RawRel:   raw,
		Size:     info.Size(),
		MTime:    info.ModTime().Unix(),
	}

	earlier, ok := known[raw]
	if ok && earlier.Facts != nil && earlier.Size == item.Size && earlier.MTime == item.MTime {
		item.Facts = earlier.Facts

		return item, true, nil
	}

	if prober != nil {
		facts, err := prober.Probe(ctx, path)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return Item{}, false, ctxErr
		}

		if err == nil {
			item.Facts = facts
		}
	}

	return item, true, nil
}

// displayPath makes a raw path presentable: invalid UTF-8 replaced with
// U+FFFD, then NFC so macOS NFD names match what the app types.
func displayPath(raw string) string {
	return norm.NFC.String(strings.ToValidUTF8(raw, "�"))
}

// Entry is what the LAN server needs to open one indexed file.
type Entry struct {
	FolderID string
	// Root is the folder root; RawRel is opened below it.
	Root   string
	RawRel string
	Size   int64
	// Duration is in seconds, 0 when unknown.
	Duration float64
	// Facts is the item's probe result, shared with the scan and read-only;
	// nil when unknown.
	Facts *Facts
	// Subtitles are the video's sidecars; a session serves them by position.
	Subtitles []Sidecar
}

// Index maps (folder id, path_hash) to the file it was scanned from. A
// path_hash is unique only within its folder: two folders can hold the same
// relative path. The worker opens only paths found here. It is safe for
// concurrent use.
type Index struct {
	mu sync.RWMutex
	// folders maps a folder id to its entries by path_hash.
	folders map[string]map[string]Entry
}

// NewIndex returns an empty Index.
func NewIndex() *Index {
	return &Index{folders: map[string]map[string]Entry{}}
}

// Put makes items the whole content of folderID: entries the folder had
// before and that are not in items are dropped, so a file deleted from disk
// stops being servable after the rescan. Pass the complete Scan result, not
// a batch.
func (i *Index) Put(folderID, root string, items []Item) {
	entries := make(map[string]Entry, len(items))

	for _, item := range items {
		entry := Entry{
			FolderID:  folderID,
			Root:      root,
			RawRel:    item.RawRel,
			Size:      item.Size,
			Facts:     item.Facts,
			Subtitles: item.Subtitles,
		}
		if item.Facts != nil {
			entry.Duration = item.Facts.Duration
		}

		entries[item.PathHash] = entry
	}

	i.mu.Lock()
	defer i.mu.Unlock()

	i.folders[folderID] = entries
}

// Lookup finds the entry for pathHash in folderID.
func (i *Index) Lookup(folderID, pathHash string) (Entry, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()

	entry, ok := i.folders[folderID][pathHash]

	return entry, ok
}

// Remove drops every entry of folderID.
func (i *Index) Remove(folderID string) {
	i.mu.Lock()
	defer i.mu.Unlock()

	delete(i.folders, folderID)
}
