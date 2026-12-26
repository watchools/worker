package transcode

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// LiveSegment is one complete segment of the playlist ffmpeg writes for a
// live run, <Index>.ts beside it.
type LiveSegment struct {
	Index int
	// Extinf is the duration as ffmpeg wrote it, Duration the same in
	// seconds.
	Extinf   string
	Duration float64
}

// ReadLivePlaylist reads the segments ffmpeg listed in dir, which it does
// only once a segment is closed, and whether it wrote the end of the list. A
// directory without a playlist has neither.
func ReadLivePlaylist(dir string) ([]LiveSegment, bool) {
	raw, err := os.ReadFile(filepath.Join(dir, PlaylistName))
	if err != nil {
		return nil, false
	}

	var (
		segments []LiveSegment
		extinf   string
		ended    bool
	)

	for line := range strings.Lines(string(raw)) {
		line = strings.TrimSpace(line)

		switch {
		case line == "#EXT-X-ENDLIST":
			ended = true
		case strings.HasPrefix(line, "#EXTINF:"):
			extinf, _, _ = strings.Cut(strings.TrimPrefix(line, "#EXTINF:"), ",")
		case line != "" && !strings.HasPrefix(line, "#"):
			raw, ok := strings.CutSuffix(line, ".ts")
			index, valid := ParseIndex(raw)
			duration, err := strconv.ParseFloat(extinf, 64)

			if ok && valid && err == nil && duration > 0 {
				segments = append(segments, LiveSegment{
					Index:    index,
					Extinf:   extinf,
					Duration: duration,
				})
			}

			extinf = ""
		}
	}

	return segments, ended
}
