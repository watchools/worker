package relay

import "time"

// Segment is one finished .ts segment of a recording.
type Segment struct {
	// Path is the segment file; it never leaves the worker.
	Path     string
	Duration float64
	// At is the time the segment's first frame stands for.
	At time.Time
	// Discontinuity marks the first segment after the stream was cut.
	Discontinuity bool
}
