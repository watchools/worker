// Package version carries the build identity of the worker.
package version

// Protocol is the worker-cloud contract version this build speaks. The cloud
// refuses a worker below its watchools.worker.min_protocol with a 426.
// Protocol 2 adds measured encoders, full media facts and stream grants;
// protocol 3 adds relay grants, relay sessions, web_origins and CORS;
// protocol 4 adds relay sessions opened by a grant alone, whose login the
// worker fetches from the cloud, per-login connection limits and pass-through;
// protocol 5 adds recordings: the set_recordings and delete_recordings
// commands, the recording grant and report routes and a recordings folder.
const Protocol = 5

// Version is the release string, stamped at link time:
//
//	go build -ldflags "-X github.com/watchools/worker/internal/version.Version=1.2.3"
var Version = "dev"
