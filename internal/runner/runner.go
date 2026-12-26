// Package runner is the worker's main loop: it pairs with the cloud, serves
// the indexed folders on the LAN and applies the commands each poll brings.
package runner

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/watchools/worker/internal/admin"
	"github.com/watchools/worker/internal/capability"
	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/grant"
	"github.com/watchools/worker/internal/recording"
	"github.com/watchools/worker/internal/relay"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/serve"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/transcode"
	"github.com/watchools/worker/internal/tunnel"
	// Aliased: the package's tests already declare a type named upload.
	uploadroot "github.com/watchools/worker/internal/upload"
)

// Command types of protocol 1.
const (
	commandSetFolders = "set_folders"
	commandScan       = "scan"
	commandRevoke     = "revoke"
)

// commandSetRecordings is protocol 5's.
const (
	commandSetRecordings    = "set_recordings"
	commandDeleteRecordings = "delete_recordings"
)

const (
	cloudTimeout      = 60 * time.Second
	readHeaderTimeout = 10 * time.Second
	shutdownTimeout   = 5 * time.Second
	maxBackoff        = 60 * time.Second
	maxDetailRunes    = 200
)

// Config wires a Runner.
type Config struct {
	// CloudURL is the API base, e.g. https://api.watchools.com/api/v1.
	CloudURL string
	// Roots are the directories a set_folders path must live under.
	Roots    []string
	StateDir string
	// RecordingsRoot is the directory recordings are written into, one of
	// Roots; empty records nothing.
	RecordingsRoot string
	// Listen is the LAN listen address, e.g. :8737.
	Listen string
	// Advertise, when set, is the one host:port reported to the cloud.
	Advertise string
	// Cloudflared is the cloudflared executable a tunnel runs: a path, or a
	// name looked up on PATH.
	Cloudflared string
	// TunnelToken is the owner's own Cloudflare Tunnel token, run while the
	// cloud provisions none; it needs RemoteHost. It reaches cloudflared
	// through the environment only.
	TunnelToken string
	// RemoteHost (host or host:port) is the owner's public https name for the
	// worker: the hostname of TunnelToken's tunnel, or, without a token, the
	// owner's own reverse proxy, which needs no cloudflared.
	RemoteHost string
	// Name is how the worker presents itself when pairing.
	Name string
	// RescanInterval is how long after the last timed rescan ended every
	// folder is rescanned without a scan command, uploading only the folders
	// whose files changed; 0 turns the timed rescan off.
	RescanInterval time.Duration
	// Admin is the admin socket path (a named pipe name on Windows); empty
	// serves none. It is never a TCP address.
	Admin string
	// RelayAllowLAN is the owner's relay-allow-lan: relay fetches may reach
	// loopback, private, link-local, CGNAT and ULA addresses.
	RelayAllowLAN bool
	// CORSOrigins are the owner's WATCHOOLS_WORKER_CORS_ORIGINS, allowed
	// beside the web_origins each poll brings.
	CORSOrigins []string
	// UploadRoot is the owner's --upload-root, the one directory the worker
	// writes app uploads into; it must also be in Roots, so the app can add
	// it as a folder. Empty turns uploads off.
	UploadRoot string
	Prober     scan.Prober
	Logger     *log.Logger

	// Wait sleeps d or until ctx ends, returning ctx's error then. Nil
	// sleeps for real; tests record the cadence instead of living it.
	Wait func(ctx context.Context, d time.Duration) error
	// Probe measures the machine once at start. Nil is capability.Probe.
	Probe func(ctx context.Context) capability.Capability
}

// Runner owns the worker's state. Every method runs on the goroutine that
// called Run, except the timed rescan, which runs on its own goroutine under
// scanMu while the poll loop goes on; the LAN server goroutines only read the
// cloud keys and the clock offset, through trust, and the pairing phase,
// through status. The admin verbs read status, folders and remote, and hand
// pair and unpair to Run's goroutine through request.
type Runner struct {
	config Config
	log    *log.Logger
	wait   func(ctx context.Context, d time.Duration) error
	client *cloud.Client
	state  *state.State
	trust  *trust
	lan    *lanHandler
	// status is the pairing phase the LAN status page and /v1/pairing show.
	status *pairingStatus

	// index and server belong to the current pairing; activate replaces
	// both, never while a timed rescan runs.
	index  *scan.Index
	server *serve.Server

	// scanMu runs one scan at a time. It guards scans, unsent and every
	// write to state.Folders, which the timed rescan reads. scans holds each
	// folder's last scan, whose probe facts the next scan reuses for
	// unchanged files; unsent holds the folders whose last upload failed.
	scanMu sync.Mutex
	scans  map[string][]scan.Item
	unsent map[string]bool

	port       int
	capability capability.Capability

	// folders is len(state.Folders) for the admin status, which must not
	// wait on scanMu through a scan.
	folders atomic.Int64

	// tunnel runs cloudflared for the current remote source. remote is that
	// source, read by the LAN server and admin goroutines; viaTunnel is Run's
	// own copy of remote.viaTunnel.
	tunnel    *tunnel.Supervisor
	remote    atomic.Pointer[remoteSource]
	viaTunnel bool
	// remoteOff is the cloud's remote_access false, kept until a poll says
	// true; it overrides every remote source.
	remoteOff bool
	// webOrigins is the web_origins of the last poll answer, read by the LAN
	// server goroutines.
	webOrigins atomic.Pointer[[]string]

	// uploads is the uploads root's store, nil while uploads are off; it
	// outlives pairings, as the files do. uploadRoot is the root resolved,
	// the path a folder of it carries. uploadDue is set by a finished upload
	// and taken by the poll loop, which rescans the uploads folders.
	uploads    *uploadroot.Store
	uploadRoot string
	uploadDue  atomic.Bool

	// recorder carries out the recordings schedule; it outlives pairings, as
	// its files do. recordingsRoot is the recordings root resolved.
	// recordingsDue is set when the cloud named the recordings folder and
	// taken by the poll loop, which scans it.
	recorder       *recording.Recorder
	recordingsRoot string
	recordingsDue  atomic.Bool

	// treeHash is the hash of the tree this pairing last uploaded, written
	// by the one tree goroutine; treeOff turns uploads off for the process
	// once the cloud lacks the route; treeWalking is set while a walk, even
	// an abandoned one, has not returned.
	treeHash    [sha256.Size]byte
	treeOff     atomic.Bool
	treeWalking atomic.Bool

	// verbMu runs one admin pair or unpair at a time. controlMu guards
	// pending, the verb waiting for Run's goroutine, and interrupt, which
	// cancels the current session so that goroutine takes it. stopped is
	// closed when Run returns.
	verbMu    sync.Mutex
	controlMu sync.Mutex
	pending   *verbRequest
	interrupt context.CancelFunc
	stopped   chan struct{}
}

// remoteSource is the public host of the current remote source ("" for
// none) and whether it goes through cloudflared.
type remoteSource struct {
	host      string
	viaTunnel bool
}

// adminVerb is a write the admin socket hands to Run's goroutine.
type adminVerb int

const (
	// verbPair ends dormancy.
	verbPair adminVerb = iota
	// verbUnpair deletes the worker in the cloud and makes it dormant.
	verbUnpair
)

// verbRequest is one admin verb and where its outcome goes.
type verbRequest struct {
	verb adminVerb
	done chan error
}

// errStopped answers a verb that arrived as Run ended.
var errStopped = errors.New("the worker is stopping")

// New builds a Runner for config.
func New(config Config) *Runner {
	status := newPairingStatus()
	r := &Runner{
		config:  config,
		log:     config.Logger,
		wait:    config.Wait,
		trust:   &trust{},
		status:  status,
		stopped: make(chan struct{}),
		lan: &lanHandler{
			status:     status,
			local:      newLocalRule(config),
			name:       config.Name,
			roots:      config.Roots,
			recordings: config.RecordingsRoot,
		},
	}

	if r.wait == nil {
		r.wait = sleep
	}

	r.client = &cloud.Client{
		BaseURL: config.CloudURL,
		HTTP: &http.Client{
			Timeout: cloudTimeout,
		},
		Token: func() string {
			return r.state.Token
		},
	}

	r.tunnel = tunnel.New(tunnel.Config{
		Binary: config.Cloudflared,
		Logger: config.Logger,
		Wait:   r.wait,
	})

	return r
}

// Run pairs when the state holds no token, serves the LAN and polls until
// ctx ends, which is a clean nil. A 401 from the cloud wipes the pairing and
// pairs again. The owner's unpair on the admin socket deletes the worker in
// the cloud and leaves it dormant, across restarts too: it serves the LAN
// status page and asks the cloud for nothing until the owner's pair. It
// returns an error for what retrying cannot fix: a protocol the cloud refuses
// (a *cloud.ProtocolError), a denied pairing, a port in use, an unwritable
// state directory. A Runner runs once.
func (r *Runner) Run(ctx context.Context) error {
	defer close(r.stopped)

	// 1. Load the state; the flags are the owner's word on the roots.
	if err := r.load(); err != nil {
		return err
	}

	r.state.Roots = r.config.Roots
	if err := r.state.Save(); err != nil {
		return err
	}

	if r.state.Dormant {
		r.status.dormant()
	}

	if err := r.openUploads(); err != nil {
		return err
	}

	if err := r.openRecordings(); err != nil {
		return err
	}

	// 2. Bind the LAN port before pairing, so a port in use fails the start
	// rather than the minute after the owner approved the code.
	stopServing, err := r.serveLAN()
	if err != nil {
		return err
	}
	defer stopServing()
	defer r.tunnel.Stop()

	// Every ffmpeg ends with the worker, before the LAN shutdown waits on
	// the requests that wait for one.
	defer r.closeServer()

	// 3. The admin socket comes after the LAN bind, whose port its status
	// reports; a worker that cannot bind it still serves.
	defer r.serveAdmin()()

	// 4. The capability is a property of the machine: measure it once.
	probe := r.config.Probe
	if probe == nil {
		probe = capability.Probe
	}

	r.capability = probe(ctx)

	// 5. Run sessions until ctx ends. A session ends when the cloud forgets
	// the worker, or when an admin verb interrupts it to run here, where
	// nothing else touches the state.
	for {
		err := r.runSession(ctx)
		if ctx.Err() != nil {
			return nil
		}

		if request := r.takeRequest(); request != nil {
			request.done <- r.runVerb(ctx, request.verb)

			continue
		}

		if errors.Is(err, cloud.ErrUnpaired) {
			if err := r.unpair(); err != nil {
				return err
			}

			continue
		}

		return err
	}
}

// runSession waits while the worker is dormant, else pairs when the state
// holds no token, then serves and polls, all under a context an admin verb
// can cancel.
func (r *Runner) runSession(ctx context.Context) error {
	session, cancel := context.WithCancel(ctx)
	defer cancel()

	r.arm(cancel)
	defer r.arm(nil)

	if r.state.Dormant {
		r.status.dormant()
		r.log.Print("Unpaired by the owner; waiting for a pair request on the admin socket.")
		<-session.Done()

		return session.Err()
	}

	if r.state.Token == "" {
		if err := r.pair(session); err != nil {
			return err
		}
	}

	r.activate()

	// The schedule runs beside the poll loop and on its own clock, so an
	// unreachable cloud does not stop a slot from starting. Its streams close
	// before the server they belong to does.
	var recordings sync.WaitGroup
	defer recordings.Wait()
	defer cancel()

	upstream := r.server.Relay()
	recordings.Go(func() { r.recorder.Run(session, upstream) })

	return r.poll(session)
}

// arm makes cancel the interrupt of the current session (nil between
// sessions). A verb that arrived in between cancels the new session at once.
func (r *Runner) arm(cancel context.CancelFunc) {
	r.controlMu.Lock()
	defer r.controlMu.Unlock()

	r.interrupt = cancel

	if cancel != nil && r.pending != nil {
		cancel()
	}
}

// takeRequest returns the waiting verb, if any, and clears it.
func (r *Runner) takeRequest() *verbRequest {
	r.controlMu.Lock()
	defer r.controlMu.Unlock()

	request := r.pending
	r.pending = nil

	return request
}

// request hands verb to Run's goroutine and waits for its outcome. A verb
// that would change nothing (pair while not dormant, unpair while dormant)
// returns at once without interrupting the session. It runs on an admin
// server goroutine.
func (r *Runner) request(verb adminVerb) error {
	r.verbMu.Lock()
	defer r.verbMu.Unlock()

	// 1. Only Run's goroutine moves the phase into or out of dormant, and it
	// does so only for a verb, which verbMu keeps to this one.
	phase, _ := r.status.snapshot()

	switch {
	case verb == verbPair && phase != phaseDormant:
		return nil
	case verb == verbUnpair && phase == phaseDormant:
		return nil
	}

	// 2. Interrupt the session so Run's goroutine takes the verb.
	request := &verbRequest{
		verb: verb,
		done: make(chan error, 1),
	}

	r.controlMu.Lock()
	r.pending = request
	if r.interrupt != nil {
		r.interrupt()
	}
	r.controlMu.Unlock()

	// 3. A verb, once taken, runs to its end whoever still waits for it.
	select {
	case err := <-request.done:
		return err
	case <-r.stopped:
		return errStopped
	}
}

// runVerb runs an admin verb on Run's goroutine, between sessions.
func (r *Runner) runVerb(ctx context.Context, verb adminVerb) error {
	if verb == verbPair {
		return r.wake()
	}

	return r.goDormant(ctx)
}

// wake ends dormancy; the next session asks the cloud for a pair code.
func (r *Runner) wake() error {
	if !r.state.Dormant {
		return nil
	}

	r.state.Dormant = false
	if err := r.state.Save(); err != nil {
		r.state.Dormant = true

		return err
	}

	r.status.connecting()
	r.log.Print("Pair requested by the owner.")

	return nil
}

// goDormant is the owner's unpair: the cloud deletes the worker, the worker
// forgets the pairing as a 401 does, and stays dormant until wake. A cloud
// that cannot be reached leaves the pairing as it was.
func (r *Runner) goDormant(ctx context.Context) error {
	if r.state.Dormant {
		return nil
	}

	// 1. The cloud first, so a failure leaves a working pairing. A worker
	// still pairing holds no token and has nothing to delete.
	if r.state.Token != "" {
		if err := r.client.Unpair(ctx); err != nil {
			return fmt.Errorf("unpair: %w", err)
		}
	}

	if err := r.forgetPairing(); err != nil {
		return err
	}

	// 2. Dormant survives a restart, so the worker never shows a new code
	// the owner did not ask for.
	r.state.Dormant = true
	r.status.dormant()

	if err := r.state.Save(); err != nil {
		return err
	}

	r.log.Print("Unpaired by the owner.")

	return nil
}

// openUploads opens the uploads root's store, resuming the sessions a
// previous run left, when the owner set one.
func (r *Runner) openUploads() error {
	if r.config.UploadRoot == "" {
		return nil
	}

	resolved, err := filepath.EvalSymlinks(r.config.UploadRoot)
	if err != nil {
		return fmt.Errorf("upload root: %w", err)
	}

	store, err := uploadroot.Open(uploadroot.StoreConfig{
		Root: resolved,
		Completed: func() {
			r.uploadDue.Store(true)
		},
	})
	if err != nil {
		return err
	}

	r.uploads = store
	r.uploadRoot = resolved
	r.log.Printf("Taking uploads into %s", resolved)

	return nil
}

// openRecordings loads the recorder's memory and resolves the recordings
// root when the owner set one.
func (r *Runner) openRecordings() error {
	store, err := state.LoadRecordings(r.config.StateDir)
	if err != nil {
		return err
	}

	if r.config.RecordingsRoot != "" {
		resolved, err := filepath.EvalSymlinks(r.config.RecordingsRoot)
		if err != nil {
			return fmt.Errorf("recordings root: %w", err)
		}

		r.recordingsRoot = resolved
		r.log.Printf("Recording into %s", resolved)
	}

	r.recorder = recording.New(recording.Config{
		Dir:    r.recordingsRoot,
		Store:  store,
		Now:    r.trust.now,
		Logger: r.log,
		Grant:  r.client.RecordingGrant,
		Report: r.client.ReportRecording,
		Index:  r.indexRecordings,
		// The server is replaced only while the recorder does not run.
		Playing: func(folderID, pathHash string, idle time.Duration) bool {
			return r.server.Playing(folderID, pathHash, idle)
		},
	})

	return nil
}

// indexRecordings scans the recordings folder and uploads it.
func (r *Runner) indexRecordings(ctx context.Context) error {
	r.scanMu.Lock()
	defer r.scanMu.Unlock()

	folder, ok := r.recorder.Folder()
	if !ok {
		return errors.New("the cloud has not named the recordings folder yet")
	}

	return r.scanFolder(ctx, folder, scanCommanded)
}

// folderList is what the worker indexes: the folders the cloud assigned and
// its own recordings folder, which no set_folders removes. The caller holds
// scanMu.
func (r *Runner) folderList() []state.Folder {
	folders := slices.Clone(r.state.Folders)

	own, ok := r.recorder.Folder()
	if ok && !slices.ContainsFunc(folders, func(f state.Folder) bool { return f.ID == own.ID }) {
		folders = append(folders, own)
	}

	return folders
}

func (r *Runner) load() error {
	loaded, err := state.Load(r.config.StateDir)
	if err != nil {
		return err
	}

	r.state = loaded
	r.folders.Store(int64(len(loaded.Folders)))

	return nil
}

// serveAdmin binds the admin socket and serves the verbs on it, returning
// the func that stops it. A bind failure is logged, never fatal: the worker
// serves the same without one.
func (r *Runner) serveAdmin() func() {
	if r.config.Admin == "" {
		return func() {}
	}

	listener, err := admin.Listen(r.config.Admin)
	if err != nil {
		r.log.Printf("Serving without the admin channel: %v", err)

		return func() {}
	}

	r.log.Printf("Admin socket on %s", r.config.Admin)

	return admin.Serve(listener, adminDaemon{r: r}, r.log)
}

// serveLAN binds the listen address and serves r.lan on it. The returned
// func shuts the server down, cutting streams that outlive the timeout.
func (r *Runner) serveLAN() (func(), error) {
	listener, err := net.Listen("tcp", r.config.Listen)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", r.config.Listen, err)
	}

	r.port = listener.Addr().(*net.TCPAddr).Port
	server := &http.Server{
		Handler:           r.lan,
		ReadHeaderTimeout: readHeaderTimeout,
	}

	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			r.log.Printf("LAN server stopped: %v", err)
		}
	}()

	r.log.Printf("Serving the LAN on %s", listener.Addr())

	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		if err := server.Shutdown(ctx); err != nil {
			_ = server.Close()
		}
	}, nil
}

// pair runs the device-code flow until the owner approves, then saves the
// pairing. An expired code is replaced by a new one; the cloud being
// unreachable is retried with backoff. Only the user code is logged. The
// pair/start carries the LAN URLs when the LAN is served, so the app on the
// same network can offer the worker without a typed code.
func (r *Runner) pair(ctx context.Context) error {
	failures := 0

	for {
		r.status.connecting()

		var lan []string
		if r.port != 0 {
			lan = lanPairingURLs(lanEndpoints(r.config.Advertise, r.port))
		}

		start, err := r.client.PairStart(ctx, r.config.Name, lan)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, cloud.ErrProtocol) {
				return err
			}

			failures++
			if err := r.backoff(ctx, failures, "pairing", err); err != nil {
				return err
			}

			continue
		}

		failures = 0
		r.status.pairing(start.UserCode)

		r.log.Printf("Pair code: %s", start.UserCode)
		r.log.Print("Approve it in the Watchools app under Settings > Workers.")

		pairing, err := r.client.AwaitToken(ctx, start, r.wait)
		switch {
		case errors.Is(err, cloud.ErrExpiredToken):
			r.log.Print("The pair code expired; requesting a new one.")

			continue
		case err != nil:
			return fmt.Errorf("pairing: %w", err)
		}

		return r.savePairing(pairing)
	}
}

// savePairing stores the token of the last successful exchange: each
// exchange rotates it, so an earlier one is already dead.
func (r *Runner) savePairing(pairing cloud.Pairing) error {
	r.state.WorkerID = pairing.WorkerID
	r.state.Token = pairing.Token
	r.state.CloudKeys = pairing.CloudKeys
	r.state.ClockOffset = pairing.ServerTime - time.Now().Unix()

	if err := r.state.Save(); err != nil {
		return err
	}

	r.log.Printf("Paired as worker %s.", pairing.WorkerID)

	return nil
}

// activate builds the LAN server of the current pairing with a new Index
// and a new Verifier, so no entry and no spent jti of an earlier pairing
// carries over, and swaps it in for the next request. The server it replaces
// is closed first, so its sessions end and its ffmpeg runs are killed
// before the new server's transcode manager empties the shared cache. The
// new pairing has not had the folder tree yet.
func (r *Runner) activate() {
	r.closeServer()
	r.trust.set(r.state.CloudKeys, r.state.ClockOffset)
	r.index = scan.NewIndex()
	r.scans = map[string][]scan.Item{}
	r.unsent = map[string]bool{}
	r.treeHash = [sha256.Size]byte{}

	// One transcode manager per server: its slots cap the stream sessions'
	// transcodes and the live channels' encodes together, and the server's
	// Close closes it. The live channels share its cache root, in their own
	// live subdirectory, which NewLive empties as NewManager empties its own.
	transcodes := transcode.NewManager(transcode.Config{
		Encoders:  r.capability.Encoders,
		CacheRoot: cacheRoot(r.config.StateDir),
		Now:       r.trust.now,
	})

	live := relay.NewLive(relay.LiveConfig{
		Policy:     relay.Policy{AllowLAN: r.config.RelayAllowLAN},
		CacheRoot:  cacheRoot(r.config.StateDir),
		Encoders:   r.capability.Encoders,
		Slots:      transcodes,
		Logger:     r.log,
		Recordings: r.recorder,
	})

	r.server = serve.New(serve.Config{
		WorkerID:      r.state.WorkerID,
		Index:         r.index,
		Verifier:      grant.NewVerifier(r.state.WorkerID, r.trust.cloudKeys, r.trust.now),
		Now:           r.trust.now,
		RemoteHost:    r.currentRemoteHost,
		Capability:    r.capability,
		CacheRoot:     cacheRoot(r.config.StateDir),
		Transcodes:    transcodes,
		RelayAllowLAN: r.config.RelayAllowLAN,
		Live:          live,
		Recordings:    r.recorder,
		RelayCredentials: func(ctx context.Context, raw string) (relay.CloudCredential, error) {
			answer, maxConnections, err := r.client.RelayCredentials(ctx, raw)
			if err != nil {
				return relay.CloudCredential{}, err
			}

			return relay.CloudCredential{
				Credential: relay.Credential{
					Kind:        relay.SourceKind(answer.Kind),
					BaseURL:     answer.BaseURL,
					Username:    answer.Username,
					Password:    answer.Password,
					PlaylistURL: answer.PlaylistURL,
				},
				UserAgent:      answer.UserAgent,
				MaxConnections: maxConnections,
			}, nil
		},
		Logger:      r.log,
		WebOrigins:  r.currentWebOrigins,
		CORSOrigins: r.config.CORSOrigins,
		Uploads:     r.uploads,
	})
	r.lan.current.Store(r.server)
	r.status.paired()
}

// closeServer ends the sessions of the current pairing and kills their
// ffmpeg; a worker still on its first pairing has no server yet.
func (r *Runner) closeServer() {
	if r.server != nil {
		r.server.Close()
	}
}

// cacheRoot is where transcodes write their segments: the CACHE_DIRECTORY
// systemd sets for the unit (the first of its list), else <state>/cache.
func cacheRoot(stateDir string) string {
	if dirs := filepath.SplitList(os.Getenv("CACHE_DIRECTORY")); len(dirs) > 0 && dirs[0] != "" {
		return dirs[0]
	}

	return filepath.Join(stateDir, "cache")
}

// unpair is the answer to a 401: forget the pairing, then pair again.
func (r *Runner) unpair() error {
	r.log.Print("The cloud no longer knows this worker; pairing again.")

	return r.forgetPairing()
}

// forgetPairing forgets everything the cloud gave the worker: sessions,
// spent jtis (with the server), cloud keys, folders, the token and the
// tunnel, which stops. The roots stay. A worker still on its first pairing
// has no server yet.
func (r *Runner) forgetPairing() error {
	r.lan.current.Store(nil)
	r.status.connecting()
	r.closeServer()

	r.trust.set(nil, 0)
	r.syncRemote("", "")
	r.folders.Store(0)

	if r.recorder != nil {
		if err := r.recorder.Forget(); err != nil {
			return err
		}
	}

	return r.state.Wipe()
}

// pickRemote chooses the remote source: none while the cloud has remote
// access off, else the tunnel the cloud provisioned, else the owner's tunnel
// token with RemoteHost, else RemoteHost alone (the owner's reverse proxy,
// no cloudflared), else none.
func (r *Runner) pickRemote(provisioned *cloud.Tunnel) (token, host string) {
	if r.remoteOff {
		return "", ""
	}

	if provisioned != nil && provisioned.Token != "" && provisioned.Hostname != "" {
		return provisioned.Token, provisioned.Hostname
	}

	return r.config.TunnelToken, r.config.RemoteHost
}

// applyRemoteAccess takes a poll's remote_access. A cloud that sends no key
// changes nothing: one that predates the switch leaves remote access on, and
// a false stays until a poll says true.
func (r *Runner) applyRemoteAccess(allowed *bool) {
	if allowed != nil {
		r.remoteOff = !*allowed
	}
}

// syncRemote points cloudflared at token (an empty token stops it) and makes
// host the remote host the LAN server and the poll read.
func (r *Runner) syncRemote(token, host string) {
	r.tunnel.Set(token)
	r.viaTunnel = token != ""
	r.remote.Store(&remoteSource{
		host:      host,
		viaTunnel: r.viaTunnel,
	})
}

// currentWebOrigins is the last poll's web_origins for the LAN server
// goroutines; nil before the first poll answer.
func (r *Runner) currentWebOrigins() []string {
	if origins := r.webOrigins.Load(); origins != nil {
		return *origins
	}

	return nil
}

// currentRemoteHost is the remote host for the LAN server goroutines.
func (r *Runner) currentRemoteHost() string {
	if remote := r.remote.Load(); remote != nil {
		return remote.host
	}

	return ""
}

// poll restores the index from disk, then polls every poll_after and applies
// what each answer brings. It returns on ctx ending, cloud.ErrUnpaired or a
// refused protocol; other failures are retried with backoff. A timed rescan
// still running then is cancelled and waited for, so it never outlives the
// pairing it scanned for.
func (r *Runner) poll(ctx context.Context) error {
	// 1. The index lives in memory: rebuild it for folders assigned before a
	// restart, and tell the cloud what changed on disk meanwhile.
	if err := r.scanAll(ctx, scanCommanded); err != nil {
		if fatal(ctx, err) {
			return err
		}

		r.log.Printf("Startup scan: %v", err)
	}

	// 2. The owner's remote source applies until a poll brings the cloud's.
	r.syncRemote(r.pickRemote(nil))

	// 3. Poll, apply, start a rescan or a tree upload when due, wait. Both
	// run beside the loop: the cloud counts a worker offline after 30 s
	// without a poll, and a walk of a network share can take longer.
	// rescanDone and treeDone are nil while none runs. The next rescan is due
	// an interval after the last ended; the tree is due on activation and
	// after every scan.
	rescanCtx, cancelRescan := context.WithCancel(ctx)
	var rescanDone, treeDone chan struct{}

	defer func() {
		cancelRescan()

		if rescanDone != nil {
			<-rescanDone
		}

		if treeDone != nil {
			<-treeDone
		}
	}()

	failures := 0
	nextRescan := time.Now().Add(r.config.RescanInterval)
	treeDue := true

	for {
		request := cloud.PollRequest{
			Endpoints:  r.endpoints(),
			Capability: &r.capability,
			ListenPort: r.port,
			Uploads:    r.uploads != nil,
		}
		if dir, ok := r.recorder.Directory(); ok {
			request.Recordings = &cloud.RecordingsDirectory{Path: dir}
		}

		response, err := r.client.Poll(ctx, request)
		if err != nil {
			if fatal(ctx, err) || errors.Is(err, cloud.ErrProtocol) {
				return err
			}

			failures++
			if err := r.backoff(ctx, failures, "poll", err); err != nil {
				return err
			}

			continue
		}

		failures = 0
		r.applyPoll(response)
		r.applyRemoteAccess(response.RemoteAccess)
		r.syncRemote(r.pickRemote(response.Tunnel))
		r.webOrigins.Store(&response.WebOrigins)
		r.applyRecordingsFolder(response.RecordingsFolderID)

		if err := r.runCommands(ctx, response.Commands); err != nil {
			return err
		}

		if slices.ContainsFunc(response.Commands, scans) {
			treeDue = true
		}

		if rescanDone != nil && closed(rescanDone) {
			rescanDone = nil
			nextRescan = time.Now().Add(r.config.RescanInterval)
			treeDue = true
		}

		// A finished upload waits for a running rescan rather than racing it,
		// and so does a newly named recordings folder.
		if rescanDone == nil && r.uploadDue.Swap(false) {
			rescanDone = r.startRootRescan(rescanCtx, r.uploadRoot,
				"An upload finished; add the uploads folder in the app to see it in the library.")
		}

		if rescanDone == nil && r.recordingsDue.Swap(false) {
			rescanDone = r.startRootRescan(rescanCtx, r.recordingsRoot, "")
		}

		if r.config.RescanInterval > 0 && rescanDone == nil && !time.Now().Before(nextRescan) {
			rescanDone = r.startRescan(rescanCtx)
		}

		if treeDone != nil && closed(treeDone) {
			treeDone = nil
		}

		if treeDue && treeDone == nil {
			treeDone = r.startTreeUpload(rescanCtx)
			treeDue = false
		}

		if err := r.wait(ctx, time.Duration(max(response.PollAfter, 1))*time.Second); err != nil {
			return err
		}
	}
}

// startRescan rescans every folder on its own goroutine and returns the
// channel it closes when done. A failure is logged: the next poll says
// whether the cloud still knows the worker.
func (r *Runner) startRescan(ctx context.Context) chan struct{} {
	done := make(chan struct{})

	go func() {
		defer close(done)

		if err := r.scanAll(ctx, scanTimed); err != nil && ctx.Err() == nil {
			r.log.Printf("Timed rescan: %v", err)
		}
	}()

	return done
}

// startRootRescan rescans the folders at root on its own goroutine, as a
// scan command of each would, and returns the channel it closes when done.
// With no such folder it logs none, unless none is empty. A finished upload
// reaches the library only through such a folder, which the owner adds in the
// app from the uploads root in the tree.
func (r *Runner) startRootRescan(ctx context.Context, root, none string) chan struct{} {
	done := make(chan struct{})

	go func() {
		defer close(done)

		r.scanMu.Lock()
		defer r.scanMu.Unlock()

		folders := slices.DeleteFunc(r.folderList(), func(folder state.Folder) bool {
			return folder.Path != root
		})

		if len(folders) == 0 {
			if none != "" {
				r.log.Print(none)
			}

			return
		}

		if err := r.scanFolders(ctx, folders, scanCommanded); err != nil && ctx.Err() == nil {
			r.log.Printf("Rescan of %s: %v", root, err)
		}
	}()

	return done
}

// applyRecordingsFolder takes the folder id a poll answer names for the
// recordings directory; a new one is indexed.
func (r *Runner) applyRecordingsFolder(id string) {
	_, changed, err := r.recorder.SetFolder(id)
	if err != nil {
		r.log.Printf("Saving the recordings folder: %v", err)
	}

	if changed {
		r.recordingsDue.Store(true)
	}
}

// scans reports whether command makes the worker scan.
func scans(command cloud.Command) bool {
	return command.Type == commandSetFolders || command.Type == commandScan
}

// closed reports whether done is closed, without blocking.
func closed(done chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// applyPoll takes the keys and the clock of a poll answer. A failed save is
// logged, not fatal: memory already holds the new values and the next
// change saves again.
func (r *Runner) applyPoll(response cloud.PollResponse) {
	offset := response.ServerTime - time.Now().Unix()
	r.trust.set(response.CloudKeys, offset)

	if offset == r.state.ClockOffset && slices.Equal(response.CloudKeys, r.state.CloudKeys) {
		return
	}

	r.state.CloudKeys = response.CloudKeys
	r.state.ClockOffset = offset

	if err := r.state.Save(); err != nil {
		r.log.Printf("Saving the cloud keys: %v", err)
	}
}

// runCommands applies commands in order and acks each. A lost ack is
// logged: the cloud delivers a command once, so it is not retried.
func (r *Runner) runCommands(ctx context.Context, commands []cloud.Command) error {
	for _, command := range commands {
		status, detail, err := r.apply(ctx, command)
		if err != nil {
			return err
		}

		if err := r.client.Ack(ctx, command.ID, status, detail); err != nil {
			if fatal(ctx, err) {
				return err
			}

			r.log.Printf("Ack of command %s: %v", command.ID, err)
		}
	}

	return nil
}

// apply runs one command and returns its ack. The error is set only for
// what ends the poll loop (ctx, unpaired); every other failure is an ack.
func (r *Runner) apply(ctx context.Context, command cloud.Command) (cloud.AckStatus, string, error) {
	switch command.Type {
	case commandSetFolders:
		return r.setFolders(ctx, command.Payload)
	case commandScan:
		return r.scanCommand(ctx, command.Payload)
	case commandRevoke:
		return r.revoke(command.Payload)
	case commandSetRecordings:
		return r.setRecordings(command.Payload)
	case commandDeleteRecordings:
		return r.deleteRecordings(command.Payload)
	default:
		return cloud.AckUnsupported, shortDetail(fmt.Errorf("unknown command type %q", command.Type)), nil
	}
}

// setFolders replaces the folder list with the payload's folders that lie
// inside a root, stops serving the dropped ones and scans the kept ones. A
// refused path fails the ack but does not stop the valid folders.
func (r *Runner) setFolders(ctx context.Context, raw json.RawMessage) (cloud.AckStatus, string, error) {
	var payload struct {
		Folders []state.Folder `json:"folders"`
	}

	if err := decodePayload(raw, &payload); err != nil {
		return cloud.AckFailed, "invalid set_folders payload", nil
	}

	r.scanMu.Lock()
	defer r.scanMu.Unlock()

	// 1. Keep the resolved path, so a link changed later cannot move a folder.
	var kept []state.Folder
	var problems []error

	for _, folder := range payload.Folders {
		resolved, err := resolveInside(folder.Path, r.state.Roots)
		if err != nil {
			problems = append(problems, err)

			continue
		}

		kept = append(kept, state.Folder{ID: folder.ID, Path: resolved})
	}

	// 2. A dropped folder stops being servable at once; the recordings folder
	// is the worker's own and stays.
	own, _ := r.recorder.Folder()

	for _, folder := range r.state.Folders {
		if folder.ID != own.ID && !slices.ContainsFunc(kept, func(k state.Folder) bool { return k.ID == folder.ID }) {
			r.forget(folder.ID)
		}
	}

	r.state.Folders = kept
	r.folders.Store(int64(len(kept)))

	if err := r.state.Save(); err != nil {
		return cloud.AckFailed, "the worker could not save its state", nil
	}

	// 3. Index the kept folders.
	if err := r.scanFolders(ctx, kept, scanCommanded); err != nil {
		if fatal(ctx, err) {
			return "", "", err
		}

		problems = append(problems, err)
	}

	if len(problems) > 0 {
		return cloud.AckFailed, shortDetail(errors.Join(problems...)), nil
	}

	return cloud.AckDone, "", nil
}

// scanCommand rescans one folder, or every folder when folder_id is absent.
func (r *Runner) scanCommand(ctx context.Context, raw json.RawMessage) (cloud.AckStatus, string, error) {
	var payload struct {
		FolderID string `json:"folder_id"`
	}

	if err := decodePayload(raw, &payload); err != nil {
		return cloud.AckFailed, "invalid scan payload", nil
	}

	r.scanMu.Lock()
	defer r.scanMu.Unlock()

	folders := r.folderList()
	if payload.FolderID != "" {
		index := slices.IndexFunc(folders, func(f state.Folder) bool { return f.ID == payload.FolderID })
		if index < 0 {
			return cloud.AckFailed, shortDetail(fmt.Errorf("unknown folder %s", payload.FolderID)), nil
		}

		folders = folders[index : index+1]
	}

	if err := r.scanFolders(ctx, folders, scanCommanded); err != nil {
		if fatal(ctx, err) {
			return "", "", err
		}

		return cloud.AckFailed, shortDetail(err), nil
	}

	return cloud.AckDone, "", nil
}

// revoke ends the sessions of one grant jti, or every session.
func (r *Runner) revoke(raw json.RawMessage) (cloud.AckStatus, string, error) {
	var payload struct {
		JTI string `json:"jti"`
	}

	if err := decodePayload(raw, &payload); err != nil {
		return cloud.AckFailed, "invalid revoke payload", nil
	}

	if payload.JTI == "" {
		r.server.RevokeAll()
	} else {
		r.server.RevokeJTI(payload.JTI)
	}

	return cloud.AckDone, "", nil
}

// setRecordings replaces the recordings schedule. An entry that cannot be
// carried out fails the ack but does not stop the others, and a worker with
// no recordings directory keeps the schedule and says so.
func (r *Runner) setRecordings(raw json.RawMessage) (cloud.AckStatus, string, error) {
	var payload struct {
		Recordings []recording.Entry `json:"recordings"`
	}

	// A set without its list is not an empty set, which would cancel all.
	if err := decodePayload(raw, &payload); err != nil || payload.Recordings == nil {
		return cloud.AckFailed, "invalid set_recordings payload", nil
	}

	if err := r.recorder.SetSchedule(payload.Recordings); err != nil {
		return cloud.AckFailed, shortDetail(err), nil
	}

	if r.recordingsRoot == "" {
		return cloud.AckFailed, "the worker has no recordings directory", nil
	}

	return cloud.AckDone, "", nil
}

// deleteRecordings hands the recorder what to delete. The ack says the ids
// were taken; each is reported deleted once it is.
func (r *Runner) deleteRecordings(raw json.RawMessage) (cloud.AckStatus, string, error) {
	var payload struct {
		IDs []string `json:"ids"`
	}

	if err := decodePayload(raw, &payload); err != nil || payload.IDs == nil {
		return cloud.AckFailed, "invalid delete_recordings payload", nil
	}

	if err := r.recorder.Delete(payload.IDs); err != nil {
		return cloud.AckFailed, shortDetail(err), nil
	}

	return cloud.AckDone, "", nil
}

// scanMode says who asked for a scan, which decides what an empty result
// means.
type scanMode int

const (
	// scanCommanded trusts the disk: a folder found empty is emptied in the
	// index and in the cloud. The startup scan, set_folders and scan run so.
	scanCommanded scanMode = iota
	// scanTimed refuses to empty a folder the last scan found files in: an
	// unmounted share reads as an empty directory, and a timer must not wipe
	// the owner's library over it.
	scanTimed
)

// scanAll scans every assigned folder under scanMu.
func (r *Runner) scanAll(ctx context.Context, mode scanMode) error {
	r.scanMu.Lock()
	defer r.scanMu.Unlock()

	return r.scanFolders(ctx, r.folderList(), mode)
}

// scanFolders scans each folder and joins the failures. It stops at the
// first fatal one (ctx, unpaired). The caller holds scanMu.
func (r *Runner) scanFolders(ctx context.Context, folders []state.Folder, mode scanMode) error {
	var problems []error

	for _, folder := range folders {
		if err := r.scanFolder(ctx, folder, mode); err != nil {
			if fatal(ctx, err) {
				return err
			}

			problems = append(problems, err)
		}
	}

	return errors.Join(problems...)
}

// scanFolder serves and uploads the complete current content of folder. A
// timed rescan that finds the cloud's rows unchanged serves the new scan (its
// sidecars may differ) and uploads nothing.
func (r *Runner) scanFolder(ctx context.Context, folder state.Folder, mode scanMode) error {
	// 1. Check the folder against the roots again: the disk can have changed
	// since set_folders, and the worker opens nothing outside a root.
	root, err := resolveInside(folder.Path, r.state.Roots)
	if err != nil {
		r.forget(folder.ID)

		return fmt.Errorf("folder %s: %w", folder.ID, err)
	}

	// 2. Scan, probing only the files that changed since the last scan.
	previous, scanned := r.scans[folder.ID]

	items, err := scan.Scan(ctx, folder.ID, root, r.config.Prober, previous)
	if err != nil {
		return err
	}

	if mode == scanTimed && len(items) == 0 && len(previous) > 0 {
		return fmt.Errorf(
			"folder %s: found no files where the last scan found %d; keeping them",
			folder.ID,
			len(previous),
		)
	}

	// 3. Serve exactly what is on disk now; Put replaces the folder's entries.
	r.index.Put(folder.ID, root, items)
	r.scans[folder.ID] = items

	// 4. A timer skips the upload when the cloud already holds these rows;
	// an owner's command always uploads.
	if mode == scanTimed && scanned && !r.unsent[folder.ID] && sameRows(previous, items) {
		return nil
	}

	// 5. Upload the same complete scan under one scan id.
	if err := r.client.UploadIndex(ctx, folder.ID, newUUID(), items); err != nil {
		r.unsent[folder.ID] = true

		return fmt.Errorf("upload folder %s: %w", folder.ID, err)
	}

	delete(r.unsent, folder.ID)

	return nil
}

// sameRows reports whether two scans of a folder upload the same rows: the
// same files with the same size and mtime, each with facts known in both or
// in neither, so a file probed after an earlier probe failed is uploaded.
func sameRows(previous, items []scan.Item) bool {
	return slices.EqualFunc(previous, items, func(a, b scan.Item) bool {
		return a.RawRel == b.RawRel && a.Size == b.Size && a.MTime == b.MTime && (a.Facts == nil) == (b.Facts == nil)
	})
}

// forget stops serving folderID and drops its last scan. The caller holds
// scanMu.
func (r *Runner) forget(folderID string) {
	r.index.Remove(folderID)
	delete(r.scans, folderID)
	delete(r.unsent, folderID)
}

// backoff logs a failed cloud call and waits 1, 2, 4 ... seconds, at most a
// minute. Client errors carry no token, so the error is safe to log.
func (r *Runner) backoff(ctx context.Context, failures int, what string, err error) error {
	delay := min(time.Second<<min(failures-1, 6), maxBackoff)
	r.log.Printf("The %s call failed: %v; retrying in %s.", what, err, delay)

	return r.wait(ctx, delay)
}

// fatal reports whether err ends the poll loop rather than one command.
func fatal(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, cloud.ErrUnpaired)
}

// decodePayload decodes a command payload; an absent one leaves v zero.
func decodePayload(raw json.RawMessage, v any) error {
	if len(raw) == 0 {
		return nil
	}

	return json.Unmarshal(raw, v)
}

// shortDetail is the ack detail for err: one line, at most 200 runes.
func shortDetail(err error) string {
	detail := []rune(strings.ReplaceAll(err.Error(), "\n", "; "))
	if len(detail) > maxDetailRunes {
		detail = detail[:maxDetailRunes]
	}

	return string(detail)
}

// newUUID returns a random version 4 UUID.
func newUUID() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])

	raw[6] = raw[6]&0x0f | 0x40
	raw[8] = raw[8]&0x3f | 0x80

	return fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:16])
}

// sleep waits d or until ctx ends.
func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// trust is what the LAN server goroutines read of the pairing: the cloud
// keys and the clock offset. It is safe for concurrent use.
type trust struct {
	mu   sync.RWMutex
	keys []state.CloudKey
	// offset is cloud minus local time, in seconds.
	offset int64
}

func (t *trust) set(keys []state.CloudKey, offset int64) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.keys = keys
	t.offset = offset
}

func (t *trust) cloudKeys() []state.CloudKey {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return t.keys
}

// now is the cloud's clock, which grant iat and exp are stamped with.
func (t *trust) now() time.Time {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return time.Now().Add(time.Duration(t.offset) * time.Second)
}

// lanHandler is the one handler the LAN listener ever has. The listener is
// bound once per process, and each pairing gets a fresh serve.Server (own
// Index, own Verifier and jti set, own sessions) stored here. The atomic
// swap is the whole synchronisation: a request runs on the server it loaded,
// and after unpair no new request reaches the old one, whose sessions are
// revoked. Rebuilding the server
// rather than mutating it keeps serve unaware of pairing.
//
// The status page and /v1/pairing are answered here in every state, before
// any server: they describe the pairing rather than belong to one.
type lanHandler struct {
	current atomic.Pointer[serve.Server]

	status *pairingStatus
	local  localRule
	name   string
	roots  []string
	// recordings is the recordings root as configured, "" while off.
	recordings string
}

func (h *lanHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		switch r.URL.Path {
		case "/":
			h.serveStatusPage(w, r)

			return
		case "/v1/pairing":
			h.servePairing(w, r)

			return
		}
	}

	server := h.current.Load()
	if server == nil {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"not_paired"}` + "\n"))

		return
	}

	server.ServeHTTP(w, r)
}
