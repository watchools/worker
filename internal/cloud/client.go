// Package cloud is the worker's side of the worker-cloud contract: pairing
// by device code, the poll, command acks and index uploads.
package cloud

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/watchools/worker/internal/capability"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/state"
	"github.com/watchools/worker/internal/version"
)

// IndexBatchSize is the most items one POST /index may carry.
const IndexBatchSize = 500

// slowDownStep is what the cloud adds to the interval on each slow_down.
const slowDownStep = 5 * time.Second

// maxErrorBody bounds how much of an error answer is read to decode it.
const maxErrorBody = 64 << 10

// Typed failures. Pairing errors arrive wrapped in a *PairError, a 426 in a
// *ProtocolError; errors.Is matches the sentinel either way. No error this
// package returns carries the worker token or the device code.
var (
	ErrAuthorizationPending = errors.New("cloud: authorization pending")
	ErrSlowDown             = errors.New("cloud: slow down")
	ErrExpiredToken         = errors.New("cloud: pair code expired")
	ErrAccessDenied         = errors.New("cloud: pairing denied")

	// ErrUnpaired is a 401 on an authenticated call: the cloud no longer
	// knows this worker's token.
	ErrUnpaired = errors.New("cloud: worker is not paired")

	// ErrProtocol is a 426: the cloud refuses this build's protocol.
	ErrProtocol = errors.New("cloud: protocol too old")

	// ErrTreeUnsupported is a 404 or 405 on /tree: the cloud predates the
	// folder tree, and asking again cannot change that.
	ErrTreeUnsupported = errors.New("cloud: folder tree not supported")
)

// pairErrors maps the /pair/token 400 error codes to their sentinels.
var pairErrors = map[string]error{
	"authorization_pending": ErrAuthorizationPending,
	"slow_down":             ErrSlowDown,
	"expired_token":         ErrExpiredToken,
	"access_denied":         ErrAccessDenied,
}

// PairError is a 400 from /pair/token.
type PairError struct {
	// Err is one of ErrAuthorizationPending, ErrSlowDown, ErrExpiredToken or
	// ErrAccessDenied.
	Err error
	// Interval is the poll interval the cloud now expects, in seconds; 0 when
	// the answer did not carry one.
	Interval int
}

func (e *PairError) Error() string {
	return fmt.Sprintf("%v (interval %ds)", e.Err, e.Interval)
}

func (e *PairError) Unwrap() error {
	return e.Err
}

// ProtocolError is a 426: Required is the lowest protocol the cloud accepts.
type ProtocolError struct {
	Required int
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf(
		"%v: the cloud requires protocol %d, this worker speaks %d",
		ErrProtocol,
		e.Required,
		version.Protocol,
	)
}

func (e *ProtocolError) Unwrap() error {
	return ErrProtocol
}

// relayRefusalCodes are the {code} answers of /relay-credentials that name
// why the cloud refused a relay grant.
var relayRefusalCodes = []string{
	"invalid_grant",
	"wrong_worker",
	"source_gone",
	"grant_used",
	"host_changed",
	"worker_outdated",
}

// RelayRefusal is the cloud refusing a relay grant at /relay-credentials;
// Code is one of relayRefusalCodes, the code the relay answers the app with.
type RelayRefusal struct {
	Code string
}

func (e *RelayRefusal) Error() string {
	return "cloud: relay grant refused: " + e.Code
}

// RefusalCode is the cloud's code, read by the relay without importing this
// package.
func (e *RelayRefusal) RefusalCode() string {
	return e.Code
}

// RelayCredential is the provider login the cloud hands a protocol 4 relay
// session: base_url, username and password for an Xtream source, playlist_url
// for an M3U one. It lives in memory only, and String and GoString print the
// kind alone so a stray %v cannot leak it.
type RelayCredential struct {
	Kind        string `json:"kind"`
	BaseURL     string `json:"base_url"`
	Username    string `json:"username"`
	Password    string `json:"password"`
	PlaylistURL string `json:"playlist_url"`
	UserAgent   string `json:"user_agent"`
}

func (c RelayCredential) String() string {
	return "cloud.RelayCredential{" + c.Kind + "}"
}

func (c RelayCredential) GoString() string {
	return c.String()
}

// AckStatus is the outcome a command ack reports.
type AckStatus string

const (
	AckDone        AckStatus = "done"
	AckFailed      AckStatus = "failed"
	AckUnsupported AckStatus = "unsupported"
)

// Endpoint transports: an http URL on the home network, or the https URL
// of a tunnel or the owner's reverse proxy, reachable from anywhere.
const (
	TransportLAN    = "lan"
	TransportRemote = "remote"
)

// Platform names the worker's operating system and architecture in Go terms.
type Platform struct {
	OS   string `json:"os"`
	Arch string `json:"arch"`
}

// PairStart is the 200 answer of /pair/start.
type PairStart struct {
	DeviceCode string `json:"device_code"`
	// UserCode is the XXXX-XXXX code the owner types into the app.
	UserCode string `json:"user_code"`
	// ExpiresIn and Interval are seconds.
	ExpiresIn int `json:"expires_in"`
	Interval  int `json:"interval"`
}

// Pairing is the 200 answer of /pair/token.
type Pairing struct {
	WorkerID  string           `json:"worker_id"`
	Token     string           `json:"token"`
	CloudKeys []state.CloudKey `json:"cloud_keys"`
	// ServerTime is the cloud clock in unix seconds.
	ServerTime int64 `json:"server_time"`
	// PollAfter is seconds until the first poll.
	PollAfter int `json:"poll_after"`
}

// Endpoint is one address the app can reach the worker's LAN server on.
type Endpoint struct {
	Transport string `json:"transport"`
	URL       string `json:"url"`
}

// PollRequest is the body of /poll. Protocol and Version are filled in by
// Poll.
type PollRequest struct {
	Protocol   int                    `json:"protocol"`
	Version    string                 `json:"version"`
	Endpoints  []Endpoint             `json:"endpoints"`
	Capability *capability.Capability `json:"capability"`
	// ListenPort is the port the LAN server actually bound, which a tunnel's
	// ingress points at; omitted when zero.
	ListenPort int `json:"listen_port,omitempty"`
	// Uploads is whether the owner set an uploads root, so the app may offer
	// an upload; omitted when false.
	Uploads bool `json:"uploads,omitempty"`
	// Recordings announces the recordings directory (protocol 5); omitted
	// while the worker has none or was never sent a schedule.
	Recordings *RecordingsDirectory `json:"recordings,omitempty"`
}

// RecordingsDirectory is the folder finished recordings are written into.
type RecordingsDirectory struct {
	Path string `json:"path"`
}

// Tunnel is the Cloudflare Tunnel the cloud provisioned for the worker. The
// token is a secret for cloudflared alone; Hostname is the bare public host,
// e.g. w-0123456789abcdef.watchools.com.
type Tunnel struct {
	Token    string `json:"token"`
	Hostname string `json:"hostname"`
}

// Command is one instruction delivered by a poll. Payload is decoded by the
// runner per Type.
type Command struct {
	ID      string          `json:"id"`
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// PollResponse is the 200 answer of /poll.
type PollResponse struct {
	Commands  []Command        `json:"commands"`
	CloudKeys []state.CloudKey `json:"cloud_keys"`
	// ServerTime is the cloud clock in unix seconds.
	ServerTime int64 `json:"server_time"`
	// PollAfter is seconds until the next poll.
	PollAfter int `json:"poll_after"`
	// Tunnel is nil until the cloud provisioned one for this worker.
	Tunnel *Tunnel `json:"tunnel,omitempty"`
	// RemoteAccess is the owner's switch for reaching the worker from
	// outside the home; nil when the cloud predates it.
	RemoteAccess *bool `json:"remote_access,omitempty"`
	// WebOrigins are the web app origins (protocol 3) the LAN server answers
	// with CORS headers; empty when the cloud names none or predates them.
	WebOrigins []string `json:"web_origins,omitempty"`
	// RecordingsFolderID is the cloud's folder of the announced recordings
	// directory; empty without one.
	RecordingsFolderID string `json:"recordings_folder_id,omitempty"`
}

// TreeRoot is one root's directories as PUT /tree carries them.
type TreeRoot struct {
	// Path is the root as the owner configured it.
	Path string `json:"path"`
	// Dirs are relative to Path and `/`-separated whatever the OS; never nil,
	// so an empty root encodes as [].
	Dirs []string `json:"dirs"`
}

// indexItem is one item of a /index batch; facts are omitted when unknown.
type indexItem struct {
	PathHash    string   `json:"path_hash"`
	RelPath     string   `json:"rel_path"`
	Size        int64    `json:"size"`
	MTime       int64    `json:"mtime"`
	Duration    float64  `json:"duration,omitempty"`
	Container   string   `json:"container,omitempty"`
	VideoCodec  string   `json:"video_codec,omitempty"`
	AudioCodecs []string `json:"audio_codecs,omitempty"`
	Width       int      `json:"width,omitempty"`
	Height      int      `json:"height,omitempty"`

	// Bitrate is in bits per second.
	Bitrate         int64                 `json:"bitrate,omitempty"`
	VideoProfile    string                `json:"video_profile,omitempty"`
	BitDepth        int                   `json:"bit_depth,omitempty"`
	VideoRange      scan.VideoRange       `json:"video_range,omitempty"`
	FrameRate       float64               `json:"frame_rate,omitempty"`
	AudioStreams    []scan.AudioStream    `json:"audio_streams,omitempty"`
	SubtitleStreams []scan.SubtitleStream `json:"subtitle_streams,omitempty"`
}

// Client calls the worker routes of the cloud. It is safe for concurrent use
// when Token is.
type Client struct {
	// BaseURL is the API base, e.g. http://127.0.0.1:8191/api/v1.
	BaseURL string
	// HTTP must carry a timeout: a hung cloud must not hang the run loop.
	HTTP *http.Client
	// Token returns the worker token for authenticated calls.
	Token func() string
}

// pairStartRequest is the body of /pair/start.
type pairStartRequest struct {
	Protocol int      `json:"protocol"`
	Name     string   `json:"name"`
	Platform Platform `json:"platform"`
	Version  string   `json:"version"`
	// Lan lists the http URLs the app on the worker's network can reach it
	// on; omitted when empty, and ignored by a cloud that predates it.
	Lan []string `json:"lan,omitempty"`
}

// PairStart opens a pairing for this machine under name, offering lan (at
// most 8 URLs meeting the contract's LAN URL rule) to the app nearby.
func (c *Client) PairStart(ctx context.Context, name string, lan []string) (PairStart, error) {
	body := pairStartRequest{
		Protocol: version.Protocol,
		Name:     name,
		Platform: Platform{
			OS:   runtime.GOOS,
			Arch: runtime.GOARCH,
		},
		Version: version.Version,
		Lan:     lan,
	}

	var start PairStart
	if err := c.call(ctx, "/worker/pair/start", false, body, &start); err != nil {
		return PairStart{}, err
	}

	return start, nil
}

// PairToken exchanges deviceCode once. A pending, slowed, expired or denied
// pairing is a *PairError.
func (c *Client) PairToken(ctx context.Context, deviceCode string) (Pairing, error) {
	body := map[string]string{
		"device_code": deviceCode,
	}

	var pairing Pairing
	if err := c.call(ctx, "/worker/pair/token", false, body, &pairing); err != nil {
		return Pairing{}, err
	}

	return pairing, nil
}

// AwaitToken exchanges start's device code until the owner approves it. It
// waits the cloud's interval before each exchange, takes the interval the
// cloud answers with, and adds 5 seconds on slow_down when the answer names
// none. A failed exchange (network, 5xx) is retried at the same interval,
// because it does not consume the code. It stops with ErrExpiredToken or
// ErrAccessDenied from the cloud, ErrExpiredToken once expires_in has passed
// locally, a *ProtocolError, or the error wait returns (ctx ending).
func (c *Client) AwaitToken(
	ctx context.Context,
	start PairStart,
	wait func(context.Context, time.Duration) error,
) (Pairing, error) {
	interval := time.Duration(max(start.Interval, 1)) * time.Second
	deadline := time.Now().Add(time.Duration(start.ExpiresIn) * time.Second)

	for {
		if err := wait(ctx, interval); err != nil {
			return Pairing{}, err
		}

		if time.Now().After(deadline) {
			return Pairing{}, ErrExpiredToken
		}

		pairing, err := c.PairToken(ctx, start.DeviceCode)
		if err == nil {
			return pairing, nil
		}

		pairErr, isPairErr := errors.AsType[*PairError](err)
		switch {
		case errors.Is(err, ErrExpiredToken), errors.Is(err, ErrAccessDenied), errors.Is(err, ErrProtocol):
			return Pairing{}, err
		case ctx.Err() != nil:
			return Pairing{}, ctx.Err()
		case isPairErr && pairErr.Interval > 0:
			interval = time.Duration(pairErr.Interval) * time.Second
		case errors.Is(err, ErrSlowDown):
			interval += slowDownStep
		}
	}
}

// Poll reports the worker's endpoints and capability and returns the queued
// commands. A 401 is ErrUnpaired, a 426 a *ProtocolError.
func (c *Client) Poll(ctx context.Context, request PollRequest) (PollResponse, error) {
	request.Protocol = version.Protocol
	request.Version = version.Version

	var resp PollResponse
	if err := c.call(ctx, "/worker/poll", true, request, &resp); err != nil {
		return PollResponse{}, err
	}

	return resp, nil
}

// Ack reports the outcome of command id. detail is a short, non-secret
// reason and is omitted when empty.
func (c *Client) Ack(ctx context.Context, id string, status AckStatus, detail string) error {
	body := map[string]string{
		"status": string(status),
	}

	if detail != "" {
		body["detail"] = detail
	}

	return c.call(ctx, "/worker/commands/"+url.PathEscape(id)+"/ack", true, body, nil)
}

// UploadIndex sends the complete scan of folderID in batches of at most
// IndexBatchSize items under one scanID, with done set on the last batch
// only. An empty scan is one empty done batch, so the cloud tombstones what
// the folder had. Pass the whole scan: done tombstones every row of the
// folder that the scan did not carry.
func (c *Client) UploadIndex(ctx context.Context, folderID, scanID string, items []scan.Item) error {
	for offset := 0; ; offset += IndexBatchSize {
		end := min(offset+IndexBatchSize, len(items))
		done := end == len(items)

		body := map[string]any{
			"folder_id": folderID,
			"scan_id":   scanID,
			"items":     wireItems(items[offset:end]),
			"done":      done,
		}

		if err := c.call(ctx, "/worker/index", true, body, nil); err != nil {
			return err
		}

		if done {
			return nil
		}
	}
}

// UploadTree replaces the cloud's copy of the roots' directory tree. A cloud
// without the route answers ErrTreeUnsupported.
func (c *Client) UploadTree(ctx context.Context, roots []TreeRoot) error {
	body := map[string]any{
		"roots": roots,
	}

	err := c.send(ctx, http.MethodPut, "/worker/tree", true, body, nil)
	if statusErr, ok := errors.AsType[*StatusError](err); ok &&
		(statusErr.Status == http.StatusNotFound || statusErr.Status == http.StatusMethodNotAllowed) {
		return fmt.Errorf("%w: %w", ErrTreeUnsupported, err)
	}

	return err
}

// RelayCredentials trades a relay grant for its source's provider login and
// the login's connection limit (0 when the answer names none). A refusal is a
// *RelayRefusal; no error carries the grant or the login.
func (c *Client) RelayCredentials(ctx context.Context, grant string) (RelayCredential, int, error) {
	body := map[string]string{
		"grant": grant,
	}

	var answer struct {
		Credential     RelayCredential `json:"credential"`
		MaxConnections int             `json:"max_connections"`
	}

	if err := c.call(ctx, "/worker/relay-credentials", true, body, &answer); err != nil {
		return RelayCredential{}, 0, err
	}

	return answer.Credential, answer.MaxConnections, nil
}

// RecordingGrant asks for the relay grant of a recording's source. An answer
// other than a grant is a *StatusError.
func (c *Client) RecordingGrant(ctx context.Context, id string) (string, error) {
	var answer struct {
		Grant string `json:"grant"`
	}

	path := "/worker/recordings/" + url.PathEscape(id) + "/relay-grant"
	if err := c.call(ctx, path, true, map[string]string{}, &answer); err != nil {
		return "", err
	}

	return answer.Grant, nil
}

// RecordingReport is the body of a recording's report. Every key is sent, as
// null when unknown.
type RecordingReport struct {
	Status    string  `json:"status"`
	SizeBytes *int64  `json:"size_bytes"`
	FolderID  *string `json:"folder_id"`
	PathHash  *string `json:"path_hash"`
	Error     *string `json:"error"`
}

// ReportRecording tells the cloud where a recording stands. An answer other
// than a success is a *StatusError.
func (c *Client) ReportRecording(ctx context.Context, id string, report RecordingReport) error {
	return c.call(ctx, "/worker/recordings/"+url.PathEscape(id)+"/report", true, report, nil)
}

// Unpair deletes this worker from the cloud. A cloud that already forgot the
// token (401) has done what was asked, so that is success too.
func (c *Client) Unpair(ctx context.Context) error {
	err := c.send(ctx, http.MethodDelete, "/worker", true, nil, nil)
	if errors.Is(err, ErrUnpaired) {
		return nil
	}

	return err
}

// wireItems maps scanned items to the /index item shape. container is the
// first token of ffprobe's comma separated format_name.
func wireItems(items []scan.Item) []indexItem {
	wire := make([]indexItem, 0, len(items))

	for _, item := range items {
		entry := indexItem{
			PathHash: item.PathHash,
			RelPath:  item.RelPath,
			Size:     item.Size,
			MTime:    item.MTime,
		}

		if facts := item.Facts; facts != nil {
			entry.Duration = facts.Duration
			entry.Container, _, _ = strings.Cut(facts.Container, ",")
			entry.VideoCodec = facts.VideoCodec
			entry.AudioCodecs = facts.AudioCodecs
			entry.Width = facts.Width
			entry.Height = facts.Height
			entry.Bitrate = facts.Bitrate
			entry.VideoProfile = facts.VideoProfile
			entry.BitDepth = facts.BitDepth
			entry.VideoRange = facts.VideoRange
			entry.FrameRate = facts.FrameRate
			entry.AudioStreams = facts.AudioStreams
			entry.SubtitleStreams = facts.SubtitleStreams
		}

		wire = append(wire, entry)
	}

	return wire
}

// call POSTs body to path; see send.
func (c *Client) call(ctx context.Context, path string, authenticated bool, body, out any) error {
	return c.send(ctx, http.MethodPost, path, authenticated, body, out)
}

// send sends body as JSON to path with method and decodes a 2xx answer into
// out (nil skips decoding). Error strings name the path and status only,
// never a request or response body.
func (c *Client) send(ctx context.Context, method, path string, authenticated bool, body, out any) error {
	// 1. Build the request; the bearer goes only on authenticated routes.
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode %s: %w", path, err)
	}

	endpoint := strings.TrimSuffix(c.BaseURL, "/") + path

	request, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("build %s: %w", path, err)
	}

	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")

	if authenticated {
		request.Header.Set("Authorization", "Bearer "+c.Token())
	}

	// 2. Send.
	response, err := c.HTTP.Do(request)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	defer response.Body.Close()

	// 3. Decode success, or turn the status into a typed error.
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		if out == nil {
			_, _ = io.Copy(io.Discard, response.Body)

			return nil
		}

		if err := json.NewDecoder(response.Body).Decode(out); err != nil {
			return fmt.Errorf("decode %s: %w", path, err)
		}

		return nil
	}

	return statusError(path, response)
}

func statusError(path string, response *http.Response) error {
	var body struct {
		Error            string `json:"error"`
		Code             string `json:"code"`
		Interval         int    `json:"interval"`
		RequiredProtocol int    `json:"required_protocol"`
	}

	// A body that is not the expected JSON leaves the fields empty; the
	// status alone then decides.
	_ = json.NewDecoder(io.LimitReader(response.Body, maxErrorBody)).Decode(&body)

	// A refused relay grant is a 401 too, and must not read as an unpaired
	// worker.
	if slices.Contains(relayRefusalCodes, body.Code) {
		return &RelayRefusal{Code: body.Code}
	}

	switch response.StatusCode {
	case http.StatusUnauthorized:
		return fmt.Errorf("%s: %w", path, ErrUnpaired)
	case http.StatusUpgradeRequired:
		return &ProtocolError{Required: body.RequiredProtocol}
	case http.StatusBadRequest:
		if sentinel, known := pairErrors[body.Error]; known {
			return &PairError{Err: sentinel, Interval: body.Interval}
		}
	}

	return &StatusError{
		path:   path,
		Status: response.StatusCode,
	}
}

// StatusError is an answer no other typed error covers.
type StatusError struct {
	path   string
	Status int
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s: unexpected status %d", e.path, e.Status)
}
