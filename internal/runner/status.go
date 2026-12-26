package runner

import (
	"encoding/json"
	"html/template"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"

	"github.com/watchools/worker/internal/admin"
	"github.com/watchools/worker/internal/cloud"
	"github.com/watchools/worker/internal/version"
)

// maxLANPairingURLs is the most LAN URLs one pair/start may carry.
const maxLANPairingURLs = 8

// pairingPhase is where the worker stands with the cloud, as the status page
// names it.
type pairingPhase string

const (
	// phaseConnecting holds no pair code: the worker is asking the cloud for
	// one, or has just lost its pairing.
	phaseConnecting pairingPhase = "connecting"
	// phasePairing waits for the owner to approve the user code.
	phasePairing pairingPhase = "pairing"
	// phasePaired serves the pairing's library.
	phasePaired pairingPhase = "paired"
	// phaseDormant was unpaired by the owner and asks the cloud for no pair
	// code until the owner pairs it.
	phaseDormant pairingPhase = "dormant"
)

// pairingStatus is the pairing phase and, while pairing, the user code. The
// Runner writes it, the LAN server goroutines read it.
type pairingStatus struct {
	mu       sync.Mutex
	phase    pairingPhase
	userCode string
}

func newPairingStatus() *pairingStatus {
	return &pairingStatus{phase: phaseConnecting}
}

func (s *pairingStatus) connecting() {
	s.set(phaseConnecting, "")
}

func (s *pairingStatus) pairing(userCode string) {
	s.set(phasePairing, userCode)
}

func (s *pairingStatus) paired() {
	s.set(phasePaired, "")
}

func (s *pairingStatus) dormant() {
	s.set(phaseDormant, "")
}

func (s *pairingStatus) set(phase pairingPhase, userCode string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.phase = phase
	s.userCode = userCode
}

// snapshot is the phase and the user code, the code empty unless pairing.
func (s *pairingStatus) snapshot() (pairingPhase, string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.phase, s.userCode
}

// localRule decides whether a LAN request comes from the worker's own network
// and may see the pair code and the roots. It reads only the configuration
// the worker started with: the remote host a poll brings is unknown while
// unpaired, which is exactly when the code is on show.
type localRule struct {
	// advertiseHost is the --advertise host, lower case, "" when unset.
	advertiseHost string
	// published is set when --remote-url (with or without a tunnel token)
	// puts the listener on the internet.
	published bool
}

func newLocalRule(config Config) localRule {
	host := config.Advertise
	if split, _, err := net.SplitHostPort(host); err == nil {
		host = split
	}

	return localRule{
		advertiseHost: strings.ToLower(strings.Trim(host, "[]")),
		published:     config.RemoteHost != "" || config.TunnelToken != "",
	}
}

// proxyHeaders mark a request a proxy or a tunnel relayed: its peer address
// is the proxy's, not the browser's.
var proxyHeaders = []string{
	"Forwarded",
	"X-Real-Ip",
	"Cf-Connecting-Ip",
	"Cf-Ray",
}

// allows reports whether request is local: a listener the owner did not
// publish, no proxy header, a private, loopback or link-local peer, and a
// Host the owner's own network names (an IP literal, localhost, a *.local
// name or the advertised host), which a DNS rebinding page cannot present.
func (l localRule) allows(request *http.Request) bool {
	if l.published {
		return false
	}

	for name := range request.Header {
		canonical := http.CanonicalHeaderKey(name)
		if strings.HasPrefix(canonical, "X-Forwarded-") || containsFold(proxyHeaders, canonical) {
			return false
		}
	}

	return localPeer(request.RemoteAddr) && l.localHost(request.Host)
}

func localPeer(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return false
	}

	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}

	addr = addr.Unmap()

	return addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast()
}

func (l localRule) localHost(hostHeader string) bool {
	host := hostHeader
	if split, _, err := net.SplitHostPort(hostHeader); err == nil {
		host = split
	}

	host = strings.ToLower(strings.Trim(host, "[]"))

	switch {
	case host == "":
		return false
	case host == "localhost", host == l.advertiseHost:
		return true
	case strings.HasSuffix(host, ".local") && len(host) > len(".local"):
		return true
	}

	// A public IP as Host means the request was addressed from outside, even
	// when a router's SNAT or a userland proxy made the peer look private.
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}

	addr = addr.Unmap()

	return addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast()
}

func containsFold(list []string, value string) bool {
	for _, entry := range list {
		if strings.EqualFold(entry, value) {
			return true
		}
	}

	return false
}

// lanPairingURLs is the pair/start lan list: the LAN endpoint URLs the
// cloud accepts (http, an IP literal in a private, loopback or link-local
// range, an explicit port, nothing else), at most maxLANPairingURLs. An
// advertised name is left out; the poll still reports it.
func lanPairingURLs(endpoints []cloud.Endpoint) []string {
	var urls []string

	for _, endpoint := range endpoints {
		if len(urls) == maxLANPairingURLs {
			break
		}

		if lanPairingURL(endpoint.URL) {
			urls = append(urls, endpoint.URL)
		}
	}

	return urls
}

func lanPairingURL(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil {
		return false
	}

	if parsed.Scheme != "http" || parsed.User != nil || parsed.Opaque != "" || parsed.Path != "" ||
		parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Port() == "" {
		return false
	}

	// An IPv4-mapped form is refused: the cloud reads a bracketed host as
	// plain IPv6, so one such URL would fail the whole pair/start.
	addr, err := netip.ParseAddr(parsed.Hostname())
	if err != nil || addr.Zone() != "" || addr.Is4In6() {
		return false
	}

	addr = addr.Unmap()

	return addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast()
}

// statusTemplate is the page GET / answers. html/template escapes every
// value, the owner's worker name and roots included.
var statusTemplate = template.Must(template.New("status").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{.Name}} - Watchools Worker</title>
<style>
body { font-family: system-ui, sans-serif; margin: 3rem auto; max-width: 36rem; padding: 0 1.5rem; color: #1d1f23; }
h1 { margin-bottom: 0.25rem; }
.muted { color: #5f6570; }
.code { font-size: 2.5rem; font-weight: 700; letter-spacing: 0.15em; font-family: ui-monospace, monospace; }
</style>
</head>
<body>
<h1>{{.Name}}</h1>
<p class="muted">Watchools Worker {{.Version}}</p>
<p>State: <strong>{{.Phase}}</strong></p>
{{- if .Dormant}}
<p>This worker was unpaired. To pair it again, run <code>watchools-worker pair</code> on it.</p>
{{- end}}
{{- if .Local}}
{{- if .UserCode}}
<p>Pair code</p>
<p class="code">{{.UserCode}}</p>
<p>Tap this worker in the Watchools app under Settings &gt; Workers, or type the code there.</p>
{{- end}}
{{- if .Roots}}
<h2>Folders this worker may share</h2>
<ul>
{{- range .Roots}}
<li>{{.}}</li>
{{- end}}
</ul>
{{- end}}
{{- if .Recordings}}
<p>Recordings go into <code>{{.Recordings}}</code>.</p>
{{- end}}
{{- else}}
<p>Open this page on the worker's own network to see its pairing code and folders.</p>
{{- end}}
</body>
</html>
`))

// statusPage is what the status page renders.
type statusPage struct {
	Name     string
	Version  string
	Phase    pairingPhase
	Dormant  bool
	Local    bool
	UserCode string
	Roots    []string
	// Recordings is the recordings directory, "" while recording is off.
	Recordings string
}

// serveStatusPage answers GET /: the name, version and phase to anyone on the
// listener, the pair code and the roots to a local request only.
func (h *lanHandler) serveStatusPage(w http.ResponseWriter, r *http.Request) {
	phase, userCode := h.status.snapshot()
	page := statusPage{
		Name:    h.name,
		Version: version.Version,
		Phase:   phase,
		Dormant: phase == phaseDormant,
		Local:   h.local.allows(r),
	}

	if page.Local {
		page.UserCode = userCode
		page.Roots = h.roots
		page.Recordings = h.recordings
	}

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = statusTemplate.Execute(w, page)
}

// servePairing answers GET /v1/pairing: the user code and the name while the
// owner has not approved and the request is local, else not_pairing.
func (h *lanHandler) servePairing(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")

	phase, userCode := h.status.snapshot()
	if phase != phasePairing || !h.local.allows(r) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"not_pairing"}` + "\n"))

		return
	}

	_ = json.NewEncoder(w).Encode(struct {
		UserCode string `json:"user_code"`
		Name     string `json:"name"`
	}{
		UserCode: userCode,
		Name:     h.name,
	})
}

// adminDaemon is the Runner as the admin socket sees it. Its methods run on
// the admin server goroutines: they read only what Runner shares (status,
// folders, remote, the configuration and the port bound before the socket)
// and hand pair and unpair to Run's goroutine.
type adminDaemon struct {
	r *Runner
}

// Status is the status page's data and more, for the owner's own machine.
func (d adminDaemon) Status() admin.StatusResponse {
	phase, _ := d.r.status.snapshot()

	var lan []string
	for _, endpoint := range lanEndpoints(d.r.config.Advertise, d.r.port) {
		lan = append(lan, endpoint.URL)
	}

	return admin.StatusResponse{
		Phase:    string(phase),
		Name:     d.r.config.Name,
		Version:  version.Version,
		Protocol: version.Protocol,
		Roots:    d.r.config.Roots,
		Folders:  int(d.r.folders.Load()),
		Remote:   d.r.remoteStatus(),
		LAN:      lan,
	}
}

func (d adminDaemon) PairCode() (string, error) {
	phase, userCode := d.r.status.snapshot()

	switch phase {
	case phaseDormant:
		return "", admin.ErrDormant
	case phasePairing:
		return userCode, nil
	default:
		return "", admin.ErrNotPairing
	}
}

func (d adminDaemon) Pair() error {
	return d.r.request(verbPair)
}

func (d adminDaemon) Unpair() error {
	return d.r.request(verbUnpair)
}

// remoteStatus is the current remote source: off without one, connecting
// while its tunnel is not ready, else ready.
func (r *Runner) remoteStatus() admin.Remote {
	remote := r.remote.Load()

	switch {
	case remote == nil || remote.host == "":
		return admin.Remote{State: admin.RemoteOff}
	case remote.viaTunnel && !r.tunnel.Ready():
		return admin.Remote{State: admin.RemoteConnecting, Host: remote.host}
	default:
		return admin.Remote{State: admin.RemoteReady, Host: remote.host}
	}
}
