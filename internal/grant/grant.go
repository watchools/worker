// Package grant verifies the short-lived grants the cloud signs so the app
// can open one indexed file, one relay session to an IPTV source, or one
// upload into the uploads root on this worker.
package grant

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/watchools/worker/internal/state"
)

// Typed verification failures. Every error Verify returns wraps exactly one
// of them; the LAN server answers ErrKind with 403 and every other with 401.
var (
	ErrMalformed  = errors.New("grant: malformed")
	ErrSignature  = errors.New("grant: bad signature")
	ErrUnknownKey = errors.New("grant: unknown key")
	ErrWorker     = errors.New("grant: wrong worker")
	ErrExpired    = errors.New("grant: expired")
	ErrReplay     = errors.New("grant: jti already used")
	// ErrKind is a genuine grant of a kind the route does not open.
	ErrKind = errors.New("grant: wrong kind")
)

// errorCodes maps each typed failure to the {error} code the LAN server
// answers it with.
var errorCodes = []struct {
	err  error
	code string
}{
	{ErrSignature, "bad_signature"},
	{ErrUnknownKey, "unknown_key"},
	{ErrWorker, "wrong_worker"},
	{ErrExpired, "expired"},
	{ErrReplay, "replayed"},
	{ErrMalformed, "malformed_grant"},
	{ErrKind, "wrong_kind"},
}

// ErrorCode is the {error} code for a Verify failure, invalid_grant for an
// error that wraps none of the typed ones.
func ErrorCode(err error) string {
	for _, known := range errorCodes {
		if errors.Is(err, known.err) {
			return known.code
		}
	}

	return "invalid_grant"
}

// Slack is the clock skew tolerated on both iat and exp.
const Slack = 30 * time.Second

const payloadVersion = 1

// Kind says what a grant opens.
type Kind string

const (
	// KindFile opens the file itself; its claims carry no Play.
	KindFile Kind = "file"
	// KindStream opens the file as the backend's Play says; its claims
	// always carry a valid Play.
	KindStream Kind = "stream"
	// KindRelay opens a relay session to the IPTV source Src, whose
	// provider lives on Host; its claims carry no folder, item or Play.
	KindRelay Kind = "relay"
	// KindUpload opens one upload of Size bytes into the worker's uploads
	// root under the requested Name; its claims carry no folder, item or Play.
	KindUpload Kind = "upload"
)

// knownKinds are the kinds a grant may carry; any other is malformed.
var knownKinds = []Kind{
	KindFile,
	KindStream,
	KindRelay,
	KindUpload,
}

// encoding is RFC 4648 base64url without padding; Strict rejects the
// non-canonical encodings that would let one signature cover two strings.
var encoding = base64.RawURLEncoding.Strict()

// Claims is the signed payload of a grant.
type Claims struct {
	V   int    `json:"v"`
	Kid string `json:"kid"`
	// Wid is the worker id (a UUID) the grant was issued for.
	Wid string `json:"wid"`
	// Folder is the folder id (a UUID) the item was scanned from: a
	// path_hash is unique only within its folder.
	Folder string `json:"folder"`
	// Item is the cloud's integer item id.
	Item     int64  `json:"item"`
	PathHash string `json:"path_hash"`
	Rev      int    `json:"rev"`
	Kind     Kind   `json:"kind"`
	// IAT and EXP are unix seconds on the cloud's clock.
	IAT int64  `json:"iat"`
	EXP int64  `json:"exp"`
	JTI string `json:"jti"`
	// Src is the source id (a UUID) of a relay grant, empty otherwise.
	Src string `json:"src,omitempty"`
	// Host is the canonical provider host of a relay grant
	// (scheme://host[:port], default port elided), empty otherwise.
	Host string `json:"host,omitempty"`
	// Name is the file name an upload grant asks for, as the app sent it;
	// the worker sanitises it. Empty otherwise.
	Name string `json:"name,omitempty"`
	// Size is the byte length of an upload grant's file, 0 otherwise.
	Size int64 `json:"size,omitempty"`
	// Play is the decoded play claim: non-nil exactly when Kind is
	// KindStream, nil for KindFile.
	Play *Play `json:"play,omitempty"`
}

// Verifier checks grants against the pinned cloud keys and remembers every
// jti it accepted until that grant expires. It is safe for concurrent use.
type Verifier struct {
	workerID string
	keys     func() []state.CloudKey
	now      func() time.Time

	mu sync.Mutex
	// spent maps an accepted jti to its exp in unix seconds.
	spent map[string]int64
}

// NewVerifier builds a Verifier for workerID. keys is read on every Verify,
// so a key rotation from a poll applies at once. now must already apply the
// cloud clock offset (local time plus state.ClockOffset), because iat and exp
// are cloud timestamps.
func NewVerifier(workerID string, keys func() []state.CloudKey, now func() time.Time) *Verifier {
	return &Verifier{
		workerID: workerID,
		keys:     keys,
		now:      now,
		spent:    map[string]int64{},
	}
}

// Verify checks raw (`<b64url payload>.<b64url sig>`) and returns its claims.
// kinds are the kinds the caller opens, ErrKind for any other; none accepts
// every kind. The signature is checked before any claim is trusted, and the
// jti is spent only when every other check passed, so a rejected grant never
// burns the jti of the genuine one. The error wraps one of the Err values and
// never carries the grant text.
func (v *Verifier) Verify(raw string, kinds ...Kind) (Claims, error) {
	claims, err := v.Check(raw, kinds...)
	if err != nil {
		return Claims{}, err
	}

	if err := v.Spend(claims); err != nil {
		return Claims{}, err
	}

	return claims, nil
}

// Check runs every check Verify runs except the last: it authenticates raw,
// checks its claims and its kind against kinds, and returns the claims
// without spending the jti. A caller that needs one more check on the claims
// (the relay's provider host) calls Check, decides, and only then Spend; a
// grant it turns away stays usable where it belongs. Replay is caught only at
// Spend, so Check alone is no replay guard. The error wraps one of the Err
// values and never carries the grant text.
func (v *Verifier) Check(raw string, kinds ...Kind) (Claims, error) {
	// 1. Decode both segments; the signature covers the payload text as sent.
	segment, sig, claims, err := decode(raw)
	if err != nil {
		return Claims{}, err
	}

	// 2. Authenticate with the pinned key the payload names.
	pub, ok := v.publicKey(claims.Kid)
	if !ok {
		return Claims{}, fmt.Errorf("%w: kid %q", ErrUnknownKey, claims.Kid)
	}

	if len(sig) != ed25519.SignatureSize || !ed25519.Verify(pub, []byte(segment), sig) {
		return Claims{}, ErrSignature
	}

	// 3. Check what the authenticated claims say.
	if err := v.checkClaims(claims); err != nil {
		return Claims{}, err
	}

	// 4. A genuine grant for another route is refused before its jti is spent,
	// so the app can still take it where it belongs.
	if len(kinds) > 0 && !slices.Contains(kinds, claims.Kind) {
		return Claims{}, fmt.Errorf("%w: %q", ErrKind, claims.Kind)
	}

	return claims, nil
}

func decode(raw string) (string, []byte, Claims, error) {
	segment, sigText, ok := strings.Cut(raw, ".")
	if !ok || strings.Contains(sigText, ".") {
		return "", nil, Claims{}, fmt.Errorf("%w: want two segments", ErrMalformed)
	}

	payload, err := encoding.DecodeString(segment)
	if err != nil {
		return "", nil, Claims{}, fmt.Errorf("%w: payload encoding", ErrMalformed)
	}

	sig, err := encoding.DecodeString(sigText)
	if err != nil {
		return "", nil, Claims{}, fmt.Errorf("%w: signature encoding", ErrMalformed)
	}

	var claims Claims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return "", nil, Claims{}, fmt.Errorf("%w: payload json", ErrMalformed)
	}

	return segment, sig, claims, nil
}

// publicKey finds the pinned key for kid. A key whose pub does not decode to
// 32 bytes is skipped, because ed25519.Verify panics on a wrong length.
func (v *Verifier) publicKey(kid string) (ed25519.PublicKey, bool) {
	for _, key := range v.keys() {
		if key.Kid != kid {
			continue
		}

		pub, err := encoding.DecodeString(key.Pub)
		if err == nil && len(pub) == ed25519.PublicKeySize {
			return ed25519.PublicKey(pub), true
		}
	}

	return nil, false
}

func (v *Verifier) checkClaims(claims Claims) error {
	switch {
	case claims.V != payloadVersion:
		return fmt.Errorf("%w: version %d", ErrMalformed, claims.V)
	case !slices.Contains(knownKinds, claims.Kind):
		return fmt.Errorf("%w: kind %q", ErrMalformed, claims.Kind)
	case claims.JTI == "" || !hasTarget(claims) || claims.EXP < claims.IAT:
		return fmt.Errorf("%w: missing or inconsistent claims", ErrMalformed)
	case claims.Wid != v.workerID:
		return ErrWorker
	}

	if err := checkPlay(claims); err != nil {
		return err
	}

	now := v.now()
	if now.After(time.Unix(claims.EXP, 0).Add(Slack)) || now.Before(time.Unix(claims.IAT, 0).Add(-Slack)) {
		return ErrExpired
	}

	return nil
}

// hasTarget reports whether claims name what their kind opens: a source and
// its provider host for a relay grant, a name and a positive size for an
// upload grant, a folder and a path_hash otherwise.
func hasTarget(claims Claims) bool {
	switch claims.Kind {
	case KindRelay:
		return claims.Src != "" && claims.Host != ""
	case KindUpload:
		return claims.Name != "" && claims.Size > 0
	default:
		return claims.Folder != "" && claims.PathHash != ""
	}
}

// checkPlay holds a play claim to its kind: a stream grant needs a valid
// one, and a file or relay grant must not carry one, so a session never runs
// on a decision nobody checked.
func checkPlay(claims Claims) error {
	if claims.Kind != KindStream {
		if claims.Play != nil {
			return fmt.Errorf("%w: %s grant with a play", ErrMalformed, claims.Kind)
		}

		return nil
	}

	if claims.Play == nil {
		return fmt.Errorf("%w: stream grant without a play", ErrMalformed)
	}

	return claims.Play.validate()
}

// Spend records claims.JTI, the single use of a grant Check accepted, and
// drops the jtis of grants that can no longer pass the expiry check, which
// keeps the set as small as the live grants. It returns ErrReplay when the jti
// was spent before. claims must come from Check; Spend does not verify them.
func (v *Verifier) Spend(claims Claims) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	cutoff := v.now().Add(-Slack).Unix()
	for jti, exp := range v.spent {
		if exp < cutoff {
			delete(v.spent, jti)
		}
	}

	if _, used := v.spent[claims.JTI]; used {
		return ErrReplay
	}

	v.spent[claims.JTI] = claims.EXP

	return nil
}

func (v *Verifier) spentCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()

	return len(v.spent)
}
