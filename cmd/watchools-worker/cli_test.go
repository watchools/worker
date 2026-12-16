package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/watchools/worker/internal/admin"
	"github.com/watchools/worker/internal/service"
	"github.com/watchools/worker/internal/update"
)

type pairReply struct {
	code string
	err  error
}

type fakeService struct {
	h *harness

	settings service.Settings
	status   service.Status
	plan     string
	logs     string

	readErr, writeErr, installErr, uninstallErr, restartErr, startErr, statusErr error

	binary    string
	binaryErr error

	installed service.Settings
	written   service.Settings
	followed  bool
}

func (f *fakeService) Plan(_ context.Context, want service.Settings) (string, error) {
	f.h.calls = append(f.h.calls, "Plan")
	f.installed = want

	return f.plan, nil
}

func (f *fakeService) Install(_ context.Context, want service.Settings, _ io.Writer) error {
	f.h.calls = append(f.h.calls, "Install")
	f.installed = want

	return f.installErr
}

func (f *fakeService) Uninstall(_ context.Context, purge bool) error {
	f.h.calls = append(f.h.calls, fmt.Sprintf("Uninstall(%t)", purge))

	return f.uninstallErr
}

func (f *fakeService) Start(context.Context) error {
	f.h.calls = append(f.h.calls, "Start")

	return f.startErr
}

func (f *fakeService) Stop(context.Context) error {
	f.h.calls = append(f.h.calls, "Stop")

	return nil
}

func (f *fakeService) Restart(context.Context) error {
	f.h.calls = append(f.h.calls, "Restart")

	return f.restartErr
}

func (f *fakeService) Status(context.Context) (service.Status, error) {
	f.h.calls = append(f.h.calls, "ServiceStatus")

	return f.status, f.statusErr
}

func (f *fakeService) Binary(context.Context) (string, error) {
	f.h.calls = append(f.h.calls, "Binary")

	return f.binary, f.binaryErr
}

func (f *fakeService) Logs(_ context.Context, w io.Writer, follow bool) error {
	f.h.calls = append(f.h.calls, "Logs")
	f.followed = follow
	_, err := io.WriteString(w, f.logs)

	return err
}

func (f *fakeService) ReadSettings(context.Context) (service.Settings, error) {
	f.h.calls = append(f.h.calls, "ReadSettings")

	return f.settings, f.readErr
}

func (f *fakeService) WriteSettings(_ context.Context, settings service.Settings) error {
	f.h.calls = append(f.h.calls, "WriteSettings")
	f.written = settings

	return f.writeErr
}

type fakeAdmin struct {
	h *harness

	status    admin.StatusResponse
	codes     []pairReply
	pairErr   error
	unpairErr error
}

func (f *fakeAdmin) Status(context.Context) (admin.StatusResponse, error) {
	f.h.calls = append(f.h.calls, "Status")

	return f.status, nil
}

func (f *fakeAdmin) PairCode(context.Context) (string, error) {
	f.h.calls = append(f.h.calls, "PairCode")

	if len(f.codes) == 0 {
		return "", admin.ErrNotPairing
	}

	reply := f.codes[0]
	f.codes = f.codes[1:]

	return reply.code, reply.err
}

func (f *fakeAdmin) Pair(context.Context) error {
	f.h.calls = append(f.h.calls, "Pair")

	return f.pairErr
}

func (f *fakeAdmin) Unpair(context.Context) error {
	f.h.calls = append(f.h.calls, "Unpair")

	return f.unpairErr
}

type harness struct {
	stdout, stderr bytes.Buffer
	calls          []string

	svc *fakeService
	adm *fakeAdmin

	dialErr error
	// dialPaths are the socket paths the last Dial was given.
	dialPaths []string

	answer bool
	askErr error
	asked  []string

	updateResult update.Result
	updateErr    error
	updateOpts   update.Options

	missingTools map[string]bool
	cloudErr     error
	probed       string

	cli *cli
}

func newHarness() *harness {
	h := &harness{
		answer:       true,
		missingTools: map[string]bool{},
	}

	h.svc = &fakeService{
		h: h,
		settings: service.Settings{
			Cloud:          "https://cloud.example/api/v1",
			Roots:          []string{"/media/a"},
			Name:           "Attic",
			RescanInterval: 30 * time.Minute,
		},
		status: service.Status{
			Running: true,
			PID:     4242,
			State:   "active",
		},
		plan:   "+ write the service",
		binary: "/usr/local/bin/watchools-worker",
	}
	h.adm = &fakeAdmin{
		h: h,
		status: admin.StatusResponse{
			Phase:    "paired",
			Name:     "Attic",
			Version:  "v1.2.0",
			Protocol: 1,
			Roots:    []string{"/media/a"},
			Folders:  3,
			Remote:   admin.Remote{State: admin.RemoteReady, Host: "attic.example.com"},
			LAN:      []string{"http://192.168.1.5:8737"},
		},
	}
	h.cli = &cli{
		ctx:    context.Background(),
		stdout: &h.stdout,
		stderr: &h.stderr,
		goos:   "linux",
		service: func() (service.Service, error) {
			return h.svc, nil
		},
		dial: func(_ context.Context, paths []string) (adminClient, error) {
			h.calls = append(h.calls, "Dial")
			h.dialPaths = paths

			if h.dialErr != nil {
				return nil, h.dialErr
			}

			return h.adm, nil
		},
		update: func(_ context.Context, opts update.Options) (update.Result, error) {
			h.calls = append(h.calls, "Update")
			h.updateOpts = opts

			return h.updateResult, h.updateErr
		},
		ask: func(prompt string) (bool, error) {
			h.asked = append(h.asked, prompt)

			return h.answer, h.askErr
		},
		lookPath: func(name string) (string, error) {
			if h.missingTools[name] {
				return "", errors.New("not found")
			}

			return "/usr/bin/" + name, nil
		},
		probeCloud: func(_ context.Context, url string) error {
			h.probed = url

			return h.cloudErr
		},
		pairWait: 250 * time.Millisecond,
		pairPoll: time.Millisecond,
		isRoot: func() bool {
			return true
		},
	}

	return h
}

func (h *harness) run(args ...string) int {
	return h.cli.dispatch(args)
}

func (h *harness) assertCalls(t *testing.T, want ...string) {
	t.Helper()

	if !reflect.DeepEqual(h.calls, want) {
		t.Fatalf("calls = %v, want %v", h.calls, want)
	}
}

func (h *harness) assertExit(t *testing.T, got, want int) {
	t.Helper()

	if got != want {
		t.Fatalf("exit code = %d, want %d\nstdout: %s\nstderr: %s", got, want, h.stdout.String(), h.stderr.String())
	}
}

func (h *harness) assertStderr(t *testing.T, want string) {
	t.Helper()

	if !strings.Contains(h.stderr.String(), want) {
		t.Fatalf("stderr = %q, want it to contain %q", h.stderr.String(), want)
	}
}

func (h *harness) assertStdout(t *testing.T, want string) {
	t.Helper()

	if !strings.Contains(h.stdout.String(), want) {
		t.Fatalf("stdout = %q, want it to contain %q", h.stdout.String(), want)
	}
}

func TestStatusJSONPrintsTheAdminAnswer(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("status", "--json"), exitOK)

	var got admin.StatusResponse
	if err := json.Unmarshal(h.stdout.Bytes(), &got); err != nil {
		t.Fatalf("stdout = %q is not JSON: %v", h.stdout.String(), err)
	}

	if !reflect.DeepEqual(got, h.adm.status) {
		t.Fatalf("status = %+v, want %+v", got, h.adm.status)
	}
}

func TestAdminFlagIsDialledFirst(t *testing.T) {
	for _, verb := range [][]string{
		{"status", "--admin", "/tmp/w/admin.sock"},
		{"pair", "--admin", "/tmp/w/admin.sock"},
		{"unpair", "--yes", "--admin", "/tmp/w/admin.sock"},
		{"doctor", "--admin", "/tmp/w/admin.sock"},
	} {
		h := newHarness()
		h.run(verb...)

		if len(h.dialPaths) == 0 || h.dialPaths[0] != "/tmp/w/admin.sock" {
			t.Fatalf("%s dialled %v, want /tmp/w/admin.sock first", verb[0], h.dialPaths)
		}
	}
}

func TestStatusPrintsASummary(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("status"), exitOK)

	for _, want := range []string{"paired", "Attic", "v1.2.0", "/media/a", "attic.example.com", "http://192.168.1.5:8737"} {
		h.assertStdout(t, want)
	}
}

func TestStatusWithNoWorkerSaysHowToStartIt(t *testing.T) {
	h := newHarness()
	h.dialErr = fmt.Errorf("no worker answers: %w", fs.ErrNotExist)

	h.assertExit(t, h.run("status"), exitFailure)
	h.assertStderr(t, "watchools-worker start")
	h.assertCalls(t, "Dial", "ServiceStatus")
	h.assertStderr(t, "service manager: active, pid 4242")
}

func TestStatusWithNoWorkerAndNoServiceSaysItIsNotInstalled(t *testing.T) {
	h := newHarness()
	h.dialErr = fmt.Errorf("no worker answers: %w", fs.ErrNotExist)
	h.svc.statusErr = service.ErrNotInstalled

	h.assertExit(t, h.run("status"), exitFailure)
	h.assertStderr(t, "service manager: not installed")
}

func TestStatusWithNoWorkerAndAStoppedServiceSaysSo(t *testing.T) {
	h := newHarness()
	h.dialErr = fmt.Errorf("no worker answers: %w", fs.ErrNotExist)
	h.svc.status = service.Status{State: "inactive"}

	h.assertExit(t, h.run("status"), exitFailure)
	h.assertStderr(t, "service manager: inactive\n")
}

func TestAdminSocketDeniedPrintsTheLoginHint(t *testing.T) {
	h := newHarness()
	h.dialErr = fmt.Errorf("/run/watchools-worker/admin.sock: dial unix: %w", syscall.EACCES)

	h.assertExit(t, h.run("status"), exitFailure)
	h.assertStderr(t, "log out and back in, or run with sudo")
}

func TestRootsListPrintsTheInstalledRoots(t *testing.T) {
	h := newHarness()
	h.svc.settings.Roots = []string{"/media/a", "/media/b"}

	h.assertExit(t, h.run("roots", "list"), exitOK)

	if h.stdout.String() != "/media/a\n/media/b\n" {
		t.Fatalf("stdout = %q", h.stdout.String())
	}
}

func TestRootsAddAppendsTheRootAndWritesOnce(t *testing.T) {
	h := newHarness()
	dir := t.TempDir()

	h.assertExit(t, h.run("roots", "add", dir), exitOK)

	// WriteSettings restarts the service itself, so no second Restart follows.
	h.assertCalls(t, "ReadSettings", "WriteSettings")

	want := service.Settings{
		Cloud:          "https://cloud.example/api/v1",
		Roots:          []string{"/media/a", dir},
		Name:           "Attic",
		RescanInterval: 30 * time.Minute,
	}
	if !reflect.DeepEqual(h.svc.written, want) {
		t.Fatalf("written = %+v, want %+v", h.svc.written, want)
	}
}

func TestRootsAddRejectsWhatIsNotAnExistingAbsoluteDirectory(t *testing.T) {
	file := filepath.Join(t.TempDir(), "movie.mkv")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	cases := map[string]string{
		"relative":  "relative",
		"missing":   filepath.Join(t.TempDir(), "nope"),
		"a file":    file,
		"empty arg": "",
	}

	for name, dir := range cases {
		h := newHarness()

		h.assertExit(t, h.run("roots", "add", dir), exitUsage)
		h.assertCalls(t)

		if h.stderr.Len() == 0 {
			t.Fatalf("%s: no message on stderr", name)
		}
	}
}

func TestRootsAddOfAKnownRootChangesNothing(t *testing.T) {
	h := newHarness()
	dir := t.TempDir()
	h.svc.settings.Roots = []string{dir}

	h.assertExit(t, h.run("roots", "add", dir), exitOK)
	h.assertCalls(t, "ReadSettings")
	h.assertStdout(t, "already")
}

func TestRootsRemoveDropsTheRoot(t *testing.T) {
	h := newHarness()
	h.svc.settings.Roots = []string{"/media/a", "/media/b"}

	h.assertExit(t, h.run("roots", "remove", "/media/a"), exitOK)
	h.assertCalls(t, "ReadSettings", "WriteSettings")

	if !reflect.DeepEqual(h.svc.written.Roots, []string{"/media/b"}) {
		t.Fatalf("roots = %v", h.svc.written.Roots)
	}
}

// aliasedDir is a directory, its symlink-free path as an install stores it,
// and a symlink to it.
func aliasedDir(t *testing.T) (resolved string, alias string) {
	t.Helper()

	real := t.TempDir()

	resolved, err := filepath.EvalSymlinks(real)
	if err != nil {
		t.Fatal(err)
	}

	alias = filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(real, alias); err != nil {
		t.Fatal(err)
	}

	return resolved, alias
}

func TestRootsRemoveMatchesTheStoredResolvedPath(t *testing.T) {
	resolved, alias := aliasedDir(t)

	h := newHarness()
	h.svc.settings.Roots = []string{"/media/a", resolved}

	h.assertExit(t, h.run("roots", "remove", alias), exitOK)
	h.assertCalls(t, "ReadSettings", "WriteSettings")

	if !reflect.DeepEqual(h.svc.written.Roots, []string{"/media/a"}) {
		t.Fatalf("roots = %v", h.svc.written.Roots)
	}
}

func TestRootsAddOfAnAliasOfAKnownRootChangesNothing(t *testing.T) {
	resolved, alias := aliasedDir(t)

	h := newHarness()
	h.svc.settings.Roots = []string{resolved}

	h.assertExit(t, h.run("roots", "add", alias), exitOK)
	h.assertCalls(t, "ReadSettings")
	h.assertStdout(t, "already")
}

func TestRootsRemoveOfAnUnknownRootFails(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("roots", "remove", "/media/zzz"), exitFailure)
	h.assertCalls(t, "ReadSettings")
	h.assertStderr(t, "not a root")
}

func TestRootsNeedsASubcommand(t *testing.T) {
	for _, args := range [][]string{{"roots"}, {"roots", "bogus"}, {"roots", "add"}, {"roots", "remove"}} {
		h := newHarness()

		h.assertExit(t, h.run(args...), exitUsage)
	}
}

func TestRootsWriteDeniedPrintsTheSudoForm(t *testing.T) {
	h := newHarness()
	dir := t.TempDir()
	h.svc.writeErr = fmt.Errorf("writing the unit needs root: %w", syscall.EACCES)

	h.assertExit(t, h.run("roots", "add", dir), exitFailure)
	h.assertStderr(t, "sudo watchools-worker roots add "+dir)
}

func TestWriteDeniedOnMacOSDoesNotSuggestSudo(t *testing.T) {
	h := newHarness()
	h.cli.goos = "darwin"
	h.svc.writeErr = fmt.Errorf("write the plist: %w", fs.ErrPermission)

	h.assertExit(t, h.run("roots", "add", t.TempDir()), exitFailure)

	if strings.Contains(h.stderr.String(), "sudo") {
		t.Fatalf("stderr = %q, want no sudo on macOS", h.stderr.String())
	}
}

func TestConfigGetPrintsTheInstalledValue(t *testing.T) {
	cases := map[string]string{
		"name":            "Attic\n",
		"rescan-interval": "30m0s\n",
		"cloud":           "https://cloud.example/api/v1\n",
		"relay-allow-lan": "false\n",
	}

	for key, want := range cases {
		h := newHarness()

		h.assertExit(t, h.run("config", "get", key), exitOK)

		if h.stdout.String() != want {
			t.Fatalf("config get %s = %q, want %q", key, h.stdout.String(), want)
		}
	}
}

func TestConfigSetRewritesOnlyThatKey(t *testing.T) {
	cases := map[string]struct {
		value string
		want  service.Settings
	}{
		"name": {"Den", service.Settings{
			Cloud: "https://cloud.example/api/v1", Roots: []string{"/media/a"}, Name: "Den", RescanInterval: 30 * time.Minute,
		}},
		"rescan-interval": {"1h", service.Settings{
			Cloud: "https://cloud.example/api/v1", Roots: []string{"/media/a"}, Name: "Attic", RescanInterval: time.Hour,
		}},
		"cloud": {"http://127.0.0.1:8191/api/v1", service.Settings{
			Cloud: "http://127.0.0.1:8191/api/v1", Roots: []string{"/media/a"}, Name: "Attic", RescanInterval: 30 * time.Minute,
		}},
		"relay-allow-lan": {"true", service.Settings{
			Cloud: "https://cloud.example/api/v1", Roots: []string{"/media/a"}, Name: "Attic", RescanInterval: 30 * time.Minute,
			RelayAllowLAN: true,
		}},
	}

	for key, tc := range cases {
		h := newHarness()

		h.assertExit(t, h.run("config", "set", key, tc.value), exitOK)
		h.assertCalls(t, "ReadSettings", "WriteSettings")

		if !reflect.DeepEqual(h.svc.written, tc.want) {
			t.Fatalf("config set %s: written = %+v, want %+v", key, h.svc.written, tc.want)
		}
	}
}

func TestTheRelayAllowLANEnvIsTheRunFlagDefault(t *testing.T) {
	cases := map[string]bool{
		"":      false,
		"true":  true,
		"false": false,
	}

	for value, want := range cases {
		t.Setenv(relayAllowLANEnv, value)

		got, err := boolEnv(relayAllowLANEnv)
		if err != nil || got != want {
			t.Fatalf("boolEnv(%q) = %t, %v; want %t", value, got, err, want)
		}
	}

	t.Setenv(relayAllowLANEnv, "maybe")

	if _, err := boolEnv(relayAllowLANEnv); err == nil {
		t.Fatal("boolEnv(maybe) = nil error, want one")
	}
}

func TestTheCORSOriginsEnvIsACommaList(t *testing.T) {
	t.Setenv(corsOriginsEnv, " http://localhost:5173, ,https://staging.example.test ")

	want := []string{
		"http://localhost:5173",
		"https://staging.example.test",
	}

	if got := listEnv(corsOriginsEnv); !slices.Equal(got, want) {
		t.Fatalf("listEnv = %q, want %q", got, want)
	}

	t.Setenv(corsOriginsEnv, "")

	if got := listEnv(corsOriginsEnv); len(got) != 0 {
		t.Fatalf("listEnv of an empty variable = %q, want none", got)
	}
}

func TestConfigSetRelayAllowLANFalseTurnsItOff(t *testing.T) {
	h := newHarness()
	h.svc.settings.RelayAllowLAN = true

	h.assertExit(t, h.run("config", "set", "relay-allow-lan", "false"), exitOK)

	if h.svc.written.RelayAllowLAN {
		t.Fatalf("written = %+v, want relay-allow-lan off", h.svc.written)
	}
}

func TestConfigRejectsBadInput(t *testing.T) {
	cases := [][]string{
		{"config"},
		{"config", "bogus"},
		{"config", "get"},
		{"config", "get", "bogus"},
		{"config", "set", "name"},
		{"config", "set", "bogus", "x"},
		{"config", "set", "rescan-interval", "soon"},
		{"config", "set", "rescan-interval", "-5m"},
		{"config", "set", "cloud", "not a url"},
		{"config", "set", "relay-allow-lan", "yes"},
		{"config", "set", "relay-allow-lan", "1"},
	}

	for _, args := range cases {
		h := newHarness()

		h.assertExit(t, h.run(args...), exitUsage)

		for _, call := range h.calls {
			if call == "WriteSettings" {
				t.Fatalf("%v wrote settings", args)
			}
		}
	}
}

func TestUnpairWithoutYesAndNoTerminalExitsWithUsage(t *testing.T) {
	h := newHarness()
	h.answer = false
	h.askErr = errNoTerminal

	h.assertExit(t, h.run("unpair"), exitUsage)
	h.assertStderr(t, "--yes")
	h.assertCalls(t)
}

func TestUnpairDeclinedChangesNothing(t *testing.T) {
	h := newHarness()
	h.answer = false

	h.assertExit(t, h.run("unpair"), exitFailure)
	h.assertCalls(t)
	h.assertStderr(t, "cancelled")
}

func TestUnpairYesSkipsTheQuestion(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("unpair", "--yes"), exitOK)
	h.assertCalls(t, "Dial", "Unpair")

	if len(h.asked) != 0 {
		t.Fatalf("asked %v, want no question under --yes", h.asked)
	}
}

func TestUnpairAskedAndConfirmed(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("unpair"), exitOK)
	h.assertCalls(t, "Dial", "Unpair")

	if len(h.asked) != 1 {
		t.Fatalf("asked %v, want one question", h.asked)
	}
}

func TestUnpairFailureIsReported(t *testing.T) {
	h := newHarness()
	h.adm.unpairErr = errors.New("admin /unpair: the cloud is unreachable")

	h.assertExit(t, h.run("unpair", "--yes"), exitFailure)
	h.assertStderr(t, "the cloud is unreachable")
}

func TestUninstallPurgeUnpairsBeforeRemovingTheState(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("uninstall", "--purge", "--yes"), exitOK)
	h.assertCalls(t, "Dial", "Status", "Unpair", "Uninstall(true)")
}

func TestUninstallPurgeSkipsUnpairWhenTheWorkerIsNotPaired(t *testing.T) {
	h := newHarness()
	h.adm.status.Phase = "dormant"

	h.assertExit(t, h.run("uninstall", "--purge", "--yes"), exitOK)
	h.assertCalls(t, "Dial", "Status", "Uninstall(true)")
}

func TestUninstallPurgeSkipsUnpairWhenNoWorkerRuns(t *testing.T) {
	h := newHarness()
	h.dialErr = fmt.Errorf("no worker answers: %w", fs.ErrNotExist)

	h.assertExit(t, h.run("uninstall", "--purge", "--yes"), exitOK)
	h.assertCalls(t, "Dial", "ServiceStatus", "Uninstall(true)")
	h.assertStderr(t, "stays in your Watchools account")
	h.assertStderr(t, "Settings > Workers")
}

func TestUninstallPurgeOfAWorkerThatIsNotInstalledDoesNotWarn(t *testing.T) {
	h := newHarness()
	h.dialErr = fmt.Errorf("no worker answers: %w", fs.ErrNotExist)
	h.svc.statusErr = service.ErrNotInstalled

	h.assertExit(t, h.run("uninstall", "--purge", "--yes"), exitOK)
	h.assertCalls(t, "Dial", "ServiceStatus", "Uninstall(true)")

	if strings.Contains(h.stderr.String(), "Settings > Workers") {
		t.Fatalf("stderr = %q, want no account warning", h.stderr.String())
	}
}

func TestUninstallPurgeAsAUserOnLinuxStopsBeforeDialling(t *testing.T) {
	h := newHarness()
	h.cli.isRoot = func() bool {
		return false
	}

	h.assertExit(t, h.run("uninstall", "--purge", "--yes"), exitFailure)
	h.assertCalls(t)
	h.assertStderr(t, "sudo watchools-worker uninstall --purge --yes")
}

func TestUninstallPurgeAsAUserOnMacOSGoesAhead(t *testing.T) {
	h := newHarness()
	h.cli.goos = "darwin"
	h.cli.isRoot = func() bool {
		return false
	}

	h.assertExit(t, h.run("uninstall", "--purge", "--yes"), exitOK)
	h.assertCalls(t, "Dial", "Status", "Unpair", "Uninstall(true)")
}

func TestUninstallPurgeStopsWhenTheSocketIsDenied(t *testing.T) {
	h := newHarness()
	h.dialErr = fmt.Errorf("dial: %w", syscall.EACCES)

	h.assertExit(t, h.run("uninstall", "--purge", "--yes"), exitFailure)
	h.assertCalls(t, "Dial")
	h.assertStderr(t, "log out and back in, or run with sudo")
}

func TestUninstallPurgeKeepsTheStateWhenUnpairFails(t *testing.T) {
	h := newHarness()
	h.adm.unpairErr = errors.New("cloud unreachable")

	h.assertExit(t, h.run("uninstall", "--purge", "--yes"), exitFailure)
	h.assertCalls(t, "Dial", "Status", "Unpair")
}

func TestUninstallWithoutPurgeNeverDials(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("uninstall", "--yes"), exitOK)
	h.assertCalls(t, "Uninstall(false)")
}

func TestUninstallAsksUnlessYes(t *testing.T) {
	h := newHarness()
	h.askErr = errNoTerminal

	h.assertExit(t, h.run("uninstall"), exitUsage)
	h.assertCalls(t)
}

func TestInstallPassesTheFlagsAsSettings(t *testing.T) {
	h := newHarness()

	code := h.run(
		"install", "--root", "/media/a", "--root", "/media/b", "--name", "Den",
		"--cloud", "http://127.0.0.1:8191/api/v1", "--upload-root", "/srv/uploads", "--yes",
	)

	h.assertExit(t, code, exitOK)
	h.assertCalls(t, "Plan", "Install")

	want := service.Settings{
		Cloud:      "http://127.0.0.1:8191/api/v1",
		Roots:      []string{"/media/a", "/media/b"},
		Name:       "Den",
		UploadRoot: "/srv/uploads",
	}
	if !reflect.DeepEqual(h.svc.installed, want) {
		t.Fatalf("installed = %+v, want %+v", h.svc.installed, want)
	}
}

func TestInstallRefusesARelativeUploadRoot(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("install", "--upload-root", "uploads", "--yes"), exitUsage)
	h.assertCalls(t)
}

func TestInstallShowsThePlanThenAsks(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("install", "--root", "/media/a"), exitOK)
	h.assertCalls(t, "Plan", "Install")
	h.assertStdout(t, "+ write the service")

	if len(h.asked) != 1 {
		t.Fatalf("asked %v, want one question", h.asked)
	}
}

func TestInstallDryRunOnlyPlans(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("install", "--dry-run", "--root", "/media/a"), exitOK)
	h.assertCalls(t, "Plan")
	h.assertStdout(t, "+ write the service")

	if len(h.asked) != 0 {
		t.Fatalf("asked %v, want no question on a dry run", h.asked)
	}
}

func TestInstallWithoutYesAndNoTerminalExitsWithUsage(t *testing.T) {
	h := newHarness()
	h.askErr = errNoTerminal

	h.assertExit(t, h.run("install", "--root", "/media/a"), exitUsage)
	h.assertCalls(t, "Plan")
	h.assertStderr(t, "--yes")
}

func TestInstallWithoutSystemdPrintsTheManualLine(t *testing.T) {
	h := newHarness()
	h.svc.installErr = fmt.Errorf("%w; run it by hand: watchools-worker run --root '/a'", service.ErrNoSystemd)

	h.assertExit(t, h.run("install", "--root", "/a", "--yes"), exitFailure)
	h.assertStderr(t, "run it by hand: watchools-worker run --root '/a'")
}

func TestInstallDeniedPrintsTheSudoForm(t *testing.T) {
	h := newHarness()
	h.svc.installErr = fmt.Errorf("installing needs root: %w", fs.ErrPermission)

	h.assertExit(t, h.run("install", "--root", "/a", "--yes"), exitFailure)
	h.assertStderr(t, "sudo watchools-worker install --root /a --yes")
}

func TestServiceVerbsCallTheService(t *testing.T) {
	cases := map[string]string{"start": "Start", "stop": "Stop", "restart": "Restart"}

	for verb, call := range cases {
		h := newHarness()

		h.assertExit(t, h.run(verb), exitOK)
		h.assertCalls(t, call)
	}
}

func TestServiceVerbOnAMissingInstallSaysSo(t *testing.T) {
	h := newHarness()
	h.svc.startErr = service.ErrNotInstalled

	h.assertExit(t, h.run("start"), exitFailure)
	h.assertStderr(t, "watchools-worker install")
}

func TestServiceVerbDeniedPrintsTheSudoForm(t *testing.T) {
	h := newHarness()
	h.svc.restartErr = fmt.Errorf("systemctl restart: %w", fs.ErrPermission)

	h.assertExit(t, h.run("restart"), exitFailure)
	h.assertStderr(t, "sudo watchools-worker restart")
}

func TestLogsCopiesTheLogAndPassesFollow(t *testing.T) {
	h := newHarness()
	h.svc.logs = "worker started\n"

	h.assertExit(t, h.run("logs"), exitOK)
	h.assertStdout(t, "worker started")

	if h.svc.followed {
		t.Fatal("logs followed without -f")
	}

	h = newHarness()

	h.assertExit(t, h.run("logs", "-f"), exitOK)

	if !h.svc.followed {
		t.Fatal("logs -f did not follow")
	}
}

func TestPairPrintsTheCodeOnceTheWorkerHasOne(t *testing.T) {
	h := newHarness()
	h.adm.status.Phase = "connecting"
	h.adm.codes = []pairReply{
		{err: admin.ErrNotPairing},
		{err: admin.ErrNotPairing},
		{code: "ABCD-EFGH"},
	}

	h.assertExit(t, h.run("pair"), exitOK)
	h.assertStdout(t, "ABCD-EFGH")
	h.assertStdout(t, "Add source > Watchools Server")

	if h.calls[1] != "Pair" {
		t.Fatalf("calls = %v, want Pair right after Dial", h.calls)
	}
}

func TestUsageNamesTheSourceInEnglish(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run(), exitUsage)
	h.assertStderr(t, "Add source > Watchools Server")
}

func TestPairSaysSoWhenTheWorkerIsAlreadyPaired(t *testing.T) {
	h := newHarness()

	h.assertExit(t, h.run("pair"), exitOK)
	h.assertStdout(t, "already paired")
}

func TestPairWithNoCodeYetSaysTheWorkerIsConnecting(t *testing.T) {
	h := newHarness()
	h.adm.status.Phase = "connecting"
	h.cli.pairWait = 20 * time.Millisecond

	h.assertExit(t, h.run("pair"), exitOK)
	h.assertStdout(t, "connecting")
}

func TestPairFailureIsReported(t *testing.T) {
	h := newHarness()
	h.adm.pairErr = errors.New("admin /pair: boom")

	h.assertExit(t, h.run("pair"), exitFailure)
	h.assertStderr(t, "boom")
}

func TestUpdateRestartsTheServiceAfterReplacingTheBinary(t *testing.T) {
	h := newHarness()
	h.updateResult = update.Result{From: "v1.0.0", To: "v1.1.0", Updated: true}

	h.assertExit(t, h.run("update"), exitOK)
	h.assertCalls(t, "Binary", "Update", "Restart")
	h.assertStdout(t, "v1.1.0")

	if h.updateOpts.Target != "/usr/local/bin/watchools-worker" {
		t.Fatalf("Target = %q, want the installed binary", h.updateOpts.Target)
	}
}

func TestUpdateWithoutAnInstalledServiceReplacesThisBinary(t *testing.T) {
	h := newHarness()
	h.svc.binaryErr = service.ErrNotInstalled
	h.updateResult = update.Result{From: "v1.0.0", To: "v1.1.0"}

	h.assertExit(t, h.run("update", "--check"), exitOK)
	h.assertCalls(t, "Binary", "Update")

	if h.updateOpts.Target != "" {
		t.Fatalf("Target = %q, want empty (this executable)", h.updateOpts.Target)
	}
}

func TestUpdateStopsWhenTheInstalledBinaryCannotBeRead(t *testing.T) {
	h := newHarness()
	h.svc.binaryErr = fmt.Errorf("read the plist: %w", fs.ErrPermission)

	h.assertExit(t, h.run("update"), exitFailure)
	h.assertCalls(t, "Binary")
}

func TestUpdateForwardsVersionAndCheck(t *testing.T) {
	h := newHarness()
	h.updateResult = update.Result{From: "v1.0.0", To: "v0.9.0"}

	h.assertExit(t, h.run("update", "--version", "v0.9.0", "--check"), exitOK)

	if h.updateOpts.Version != "v0.9.0" || !h.updateOpts.Check {
		t.Fatalf("options = %+v", h.updateOpts)
	}

	h.assertCalls(t, "Binary", "Update")
	h.assertStdout(t, "v0.9.0")
}

func TestUpdateWithNothingNewerSaysSo(t *testing.T) {
	h := newHarness()
	h.updateResult = update.Result{From: "v1.1.0", To: "v1.1.0"}
	h.updateErr = fmt.Errorf("%w: latest is v1.1.0", update.ErrNoNewer)

	h.assertExit(t, h.run("update"), exitOK)
	h.assertCalls(t, "Binary", "Update")
	h.assertStdout(t, "already on v1.1.0")
}

func TestUpdateRefusalsFailWithTheirMessage(t *testing.T) {
	for _, refusal := range []error{update.ErrDocker, update.ErrDevBuild, update.ErrChecksum} {
		h := newHarness()
		h.updateErr = refusal

		h.assertExit(t, h.run("update"), exitFailure)
		h.assertCalls(t, "Binary", "Update")
		h.assertStderr(t, refusal.Error())
	}
}

func TestUpdateWithoutAnInstalledServiceTellsYouToRestart(t *testing.T) {
	h := newHarness()
	h.updateResult = update.Result{From: "v1.0.0", To: "v1.1.0", Updated: true}
	h.svc.restartErr = service.ErrNotInstalled

	h.assertExit(t, h.run("update"), exitOK)
	h.assertStdout(t, "restart it yourself")
}

func TestDoctorPassesWhenEverythingWorks(t *testing.T) {
	h := newHarness()
	h.svc.settings.Roots = []string{t.TempDir()}

	h.assertExit(t, h.run("doctor"), exitOK)

	for _, want := range []string{"ffmpeg", "ffprobe", "cloudflared", "admin", "cloud", h.svc.settings.Roots[0]} {
		h.assertStdout(t, want)
	}

	if h.probed != "https://cloud.example/api/v1" {
		t.Fatalf("probed %q, want the installed cloud", h.probed)
	}
}

func TestDoctorWarnsAboutMissingToolsWithoutFailing(t *testing.T) {
	h := newHarness()
	h.svc.settings.Roots = []string{t.TempDir()}
	h.missingTools["cloudflared"] = true
	h.missingTools["ffmpeg"] = true

	h.assertExit(t, h.run("doctor"), exitOK)
	h.assertStdout(t, "warn")
	h.assertStdout(t, "cloudflared")
}

func TestDoctorFailsWhenTheAdminSocketIsDown(t *testing.T) {
	h := newHarness()
	h.svc.settings.Roots = []string{t.TempDir()}
	h.dialErr = fmt.Errorf("no worker answers: %w", fs.ErrNotExist)

	h.assertExit(t, h.run("doctor"), exitFailure)
	h.assertStdout(t, "FAIL")
	h.assertStdout(t, "admin")
}

func TestDoctorFailsWhenTheCloudIsUnreachable(t *testing.T) {
	h := newHarness()
	h.svc.settings.Roots = []string{t.TempDir()}
	h.cloudErr = errors.New("dial tcp: no route to host")

	h.assertExit(t, h.run("doctor"), exitFailure)
	h.assertStdout(t, "no route to host")
}

func TestDoctorFailsOnAnUnreadableRoot(t *testing.T) {
	h := newHarness()
	h.svc.settings.Roots = []string{filepath.Join(t.TempDir(), "gone")}

	h.assertExit(t, h.run("doctor"), exitFailure)
	h.assertStdout(t, "FAIL")
}

func TestDoctorOnWindowsSaysWhoMustReadAShare(t *testing.T) {
	h := newHarness()
	h.cli.goos = "windows"
	h.svc.settings.Roots = []string{filepath.Join(t.TempDir(), "gone")}

	h.assertExit(t, h.run("doctor"), exitFailure)
	h.assertStdout(t, "computer account")
	h.assertStdout(t, "Everyone")

	h = newHarness()
	h.svc.settings.Roots = []string{filepath.Join(t.TempDir(), "gone")}

	h.assertExit(t, h.run("doctor"), exitFailure)

	if strings.Contains(h.stdout.String(), "computer account") {
		t.Fatalf("stdout = %q, want the share hint on Windows only", h.stdout.String())
	}
}

func TestDoctorFallsBackToTheRunningWorkersRoots(t *testing.T) {
	t.Setenv("WATCHOOLS_CLOUD", "")

	h := newHarness()
	h.svc.readErr = service.ErrNotInstalled
	h.adm.status.Roots = []string{t.TempDir()}

	h.assertExit(t, h.run("doctor"), exitOK)
	h.assertStdout(t, h.adm.status.Roots[0])

	if h.probed != "https://api.watchools.com/api/v1" {
		t.Fatalf("probed %q, want the default cloud", h.probed)
	}
}
