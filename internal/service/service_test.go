package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// fakeFile is one file the fake runner holds.
type fakeFile struct {
	data string
	mode fs.FileMode
}

// fakeRunner records every command and file operation in order and keeps
// files in memory, so no test touches launchctl, systemctl or /etc.
type fakeRunner struct {
	calls   []string
	files   map[string]fakeFile
	dirs    map[string]bool
	exits   map[string]int
	outputs map[string]string
	// links maps a symlink to its target.
	links    map[string]string
	writeErr error
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{
		files:   map[string]fakeFile{},
		dirs:    map[string]bool{},
		exits:   map[string]int{},
		outputs: map[string]string{},
		links:   map[string]string{},
	}
}

func (f *fakeRunner) Symlink(target, link string) error {
	f.calls = append(f.calls, "symlink "+target+" "+link)
	f.links[link] = target

	return nil
}

// Readlink answers as os.Readlink does: a plain file is no link.
func (f *fakeRunner) Readlink(path string) (string, error) {
	if target, ok := f.links[path]; ok {
		return target, nil
	}

	if _, ok := f.files[path]; ok {
		return "", &fs.PathError{Op: "readlink", Path: path, Err: errors.New("invalid argument")}
	}

	return "", &fs.PathError{Op: "readlink", Path: path, Err: fs.ErrNotExist}
}

func (f *fakeRunner) Run(_ context.Context, name string, args ...string) (Result, error) {
	line := strings.Join(append([]string{name}, args...), " ")
	f.calls = append(f.calls, "run "+line)

	return Result{
		Output:   []byte(f.outputs[line]),
		ExitCode: f.exits[line],
	}, nil
}

func (f *fakeRunner) Stream(_ context.Context, w io.Writer, name string, args ...string) error {
	line := strings.Join(append([]string{name}, args...), " ")
	f.calls = append(f.calls, "stream "+line)
	_, err := io.WriteString(w, f.outputs[line])

	return err
}

func (f *fakeRunner) ReadFile(path string) ([]byte, error) {
	file, ok := f.files[path]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: path, Err: fs.ErrNotExist}
	}

	return []byte(file.data), nil
}

func (f *fakeRunner) WriteFile(path string, data []byte, mode fs.FileMode) error {
	f.calls = append(f.calls, fmt.Sprintf("write %s %#o", path, mode))

	if f.writeErr != nil {
		return &fs.PathError{Op: "open", Path: path, Err: f.writeErr}
	}

	f.files[path] = fakeFile{data: string(data), mode: mode}

	return nil
}

func (f *fakeRunner) CopyFile(src, dst string, mode fs.FileMode) error {
	f.calls = append(f.calls, fmt.Sprintf("copy %s %s %#o", src, dst, mode))
	f.files[dst] = fakeFile{data: "binary", mode: mode}

	return nil
}

func (f *fakeRunner) MkdirAll(path string, _ fs.FileMode) error {
	f.calls = append(f.calls, "mkdir "+path)
	f.dirs[path] = true

	return nil
}

func (f *fakeRunner) RemoveAll(path string) error {
	f.calls = append(f.calls, "remove "+path)
	delete(f.files, path)
	delete(f.dirs, path)
	delete(f.links, path)

	return nil
}

func (f *fakeRunner) Stat(path string) (fs.FileInfo, error) {
	if _, ok := f.files[path]; ok {
		return nil, nil
	}

	if f.dirs[path] {
		return nil, nil
	}

	return nil, &fs.PathError{Op: "stat", Path: path, Err: fs.ErrNotExist}
}

// index is the position of the first call equal to want, or -1.
func (f *fakeRunner) index(want string) int {
	return slices.Index(f.calls, want)
}

func linuxHost() host {
	return host{
		uid:        0,
		home:       "/root",
		executable: "/tmp/download/watchools-worker",
		sudoUser:   "owner",
		userExists: func(string) (bool, error) {
			return false, nil
		},
		groupExists: groupsOf("render"),
		hasTool: func(string) bool {
			return true
		},
		systemd: true,
	}
}

func darwinHost() host {
	return host{
		uid:        501,
		home:       "/Users/owner",
		executable: "/tmp/download/watchools-worker",
		hasTool: func(string) bool {
			return true
		},
		writable: func(string) bool {
			return false
		},
	}
}

const (
	darwinLink       = "/usr/local/bin/watchools-worker"
	darwinBinary     = "/Users/owner/.watchools-worker/bin/watchools-worker"
	darwinPlistPath  = "/Users/owner/Library/LaunchAgents/com.watchools.worker.plist"
	darwinNoAgentRun = "launchctl print gui/501/com.watchools.worker"
)

func TestDarwinInstallLinksTheBinaryIntoUsrLocalBin(t *testing.T) {
	runner := newFakeRunner()
	runner.exits[darwinNoAgentRun] = 113

	h := darwinHost()
	h.writable = func(dir string) bool {
		return dir == "/usr/local/bin"
	}

	var log strings.Builder
	if err := newLaunchd(runner, h).Install(context.Background(), Settings{}, &log); err != nil {
		t.Fatalf("Install: %v", err)
	}

	link := runner.index("symlink " + darwinBinary + " " + darwinLink)
	copied := runner.index("copy /tmp/download/watchools-worker " + darwinBinary + " 0755")

	if link < 0 || link < copied {
		t.Errorf("no link after the copy:\n%s", strings.Join(runner.calls, "\n"))
	}

	if strings.Contains(log.String(), "export PATH") {
		t.Errorf("a linked install printed the PATH hint:\n%s", log.String())
	}
}

func TestDarwinInstallWithoutAWritableUsrLocalBinPrintsThePathHint(t *testing.T) {
	runner := newFakeRunner()
	runner.exits[darwinNoAgentRun] = 113

	var log strings.Builder
	if err := newLaunchd(runner, darwinHost()).Install(context.Background(), Settings{}, &log); err != nil {
		t.Fatalf("Install: %v", err)
	}

	for _, call := range runner.calls {
		if strings.HasPrefix(call, "symlink") {
			t.Errorf("unexpected %q", call)
		}
	}

	if !strings.Contains(log.String(), `export PATH="$HOME/.watchools-worker/bin:$PATH"`) {
		t.Errorf("log has no PATH hint:\n%s", log.String())
	}
}

func TestDarwinInstallLeavesAForeignUsrLocalBinEntryAlone(t *testing.T) {
	runner := newFakeRunner()
	runner.exits[darwinNoAgentRun] = 113
	runner.files[darwinLink] = fakeFile{data: "someone else's binary"}

	h := darwinHost()
	h.writable = func(string) bool {
		return true
	}

	var log strings.Builder
	if err := newLaunchd(runner, h).Install(context.Background(), Settings{}, &log); err != nil {
		t.Fatalf("Install: %v", err)
	}

	for _, call := range runner.calls {
		if strings.HasPrefix(call, "symlink") || call == "remove "+darwinLink {
			t.Errorf("unexpected %q", call)
		}
	}

	if !strings.Contains(log.String(), "export PATH") {
		t.Errorf("log has no PATH hint:\n%s", log.String())
	}
}

func TestDarwinUninstallRemovesOnlyItsOwnLink(t *testing.T) {
	runner := newFakeRunner()
	runner.exits[darwinNoAgentRun] = 113
	runner.links[darwinLink] = darwinBinary

	if err := newLaunchd(runner, darwinHost()).Uninstall(context.Background(), false); err != nil {
		t.Fatalf("Uninstall: %v", err)
	}

	if runner.index("remove "+darwinLink) < 0 {
		t.Errorf("our link was kept:\n%s", strings.Join(runner.calls, "\n"))
	}

	runner = newFakeRunner()
	runner.exits[darwinNoAgentRun] = 113
	runner.links[darwinLink] = "/opt/homebrew/Cellar/watchools-worker/bin/watchools-worker"

	if err := newLaunchd(runner, darwinHost()).Uninstall(context.Background(), false); err != nil {
		t.Fatalf("Uninstall: %v", err)
	}

	if runner.index("remove "+darwinLink) >= 0 {
		t.Errorf("a foreign link was removed:\n%s", strings.Join(runner.calls, "\n"))
	}
}

// ownersPlist is an installed agent the owner edited by hand: a remote URL
// flag and a tunnel token in the environment.
func ownersPlist(paths darwinPaths) string {
	return renderPlist(paths, sampleSettings(), agentExtras{
		args: []string{
			"--remote-url",
			"https://media.example.com",
			"--advertise",
			"192.168.1.5:8737",
		},
		env: []envVar{
			{key: "WATCHOOLS_WORKER_TUNNEL_TOKEN", value: "invented-token"},
		},
	})
}

func assertOwnersAdditionsKept(t *testing.T, plist string) {
	t.Helper()

	agent, err := parsePlist([]byte(plist))
	if err != nil {
		t.Fatalf("parsePlist: %v", err)
	}

	if extra := extraRunArgs(agent.args[1:]); !slices.Equal(extra, []string{
		"--remote-url",
		"https://media.example.com",
		"--advertise",
		"192.168.1.5:8737",
	}) {
		t.Errorf("extra flags = %q", extra)
	}

	if !slices.Contains(agent.env, envVar{key: "WATCHOOLS_WORKER_TUNNEL_TOKEN", value: "invented-token"}) {
		t.Errorf("the tunnel token was dropped: %+v", agent.env)
	}

	if !slices.Contains(agent.env, envVar{key: "PATH", value: agentPath}) {
		t.Errorf("PATH was dropped: %+v", agent.env)
	}
}

func TestDarwinInstallKeepsTheOwnersFlagsAndEnvironmentAndMasksThemInThePlan(t *testing.T) {
	runner := newFakeRunner()
	service := newLaunchd(runner, darwinHost())
	runner.files[darwinPlistPath] = fakeFile{data: ownersPlist(service.paths)}

	plan, err := service.Plan(context.Background(), Settings{})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}

	if strings.Contains(plan, "invented-token") {
		t.Errorf("Plan printed the tunnel token:\n%s", plan)
	}

	if !strings.Contains(plan, "WATCHOOLS_WORKER_TUNNEL_TOKEN") || !strings.Contains(plan, "--remote-url") {
		t.Errorf("Plan hides what it keeps:\n%s", plan)
	}

	runner.exits[darwinNoAgentRun] = 113

	if err := service.Install(context.Background(), Settings{Name: "Den"}, io.Discard); err != nil {
		t.Fatalf("Install: %v", err)
	}

	assertOwnersAdditionsKept(t, runner.files[darwinPlistPath].data)
}

func TestDarwinWriteSettingsKeepsTheOwnersFlagsAndEnvironment(t *testing.T) {
	runner := newFakeRunner()
	runner.exits[darwinNoAgentRun] = 113
	service := newLaunchd(runner, darwinHost())
	runner.files[darwinPlistPath] = fakeFile{data: ownersPlist(service.paths)}

	settings := sampleSettings()
	settings.Name = "Den"

	if err := service.WriteSettings(context.Background(), settings); err != nil {
		t.Fatalf("WriteSettings: %v", err)
	}

	assertOwnersAdditionsKept(t, runner.files[darwinPlistPath].data)

	got, err := service.ReadSettings(context.Background())
	if err != nil {
		t.Fatalf("ReadSettings: %v", err)
	}

	if got.Name != "Den" {
		t.Errorf("Name = %q, want Den", got.Name)
	}
}

func TestBinaryIsTheInstalledProgram(t *testing.T) {
	ctx := context.Background()

	runner := newFakeRunner()
	darwin := newLaunchd(runner, darwinHost())

	if _, err := darwin.Binary(ctx); !errors.Is(err, ErrNotInstalled) {
		t.Errorf("darwin Binary without a plist = %v, want ErrNotInstalled", err)
	}

	runner.files[darwinPlistPath] = fakeFile{data: renderPlist(darwin.paths, sampleSettings(), agentExtras{})}

	if got, err := darwin.Binary(ctx); err != nil || got != darwinBinary {
		t.Errorf("darwin Binary = %q, %v, want %q", got, err, darwinBinary)
	}

	runner = newFakeRunner()
	linux := newSystemd(runner, linuxHost())

	if _, err := linux.Binary(ctx); !errors.Is(err, ErrNotInstalled) {
		t.Errorf("linux Binary without a binary = %v, want ErrNotInstalled", err)
	}

	runner.files[linuxBinary] = fakeFile{data: "binary"}

	if got, err := linux.Binary(ctx); err != nil || got != linuxBinary {
		t.Errorf("linux Binary = %q, %v, want %q", got, err, linuxBinary)
	}
}

func TestResolveRootFollowsASymlinkedDirectory(t *testing.T) {
	real := t.TempDir()

	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(real, alias); err != nil {
		t.Fatal(err)
	}

	want, err := filepath.EvalSymlinks(real)
	if err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{
		alias,
		real,
		alias + "/",
	} {
		got, err := ResolveRoot(path)
		if err != nil || got != want {
			t.Errorf("ResolveRoot(%q) = %q, %v, want %q", path, got, err, want)
		}
	}

	missing := filepath.Join(real, "not-yet")
	if got, err := ResolveRoot(missing); err != nil || got != missing {
		t.Errorf("ResolveRoot(%q) = %q, %v, want it as given", missing, got, err)
	}
}

func TestLinuxInstallAddsTheSudoUserAndCopiesTheBinaryBeforeStarting(t *testing.T) {
	runner := newFakeRunner()
	service := newSystemd(runner, linuxHost())

	if err := service.Install(context.Background(), Settings{}, io.Discard); err != nil {
		t.Fatalf("Install: %v", err)
	}

	useradd := runner.index(
		"run useradd --system --user-group --no-create-home --shell /usr/sbin/nologin watchools-worker",
	)
	usermod := runner.index("run usermod -aG watchools-worker owner")
	copied := runner.index("copy /tmp/download/watchools-worker /usr/local/bin/watchools-worker 0755")
	env := runner.index("write /etc/watchools-worker.env 0600")
	unit := runner.index("write /etc/systemd/system/watchools-worker.service 0644")
	dropIn := runner.index("write /etc/systemd/system/watchools-worker.service.d/roots.conf 0644")
	reload := runner.index("run systemctl daemon-reload")
	enable := runner.index("run systemctl enable --now watchools-worker")

	for name, at := range map[string]int{
		"useradd": useradd,
		"usermod": usermod,
		"copy":    copied,
		"env":     env,
		"unit":    unit,
		"drop-in": dropIn,
		"reload":  reload,
		"enable":  enable,
	} {
		if at < 0 {
			t.Errorf("%s never ran; calls:\n%s", name, strings.Join(runner.calls, "\n"))
		}
	}

	if !(useradd < usermod && usermod < copied && copied < env && unit < reload && dropIn < reload &&
		reload < enable) {
		t.Errorf("calls out of order:\n%s", strings.Join(runner.calls, "\n"))
	}

	if runner.index("mkdir /srv/media") < 0 {
		t.Errorf("the default root was not created; calls:\n%s", strings.Join(runner.calls, "\n"))
	}

	if mode := runner.files[linuxEnvFile].mode; mode != 0o600 {
		t.Errorf("env file mode = %#o, want 0600", mode)
	}

	got, err := service.ReadSettings(context.Background())
	if err != nil {
		t.Fatalf("ReadSettings: %v", err)
	}

	want := Settings{
		Cloud: DefaultCloud,
		Roots: []string{
			"/srv/media",
		},
		RescanInterval: DefaultRescanInterval,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("ReadSettings = %+v, want %+v", got, want)
	}
}

func TestLinuxInstallStopsARunningServiceAndKeepsTheInstalledSettings(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxEnvFile] = fakeFile{
		data: "WATCHOOLS_CLOUD=https://api.example.test/api/v1\n" +
			"WATCHOOLS_WORKER_ROOTS=\"/mnt/movies:/mnt/tv\"\n" +
			"WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token\n",
		mode: 0o600,
	}

	h := linuxHost()
	h.userExists = func(string) (bool, error) {
		return true, nil
	}
	h.groupExists = groupsOf("watchools-worker")
	h.sudoUser = "root"

	service := newSystemd(runner, h)

	var log strings.Builder
	if err := service.Install(context.Background(), Settings{Name: "Den"}, &log); err != nil {
		t.Fatalf("Install: %v", err)
	}

	stop := runner.index("run systemctl stop watchools-worker")
	copied := runner.index("copy /tmp/download/watchools-worker /usr/local/bin/watchools-worker 0755")

	if stop < 0 || stop > copied {
		t.Errorf("the running service was not stopped before the copy:\n%s", strings.Join(runner.calls, "\n"))
	}

	for _, call := range runner.calls {
		if strings.HasPrefix(call, "run useradd") || strings.HasPrefix(call, "run usermod") ||
			strings.HasPrefix(call, "mkdir /srv/media") {
			t.Errorf("unexpected %q", call)
		}
	}

	env := runner.files[linuxEnvFile].data
	for _, line := range []string{
		`WATCHOOLS_CLOUD="https://api.example.test/api/v1"`,
		`WATCHOOLS_WORKER_ROOTS="/mnt/movies:/mnt/tv"`,
		`WATCHOOLS_WORKER_NAME="Den"`,
		"WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token",
	} {
		if !slices.Contains(strings.Split(env, "\n"), line) {
			t.Errorf("env file lacks %q:\n%s", line, env)
		}
	}

	if !strings.Contains(log.String(), "Keeping the installed root: /mnt/tv") {
		t.Errorf("log does not say the roots were kept:\n%s", log.String())
	}
}

func TestLinuxInstallReplacesTheWholeRootListWhenRootsAreGiven(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxEnvFile] = fakeFile{data: "WATCHOOLS_WORKER_ROOTS=\"/mnt/movies:/mnt/tv\"\n"}

	service := newSystemd(runner, linuxHost())
	want := Settings{
		Roots: []string{
			"/mnt/music",
		},
	}

	if err := service.Install(context.Background(), want, io.Discard); err != nil {
		t.Fatalf("Install: %v", err)
	}

	got, err := service.ReadSettings(context.Background())
	if err != nil {
		t.Fatalf("ReadSettings: %v", err)
	}

	if !slices.Equal(got.Roots, want.Roots) {
		t.Errorf("roots = %q, want %q", got.Roots, want.Roots)
	}

	if dropIn := runner.files[linuxDropInFile].data; strings.Contains(dropIn, "/mnt/tv") {
		t.Errorf("drop-in kept an old root:\n%s", dropIn)
	}
}

func TestLinuxInstallNeedsRoot(t *testing.T) {
	h := linuxHost()
	h.uid = 1000
	runner := newFakeRunner()

	err := newSystemd(runner, h).Install(context.Background(), Settings{}, io.Discard)
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("Install as a user = %v, want fs.ErrPermission", err)
	}

	if len(runner.calls) > 0 {
		t.Errorf("a refused install still ran %q", runner.calls)
	}
}

func TestLinuxPlanChangesNothingAndNeverPrintsTheForeignEnvLines(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxEnvFile] = fakeFile{data: "WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token\n"}

	plan, err := newSystemd(runner, linuxHost()).Plan(context.Background(), Settings{})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}

	for _, call := range runner.calls {
		if !strings.HasPrefix(call, "run systemctl is-active") {
			t.Errorf("Plan ran %q", call)
		}
	}

	if strings.Contains(plan, "invented-token") {
		t.Errorf("Plan printed the tunnel token:\n%s", plan)
	}

	for _, fragment := range []string{
		"+ usermod -aG watchools-worker owner",
		"+ copy /tmp/download/watchools-worker to /usr/local/bin/watchools-worker",
		"+ write /etc/watchools-worker.env (mode 0600)",
		"    1 other line kept",
		"    RuntimeDirectory=watchools-worker",
		"+ systemctl enable --now watchools-worker",
	} {
		if !strings.Contains(plan, fragment) {
			t.Errorf("Plan lacks %q:\n%s", fragment, plan)
		}
	}
}

func TestLinuxInstallWithoutSystemdPlacesTheBinaryAndSaysSo(t *testing.T) {
	h := linuxHost()
	h.systemd = false
	runner := newFakeRunner()

	err := newSystemd(runner, h).Install(context.Background(), Settings{}, io.Discard)
	if !errors.Is(err, ErrNoSystemd) {
		t.Fatalf("Install = %v, want ErrNoSystemd", err)
	}

	if runner.index("copy /tmp/download/watchools-worker /usr/local/bin/watchools-worker 0755") < 0 {
		t.Errorf("the binary was not placed:\n%s", strings.Join(runner.calls, "\n"))
	}

	if !strings.Contains(err.Error(), "/usr/local/bin/watchools-worker run --cloud") {
		t.Errorf("error %q has no manual run line", err)
	}
}

func TestLinuxWriteSettingsRewritesTheEnvAndDropInAndRestarts(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxEnvFile] = fakeFile{data: "WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token\n"}
	service := newSystemd(runner, linuxHost())

	settings := sampleSettings()
	if err := service.WriteSettings(context.Background(), settings); err != nil {
		t.Fatalf("WriteSettings: %v", err)
	}

	if runner.index("run systemctl restart watchools-worker") < runner.index("write "+linuxDropInFile+" 0644") {
		t.Errorf("no restart after the rewrite:\n%s", strings.Join(runner.calls, "\n"))
	}

	got, err := service.ReadSettings(context.Background())
	if err != nil {
		t.Fatalf("ReadSettings: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("ReadSettings = %+v, want %+v", got, settings)
	}

	if !strings.Contains(runner.files[linuxEnvFile].data, "WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token") {
		t.Errorf("the tunnel token line was dropped")
	}
}

func TestLinuxWriteSettingsMakesTheUploadRootWritableAndReadsItBack(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxEnvFile] = fakeFile{data: ""}
	service := newSystemd(runner, linuxHost())

	settings := sampleSettings()
	settings.UploadRoot = "/srv/uploads"
	if err := service.WriteSettings(context.Background(), settings); err != nil {
		t.Fatalf("WriteSettings: %v", err)
	}

	if dropIn := runner.files[linuxDropInFile].data; !strings.Contains(dropIn, `ReadWritePaths="-/srv/uploads"`) {
		t.Errorf("drop-in lacks the writable upload root:\n%s", dropIn)
	}

	got, err := service.ReadSettings(context.Background())
	if err != nil {
		t.Fatalf("ReadSettings: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("ReadSettings = %+v, want %+v", got, settings)
	}

	settings.UploadRoot = "/srv/up\nloads"
	if err := service.WriteSettings(context.Background(), settings); err == nil {
		t.Errorf("WriteSettings took an upload root with a newline")
	}
}

func TestLinuxWriteSettingsKeepsAPermissionErrorVisible(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxEnvFile] = fakeFile{data: ""}
	runner.writeErr = fs.ErrPermission

	err := newSystemd(runner, linuxHost()).WriteSettings(context.Background(), sampleSettings())
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("WriteSettings = %v, want fs.ErrPermission", err)
	}
}

func TestLinuxVerbsOnAMissingInstallAreErrNotInstalled(t *testing.T) {
	service := newSystemd(newFakeRunner(), linuxHost())
	ctx := context.Background()

	for name, err := range map[string]error{
		"start":    service.Start(ctx),
		"settings": service.WriteSettings(ctx, sampleSettings()),
		"logs":     service.Logs(ctx, io.Discard, false),
	} {
		if !errors.Is(err, ErrNotInstalled) {
			t.Errorf("%s = %v, want ErrNotInstalled", name, err)
		}
	}

	if _, err := service.ReadSettings(ctx); !errors.Is(err, ErrNotInstalled) {
		t.Errorf("ReadSettings = %v, want ErrNotInstalled", err)
	}
}

func TestLinuxStatusReadsTheActiveStateAndPID(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxUnitFile] = fakeFile{data: "[Unit]\n"}
	runner.outputs["systemctl show watchools-worker --property=ActiveState --property=MainPID"] =
		"ActiveState=active\nMainPID=4242\n"

	status, err := newSystemd(runner, linuxHost()).Status(context.Background())
	if err != nil {
		t.Fatalf("Status: %v", err)
	}

	want := Status{
		Running: true,
		PID:     4242,
		State:   "active",
	}

	if status != want {
		t.Errorf("Status = %+v, want %+v", status, want)
	}
}

func TestLinuxLogsFollowTheJournal(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxUnitFile] = fakeFile{data: "[Unit]\n"}

	if err := newSystemd(runner, linuxHost()).Logs(context.Background(), io.Discard, true); err != nil {
		t.Fatalf("Logs: %v", err)
	}

	want := "stream journalctl --unit watchools-worker --no-pager --lines 200 --follow"
	if runner.index(want) < 0 {
		t.Errorf("calls = %q, want %q", runner.calls, want)
	}
}

func TestLinuxPurgeRemovesTheStateAndTheAccount(t *testing.T) {
	runner := newFakeRunner()
	runner.files[linuxUnitFile] = fakeFile{data: "[Unit]\n"}

	h := linuxHost()
	h.userExists = func(string) (bool, error) {
		return true, nil
	}

	if err := newSystemd(runner, h).Uninstall(context.Background(), true); err != nil {
		t.Fatalf("Uninstall: %v", err)
	}

	for _, want := range []string{
		"run systemctl disable --now watchools-worker",
		"remove " + linuxUnitFile,
		"remove " + linuxDropInDir,
		"remove " + linuxEnvFile,
		"remove " + linuxBinary,
		"remove " + linuxStateDir,
		"run userdel watchools-worker",
	} {
		if runner.index(want) < 0 {
			t.Errorf("Uninstall never ran %q:\n%s", want, strings.Join(runner.calls, "\n"))
		}
	}
}

func TestLinuxUninstallKeepsTheStateWithoutPurge(t *testing.T) {
	runner := newFakeRunner()

	if err := newSystemd(runner, linuxHost()).Uninstall(context.Background(), false); err != nil {
		t.Fatalf("Uninstall: %v", err)
	}

	for _, call := range runner.calls {
		if call == "remove "+linuxStateDir || strings.HasPrefix(call, "run userdel") {
			t.Errorf("Uninstall without purge ran %q", call)
		}
	}
}

func TestDarwinInstallRefusesWithoutAGUISession(t *testing.T) {
	runner := newFakeRunner()
	runner.exits["launchctl print gui/501"] = 113

	err := newLaunchd(runner, darwinHost()).Install(context.Background(), Settings{}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "GUI login session") {
		t.Fatalf("Install = %v, want the GUI session refusal", err)
	}

	if len(runner.calls) != 1 {
		t.Errorf("a refused install still ran %q", runner.calls[1:])
	}
}

func TestDarwinInstallStopsCopiesWritesAndBootstraps(t *testing.T) {
	runner := newFakeRunner()
	runner.exits["launchctl print gui/501/com.watchools.worker"] = 113
	service := newLaunchd(runner, darwinHost())

	if err := service.Install(context.Background(), Settings{Name: "Studio"}, io.Discard); err != nil {
		t.Fatalf("Install: %v", err)
	}

	plist := "/Users/owner/Library/LaunchAgents/com.watchools.worker.plist"
	steps := []int{
		runner.index("mkdir /Users/owner/Movies"),
		runner.index("run launchctl bootout gui/501/com.watchools.worker"),
		runner.index("copy /tmp/download/watchools-worker /Users/owner/.watchools-worker/bin/watchools-worker 0755"),
		runner.index("write " + plist + " 0644"),
		runner.index("run plutil -lint -s " + plist),
		runner.index("run launchctl bootstrap gui/501 " + plist),
	}

	if slices.Contains(steps, -1) || !slices.IsSorted(steps) {
		t.Errorf("steps %v out of order:\n%s", steps, strings.Join(runner.calls, "\n"))
	}

	got, err := service.ReadSettings(context.Background())
	if err != nil {
		t.Fatalf("ReadSettings: %v", err)
	}

	want := Settings{
		Cloud: DefaultCloud,
		Roots: []string{
			"/Users/owner/Movies",
		},
		Name:           "Studio",
		RescanInterval: DefaultRescanInterval,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("ReadSettings = %+v, want %+v", got, want)
	}
}

func TestDarwinWriteSettingsRewritesThePlistAndReloads(t *testing.T) {
	runner := newFakeRunner()
	runner.exits["launchctl print gui/501/com.watchools.worker"] = 113
	service := newLaunchd(runner, darwinHost())
	plist := "/Users/owner/Library/LaunchAgents/com.watchools.worker.plist"
	runner.files[plist] = fakeFile{data: renderPlist(service.paths, Settings{Cloud: DefaultCloud}, agentExtras{})}

	settings := sampleSettings()
	settings.RescanInterval = 0

	if err := service.WriteSettings(context.Background(), settings); err != nil {
		t.Fatalf("WriteSettings: %v", err)
	}

	write := runner.index("write " + plist + " 0644")
	bootout := runner.index("run launchctl bootout gui/501/com.watchools.worker")
	bootstrap := runner.index("run launchctl bootstrap gui/501 " + plist)

	if write < 0 || !(write < bootout && bootout < bootstrap) {
		t.Errorf("no reload after the rewrite:\n%s", strings.Join(runner.calls, "\n"))
	}

	got, err := service.ReadSettings(context.Background())
	if err != nil {
		t.Fatalf("ReadSettings: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("ReadSettings = %+v, want %+v", got, settings)
	}
}

func TestDarwinStatusParsesLaunchctlPrint(t *testing.T) {
	runner := newFakeRunner()
	service := newLaunchd(runner, darwinHost())
	runner.files[service.paths.plist] = fakeFile{data: "<plist/>"}
	runner.outputs["launchctl print gui/501/com.watchools.worker"] = "gui/501/com.watchools.worker = {\n" +
		"\tactive count = 1\n\tstate = running\n\tpid = 777\n}\n"

	status, err := service.Status(context.Background())
	if err != nil {
		t.Fatalf("Status: %v", err)
	}

	want := Status{
		Running: true,
		PID:     777,
		State:   "running",
	}

	if status != want {
		t.Errorf("Status = %+v, want %+v", status, want)
	}
}

func TestDarwinUninstallPurgeRemovesTheState(t *testing.T) {
	runner := newFakeRunner()
	runner.exits["launchctl print gui/501/com.watchools.worker"] = 113

	if err := newLaunchd(runner, darwinHost()).Uninstall(context.Background(), true); err != nil {
		t.Fatalf("Uninstall: %v", err)
	}

	for _, want := range []string{
		"run launchctl bootout gui/501/com.watchools.worker",
		"remove /Users/owner/Library/LaunchAgents/com.watchools.worker.plist",
		"remove /Users/owner/.watchools-worker/bin",
		"remove /Users/owner/.watchools-worker",
	} {
		if runner.index(want) < 0 {
			t.Errorf("Uninstall never ran %q:\n%s", want, strings.Join(runner.calls, "\n"))
		}
	}
}

func TestInstallRefusesACloudThatIsNotHTTP(t *testing.T) {
	runner := newFakeRunner()

	err := newSystemd(runner, linuxHost()).Install(context.Background(), Settings{Cloud: "ftp://x"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "http(s)") {
		t.Fatalf("Install = %v, want the cloud refusal", err)
	}
}

func TestDarwinStopWaitsUntilLaunchdLetsGoOfTheLabel(t *testing.T) {
	runner := newFakeRunner()
	service := newLaunchd(runner, darwinHost())
	service.poll = time.Millisecond

	if err := service.Stop(context.Background()); !errors.Is(err, ErrNotInstalled) {
		t.Fatalf("Stop without a plist = %v, want ErrNotInstalled", err)
	}

	runner.files[service.paths.plist] = fakeFile{data: "<plist/>"}

	if err := service.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// The fake keeps answering print with 0, so Stop polls until it gives up.
	prints := 0
	for _, call := range runner.calls {
		if call == "run launchctl print gui/501/com.watchools.worker" {
			prints++
		}
	}

	if prints != stopTries {
		t.Errorf("print ran %d times, want %d", prints, stopTries)
	}
}
