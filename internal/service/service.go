// Package service installs the worker as this host's service and manages it:
// a launchd user agent on macOS, a systemd unit on Linux and a Windows
// service. The renderers and planners are pure and run on any host; only the
// lookups of the real host and the Windows service manager are per OS.
package service

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrNotInstalled is returned by every verb but Install and Plan when
	// the service is not installed.
	ErrNotInstalled = errors.New("service: the worker is not installed")

	// ErrNoSystemd is returned by a Linux Install that placed the binary
	// but found no systemd to run it; the error carries the command line to
	// run by hand.
	ErrNoSystemd = errors.New("service: no systemd here, so nothing starts the worker")
)

// Settings are what the installer writes for the worker to run with.
type Settings struct {
	// Cloud is the Watchools API base URL.
	Cloud string
	// Roots are the absolute media folders the worker may expose.
	Roots []string
	// Name is the name shown in the app; empty is the host name.
	Name string
	// RescanInterval is how often every root is rescanned; 0 turns it off.
	RescanInterval time.Duration
	// RelayAllowLAN lets relay fetches reach the home network, for an IPTV
	// provider that lives there.
	RelayAllowLAN bool
	// UploadRoot is the absolute directory app uploads are written into, the
	// one path the service may write besides its own; empty is uploads off.
	UploadRoot string
	// RecordingsRoot is the absolute directory recordings are written into,
	// writable like UploadRoot; empty records nothing.
	RecordingsRoot string
}

// Status is the installed service as its manager sees it.
type Status struct {
	Running bool
	// PID is the worker's process id, 0 when it is not running.
	PID int
	// State is the manager's own word: launchd's state, systemd's
	// ActiveState, or the Windows service state.
	State string
}

// Service manages the worker's service on this host. A write that lacks the
// rights (a Linux verb without root) returns an error that matches
// fs.ErrPermission under errors.Is.
type Service interface {
	// Plan describes what Install(ctx, want, ...) would do, changing nothing.
	Plan(ctx context.Context, want Settings) (string, error)

	// Install stops the running service, copies this executable into place,
	// writes the service with its settings and starts it. A zero field of
	// want keeps the installed value, else takes the default; a non-empty
	// Roots replaces the whole list. A zero RescanInterval therefore keeps
	// the interval, and a false RelayAllowLAN the installed one: turning
	// either off goes through WriteSettings. Notes and warnings go to log.
	Install(ctx context.Context, want Settings, log io.Writer) error

	// Uninstall stops and removes the service and its binary; purge also
	// deletes the state, and on Linux the service account.
	Uninstall(ctx context.Context, purge bool) error

	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Restart(ctx context.Context) error
	Status(ctx context.Context) (Status, error)

	// Logs copies the worker's recent log to w, and with follow keeps
	// copying until ctx ends. It reads the worker's own log, never the
	// settings, which may hold the tunnel token.
	Logs(ctx context.Context, w io.Writer, follow bool) error

	// ReadSettings reads what the installed service runs with.
	ReadSettings(ctx context.Context) (Settings, error)

	// WriteSettings rewrites exactly what Install wrote for settings and
	// restarts the service.
	WriteSettings(ctx context.Context, settings Settings) error

	// Binary is the path of the binary the installed service runs, which an
	// update replaces; ErrNotInstalled when there is none.
	Binary(ctx context.Context) (string, error)
}

// Result is how a command ended.
type Result struct {
	// Output is stdout and stderr together.
	Output   []byte
	ExitCode int
}

// Runner runs the commands and file operations a Service needs, so tests
// record them instead of touching the host.
type Runner interface {
	// Run runs a command to its end. A non-zero exit is a Result, not an
	// error; the error is for a command that could not run at all.
	Run(ctx context.Context, name string, args ...string) (Result, error)

	// Stream runs a command with its output on w; a non-zero exit is an
	// error.
	Stream(ctx context.Context, w io.Writer, name string, args ...string) error

	ReadFile(path string) ([]byte, error)

	// WriteFile replaces path atomically with data at mode.
	WriteFile(path string, data []byte, mode fs.FileMode) error

	// CopyFile replaces dst atomically with a copy of src at mode.
	CopyFile(src, dst string, mode fs.FileMode) error

	MkdirAll(path string, mode fs.FileMode) error
	RemoveAll(path string) error
	Stat(path string) (fs.FileInfo, error)

	Symlink(target, link string) error

	// Readlink is the target of the symlink at path; a path that is no
	// symlink is an error, one that does not exist matches fs.ErrNotExist.
	Readlink(path string) (string, error)
}

// NewRunner is the Runner of the real host.
func NewRunner() Runner {
	return osRunner{}
}

type osRunner struct{}

func (osRunner) Run(ctx context.Context, name string, args ...string) (Result, error) {
	output, err := exec.CommandContext(ctx, name, args...).CombinedOutput()

	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return Result{Output: output, ExitCode: exit.ExitCode()}, nil
	}

	if err != nil {
		return Result{}, fmt.Errorf("%s: %w", name, err)
	}

	return Result{Output: output}, nil
}

func (osRunner) Stream(ctx context.Context, w io.Writer, name string, args ...string) error {
	command := exec.CommandContext(ctx, name, args...)
	command.Stdout = w
	command.Stderr = w

	if err := command.Run(); err != nil && ctx.Err() == nil {
		return fmt.Errorf("%s: %w", name, err)
	}

	return nil
}

func (osRunner) ReadFile(path string) ([]byte, error) {
	return os.ReadFile(path)
}

func (osRunner) WriteFile(path string, data []byte, mode fs.FileMode) error {
	return replace(path, mode, func(w io.Writer) error {
		_, err := w.Write(data)

		return err
	})
}

func (osRunner) CopyFile(src, dst string, mode fs.FileMode) error {
	source, err := os.Open(src)
	if err != nil {
		return err
	}
	defer source.Close()

	return replace(dst, mode, func(w io.Writer) error {
		_, err := io.Copy(w, source)

		return err
	})
}

func (osRunner) MkdirAll(path string, mode fs.FileMode) error {
	return os.MkdirAll(path, mode)
}

func (osRunner) RemoveAll(path string) error {
	return os.RemoveAll(path)
}

func (osRunner) Stat(path string) (fs.FileInfo, error) {
	return os.Stat(path)
}

func (osRunner) Symlink(target, link string) error {
	return os.Symlink(target, link)
}

func (osRunner) Readlink(path string) (string, error) {
	return os.Readlink(path)
}

// replace writes path.new with fill, then renames it over path, so a reader
// sees the old file or the new one and never half of one.
func replace(path string, mode fs.FileMode, fill func(io.Writer) error) error {
	temporary := path + ".new"

	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}

	// 1. The umask may have narrowed mode, and a leftover .new kept its own.
	err = errors.Join(file.Chmod(mode), fill(file))

	// 2. Close flushes; its error is the write's.
	err = errors.Join(err, file.Close())
	if err != nil {
		return errors.Join(err, os.Remove(temporary))
	}

	// 3. The rename is the atomic step.
	return os.Rename(temporary, path)
}

// host is what a Service needs to know of the machine it runs on, looked up
// by the per-OS constructor and faked in tests.
type host struct {
	uid int
	// home is the invoking user's home, for ~ in roots and the macOS paths.
	home string
	// executable is this binary's path, the one Install copies into place.
	executable string
	// sudoUser is $SUDO_USER, the person behind a Linux sudo.
	sudoUser    string
	userExists  func(name string) (bool, error)
	groupExists func(name string) (bool, error)
	// hasTool reports whether the service will find a command (ffprobe,
	// cloudflared) on its PATH.
	hasTool func(name string) bool
	// writable reports whether this user may create a file in dir, which
	// is false for a dir that does not exist (macOS only).
	writable func(dir string) bool
	// systemd is true when systemd runs this Linux host.
	systemd bool
}

// step is one change: show is the line a dry run prints (empty for a step
// it does not show), body the file it writes.
type step struct {
	show string
	body string
	run  func(ctx context.Context) error
}

// planner collects the steps of one verb, which Plan prints and Install runs,
// so a dry run is exactly what the real run does.
type planner struct {
	runner Runner
	steps  []step
}

func (p *planner) add(show string, run func(ctx context.Context) error) {
	p.steps = append(p.steps, step{show: show, run: run})
}

func (p *planner) command(name string, args ...string) {
	p.add(commandLine(name, args), func(ctx context.Context) error {
		return mustRun(ctx, p.runner, name, args...)
	})
}

func (p *planner) mkdir(path string, mode fs.FileMode) {
	p.add("mkdir -p "+path, func(context.Context) error {
		return p.runner.MkdirAll(path, mode)
	})
}

func (p *planner) remove(path string) {
	p.add("rm -rf "+path, func(context.Context) error {
		return p.runner.RemoveAll(path)
	})
}

func (p *planner) copyBinary(src, dst string) {
	p.add("copy "+src+" to "+dst, func(context.Context) error {
		if err := p.runner.CopyFile(src, dst, 0o755); err != nil {
			return fmt.Errorf("install the binary: %w", err)
		}

		return nil
	})
}

// write writes data to path; shown is what a dry run prints of it.
func (p *planner) write(path string, data string, mode fs.FileMode, shown string) {
	p.steps = append(p.steps, step{
		show: fmt.Sprintf("write %s (mode %#o)", path, mode),
		body: shown,
		run: func(context.Context) error {
			if err := p.runner.WriteFile(path, []byte(data), mode); err != nil {
				return fmt.Errorf("write %s: %w", path, err)
			}

			return nil
		},
	})
}

func (p *planner) apply(ctx context.Context) error {
	for _, next := range p.steps {
		if err := next.run(ctx); err != nil {
			return err
		}
	}

	return nil
}

func (p *planner) text() string {
	var text strings.Builder

	for _, next := range p.steps {
		if next.show == "" {
			continue
		}

		text.WriteString("+ " + next.show + "\n")

		if next.body == "" {
			continue
		}

		for line := range strings.SplitSeq(strings.TrimSuffix(next.body, "\n"), "\n") {
			text.WriteString("    " + line + "\n")
		}
	}

	return text.String()
}

func commandLine(name string, args []string) string {
	return strings.Join(append([]string{name}, args...), " ")
}

// mustRun runs a command that has to succeed; its output explains a failure.
func mustRun(ctx context.Context, runner Runner, name string, args ...string) error {
	result, err := runner.Run(ctx, name, args...)
	if err != nil {
		return err
	}

	if result.ExitCode != 0 {
		return fmt.Errorf(
			"%s: exit status %d: %s",
			commandLine(name, args),
			result.ExitCode,
			strings.TrimSpace(string(result.Output)),
		)
	}

	return nil
}

// settle merges what the command line named with what is installed: a named
// field wins, then the installed one, then the default. defaultRoot is empty
// where there is none; created reports that the default root was taken.
func settle(
	installed *Settings,
	want Settings,
	defaultRoot string,
	log io.Writer,
) (settings Settings, created bool, err error) {
	settings = want

	if installed != nil {
		if settings.Cloud == "" {
			settings.Cloud = installed.Cloud
			fmt.Fprintf(log, "Keeping the installed cloud: %s\n", settings.Cloud)
		}

		if len(settings.Roots) == 0 && len(installed.Roots) > 0 {
			settings.Roots = installed.Roots

			for _, root := range settings.Roots {
				fmt.Fprintf(log, "Keeping the installed root: %s\n", root)
			}
		}

		if settings.Name == "" {
			settings.Name = installed.Name
		}

		if settings.RescanInterval == 0 {
			settings.RescanInterval = installed.RescanInterval
		}

		if !settings.RelayAllowLAN {
			settings.RelayAllowLAN = installed.RelayAllowLAN
		}

		if settings.UploadRoot == "" {
			settings.UploadRoot = installed.UploadRoot
		}

		if settings.RecordingsRoot == "" {
			settings.RecordingsRoot = installed.RecordingsRoot
		}
	}

	if settings.Cloud == "" {
		settings.Cloud = DefaultCloud
	}

	if settings.RescanInterval == 0 && installed == nil {
		settings.RescanInterval = DefaultRescanInterval
	}

	if len(settings.Roots) == 0 && defaultRoot != "" {
		settings.Roots = []string{defaultRoot}
		created = true
	}

	return settings, created, validate(settings)
}

// absoluteRoots makes every root absolute, ~ expanded against home and
// symlink-free when it exists. A named root that is missing may be an
// unmounted share, which the worker skips until it appears, so it only warns.
func absoluteRoots(runner Runner, roots []string, home string, warnMissing bool, log io.Writer) ([]string, error) {
	resolved := make([]string, 0, len(roots))

	for _, root := range roots {
		switch {
		case root == "~":
			root = home
		case strings.HasPrefix(root, "~/"):
			root = filepath.Join(home, root[2:])
		}

		absolute, err := filepath.Abs(root)
		if err != nil {
			return nil, fmt.Errorf("root %s: %w", root, err)
		}

		if _, err := runner.Stat(absolute); err != nil {
			if warnMissing {
				fmt.Fprintf(log, "warning: %s is not a directory yet; the worker indexes it once it is\n", absolute)
			}

			resolved = append(resolved, absolute)

			continue
		}

		real, err := filepath.EvalSymlinks(absolute)
		if err != nil {
			return nil, fmt.Errorf("root %s: %w", absolute, err)
		}

		resolved = append(resolved, real)
	}

	return resolved, nil
}

// ResolveRoot is path in the form an install stores a root: absolute, ~
// expanded against this user's home and, when it exists, symlink-free. Two
// paths naming one folder resolve alike, so a CLI compares roots by it.
func ResolveRoot(path string) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("root %s: home directory: %w", path, err)
	}

	resolved, err := absoluteRoots(osRunner{}, []string{path}, home, false, io.Discard)
	if err != nil {
		return "", err
	}

	return resolved[0], nil
}

// warnMissingTools names the optional tools the service will not find.
func warnMissingTools(h host, ffprobeHint, cloudflaredHint string, log io.Writer) {
	if !h.hasTool("ffprobe") {
		fmt.Fprintf(log, "warning: ffprobe not found, files are indexed without codec details (%s)\n", ffprobeHint)
	}

	if !h.hasTool("cloudflared") {
		fmt.Fprintf(log, "warning: cloudflared not found, the worker serves the LAN only (%s)\n", cloudflaredHint)
	}
}

// requireInstalled is nil when path exists, else ErrNotInstalled.
func requireInstalled(runner Runner, path string) error {
	_, err := runner.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return ErrNotInstalled
	}

	return err
}

const (
	// stopTries and the launchd poll bound the wait for launchd to let go
	// of the label after a bootout: a bootstrap before that fails with an
	// I/O error.
	stopTries   = 50
	defaultPoll = 200 * time.Millisecond

	logLines = "200"
)

// launchd is the macOS user agent, in the invoking user's GUI session.
type launchd struct {
	runner Runner
	host   host
	paths  darwinPaths
	poll   time.Duration
}

func newLaunchd(runner Runner, h host) *launchd {
	return &launchd{
		runner: runner,
		host:   h,
		paths:  newDarwinPaths(h.home),
		poll:   defaultPoll,
	}
}

func (l *launchd) domain() string {
	return "gui/" + strconv.Itoa(l.host.uid)
}

func (l *launchd) target() string {
	return l.domain() + "/" + launchdLabel
}

func (l *launchd) Plan(ctx context.Context, want Settings) (string, error) {
	var notes strings.Builder

	plan, err := l.planInstall(ctx, want, &notes, true)
	if err != nil {
		return "", err
	}

	return notes.String() + plan.text(), nil
}

func (l *launchd) Install(ctx context.Context, want Settings, log io.Writer) error {
	plan, err := l.planInstall(ctx, want, log, false)
	if err != nil {
		return err
	}

	return plan.apply(ctx)
}

func (l *launchd) planInstall(ctx context.Context, want Settings, log io.Writer, dryRun bool) (*planner, error) {
	// 1. A user agent lives in the login session: without one, bootstrap
	// fails after the old agent is already gone, so stop before anything.
	if err := l.requireGUISession(ctx, log, dryRun); err != nil {
		return nil, err
	}

	// 2. Settle every input before anything changes.
	agent, err := l.readAgent()

	var (
		installed *Settings
		extras    agentExtras
	)

	switch {
	case err == nil:
		installed = &agent.settings
		extras = agent.extras
	case !errors.Is(err, ErrNotInstalled):
		return nil, err
	}

	settings, created, err := settle(installed, want, l.host.home+"/Movies", log)
	if err != nil {
		return nil, err
	}

	settings.Roots, err = absoluteRoots(l.runner, settings.Roots, l.host.home, !created, log)
	if err != nil {
		return nil, err
	}

	warnMissingTools(l.host, "brew install ffmpeg", "brew install cloudflared", log)

	// 3. Stop the old agent before its binary is replaced, then write and start.
	plan := &planner{runner: l.runner}
	if created {
		l.createMissing(plan, settings.Roots)
	}

	l.stop(plan)
	plan.mkdir(l.paths.binDir, 0o755)
	plan.mkdir(filepath.Dir(l.paths.log), 0o755)
	plan.mkdir(filepath.Dir(l.paths.plist), 0o755)

	if l.host.executable != l.paths.binary {
		plan.copyBinary(l.host.executable, l.paths.binary)
	}

	l.planLink(plan, log)
	l.writeAgent(plan, settings, extras)
	plan.command("launchctl", "bootstrap", l.domain(), l.paths.plist)

	return plan, nil
}

func (l *launchd) link() string {
	return darwinLinkDir + "/" + serviceName
}

// planLink links the binary into /usr/local/bin, on a shell's default PATH.
// An entry there that is not this worker's link is left alone, and where the
// link cannot be made the owner gets the PATH line to add instead.
func (l *launchd) planLink(plan *planner, log io.Writer) {
	target, err := l.runner.Readlink(l.link())

	switch {
	case err == nil && target == l.paths.binary:
		return
	case err == nil || !errors.Is(err, fs.ErrNotExist):
		fmt.Fprintf(log, "note: %s is not this worker's link, so it is left as it is; to run watchools-worker "+
			"from a shell, add this line to your shell profile: %s\n", l.link(), darwinPathHint)

		return
	case !l.host.writable(darwinLinkDir):
		fmt.Fprintf(log, "note: %s is not writable here, so watchools-worker is not linked onto your PATH; add "+
			"this line to your shell profile: %s\n", darwinLinkDir, darwinPathHint)

		return
	}

	plan.add("ln -s "+l.paths.binary+" "+l.link(), func(context.Context) error {
		if err := l.runner.Symlink(l.paths.binary, l.link()); err != nil {
			return fmt.Errorf("link the binary: %w", err)
		}

		return nil
	})
}

// unlink removes the /usr/local/bin link when it is this worker's; anything
// else there, or a link it cannot read, is not the install's to remove.
func (l *launchd) unlink(plan *planner) {
	plan.add("", func(context.Context) error {
		target, err := l.runner.Readlink(l.link())
		if err != nil || target != l.paths.binary {
			return nil
		}

		return l.runner.RemoveAll(l.link())
	})
}

func (l *launchd) requireGUISession(ctx context.Context, log io.Writer, dryRun bool) error {
	result, err := l.runner.Run(ctx, "launchctl", "print", l.domain())
	if err != nil {
		return err
	}

	if result.ExitCode == 0 {
		return nil
	}

	refusal := errors.New("no GUI login session for this user: the worker is a launchd user agent and runs " +
		"only while you are logged in. Log in on the Mac's screen first (or turn on automatic login for a " +
		"headless Mac), then run this again")

	if dryRun {
		fmt.Fprintf(log, "warning: %v\n", refusal)

		return nil
	}

	return refusal
}

// installedAgent is what the installed plist runs.
type installedAgent struct {
	binary   string
	settings Settings
	extras   agentExtras
}

// readAgent reads the installed plist; ErrNotInstalled when there is none.
func (l *launchd) readAgent() (installedAgent, error) {
	data, err := l.runner.ReadFile(l.paths.plist)
	if errors.Is(err, fs.ErrNotExist) {
		return installedAgent{}, ErrNotInstalled
	}

	if err != nil {
		return installedAgent{}, fmt.Errorf("read %s: %w", l.paths.plist, err)
	}

	plist, err := parsePlist(data)
	if err != nil {
		return installedAgent{}, fmt.Errorf("%s: %w", l.paths.plist, err)
	}

	if len(plist.args) == 0 {
		return installedAgent{}, fmt.Errorf("%s: empty ProgramArguments", l.paths.plist)
	}

	settings, err := parseRunArgs(plist.args[1:])
	if err != nil {
		return installedAgent{}, fmt.Errorf("%s: %w", l.paths.plist, err)
	}

	// The installer writes PATH itself.
	env := slices.DeleteFunc(plist.env, func(variable envVar) bool {
		return variable.key == "PATH"
	})

	return installedAgent{
		binary:   plist.args[0],
		settings: settings,
		extras: agentExtras{
			args: extraRunArgs(plist.args[1:]),
			env:  env,
		},
	}, nil
}

func (l *launchd) createMissing(plan *planner, roots []string) {
	for _, root := range roots {
		if _, err := l.runner.Stat(root); err != nil {
			plan.mkdir(root, 0o755)
		}
	}
}

// stop boots the agent out when loaded and waits until launchd lets go of
// the label.
func (l *launchd) stop(plan *planner) {
	plan.add("launchctl bootout "+l.target(), func(ctx context.Context) error {
		// A bootout of an agent that is not loaded fails, which is fine.
		if _, err := l.runner.Run(ctx, "launchctl", "bootout", l.target()); err != nil {
			return err
		}

		for range stopTries {
			loaded, err := l.loaded(ctx)
			if err != nil || !loaded {
				return err
			}

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(l.poll):
			}
		}

		return nil
	})
}

func (l *launchd) loaded(ctx context.Context) (bool, error) {
	result, err := l.runner.Run(ctx, "launchctl", "print", l.target())
	if err != nil {
		return false, err
	}

	return result.ExitCode == 0, nil
}

// writeAgent writes the plist; a dry run shows it with the environment
// values hidden, as one of them may be the tunnel token.
func (l *launchd) writeAgent(plan *planner, settings Settings, extras agentExtras) {
	plan.write(
		l.paths.plist,
		renderPlist(l.paths, settings, extras),
		0o644,
		renderPlist(l.paths, settings, extras.masked()),
	)
	plan.command("plutil", "-lint", "-s", l.paths.plist)
}

func (l *launchd) Uninstall(ctx context.Context, purge bool) error {
	plan := &planner{runner: l.runner}
	l.stop(plan)
	l.unlink(plan)
	plan.remove(l.paths.plist)
	plan.remove(l.paths.binDir)

	if purge {
		plan.remove(l.paths.state)
	}

	return plan.apply(ctx)
}

func (l *launchd) Start(ctx context.Context) error {
	if err := requireInstalled(l.runner, l.paths.plist); err != nil {
		return err
	}

	loaded, err := l.loaded(ctx)
	if err != nil {
		return err
	}

	if loaded {
		return mustRun(ctx, l.runner, "launchctl", "kickstart", l.target())
	}

	return mustRun(ctx, l.runner, "launchctl", "bootstrap", l.domain(), l.paths.plist)
}

// Stop unloads the agent: KeepAlive would restart a process that was only
// killed. Start loads it again; a login loads it too, as RunAtLoad says.
func (l *launchd) Stop(ctx context.Context) error {
	if err := requireInstalled(l.runner, l.paths.plist); err != nil {
		return err
	}

	plan := &planner{runner: l.runner}
	l.stop(plan)

	return plan.apply(ctx)
}

func (l *launchd) Restart(ctx context.Context) error {
	if err := requireInstalled(l.runner, l.paths.plist); err != nil {
		return err
	}

	loaded, err := l.loaded(ctx)
	if err != nil {
		return err
	}

	if loaded {
		return mustRun(ctx, l.runner, "launchctl", "kickstart", "-k", l.target())
	}

	return mustRun(ctx, l.runner, "launchctl", "bootstrap", l.domain(), l.paths.plist)
}

func (l *launchd) Status(ctx context.Context) (Status, error) {
	if err := requireInstalled(l.runner, l.paths.plist); err != nil {
		return Status{}, err
	}

	result, err := l.runner.Run(ctx, "launchctl", "print", l.target())
	if err != nil {
		return Status{}, err
	}

	if result.ExitCode != 0 {
		return Status{State: "not loaded"}, nil
	}

	fields := printFields(result.Output, " = ")
	status := Status{State: fields["state"]}
	status.Running = status.State == "running"

	if pid, ok := fields["pid"]; ok {
		status.PID, err = strconv.Atoi(pid)
		if err != nil {
			return Status{}, fmt.Errorf("launchctl print: pid %q: %w", pid, err)
		}
	}

	return status, nil
}

func (l *launchd) Logs(ctx context.Context, w io.Writer, follow bool) error {
	if err := requireInstalled(l.runner, l.paths.plist); err != nil {
		return err
	}

	args := []string{
		"-n",
		logLines,
	}

	if follow {
		args = append(args, "-F")
	}

	return l.runner.Stream(ctx, w, "tail", append(args, l.paths.log)...)
}

func (l *launchd) ReadSettings(context.Context) (Settings, error) {
	agent, err := l.readAgent()
	if err != nil {
		return Settings{}, err
	}

	return agent.settings, nil
}

func (l *launchd) Binary(context.Context) (string, error) {
	agent, err := l.readAgent()
	if err != nil {
		return "", err
	}

	return agent.binary, nil
}

// WriteSettings rewrites the plist, keeping what the owner added to it, and
// reloads the agent: a kickstart would keep the ProgramArguments launchd
// loaded before.
func (l *launchd) WriteSettings(ctx context.Context, settings Settings) error {
	agent, err := l.readAgent()
	if err != nil {
		return err
	}

	if err := validate(settings); err != nil {
		return err
	}

	roots, err := absoluteRoots(l.runner, settings.Roots, l.host.home, false, io.Discard)
	if err != nil {
		return err
	}

	settings.Roots = roots

	plan := &planner{runner: l.runner}
	l.writeAgent(plan, settings, agent.extras)
	l.stop(plan)
	plan.command("launchctl", "bootstrap", l.domain(), l.paths.plist)

	return plan.apply(ctx)
}

// systemd is the Linux system service, run by the watchools-worker account.
type systemd struct {
	runner Runner
	host   host
}

func newSystemd(runner Runner, h host) *systemd {
	return &systemd{
		runner: runner,
		host:   h,
	}
}

func (s *systemd) Plan(ctx context.Context, want Settings) (string, error) {
	var notes strings.Builder

	plan, err := s.planInstall(ctx, want, &notes)
	if err != nil {
		return "", err
	}

	text := notes.String() + plan.text()
	if !s.host.systemd {
		text += s.noSystemd(plan.settings).Error() + "\n"
	}

	return text, nil
}

func (s *systemd) Install(ctx context.Context, want Settings, log io.Writer) error {
	if err := s.requireRoot("installing the system service"); err != nil {
		return err
	}

	plan, err := s.planInstall(ctx, want, log)
	if err != nil {
		return err
	}

	if err := plan.apply(ctx); err != nil {
		return err
	}

	if !s.host.systemd {
		return s.noSystemd(plan.settings)
	}

	return nil
}

// linuxPlan is an install plan with the settings it writes.
type linuxPlan struct {
	*planner
	settings Settings
}

func (s *systemd) planInstall(ctx context.Context, want Settings, log io.Writer) (*linuxPlan, error) {
	// 1. Settle every input before anything changes.
	envText, installed, err := s.readEnv()
	if err != nil && !errors.Is(err, ErrNotInstalled) {
		return nil, err
	}

	settings, created, err := settle(installed, want, linuxDefaultRoot, log)
	if err != nil {
		return nil, err
	}

	if settings, err = s.paths(settings, !created, log); err != nil {
		return nil, err
	}

	warnMissingTools(s.host, "apt install ffmpeg", "see developers.cloudflare.com", log)

	plan := &linuxPlan{planner: &planner{runner: s.runner}, settings: settings}
	if created {
		for _, root := range settings.Roots {
			if _, err := s.runner.Stat(root); err != nil {
				plan.mkdir(root, 0o755)
			}
		}
	}

	if !s.host.systemd {
		plan.copyBinary(s.host.executable, linuxBinary)

		return plan, nil
	}

	// 2. Stop the running service before its binary is replaced.
	active, err := s.runner.Run(ctx, "systemctl", "is-active", "--quiet", serviceName)
	if err != nil {
		return nil, err
	}

	if active.ExitCode == 0 {
		plan.command("systemctl", "stop", serviceName)
	}

	// 3. The service account, the owner in its group for the admin socket,
	// then the binary.
	if err := s.planAccount(plan.planner); err != nil {
		return nil, err
	}

	s.warnUnreadable(plan.planner, settings.Roots, log)

	if s.host.executable != linuxBinary {
		plan.copyBinary(s.host.executable, linuxBinary)
	}

	// 4. The env file carries the settings, the drop-in keeps site paths out
	// of the unit.
	unit, err := renderUnit(s.host.groupExists)
	if err != nil {
		return nil, err
	}

	s.writeSettings(plan.planner, settings, envText)
	plan.write(linuxUnitFile, unit, 0o644, unit)

	// 5. Start it.
	plan.command("systemctl", "daemon-reload")
	plan.command("systemctl", "enable", "--now", serviceName)

	return plan, nil
}

// planAccount creates the service account, or its group when an older
// account was made without one: the unit's Group= needs it.
func (s *systemd) planAccount(plan *planner) error {
	userExists, err := s.host.userExists(serviceName)
	if err != nil {
		return fmt.Errorf("look up user %s: %w", serviceName, err)
	}

	if !userExists {
		plan.command("useradd", "--system", "--user-group", "--no-create-home", "--shell", "/usr/sbin/nologin",
			serviceName)
	} else {
		groupExists, err := s.host.groupExists(serviceName)
		if err != nil {
			return fmt.Errorf("look up group %s: %w", serviceName, err)
		}

		if !groupExists {
			plan.command("groupadd", "--system", serviceName)
			plan.command("usermod", "-g", serviceName, serviceName)
		}
	}

	if s.host.sudoUser != "" && s.host.sudoUser != "root" {
		plan.command("usermod", "-aG", serviceName, s.host.sudoUser)
	}

	return nil
}

// warnUnreadable warns of a root the service account cannot list, which it
// would index nothing of; it runs after the account exists.
func (s *systemd) warnUnreadable(plan *planner, roots []string, log io.Writer) {
	plan.add("", func(ctx context.Context) error {
		for _, root := range roots {
			if _, err := s.runner.Stat(root); err != nil {
				continue
			}

			result, err := s.runner.Run(ctx, "runuser", "-u", serviceName, "--", "test", "-r", root, "-a", "-x", root)
			if err != nil {
				return err
			}

			if result.ExitCode != 0 {
				fmt.Fprintf(log, "warning: %s cannot read %s: chmod o+rx it (and its parents), or give it a "+
					"group %s is in\n", serviceName, root, serviceName)
			}
		}

		return nil
	})
}

func (s *systemd) writeSettings(plan *planner, settings Settings, envText string) {
	// 0600: the file may also hold the owner's own tunnel token; systemd reads it as root.
	plan.write(linuxEnvFile, renderEnv(settings, envText), 0o600, renderEnvShown(settings, envText))
	plan.mkdir(linuxDropInDir, 0o755)

	dropIn := renderDropIn(settings)
	plan.write(linuxDropInFile, dropIn, 0o644, dropIn)
}

// paths resolves the roots and refuses a root or an upload root the env file
// or the drop-in would mangle; the upload root is written as given.
func (s *systemd) paths(settings Settings, warnMissing bool, log io.Writer) (Settings, error) {
	roots, err := s.roots(settings.Roots, warnMissing, log)
	if err != nil {
		return Settings{}, err
	}

	if err := checkLinuxRoot(settings.UploadRoot); err != nil {
		return Settings{}, fmt.Errorf("upload root: %w", err)
	}

	if err := checkLinuxRoot(settings.RecordingsRoot); err != nil {
		return Settings{}, fmt.Errorf("recordings root: %w", err)
	}

	settings.Roots = roots

	return settings, nil
}

func (s *systemd) roots(roots []string, warnMissing bool, log io.Writer) ([]string, error) {
	resolved, err := absoluteRoots(s.runner, roots, s.host.home, warnMissing, log)
	if err != nil {
		return nil, err
	}

	for _, root := range resolved {
		if err := checkLinuxRoot(root); err != nil {
			return nil, err
		}
	}

	return resolved, nil
}

// readEnv reads the installed env file whole, with the settings in it.
func (s *systemd) readEnv() (string, *Settings, error) {
	data, err := s.runner.ReadFile(linuxEnvFile)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil, ErrNotInstalled
	}

	if err != nil {
		return "", nil, fmt.Errorf("read %s: %w", linuxEnvFile, err)
	}

	settings, err := parseEnv(string(data))
	if err != nil {
		return "", nil, fmt.Errorf("%s: %w", linuxEnvFile, err)
	}

	return string(data), &settings, nil
}

func (s *systemd) noSystemd(settings Settings) error {
	line := []string{
		linuxBinary,
		"run",
		"--cloud",
		shellQuote(settings.Cloud),
	}

	for _, root := range settings.Roots {
		line = append(line, "--root", shellQuote(root))
	}

	return fmt.Errorf("%w; run it by hand or from your init system: %s", ErrNoSystemd, strings.Join(line, " "))
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

func (s *systemd) requireRoot(doing string) error {
	if s.host.uid == 0 {
		return nil
	}

	return fmt.Errorf("%s needs root, run it with sudo: %w", doing, fs.ErrPermission)
}

func (s *systemd) Uninstall(ctx context.Context, purge bool) error {
	if err := s.requireRoot("removing the system service"); err != nil {
		return err
	}

	plan := &planner{runner: s.runner}

	if s.host.systemd {
		if _, err := s.runner.Stat(linuxUnitFile); err == nil {
			plan.command("systemctl", "disable", "--now", serviceName)
		}

		plan.remove(linuxUnitFile)
		plan.remove(linuxDropInDir)
		plan.command("systemctl", "daemon-reload")
	}

	plan.remove(linuxEnvFile)
	plan.remove(linuxBinary)

	if purge {
		plan.remove(linuxStateDir)
		plan.remove(linuxCacheDir)

		exists, err := s.host.userExists(serviceName)
		if err != nil {
			return fmt.Errorf("look up user %s: %w", serviceName, err)
		}

		if exists {
			plan.command("userdel", serviceName)
		}
	}

	return plan.apply(ctx)
}

func (s *systemd) Start(ctx context.Context) error {
	return s.systemctl(ctx, "start")
}

func (s *systemd) Stop(ctx context.Context) error {
	return s.systemctl(ctx, "stop")
}

func (s *systemd) Restart(ctx context.Context) error {
	return s.systemctl(ctx, "restart")
}

func (s *systemd) systemctl(ctx context.Context, verb string) error {
	if err := s.requireUnit(); err != nil {
		return err
	}

	return mustRun(ctx, s.runner, "systemctl", verb, serviceName)
}

func (s *systemd) requireUnit() error {
	if err := requireInstalled(s.runner, linuxUnitFile); err != nil {
		return err
	}

	if !s.host.systemd {
		return ErrNoSystemd
	}

	return nil
}

func (s *systemd) Status(ctx context.Context) (Status, error) {
	if err := s.requireUnit(); err != nil {
		return Status{}, err
	}

	result, err := s.runner.Run(ctx, "systemctl", "show", serviceName, "--property=ActiveState", "--property=MainPID")
	if err != nil {
		return Status{}, err
	}

	if result.ExitCode != 0 {
		return Status{}, fmt.Errorf("systemctl show: exit status %d", result.ExitCode)
	}

	fields := printFields(result.Output, "=")
	status := Status{State: fields["ActiveState"]}
	status.Running = status.State == "active"

	if pid := fields["MainPID"]; pid != "" {
		status.PID, err = strconv.Atoi(pid)
		if err != nil {
			return Status{}, fmt.Errorf("systemctl show: MainPID %q: %w", pid, err)
		}
	}

	return status, nil
}

func (s *systemd) Logs(ctx context.Context, w io.Writer, follow bool) error {
	if err := s.requireUnit(); err != nil {
		return err
	}

	args := []string{
		"--unit",
		serviceName,
		"--no-pager",
		"--lines",
		logLines,
	}

	if follow {
		args = append(args, "--follow")
	}

	return s.runner.Stream(ctx, w, "journalctl", args...)
}

// Binary is the installed binary, which an install without systemd places
// too.
func (s *systemd) Binary(context.Context) (string, error) {
	if err := requireInstalled(s.runner, linuxBinary); err != nil {
		return "", err
	}

	return linuxBinary, nil
}

func (s *systemd) ReadSettings(context.Context) (Settings, error) {
	_, settings, err := s.readEnv()
	if err != nil {
		return Settings{}, err
	}

	return *settings, nil
}

func (s *systemd) WriteSettings(ctx context.Context, settings Settings) error {
	envText, _, err := s.readEnv()
	if err != nil {
		return err
	}

	if err := validate(settings); err != nil {
		return err
	}

	if settings, err = s.paths(settings, false, io.Discard); err != nil {
		return err
	}

	plan := &planner{runner: s.runner}
	s.writeSettings(plan, settings, envText)

	if s.host.systemd {
		plan.command("systemctl", "daemon-reload")
		plan.command("systemctl", "restart", serviceName)
	}

	return plan.apply(ctx)
}

// printFields reads "key<sep>value" lines, trimmed, into a map; the first
// occurrence of a key wins, as launchctl print nests sub-dictionaries after
// the agent's own fields.
func printFields(output []byte, separator string) map[string]string {
	fields := map[string]string{}
	scanner := bufio.NewScanner(bytes.NewReader(output))

	for scanner.Scan() {
		key, value, ok := strings.Cut(strings.TrimSpace(scanner.Text()), separator)
		if !ok {
			continue
		}

		key = strings.TrimSpace(key)
		if _, seen := fields[key]; !seen && key != "" {
			fields[key] = strings.TrimSpace(value)
		}
	}

	return fields
}
