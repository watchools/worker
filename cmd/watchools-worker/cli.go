package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/watchools/worker/internal/admin"
	"github.com/watchools/worker/internal/service"
	"github.com/watchools/worker/internal/update"
	"github.com/watchools/worker/internal/version"
)

const (
	// phasePaired is the status phase of a worker the cloud knows.
	phasePaired = "paired"

	// codeWait bounds how long pair waits for the daemon to get a code from
	// the cloud, polling every codePoll.
	codeWait = 15 * time.Second
	codePoll = 500 * time.Millisecond

	configKeys = "name, rescan-interval, cloud, relay-allow-lan"
)

// errNoTerminal is what ask returns when there is no terminal to ask on.
var errNoTerminal = errors.New("no terminal to ask on")

// adminClient is the part of admin.Client the verbs call.
type adminClient interface {
	Status(ctx context.Context) (admin.StatusResponse, error)
	PairCode(ctx context.Context) (string, error)
	Pair(ctx context.Context) error
	Unpair(ctx context.Context) error
}

// cli is one invocation of a management verb. Everything that touches the
// host sits in a field, so a test swaps it for a fake.
type cli struct {
	ctx            context.Context
	stdout, stderr io.Writer

	// args is the whole command line, which the privilege hint repeats.
	args []string

	// goos picks that hint: sudo on Linux, an elevated terminal on Windows,
	// none on macOS where the service belongs to the user.
	goos string

	service func() (service.Service, error)
	dial    func(ctx context.Context, paths []string) (adminClient, error)
	update  func(ctx context.Context, opts update.Options) (update.Result, error)

	// ask puts prompt to the person at the terminal; errNoTerminal when there
	// is none.
	ask        func(prompt string) (bool, error)
	lookPath   func(name string) (string, error)
	probeCloud func(ctx context.Context, url string) error

	// isRoot reports whether this process runs as root, which a Linux write
	// verb needs before it touches anything.
	isRoot func() bool

	// pairWait bounds how long pair waits for a code, polling every pairPoll.
	pairWait, pairPoll time.Duration

	// adminPath is the --admin socket a verb dials first; empty tries the
	// installed worker's default sockets only.
	adminPath string
}

// newCLI wires the verbs to this host.
func newCLI(ctx context.Context, stdout, stderr io.Writer) *cli {
	return &cli{
		ctx:    ctx,
		stdout: stdout,
		stderr: stderr,
		goos:   runtime.GOOS,
		service: func() (service.Service, error) {
			return service.New(service.NewRunner())
		},
		dial: func(ctx context.Context, paths []string) (adminClient, error) {
			client, err := admin.Dial(ctx, paths)
			if err != nil {
				return nil, err
			}

			return client, nil
		},
		update:     update.Run,
		ask:        askTerminal,
		lookPath:   exec.LookPath,
		probeCloud: probeCloud,
		pairWait:   codeWait,
		pairPoll:   codePoll,
		isRoot: func() bool {
			return os.Geteuid() == 0
		},
	}
}

// dispatch runs the verb args names and returns the process exit code.
func (c *cli) dispatch(args []string) int {
	if len(args) == 0 {
		fmt.Fprint(c.stderr, usage)

		return exitUsage
	}

	c.args = args
	rest := args[1:]

	switch args[0] {
	case "install":
		return c.install(rest)
	case "uninstall":
		return c.uninstall(rest)
	case "start":
		return c.manage("start", rest, service.Service.Start, "Started.")
	case "stop":
		return c.manage("stop", rest, service.Service.Stop, "Stopped.")
	case "restart":
		return c.manage("restart", rest, service.Service.Restart, "Restarted.")
	case "status":
		return c.status(rest)
	case "logs":
		return c.logs(rest)
	case "pair":
		return c.pair(rest)
	case "unpair":
		return c.unpair(rest)
	case "roots":
		return c.roots(rest)
	case "config":
		return c.config(rest)
	case "doctor":
		return c.doctor(rest)
	case "update":
		return c.selfUpdate(rest)
	case "version":
		fmt.Fprintf(c.stdout, "watchools-worker %s (protocol %d)\n", version.Version, version.Protocol)

		return exitOK
	case "run":
		return runServe(rest, c.stderr)
	default:
		fmt.Fprintf(c.stderr, "unknown command %q\n\n%s", args[0], usage)

		return exitUsage
	}
}

func (c *cli) flags(name string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(c.stderr)

	return flags
}

// adminFlag adds --admin to a verb that talks to the running worker, for a
// worker started with its own `run --admin`.
func (c *cli) adminFlag(flags *flag.FlagSet) {
	flags.StringVar(&c.adminPath, "admin", "", "the worker's admin socket (default: the installed worker's)")
}

func (c *cli) usageError(format string, args ...any) int {
	fmt.Fprintf(c.stderr, format+"\n", args...)

	return exitUsage
}

// fail prints err and returns the failure exit code. A permission failure
// adds the way to run the command with the rights it needs.
func (c *cli) fail(err error) int {
	switch {
	case errors.Is(err, service.ErrNotInstalled):
		fmt.Fprintln(c.stderr, "the worker is not installed; run: watchools-worker install --root <dir>")
	case errors.Is(err, fs.ErrPermission):
		fmt.Fprintln(c.stderr, err)

		switch c.goos {
		case "linux":
			fmt.Fprintf(c.stderr, "run it as root: sudo watchools-worker %s\n", quoteAll(c.args))
		case "windows":
			fmt.Fprintln(c.stderr, "run it again from an Administrator terminal")
		}
	default:
		fmt.Fprintln(c.stderr, err)
	}

	return exitFailure
}

// adminFailure reports a worker that could not be dialled.
func (c *cli) adminFailure(err error) int {
	if errors.Is(err, fs.ErrPermission) {
		if c.goos == "windows" {
			fmt.Fprintln(c.stderr, "cannot open the worker's admin pipe: run it from an Administrator terminal")
		} else {
			fmt.Fprintln(c.stderr, "cannot use the worker's admin socket: log out and back in, or run with sudo")
		}

		return exitFailure
	}

	fmt.Fprintln(c.stderr, err)
	fmt.Fprintln(c.stderr, "is the worker running? start it with: watchools-worker start")

	return exitFailure
}

// confirm asks unless yes is set. Without a terminal and without yes it is a
// usage error, as the installer's confirm is.
func (c *cli) confirm(prompt string, yes bool) (int, bool) {
	if yes {
		return exitOK, true
	}

	approved, err := c.ask(prompt)

	switch {
	case errors.Is(err, errNoTerminal):
		fmt.Fprintln(c.stderr, "no terminal to ask on; pass --yes")

		return exitUsage, false
	case err != nil:
		fmt.Fprintf(c.stderr, "ask: %v\n", err)

		return exitFailure, false
	case !approved:
		fmt.Fprintln(c.stderr, "cancelled")

		return exitFailure, false
	}

	return exitOK, true
}

func (c *cli) install(args []string) int {
	flags := c.flags("install")

	var roots stringList
	flags.Var(&roots, "root", "folder the owner may expose (repeatable; default: the installed ones)")

	cloud := flags.String("cloud", "", "cloud API base (default: the installed one, else production)")
	name := flags.String("name", "", "name shown in the app (default: the installed one, else the host name)")
	uploadRoot := flags.String("upload-root", "", "absolute folder app uploads go into, apart from every root (default: the installed one, else uploads off)")
	recordingsRoot := flags.String("recordings-root", "", "absolute folder recordings go into, apart from every root (default: the installed one, else recording off)")
	dryRun := flags.Bool("dry-run", false, "print every step and change nothing")
	yes := flags.Bool("yes", false, "do not ask before changing anything")

	if code, done := parse(flags, args); done {
		return code
	}

	svc, err := c.service()
	if err != nil {
		return c.fail(err)
	}

	if *uploadRoot != "" && !filepath.IsAbs(*uploadRoot) {
		fmt.Fprintf(c.stderr, "--upload-root must be an absolute path: %q\n", *uploadRoot)

		return exitUsage
	}

	if *recordingsRoot != "" && !filepath.IsAbs(*recordingsRoot) {
		fmt.Fprintf(c.stderr, "--recordings-root must be an absolute path: %q\n", *recordingsRoot)

		return exitUsage
	}

	want := service.Settings{
		Cloud:          *cloud,
		Roots:          roots,
		Name:           *name,
		UploadRoot:     *uploadRoot,
		RecordingsRoot: *recordingsRoot,
	}

	// 1. Show what will happen before asking, as the installer's summary did.
	plan, err := svc.Plan(c.ctx, want)
	if err != nil {
		return c.fail(err)
	}

	fmt.Fprintln(c.stdout, strings.TrimRight(plan, "\n"))

	if *dryRun {
		return exitOK
	}

	// 2. Ask, then install and start.
	if code, ok := c.confirm("Install it?", *yes); !ok {
		return code
	}

	if err := svc.Install(c.ctx, want, c.stderr); err != nil {
		return c.fail(err)
	}

	fmt.Fprintln(c.stdout, "Installed and started. Pair it with: watchools-worker pair")

	return exitOK
}

func (c *cli) uninstall(args []string) int {
	flags := c.flags("uninstall")
	purge := flags.Bool("purge", false, "also delete the worker's state (and its pairing)")
	yes := flags.Bool("yes", false, "do not ask before changing anything")
	c.adminFlag(flags)

	if code, done := parse(flags, args); done {
		return code
	}

	// A purge would unpair through the daemon before the removal refuses
	// for want of root, leaving a worker unpaired but installed.
	if *purge && c.goos == "linux" && !c.isRoot() {
		return c.fail(fmt.Errorf("removing the system service and its state needs root: %w", fs.ErrPermission))
	}

	prompt := "Remove the Watchools Worker?"
	if *purge {
		prompt = "Remove the Watchools Worker and delete its state?"
	}

	if code, ok := c.confirm(prompt, *yes); !ok {
		return code
	}

	svc, err := c.service()
	if err != nil {
		return c.fail(err)
	}

	// A purge forgets the pairing locally; the cloud must hear of it first.
	if *purge {
		if code, ok := c.unpairIfPaired(svc); !ok {
			return code
		}
	}

	if err := svc.Uninstall(c.ctx, *purge); err != nil {
		return c.fail(err)
	}

	fmt.Fprintln(c.stdout, "Removed the Watchools Worker.")

	return exitOK
}

// unpairIfPaired unpairs through the running daemon; ok is false when the
// caller must stop with code. With no daemon there is no one to unpair, so
// an installed worker's purge goes on with a warning: the cloud still lists it.
func (c *cli) unpairIfPaired(svc service.Service) (code int, ok bool) {
	client, err := c.dial(c.ctx, admin.DefaultPaths(c.adminPath))

	switch {
	case errors.Is(err, fs.ErrPermission):
		return c.adminFailure(err), false
	case err != nil:
		c.warnStillListed(svc)

		return exitOK, true
	}

	status, err := client.Status(c.ctx)
	if err != nil {
		return c.fail(err), false
	}

	if status.Phase != phasePaired {
		return exitOK, true
	}

	if err := client.Unpair(c.ctx); err != nil {
		fmt.Fprintln(c.stderr, "could not unpair, so nothing was removed:")

		return c.fail(err), false
	}

	fmt.Fprintln(c.stdout, "Unpaired from the cloud.")

	return exitOK, true
}

// warnStillListed tells the owner of an installed worker that no daemon
// answered to unpair it. A service manager that cannot say whether it is
// installed gets the warning too, as the state may still hold a pairing.
func (c *cli) warnStillListed(svc service.Service) {
	if _, err := svc.Status(c.ctx); errors.Is(err, service.ErrNotInstalled) {
		return
	}

	fmt.Fprintln(c.stderr, "warning: the worker is not running, so it could not be unpaired: if it was paired, it "+
		"stays in your Watchools account; remove it in the app under Settings > Workers")
}

// manage runs one lifecycle verb of the service.
func (c *cli) manage(
	name string,
	args []string,
	act func(service.Service, context.Context) error,
	done string,
) int {
	flags := c.flags(name)

	if code, finished := parse(flags, args); finished {
		return code
	}

	svc, err := c.service()
	if err != nil {
		return c.fail(err)
	}

	if err := act(svc, c.ctx); err != nil {
		return c.fail(err)
	}

	fmt.Fprintln(c.stdout, done)

	return exitOK
}

func (c *cli) status(args []string) int {
	flags := c.flags("status")
	asJSON := flags.Bool("json", false, "print the worker's answer as JSON")
	c.adminFlag(flags)

	if code, done := parse(flags, args); done {
		return code
	}

	client, err := c.dial(c.ctx, admin.DefaultPaths(c.adminPath))
	if errors.Is(err, fs.ErrPermission) {
		return c.adminFailure(err)
	}

	if err != nil {
		return c.serviceManagerView(c.adminFailure(err))
	}

	status, err := client.Status(c.ctx)
	if err != nil {
		return c.fail(err)
	}

	if *asJSON {
		if err := json.NewEncoder(c.stdout).Encode(status); err != nil {
			return c.fail(err)
		}

		return exitOK
	}

	fmt.Fprintf(c.stdout, "Phase:   %s\n", status.Phase)
	fmt.Fprintf(c.stdout, "Name:    %s\n", status.Name)
	fmt.Fprintf(c.stdout, "Version: %s (protocol %d)\n", status.Version, status.Protocol)
	fmt.Fprintf(c.stdout, "Roots:   %s\n", strings.Join(status.Roots, ", "))
	fmt.Fprintf(c.stdout, "Folders: %d\n", status.Folders)
	fmt.Fprintf(c.stdout, "Remote:  %s\n", remoteLine(status.Remote))
	fmt.Fprintf(c.stdout, "LAN:     %s\n", strings.Join(status.LAN, ", "))

	return exitOK
}

// serviceManagerView prints what the service manager says of a worker that
// did not answer on its admin socket, then returns code.
func (c *cli) serviceManagerView(code int) int {
	svc, err := c.service()
	if err != nil {
		return c.fail(err)
	}

	status, err := svc.Status(c.ctx)

	switch {
	case errors.Is(err, service.ErrNotInstalled):
		fmt.Fprintln(c.stderr, "service manager: not installed")
	case err != nil:
		fmt.Fprintf(c.stderr, "service manager: %v\n", err)
	case status.PID > 0:
		fmt.Fprintf(c.stderr, "service manager: %s, pid %d\n", status.State, status.PID)
	default:
		fmt.Fprintf(c.stderr, "service manager: %s\n", status.State)
	}

	return code
}

func remoteLine(remote admin.Remote) string {
	if remote.Host == "" {
		return string(remote.State)
	}

	return fmt.Sprintf("%s (%s)", remote.State, remote.Host)
}

func (c *cli) logs(args []string) int {
	flags := c.flags("logs")
	follow := flags.Bool("f", false, "keep printing new lines until interrupted")

	if code, done := parse(flags, args); done {
		return code
	}

	svc, err := c.service()
	if err != nil {
		return c.fail(err)
	}

	// An interrupt ends a follow; the log command dies with it, which is no failure.
	if err := svc.Logs(c.ctx, c.stdout, *follow); err != nil && c.ctx.Err() == nil {
		return c.fail(err)
	}

	return exitOK
}

func (c *cli) pair(args []string) int {
	flags := c.flags("pair")
	c.adminFlag(flags)

	if code, done := parse(flags, args); done {
		return code
	}

	client, err := c.dial(c.ctx, admin.DefaultPaths(c.adminPath))
	if err != nil {
		return c.adminFailure(err)
	}

	if err := client.Pair(c.ctx); err != nil {
		return c.fail(err)
	}

	return c.awaitPairCode(client)
}

// awaitPairCode prints the code the daemon gets from the cloud, within pairWait.
func (c *cli) awaitPairCode(client adminClient) int {
	deadline := time.NewTimer(c.pairWait)
	defer deadline.Stop()

	for {
		code, err := client.PairCode(c.ctx)

		switch {
		case err == nil:
			fmt.Fprintf(c.stdout, "Pair code: %s\n", code)
			fmt.Fprintln(c.stdout, "Open the Watchools app > Add source > Watchools Server and enter it.")

			return exitOK
		case errors.Is(err, admin.ErrNotPairing):
			status, statusErr := client.Status(c.ctx)
			if statusErr != nil {
				return c.fail(statusErr)
			}

			if status.Phase == phasePaired {
				fmt.Fprintln(c.stdout, "The worker is already paired.")

				return exitOK
			}
		default:
			return c.fail(err)
		}

		select {
		case <-c.ctx.Done():
			return c.fail(c.ctx.Err())
		case <-deadline.C:
			fmt.Fprintln(c.stdout, "The worker is still connecting to the cloud; run watchools-worker pair again in a moment.")

			return exitOK
		case <-time.After(c.pairPoll):
		}
	}
}

func (c *cli) unpair(args []string) int {
	flags := c.flags("unpair")
	yes := flags.Bool("yes", false, "do not ask before changing anything")
	c.adminFlag(flags)

	if code, done := parse(flags, args); done {
		return code
	}

	if code, ok := c.confirm("Delete this worker from your Watchools account?", *yes); !ok {
		return code
	}

	client, err := c.dial(c.ctx, admin.DefaultPaths(c.adminPath))
	if err != nil {
		return c.adminFailure(err)
	}

	if err := client.Unpair(c.ctx); err != nil {
		return c.fail(err)
	}

	fmt.Fprintln(c.stdout, "Unpaired. Run watchools-worker pair to pair it again.")

	return exitOK
}

func (c *cli) roots(args []string) int {
	if len(args) == 0 {
		return c.usageError("usage: watchools-worker roots list | add <dir> | remove <dir>")
	}

	switch {
	case args[0] == "list" && len(args) == 1:
		return c.listRoots()
	case args[0] == "add" && len(args) == 2:
		return c.addRoot(args[1])
	case args[0] == "remove" && len(args) == 2:
		return c.removeRoot(args[1])
	}

	return c.usageError("usage: watchools-worker roots list | add <dir> | remove <dir>")
}

func (c *cli) listRoots() int {
	svc, err := c.service()
	if err != nil {
		return c.fail(err)
	}

	settings, err := svc.ReadSettings(c.ctx)
	if err != nil {
		return c.fail(err)
	}

	for _, root := range settings.Roots {
		fmt.Fprintln(c.stdout, root)
	}

	return exitOK
}

func (c *cli) addRoot(dir string) int {
	if err := checkRoot(dir); err != nil {
		return c.usageError("roots add: %v", err)
	}

	dir = filepath.Clean(dir)

	resolved, err := service.ResolveRoot(dir)
	if err != nil {
		return c.fail(err)
	}

	return c.rewrite(func(settings *service.Settings) (bool, error) {
		for _, root := range settings.Roots {
			same, err := sameRoot(root, resolved)
			if err != nil {
				return false, err
			}

			if same {
				fmt.Fprintf(c.stdout, "%s is already a root\n", dir)

				return false, nil
			}
		}

		settings.Roots = append(slices.Clone(settings.Roots), dir)

		return true, nil
	})
}

func (c *cli) removeRoot(dir string) int {
	dir = filepath.Clean(dir)

	resolved, err := service.ResolveRoot(dir)
	if err != nil {
		return c.fail(err)
	}

	return c.rewrite(func(settings *service.Settings) (bool, error) {
		kept := make([]string, 0, len(settings.Roots))

		for _, root := range settings.Roots {
			same, err := sameRoot(root, resolved)
			if err != nil {
				return false, err
			}

			if !same {
				kept = append(kept, root)
			}
		}

		if len(kept) == len(settings.Roots) {
			return false, fmt.Errorf("%s is not a root", dir)
		}

		settings.Roots = kept

		return true, nil
	})
}

// sameRoot reports whether a stored root names the folder resolved names,
// compared in the form an install stores, so an alias or a symlink matches.
func sameRoot(root string, resolved string) (bool, error) {
	stored, err := service.ResolveRoot(root)
	if err != nil {
		return false, err
	}

	return stored == resolved, nil
}

// checkRoot refuses a root the worker could not serve. Whether a Windows
// path is local or UNC is the service's call.
func checkRoot(dir string) error {
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("%q is not an absolute path", dir)
	}

	info, err := os.Stat(dir)
	if err != nil {
		return err
	}

	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}

	return nil
}

// rewrite reads the installed settings, lets change edit them and, when it
// says so, writes them back. WriteSettings restarts the service itself.
func (c *cli) rewrite(change func(*service.Settings) (bool, error)) int {
	svc, err := c.service()
	if err != nil {
		return c.fail(err)
	}

	settings, err := svc.ReadSettings(c.ctx)
	if err != nil {
		return c.fail(err)
	}

	changed, err := change(&settings)
	if err != nil {
		return c.fail(err)
	}

	if !changed {
		return exitOK
	}

	if err := svc.WriteSettings(c.ctx, settings); err != nil {
		return c.fail(err)
	}

	fmt.Fprintln(c.stdout, "Saved and restarted the service.")

	return exitOK
}

// configKey reads one installed setting and parses a new value for it.
type configKey struct {
	get   func(service.Settings) string
	parse func(value string) (func(*service.Settings), error)
}

var configKeyTable = map[string]configKey{
	"name": {
		get: func(settings service.Settings) string {
			if settings.Name == "" {
				return defaultName()
			}

			return settings.Name
		},
		parse: func(value string) (func(*service.Settings), error) {
			return func(settings *service.Settings) { settings.Name = value }, nil
		},
	},
	"rescan-interval": {
		get: func(settings service.Settings) string { return settings.RescanInterval.String() },
		parse: func(value string) (func(*service.Settings), error) {
			interval, err := time.ParseDuration(value)
			if err != nil {
				return nil, err
			}

			if interval < 0 {
				return nil, errors.New("must not be negative")
			}

			return func(settings *service.Settings) { settings.RescanInterval = interval }, nil
		},
	},
	"cloud": {
		get: func(settings service.Settings) string { return settings.Cloud },
		parse: func(value string) (func(*service.Settings), error) {
			parsed, err := url.Parse(value)
			if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
				return nil, errors.New("want an http(s) URL")
			}

			return func(settings *service.Settings) { settings.Cloud = value }, nil
		},
	},
	"relay-allow-lan": {
		get: func(settings service.Settings) string { return strconv.FormatBool(settings.RelayAllowLAN) },
		parse: func(value string) (func(*service.Settings), error) {
			if value != "true" && value != "false" {
				return nil, errors.New("want true or false")
			}

			return func(settings *service.Settings) { settings.RelayAllowLAN = value == "true" }, nil
		},
	},
}

func (c *cli) config(args []string) int {
	const usageLine = "usage: watchools-worker config get <key> | set <key> <value> (keys: " + configKeys + ")"

	switch {
	case len(args) == 2 && args[0] == "get":
		return c.getConfig(args[1])
	case len(args) == 3 && args[0] == "set":
		return c.setConfig(args[1], args[2])
	}

	return c.usageError(usageLine)
}

func (c *cli) getConfig(key string) int {
	entry, ok := configKeyTable[key]
	if !ok {
		return c.usageError("unknown key %q; keys: %s", key, configKeys)
	}

	svc, err := c.service()
	if err != nil {
		return c.fail(err)
	}

	settings, err := svc.ReadSettings(c.ctx)
	if err != nil {
		return c.fail(err)
	}

	fmt.Fprintln(c.stdout, entry.get(settings))

	return exitOK
}

func (c *cli) setConfig(key, value string) int {
	entry, ok := configKeyTable[key]
	if !ok {
		return c.usageError("unknown key %q; keys: %s", key, configKeys)
	}

	apply, err := entry.parse(value)
	if err != nil {
		return c.usageError("config set %s: %v", key, err)
	}

	return c.rewrite(func(settings *service.Settings) (bool, error) {
		apply(settings)

		return true, nil
	})
}

func (c *cli) selfUpdate(args []string) int {
	flags := c.flags("update")
	release := flags.String("version", "", "release to install, e.g. v1.2.0 (allows a downgrade)")
	check := flags.Bool("check", false, "name the release without installing it")

	if code, done := parse(flags, args); done {
		return code
	}

	// The installed binary is what the service runs, wherever this copy is.
	target, err := c.installedBinary()
	if err != nil {
		return c.fail(err)
	}

	result, err := c.update(c.ctx, update.Options{
		Version: *release,
		Check:   *check,
		Target:  target,
	})

	switch {
	case errors.Is(err, update.ErrNoNewer):
		fmt.Fprintf(c.stdout, "already on %s\n", result.To)

		return exitOK
	case err != nil:
		return c.fail(err)
	case !result.Updated:
		fmt.Fprintf(c.stdout, "update available: %s -> %s\n", result.From, result.To)

		return exitOK
	}

	fmt.Fprintf(c.stdout, "Updated %s -> %s.\n", result.From, result.To)

	return c.restartAfterUpdate()
}

// installedBinary is the binary the installed service runs, empty when none
// is installed, which update reads as this executable.
func (c *cli) installedBinary() (string, error) {
	svc, err := c.service()
	if err != nil {
		return "", err
	}

	binary, err := svc.Binary(c.ctx)
	if errors.Is(err, service.ErrNotInstalled) {
		return "", nil
	}

	return binary, err
}

func (c *cli) restartAfterUpdate() int {
	svc, err := c.service()
	if err == nil {
		err = svc.Restart(c.ctx)
	}

	switch {
	case errors.Is(err, service.ErrNotInstalled):
		fmt.Fprintln(c.stdout, "The service is not installed; restart it yourself to run the new binary.")

		return exitOK
	case err != nil:
		fmt.Fprintln(c.stderr, "the binary is replaced, but the service did not restart:")

		return c.fail(err)
	}

	fmt.Fprintln(c.stdout, "Restarted the service.")

	return exitOK
}

// askTerminal puts prompt to the controlling terminal, since stdin may be a
// pipe. Enter and anything but n is yes; closed input is no.
func askTerminal(prompt string) (bool, error) {
	input, output, closeTerminal, err := openTerminal()
	if err != nil {
		return false, err
	}

	defer closeTerminal()

	fmt.Fprintf(output, "%s [Y/n] ", prompt)

	answer, err := bufio.NewReader(input).ReadString('\n')
	if errors.Is(err, io.EOF) && answer == "" {
		return false, nil
	}

	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}

	return !strings.HasPrefix(strings.ToLower(strings.TrimSpace(answer)), "n"), nil
}

// openTerminal is /dev/tty, or on Windows the console stdin is when it is one.
func openTerminal() (io.Reader, io.Writer, func(), error) {
	if runtime.GOOS == "windows" {
		info, err := os.Stdin.Stat()
		if err != nil || info.Mode()&os.ModeCharDevice == 0 {
			return nil, nil, nil, errNoTerminal
		}

		return os.Stdin, os.Stderr, func() {}, nil
	}

	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%w: %v", errNoTerminal, err)
	}

	return tty, tty, func() { _ = tty.Close() }, nil
}

// quoteAll joins args for a shell, quoting those a shell would split.
func quoteAll(args []string) string {
	quoted := make([]string, 0, len(args))

	for _, arg := range args {
		if arg == "" || strings.ContainsAny(arg, " \t\n'\"$`\\") {
			arg = "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
		}

		quoted = append(quoted, arg)
	}

	return strings.Join(quoted, " ")
}
