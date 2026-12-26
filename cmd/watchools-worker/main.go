// Command watchools-worker pairs with the Watchools cloud and serves the
// owner's media folders on the home network.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/watchools/worker/internal/admin"
	"github.com/watchools/worker/internal/runner"
	"github.com/watchools/worker/internal/scan"
	"github.com/watchools/worker/internal/service"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2

	defaultListen = ":8737"
	stateDirName  = ".watchools-worker"
	fallbackName  = "watchools-worker"

	// cloudEnv is the default of --cloud, else defaultCloud.
	cloudEnv     = "WATCHOOLS_CLOUD"
	defaultCloud = "https://api.watchools.com/api/v1"

	// rootsEnv lists the roots when no --root is given, separated as PATH is.
	rootsEnv = "WATCHOOLS_WORKER_ROOTS"

	// advertiseEnv lets a container set --advertise without a command line.
	advertiseEnv = "WATCHOOLS_WORKER_ADVERTISE"

	// cloudflaredEnv and remoteURLEnv are the defaults of --cloudflared and
	// --remote-url. tunnelTokenEnv has no flag: a flag would put the token in
	// argv, where any local user can read it.
	cloudflaredEnv     = "WATCHOOLS_WORKER_CLOUDFLARED"
	remoteURLEnv       = "WATCHOOLS_WORKER_REMOTE_URL"
	tunnelTokenEnv     = "WATCHOOLS_WORKER_TUNNEL_TOKEN"
	defaultCloudflared = "cloudflared"

	// rescanIntervalEnv is the default of --rescan-interval.
	rescanIntervalEnv     = "WATCHOOLS_WORKER_RESCAN_INTERVAL"
	defaultRescanInterval = 30 * time.Minute

	// nameEnv is the default of --name, else the host name.
	nameEnv = "WATCHOOLS_WORKER_NAME"

	// relayAllowLANEnv is the default of --relay-allow-lan, which the Linux
	// installer writes to the env file.
	relayAllowLANEnv = "WATCHOOLS_WORKER_RELAY_ALLOW_LAN"

	// corsOriginsEnv lists web origins, comma separated, allowed beside the
	// cloud's web_origins, for a walk of a local web build.
	corsOriginsEnv = "WATCHOOLS_WORKER_CORS_ORIGINS"

	// uploadRootEnv is the default of --upload-root; unset, uploads are off.
	uploadRootEnv = "WATCHOOLS_WORKER_UPLOAD_ROOT"

	// recordingsRootEnv is the default of --recordings-root; unset, nothing
	// is recorded.
	recordingsRootEnv = "WATCHOOLS_WORKER_RECORDINGS_ROOT"
)

const usage = `usage: watchools-worker <command> [flags]

commands:
  install    install the service and start it
               [--root <dir>]... [--cloud <url>] [--name <name>] [--dry-run] [--yes]
  uninstall  stop and remove the service [--purge] [--yes]
  start      start the service
  stop       stop the service
  restart    restart the service
  status     show the worker's state [--json]
  logs       print the worker's log [-f]
  pair       get a pair code for the app's Add source > Watchools Server
  unpair     delete the worker from the cloud and forget the pairing [--yes]
  roots      list | add <dir> | remove <dir>: the folders the worker may expose
  config     get <key> | set <key> <value>: name, rescan-interval, cloud or
               relay-allow-lan (true lets the IPTV relay reach a provider on the home network)
  doctor     check the tools, the admin socket, the cloud and the roots
  update     replace this binary with the latest release [--version <vX>] [--check]
  version    print the version and protocol
  run        serve the library and keep polling the cloud (what the service runs)

Write commands on Linux need root: run them with sudo.

run flags:
  --cloud <url>       cloud API base (default $` + cloudEnv + `, else
                      ` + defaultCloud + `)
  --root <dir>        folder the owner may expose (repeatable, required; default
                      $` + rootsEnv + `, a path list like PATH)
  --state <dir>       state directory (default ~/` + stateDirName + `)
  --listen <addr>     LAN listen address (default ` + defaultListen + `)
  --advertise <h:p>   endpoint to report instead of the detected addresses
                      (default $` + advertiseEnv + `)
  --remote-url <url>  https://host[:port] the worker is reachable on from outside
                      (default $` + remoteURLEnv + `); with $` + tunnelTokenEnv + `
                      cloudflared runs that tunnel, without it the URL is the
                      owner's own reverse proxy
  --cloudflared <bin> cloudflared executable (default $` + cloudflaredEnv + `, else
                      ` + defaultCloudflared + ` on PATH)
  --rescan-interval <d>  rescan and upload every folder this often, e.g. 30m; 0 turns
                      it off (default $` + rescanIntervalEnv + `, else 30m)
  --name <name>       name shown in the app (default $` + nameEnv + `, else the
                      host name)
  --relay-allow-lan   let the IPTV relay reach its provider on the home network
                      (default $` + relayAllowLANEnv + `, else false); $` + corsOriginsEnv + `
                      adds web origins, comma separated, to the cloud's
  --upload-root <dir> take uploads from the app into this directory, which must not
                      be or hold a media root (default $` + uploadRootEnv + `, else
                      off); it is offered in the app's folder tree beside the roots
  --recordings-root <dir>
                      record the channels scheduled in the app into this directory,
                      which must not be or hold a media or uploads root (default
                      $` + recordingsRootEnv + `, else off); needs ffmpeg
  --admin <path>      admin socket for status, pair and unpair (default
                      $RUNTIME_DIRECTORY/admin.sock, else <state>/admin.sock;
                      \\.\pipe\watchools-worker on Windows)
`

// stringList is a repeatable string flag.
type stringList []string

func (l *stringList) String() string {
	return strings.Join(*l, ",")
}

func (l *stringList) Set(value string) error {
	*l = append(*l, value)

	return nil
}

// common holds the flags that name the worker and where it keeps its state.
type common struct {
	cloud string
	state string
	name  string
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run dispatches one subcommand against the real host and returns the process
// exit code.
func run(args []string, stdout, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return newCLI(ctx, stdout, stderr).dispatch(args)
}

func runServe(args []string, stderr io.Writer) int {
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.SetOutput(stderr)

	shared := commonFlags(flags)

	var flaggedRoots stringList
	flags.Var(&flaggedRoots, "root", "folder the owner may expose (repeatable, required; default $"+rootsEnv+")")
	listen := flags.String("listen", defaultListen, "LAN listen address")
	advertise := flags.String(
		"advertise",
		os.Getenv(advertiseEnv),
		"host:port to report instead of the detected addresses",
	)
	remoteURL := flags.String(
		"remote-url",
		os.Getenv(remoteURLEnv),
		"https://host[:port] the worker is reachable on from outside",
	)
	cloudflared := flags.String("cloudflared", envOr(cloudflaredEnv, defaultCloudflared), "cloudflared executable")

	rescanDefault, err := durationEnv(rescanIntervalEnv, defaultRescanInterval)
	if err != nil {
		fmt.Fprintf(stderr, "$%s: %v\n", rescanIntervalEnv, err)

		return exitUsage
	}

	rescanInterval := flags.Duration("rescan-interval", rescanDefault, "rescan every folder this often; 0 is off")

	relayAllowLANDefault, err := boolEnv(relayAllowLANEnv)
	if err != nil {
		fmt.Fprintf(stderr, "$%s: %v\n", relayAllowLANEnv, err)

		return exitUsage
	}

	relayAllowLAN := flags.Bool(
		"relay-allow-lan",
		relayAllowLANDefault,
		"let the IPTV relay fetch from loopback and private addresses",
	)
	adminPath := flags.String(
		"admin",
		"",
		"admin socket path (default $RUNTIME_DIRECTORY/admin.sock, else <state>/admin.sock)",
	)
	uploadRoot := flags.String(
		"upload-root",
		os.Getenv(uploadRootEnv),
		"directory app uploads are written into; empty is off",
	)
	recordingsRoot := flags.String(
		"recordings-root",
		os.Getenv(recordingsRootEnv),
		"directory recordings are written into; empty is off",
	)

	if code, done := parse(flags, args); done {
		return code
	}

	if *rescanInterval < 0 {
		fmt.Fprintln(stderr, "--rescan-interval must not be negative")

		return exitUsage
	}

	if code, ok := shared.check(stderr); !ok {
		return code
	}

	roots := rootsOrEnv(flaggedRoots)
	if len(roots) == 0 {
		fmt.Fprintf(stderr, "--root is required (or $%s)\n", rootsEnv)

		return exitUsage
	}

	if *uploadRoot != "" {
		if err := checkWriteRoot(*uploadRoot, roots); err != nil {
			fmt.Fprintf(stderr, "--upload-root: %v\n", err)

			return exitUsage
		}

		// The app adds the uploads root as a folder like any root.
		roots = append(roots, *uploadRoot)
	}

	if *recordingsRoot != "" {
		if err := checkWriteRoot(*recordingsRoot, roots); err != nil {
			fmt.Fprintf(stderr, "--recordings-root: %v\n", err)

			return exitUsage
		}

		// Finished recordings are indexed like the files of any root.
		roots = append(roots, *recordingsRoot)
	}

	remoteHost, err := parseRemoteURL(*remoteURL)
	if err != nil {
		fmt.Fprintf(stderr, "--remote-url: %v\n", err)

		return exitUsage
	}

	tunnelToken := os.Getenv(tunnelTokenEnv)
	if tunnelToken != "" && remoteHost == "" {
		fmt.Fprintf(stderr, "$%s needs --remote-url, the tunnel's public hostname\n", tunnelTokenEnv)

		return exitUsage
	}

	// The default socket lives in the state directory, known only now.
	if *adminPath == "" {
		*adminPath = admin.DefaultListenPath(shared.state)
	}

	serve := func(ctx context.Context, logger *log.Logger) error {
		return runner.New(runner.Config{
			CloudURL:       shared.cloud,
			Roots:          roots,
			StateDir:       shared.state,
			Listen:         *listen,
			Advertise:      *advertise,
			Cloudflared:    *cloudflared,
			TunnelToken:    tunnelToken,
			RemoteHost:     remoteHost,
			Name:           shared.name,
			RescanInterval: *rescanInterval,
			Admin:          *adminPath,
			RelayAllowLAN:  *relayAllowLAN,
			CORSOrigins:    listEnv(corsOriginsEnv),
			UploadRoot:     *uploadRoot,
			RecordingsRoot: *recordingsRoot,
			Prober:         scan.NewFFProbe(),
			Logger:         logger,
		}).Run(ctx)
	}

	underSCM, err := service.IsService()
	if err != nil {
		fmt.Fprintf(stderr, "service manager: %v\n", err)

		return exitFailure
	}

	if underSCM {
		return runUnderSCM(stderr, serve)
	}

	logger := log.New(stderr, "", log.LstdFlags)

	return finish(logger, func(ctx context.Context) error {
		return serve(ctx, logger)
	})
}

// runUnderSCM serves as a Windows service. RunAsService points os.Stderr at
// worker.log before it calls back, so the logger is built from os.Stderr
// inside the callback, and the run error is logged there, while the file is
// still open.
func runUnderSCM(stderr io.Writer, serve func(context.Context, *log.Logger) error) int {
	err := service.RunAsService(context.Background(), func(ctx context.Context) error {
		logger := log.New(os.Stderr, "", log.LstdFlags)

		err := serve(ctx, logger)
		if err != nil {
			logger.Print(err)
		}

		return err
	})
	if err != nil {
		fmt.Fprintln(stderr, err)

		return exitFailure
	}

	return exitOK
}

func commonFlags(flags *flag.FlagSet) *common {
	shared := &common{}

	flags.StringVar(&shared.cloud, "cloud", envOr(cloudEnv, defaultCloud), "cloud API base")
	flags.StringVar(&shared.state, "state", defaultStateDir(), "state directory")
	flags.StringVar(&shared.name, "name", envOr(nameEnv, defaultName()), "name shown in the app")

	return shared
}

// parse parses args; done is true when the command ends here, with code.
// --help is a successful exit.
func parse(flags *flag.FlagSet, args []string) (int, bool) {
	err := flags.Parse(args)
	switch {
	case errors.Is(err, flag.ErrHelp):
		return exitOK, true
	case err != nil:
		return exitUsage, true
	case flags.NArg() > 0:
		fmt.Fprintf(flags.Output(), "unexpected argument %q\n", flags.Arg(0))

		return exitUsage, true
	}

	return exitOK, false
}

func (c *common) check(stderr io.Writer) (int, bool) {
	if c.cloud == "" {
		fmt.Fprintln(stderr, "--cloud is required")

		return exitUsage, false
	}

	if c.state == "" {
		fmt.Fprintln(stderr, "--state is required: the home directory is unknown")

		return exitUsage, false
	}

	return exitOK, true
}

// parseRemoteURL returns the host (host or host:port) of an https origin
// such as https://media.example.com; empty input is no remote.
func parseRemoteURL(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return "", errors.New("not a URL")
	}

	if parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil ||
		strings.Trim(parsed.Path, "/") != "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("want https://host[:port] with no path")
	}

	return parsed.Host, nil
}

// checkWriteRoot refuses a directory the worker is to write into (uploads,
// recordings) that is not an absolute directory, or that is, lies below or
// holds one of roots: no media root may become writable. Both sides are
// compared as configured and as resolved, so a link cannot hide an overlap.
func checkWriteRoot(dir string, roots []string) error {
	if !filepath.IsAbs(dir) {
		return errors.New("must be an absolute path")
	}

	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return fmt.Errorf("cannot be resolved: %w", err)
	}

	if info, err := os.Stat(resolved); err != nil || !info.IsDir() {
		return errors.New("must be an existing directory")
	}

	dirForms := []string{
		filepath.Clean(dir),
		resolved,
	}

	for _, root := range roots {
		rootForms := []string{
			filepath.Clean(root),
		}

		if target, err := filepath.EvalSymlinks(root); err == nil {
			rootForms = append(rootForms, target)
		}

		for _, written := range dirForms {
			for _, media := range rootForms {
				if within(written, media) || within(media, written) {
					return fmt.Errorf("overlaps the root %s", root)
				}
			}
		}
	}

	return nil
}

// within reports whether path is dir or lies below it. Both must be clean.
func within(path, dir string) bool {
	prefix := strings.TrimSuffix(dir, string(filepath.Separator)) + string(filepath.Separator)

	return path == dir || strings.HasPrefix(path, prefix)
}

// rootsOrEnv is the --root list, or, when no flag names a root, the
// non-empty entries of $WATCHOOLS_WORKER_ROOTS split on the OS path-list
// separator (":" on Unix, ";" on Windows).
func rootsOrEnv(flagged stringList) []string {
	if len(flagged) > 0 {
		return flagged
	}

	var roots []string
	for _, root := range filepath.SplitList(os.Getenv(rootsEnv)) {
		if root != "" {
			roots = append(roots, root)
		}
	}

	return roots
}

// envOr is the value of the environment variable name, or fallback when it
// is unset or empty.
func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}

	return fallback
}

// durationEnv parses the environment variable name as a Go duration (30m,
// 1h), or returns fallback when it is unset or empty.
func durationEnv(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}

	return time.ParseDuration(value)
}

// boolEnv parses the environment variable name as a Go bool, false when it
// is unset or empty.
func boolEnv(name string) (bool, error) {
	value := os.Getenv(name)
	if value == "" {
		return false, nil
	}

	return strconv.ParseBool(value)
}

// listEnv is the non-empty, trimmed entries of the comma separated
// environment variable name.
func listEnv(name string) []string {
	var entries []string

	for entry := range strings.SplitSeq(os.Getenv(name), ",") {
		if entry = strings.TrimSpace(entry); entry != "" {
			entries = append(entries, entry)
		}
	}

	return entries
}

// finish runs action until SIGINT or SIGTERM, which is a clean exit.
func finish(logger *log.Logger, action func(context.Context) error) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := action(ctx); err != nil {
		logger.Print(err)

		return exitFailure
	}

	return exitOK
}

// defaultStateDir is ~/.watchools-worker, or empty when the home directory
// is unknown (a service without HOME), which makes --state required.
func defaultStateDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}

	return filepath.Join(home, stateDirName)
}

func defaultName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return fallbackName
	}

	return host
}
