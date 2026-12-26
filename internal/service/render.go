package service

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/watchools/worker/internal/admin"
)

const (
	// DefaultCloud is the cloud a fresh install runs against.
	DefaultCloud = "https://api.watchools.com/api/v1"

	// DefaultRescanInterval is the worker's own --rescan-interval default.
	DefaultRescanInterval = 30 * time.Minute

	serviceName  = "watchools-worker"
	launchdLabel = "com.watchools.worker"

	// agentPath is the launchd agent's PATH, where it finds ffprobe and cloudflared.
	agentPath = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"

	linuxBinary      = "/usr/local/bin/watchools-worker"
	linuxStateDir    = "/var/lib/watchools-worker"
	linuxCacheDir    = "/var/cache/watchools-worker"
	linuxEnvFile     = "/etc/watchools-worker.env"
	linuxUnitFile    = "/etc/systemd/system/watchools-worker.service"
	linuxDropInDir   = "/etc/systemd/system/watchools-worker.service.d"
	linuxDropInFile  = linuxDropInDir + "/roots.conf"
	linuxAdminSocket = "/run/watchools-worker/admin.sock"
	linuxDefaultRoot = "/srv/media"

	windowsServiceName = admin.WindowsServiceName
	windowsAccount     = `NT SERVICE\` + windowsServiceName
	windowsDirName     = "Watchools Worker"

	envCloud         = "WATCHOOLS_CLOUD"
	envRoots         = "WATCHOOLS_WORKER_ROOTS"
	envName          = "WATCHOOLS_WORKER_NAME"
	envRescan        = "WATCHOOLS_WORKER_RESCAN_INTERVAL"
	envRelayAllowLAN = "WATCHOOLS_WORKER_RELAY_ALLOW_LAN"
	envUploadRoot    = "WATCHOOLS_WORKER_UPLOAD_ROOT"

	flagUploadRoot = "--upload-root"

	envRecordingsRoot  = "WATCHOOLS_WORKER_RECORDINGS_ROOT"
	flagRecordingsRoot = "--recordings-root"

	// flagRelayAllowLAN is the one boolean run flag the installer owns: it is
	// written --relay-allow-lan=true, and a bare --relay-allow-lan takes no
	// value.
	flagRelayAllowLAN = "--relay-allow-lan"

	// darwinLinkDir is where the macOS install links the binary, so a shell
	// finds it on its default PATH.
	darwinLinkDir = "/usr/local/bin"

	// darwinPathHint is the shell line for a Mac where the link is not made.
	darwinPathHint = `export PATH="$HOME/.watchools-worker/bin:$PATH"`

	// hiddenValue stands in for an environment value a dry run must not print.
	hiddenValue = "(hidden)"

	// The well-known SIDs a Windows state directory may already be owned by.
	sidSystem         = "S-1-5-18"
	sidAdministrators = "S-1-5-32-544"
)

// ownedRunFlags are the run flags the installer writes, each with a value
// but flagRelayAllowLAN; every other argument of an installed agent is the
// owner's and is kept.
var ownedRunFlags = []string{
	"--cloud",
	"--root",
	"--name",
	"--rescan-interval",
	"--state",
	flagRelayAllowLAN,
	flagUploadRoot,
	flagRecordingsRoot,
}

// windowsTools are the converters an install warns about when the service's
// machine PATH lacks them.
var windowsTools = []string{
	"ffmpeg",
	"ffprobe",
}

// supplementaryGroups are the device groups that own /dev/dri, for hardware
// transcoding; the unit names only those that exist on the host.
var supplementaryGroups = []string{
	"render",
	"video",
}

// ownedEnvKeys are the env file keys the installer writes; every other line
// (the owner's WATCHOOLS_WORKER_TUNNEL_TOKEN, say) survives a rewrite.
var ownedEnvKeys = []string{
	envCloud,
	envRoots,
	envName,
	envRescan,
	envRelayAllowLAN,
	envUploadRoot,
	envRecordingsRoot,
}

// validate refuses settings the worker could not run with.
func validate(s Settings) error {
	parsed, err := url.Parse(s.Cloud)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("the cloud must be an http(s) URL: %q", s.Cloud)
	}

	if len(s.Roots) == 0 {
		return errors.New("at least one root is required")
	}

	// A control character would end a line of the env file or garble the
	// terminal that prints the name.
	if strings.ContainsFunc(s.Name, unicode.IsControl) {
		return fmt.Errorf("a control character in the name is not supported: %q", s.Name)
	}

	if s.RescanInterval < 0 {
		return errors.New("the rescan interval must not be negative")
	}

	return nil
}

// runArgs are the worker's arguments after the executable: run with every
// setting as a flag, so the service carries its whole configuration.
func runArgs(s Settings, stateDir string) []string {
	args := []string{
		"run",
		"--cloud",
		s.Cloud,
	}

	for _, root := range s.Roots {
		args = append(args, "--root", root)
	}

	args = append(args, "--state", stateDir)

	if s.Name != "" {
		args = append(args, "--name", s.Name)
	}

	args = append(args, "--rescan-interval", s.RescanInterval.String())

	// A Go bool flag takes its value only in the = form.
	if s.RelayAllowLAN {
		args = append(args, flagRelayAllowLAN+"=true")
	}

	if s.UploadRoot != "" {
		args = append(args, flagUploadRoot, s.UploadRoot)
	}

	if s.RecordingsRoot != "" {
		args = append(args, flagRecordingsRoot, s.RecordingsRoot)
	}

	return args
}

// parseRunArgs reads Settings back from runArgs output, a flag given as
// --flag value or --flag=value (a bare --relay-allow-lan is true); a missing
// --rescan-interval (an install.sh agent) is the default, other flags are
// ignored.
func parseRunArgs(args []string) (Settings, error) {
	settings := Settings{
		Cloud:          DefaultCloud,
		RescanInterval: DefaultRescanInterval,
	}

	for i := 0; i < len(args); i++ {
		flag, value, inline := strings.Cut(args[i], "=")

		switch flag {
		case "--cloud", "--root", "--name", "--rescan-interval", "--state", "--admin", flagUploadRoot,
			flagRecordingsRoot:
		case flagRelayAllowLAN:
			allow, err := parseBoolFlag(value, inline)
			if err != nil {
				return Settings{}, err
			}

			settings.RelayAllowLAN = allow

			continue
		default:
			continue
		}

		if !inline {
			if i+1 == len(args) {
				return Settings{}, fmt.Errorf("%s has no value", flag)
			}

			i++
			value = args[i]
		}

		switch flag {
		case "--cloud":
			settings.Cloud = value
		case "--root":
			settings.Roots = append(settings.Roots, value)
		case "--name":
			settings.Name = value
		case flagUploadRoot:
			settings.UploadRoot = value
		case flagRecordingsRoot:
			settings.RecordingsRoot = value
		case "--rescan-interval":
			interval, err := time.ParseDuration(value)
			if err != nil {
				return Settings{}, fmt.Errorf("--rescan-interval: %w", err)
			}

			settings.RescanInterval = interval
		}
	}

	return settings, nil
}

// parseBoolFlag reads a boolean run flag: bare is true, else its = value.
func parseBoolFlag(value string, inline bool) (bool, error) {
	if !inline {
		return true, nil
	}

	allow, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s: %w", flagRelayAllowLAN, err)
	}

	return allow, nil
}

// extraRunArgs are the arguments of an installed run command the installer
// does not own, in their order: a flag the owner added by hand (--remote-url,
// --advertise, --admin) comes with its value.
func extraRunArgs(args []string) []string {
	var extra []string

	for i := 0; i < len(args); i++ {
		if i == 0 && args[0] == "run" {
			continue
		}

		flag, _, inline := strings.Cut(args[i], "=")
		if slices.Contains(ownedRunFlags, flag) {
			if !inline && flag != flagRelayAllowLAN {
				i++
			}

			continue
		}

		extra = append(extra, args[i])
	}

	return extra
}

// renderUnit is the systemd unit. groupExists answers whether a host group
// exists; its error fails the render.
func renderUnit(groupExists func(name string) (bool, error)) (string, error) {
	var groups []string

	for _, group := range supplementaryGroups {
		exists, err := groupExists(group)
		if err != nil {
			return "", fmt.Errorf("look up group %s: %w", group, err)
		}

		if exists {
			groups = append(groups, group)
		}
	}

	var unit strings.Builder

	unit.WriteString("[Unit]\n" +
		"Description=Watchools Worker\n" +
		"Wants=network-online.target\n" +
		"After=network-online.target\n" +
		"\n" +
		"[Service]\n" +
		"Type=simple\n" +
		"User=" + serviceName + "\n" +
		"Group=" + serviceName + "\n")

	if len(groups) > 0 {
		unit.WriteString("SupplementaryGroups=" + strings.Join(groups, " ") + "\n")
	}

	unit.WriteString("# The cloud, roots, name and rescan interval come from this file, written by\n" +
		"# watchools-worker install; the worker reads them itself.\n" +
		"EnvironmentFile=" + linuxEnvFile + "\n" +
		"StateDirectory=" + serviceName + "\n" +
		"RuntimeDirectory=" + serviceName + "\n" +
		"CacheDirectory=" + serviceName + "\n" +
		"ExecStart=" + linuxBinary + " run --state " + linuxStateDir + " --admin " + linuxAdminSocket + "\n" +
		"Restart=on-failure\n" +
		"RestartSec=5\n" +
		"\n" +
		"NoNewPrivileges=true\n" +
		"ProtectSystem=strict\n" +
		"ProtectHome=read-only\n" +
		"PrivateTmp=true\n" +
		"# ReadOnlyPaths for the media roots is in " + serviceName + ".service.d/roots.conf.\n" +
		"\n" +
		"[Install]\n" +
		"WantedBy=multi-user.target\n")

	return unit.String(), nil
}

// checkLinuxRoot refuses a root the env file's ":" list or the unit's quoting
// would mangle.
func checkLinuxRoot(root string) error {
	if strings.ContainsAny(root, "\":%\\\r\n") {
		return fmt.Errorf(`unsupported character in root (one of " : %% \ or a newline): %q`, root)
	}

	return nil
}

// renderEnv is the env file: the keys the installer owns (relay-allow-lan
// only when on, the upload root only when set), then every other line of
// existing as it was.
func renderEnv(s Settings, existing string) string {
	var env strings.Builder

	fmt.Fprintf(&env, "%s=%s\n", envCloud, envQuote(s.Cloud))
	fmt.Fprintf(&env, "%s=%s\n", envRoots, envQuote(strings.Join(s.Roots, ":")))
	fmt.Fprintf(&env, "%s=%s\n", envName, envQuote(s.Name))
	fmt.Fprintf(&env, "%s=%s\n", envRescan, envQuote(s.RescanInterval.String()))

	if s.RelayAllowLAN {
		fmt.Fprintf(&env, "%s=%s\n", envRelayAllowLAN, envQuote("true"))
	}

	if s.UploadRoot != "" {
		fmt.Fprintf(&env, "%s=%s\n", envUploadRoot, envQuote(s.UploadRoot))
	}

	if s.RecordingsRoot != "" {
		fmt.Fprintf(&env, "%s=%s\n", envRecordingsRoot, envQuote(s.RecordingsRoot))
	}

	for _, line := range foreignEnvLines(existing) {
		env.WriteString(line + "\n")
	}

	return env.String()
}

// renderEnvShown is what a dry run prints for the env file: the owned keys
// and a count of the rest, which may hold the tunnel token.
func renderEnvShown(s Settings, existing string) string {
	owned := renderEnv(s, "")
	kept := len(foreignEnvLines(existing))

	switch kept {
	case 0:
		return owned
	case 1:
		return owned + "1 other line kept\n"
	default:
		return owned + fmt.Sprintf("%d other lines kept\n", kept)
	}
}

// foreignEnvLines are the non-empty lines of an env file that set no owned key.
func foreignEnvLines(text string) []string {
	var lines []string

	for line := range strings.SplitSeq(text, "\n") {
		if line == "" || ownedEnvLine(line) {
			continue
		}

		lines = append(lines, line)
	}

	return lines
}

func ownedEnvLine(line string) bool {
	for _, key := range ownedEnvKeys {
		if strings.HasPrefix(line, key+"=") {
			return true
		}
	}

	return false
}

// parseEnv reads Settings from an env file; a key it lacks is the worker's
// own default.
func parseEnv(text string) (Settings, error) {
	settings := Settings{
		Cloud:          DefaultCloud,
		RescanInterval: DefaultRescanInterval,
	}

	for line := range strings.SplitSeq(text, "\n") {
		key, raw, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}

		value := envUnquote(raw)

		switch key {
		case envCloud:
			if value != "" {
				settings.Cloud = value
			}
		case envRoots:
			settings.Roots = nil

			for root := range strings.SplitSeq(value, ":") {
				if root != "" {
					settings.Roots = append(settings.Roots, root)
				}
			}
		case envName:
			settings.Name = value
		case envRescan:
			if value == "" {
				continue
			}

			interval, err := time.ParseDuration(value)
			if err != nil {
				return Settings{}, fmt.Errorf("%s: %w", envRescan, err)
			}

			settings.RescanInterval = interval
		case envRelayAllowLAN:
			if value == "" {
				continue
			}

			allow, err := strconv.ParseBool(value)
			if err != nil {
				return Settings{}, fmt.Errorf("%s: %w", envRelayAllowLAN, err)
			}

			settings.RelayAllowLAN = allow
		case envUploadRoot:
			settings.UploadRoot = value
		case envRecordingsRoot:
			settings.RecordingsRoot = value
		}
	}

	return settings, nil
}

// envQuote double-quotes a value the way systemd's EnvironmentFile reads it
// back, with backslash and double quote escaped.
func envQuote(value string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(value) + `"`
}

// envUnquote undoes envQuote, a single-quoted value, or nothing (an
// install.sh WATCHOOLS_CLOUD line was unquoted).
func envUnquote(raw string) string {
	if len(raw) >= 2 && raw[0] == '\'' && raw[len(raw)-1] == '\'' {
		return raw[1 : len(raw)-1]
	}

	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return raw
	}

	inner := raw[1 : len(raw)-1]

	var value strings.Builder
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			i++
		}

		value.WriteByte(inner[i])
	}

	return value.String()
}

// renderDropIn lets the service read every root and write the upload and
// recordings roots, the only paths besides its own directories
// ProtectSystem=strict leaves writable; "-" lets the unit start while a path
// (an unmounted share) is missing.
func renderDropIn(s Settings) string {
	var dropIn strings.Builder

	dropIn.WriteString("[Service]\n")

	for _, root := range s.Roots {
		fmt.Fprintf(&dropIn, "ReadOnlyPaths=\"-%s\"\n", root)
	}

	if s.UploadRoot != "" {
		fmt.Fprintf(&dropIn, "ReadWritePaths=\"-%s\"\n", s.UploadRoot)
	}

	if s.RecordingsRoot != "" {
		fmt.Fprintf(&dropIn, "ReadWritePaths=\"-%s\"\n", s.RecordingsRoot)
	}

	return dropIn.String()
}

// darwinPaths are where the launchd agent lives under one user's home.
type darwinPaths struct {
	state  string
	binDir string
	binary string
	log    string
	plist  string
}

func newDarwinPaths(home string) darwinPaths {
	state := home + "/.watchools-worker"

	return darwinPaths{
		state:  state,
		binDir: state + "/bin",
		binary: state + "/bin/watchools-worker",
		log:    home + "/Library/Logs/watchools-worker.log",
		plist:  home + "/Library/LaunchAgents/" + launchdLabel + ".plist",
	}
}

// envVar is one EnvironmentVariables entry of a launchd agent.
type envVar struct {
	key   string
	value string
}

// agentExtras are what the owner added to an installed agent by hand: run
// flags the installer does not own and environment variables besides PATH,
// such as WATCHOOLS_WORKER_TUNNEL_TOKEN. A rewrite keeps them.
type agentExtras struct {
	args []string
	env  []envVar
}

// masked is extras with every environment value hidden, for a dry run.
func (e agentExtras) masked() agentExtras {
	env := make([]envVar, 0, len(e.env))

	for _, variable := range e.env {
		env = append(env, envVar{key: variable.key, value: hiddenValue})
	}

	return agentExtras{
		args: e.args,
		env:  env,
	}
}

// renderPlist is the launchd agent; ProgramArguments carry every setting,
// then the owner's own flags, and the admin socket takes its default,
// <state>/admin.sock unless one of those flags names another.
func renderPlist(paths darwinPaths, s Settings, extras agentExtras) string {
	var plist strings.Builder

	plist.WriteString(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>` + launchdLabel + `</string>
	<key>ProgramArguments</key>
	<array>
`)

	args := append([]string{paths.binary}, runArgs(s, paths.state)...)

	for _, arg := range append(args, extras.args...) {
		plist.WriteString("\t\t<string>" + xmlEscape(arg) + "</string>\n")
	}

	plist.WriteString(`	</array>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PATH</key>
		<string>` + agentPath + `</string>
`)

	for _, variable := range extras.env {
		plist.WriteString("\t\t<key>" + xmlEscape(variable.key) + "</key>\n")
		plist.WriteString("\t\t<string>" + xmlEscape(variable.value) + "</string>\n")
	}

	plist.WriteString(`	</dict>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>StandardOutPath</key>
	<string>` + xmlEscape(paths.log) + `</string>
	<key>StandardErrorPath</key>
	<string>` + xmlEscape(paths.log) + `</string>
</dict>
</plist>
`)

	return plist.String()
}

var xmlEscaper = strings.NewReplacer(
	"&", "&amp;",
	"<", "&lt;",
	">", "&gt;",
	`"`, "&quot;",
	"'", "&apos;",
)

func xmlEscape(value string) string {
	return xmlEscaper.Replace(value)
}

// agentPlist is what an installed agent's XML plist runs: ProgramArguments,
// the executable first, and EnvironmentVariables in their order.
type agentPlist struct {
	args []string
	env  []envVar
}

// parsePlist reads the ProgramArguments and EnvironmentVariables of an XML
// plist; one without ProgramArguments is an error.
func parsePlist(data []byte) (agentPlist, error) {
	decoder := xml.NewDecoder(bytes.NewReader(data))

	var (
		agent   agentPlist
		lastKey string
		envKey  string
		inArgs  bool
		inEnv   bool
		found   bool
	)

	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return agentPlist{}, fmt.Errorf("parse plist: %w", err)
		}

		if end, ok := token.(xml.EndElement); ok {
			switch {
			case inArgs && end.Name.Local == "array":
				inArgs = false
			case inEnv && end.Name.Local == "dict":
				inEnv = false
			}

			continue
		}

		start, ok := token.(xml.StartElement)
		if !ok {
			continue
		}

		switch {
		case start.Name.Local == "key":
			var key string
			if err := decoder.DecodeElement(&key, &start); err != nil {
				return agentPlist{}, fmt.Errorf("parse plist: %w", err)
			}

			if inEnv {
				envKey = key
			} else {
				lastKey = key
			}
		case start.Name.Local == "array" && !inEnv && lastKey == "ProgramArguments":
			inArgs = true
			found = true
		case start.Name.Local == "dict" && !inArgs && lastKey == "EnvironmentVariables":
			inEnv = true
		case start.Name.Local == "string" && (inArgs || inEnv):
			var value string
			if err := decoder.DecodeElement(&value, &start); err != nil {
				return agentPlist{}, fmt.Errorf("parse plist: %w", err)
			}

			if inArgs {
				agent.args = append(agent.args, value)
			} else {
				agent.env = append(agent.env, envVar{key: envKey, value: value})
			}
		}
	}

	if !found {
		return agentPlist{}, errors.New("parse plist: no ProgramArguments")
	}

	return agent, nil
}

// windowsPaths are the service's binary, state and log, rendered with
// backslashes on any host so the planner runs everywhere.
type windowsPaths struct {
	binDir string
	binary string
	state  string
	log    string
}

func newWindowsPaths(programFiles, programData string) windowsPaths {
	binDir := programFiles + `\` + windowsDirName
	state := programData + `\` + windowsDirName

	return windowsPaths{
		binDir: binDir,
		binary: binDir + `\watchools-worker.exe`,
		state:  state,
		log:    state + `\worker.log`,
	}
}

// windowsConfig is the part of mgr.Config the installer sets, kept free of
// x/sys/windows so it renders on any host.
type windowsConfig struct {
	DisplayName      string
	Description      string
	ServiceStartName string
	BinaryPath       string
	Args             []string
}

func newWindowsConfig(paths windowsPaths, s Settings) windowsConfig {
	return windowsConfig{
		DisplayName:      "Watchools Worker",
		Description:      "Serves the owner's media folders to Watchools on the home network.",
		ServiceStartName: windowsAccount,
		BinaryPath:       paths.binary,
		Args:             runArgs(s, paths.state),
	}
}

// driveKind is what GetDriveType says of a drive letter's root.
type driveKind int

const (
	driveLocal driveKind = iota
	driveRemote
)

// checkWindowsRoot accepts an absolute local path or a UNC path. A mapped
// drive letter belongs to one user's logon session, which the service never
// sees, so it is refused with the UNC form to use instead. driveOf gets the
// drive root, such as `Z:\`.
func checkWindowsRoot(root string, driveOf func(drive string) driveKind) error {
	normal := strings.ReplaceAll(root, "/", `\`)

	if strings.HasPrefix(normal, `\\`) {
		return nil
	}

	if len(normal) < 3 || !isDriveLetter(normal[0]) || normal[1] != ':' || normal[2] != '\\' {
		return fmt.Errorf(`root %q must be an absolute path such as D:\Media or a share such as \\server\share`, root)
	}

	drive := strings.ToUpper(normal[:1]) + `:\`
	if driveOf(drive) == driveRemote {
		return fmt.Errorf(
			`root %q is on the mapped network drive %s, which the service cannot see: use the share path, `+
				`such as \\server\share\Media`,
			root,
			drive[:2],
		)
	}

	return nil
}

func isDriveLetter(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// withPathEntry appends entry to a Windows PATH value unless an equal entry
// is already in it, so a reinstall leaves PATH as it was.
func withPathEntry(path string, entry string) string {
	if slices.ContainsFunc(strings.Split(path, ";"), func(existing string) bool {
		return samePathEntry(existing, entry)
	}) {
		return path
	}

	trimmed := strings.TrimRight(path, ";")
	if trimmed == "" {
		return entry
	}

	return trimmed + ";" + entry
}

// withoutPathEntry drops every entry equal to entry from a Windows PATH value
// and leaves the rest as they were.
func withoutPathEntry(path string, entry string) string {
	entries := strings.Split(path, ";")
	kept := slices.DeleteFunc(slices.Clone(entries), func(existing string) bool {
		return samePathEntry(existing, entry)
	})

	if len(kept) == len(entries) {
		return path
	}

	return strings.Join(kept, ";")
}

// samePathEntry compares two PATH entries as Windows does: in any case and
// with or without a trailing backslash.
func samePathEntry(a string, b string) bool {
	a = strings.TrimRight(strings.Trim(a, `"`), `\`)
	b = strings.TrimRight(strings.Trim(b, `"`), `\`)

	return a != "" && strings.EqualFold(a, b)
}

// missingWindowsTools are the converters no directory of an expanded machine
// PATH holds as <dir>\<tool>.exe; exists reports whether a file is there.
func missingWindowsTools(machinePath string, exists func(path string) bool) []string {
	var missing []string

	for _, tool := range windowsTools {
		found := slices.ContainsFunc(strings.Split(machinePath, ";"), func(dir string) bool {
			dir = strings.TrimRight(strings.Trim(dir, `"`), `\`)

			return dir != "" && exists(dir+`\`+tool+".exe")
		})

		if !found {
			missing = append(missing, tool)
		}
	}

	return missing
}

// trustedStateOwner reports whether a state directory that already exists is
// owned by SYSTEM or the Administrators group. Any other owner could have
// planted it, and as its owner could rewrite its ACL after the install
// locked it, so the install refuses to adopt it.
func trustedStateOwner(sid string) bool {
	return sid == sidSystem || sid == sidAdministrators
}
