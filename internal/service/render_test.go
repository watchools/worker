package service

import (
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// groupsOf is a group lookup that knows only the named groups.
func groupsOf(names ...string) func(string) (bool, error) {
	return func(name string) (bool, error) {
		return slices.Contains(names, name), nil
	}
}

func sampleSettings() Settings {
	return Settings{
		Cloud: "https://api.example.test/api/v1",
		Roots: []string{
			"/srv/media/movies",
			"/mnt/tv shows",
		},
		Name:           "Living room",
		RescanInterval: 45 * time.Minute,
	}
}

func TestRenderUnitKeepsTheHardeningAndAddsTheRuntimeAndCacheDirectories(t *testing.T) {
	unit, err := renderUnit(groupsOf("render"))
	if err != nil {
		t.Fatalf("renderUnit: %v", err)
	}

	for _, line := range []string{
		"User=watchools-worker",
		"Group=watchools-worker",
		"EnvironmentFile=/etc/watchools-worker.env",
		"StateDirectory=watchools-worker",
		"RuntimeDirectory=watchools-worker",
		"CacheDirectory=watchools-worker",
		"ExecStart=/usr/local/bin/watchools-worker run --state /var/lib/watchools-worker" +
			" --admin /run/watchools-worker/admin.sock",
		"NoNewPrivileges=true",
		"ProtectSystem=strict",
		"ProtectHome=read-only",
		"PrivateTmp=true",
		"SupplementaryGroups=render",
		"WantedBy=multi-user.target",
	} {
		if !slices.Contains(strings.Split(unit, "\n"), line) {
			t.Errorf("unit lacks %q:\n%s", line, unit)
		}
	}
}

func TestRenderUnitNamesOnlyTheGroupsThatExist(t *testing.T) {
	tests := []struct {
		name   string
		groups []string
		want   string
	}{
		{
			name:   "both",
			groups: []string{"render", "video"},
			want:   "SupplementaryGroups=render video",
		},
		{
			name:   "video only",
			groups: []string{"video"},
			want:   "SupplementaryGroups=video",
		},
		{
			name: "none",
			want: "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			unit, err := renderUnit(groupsOf(test.groups...))
			if err != nil {
				t.Fatalf("renderUnit: %v", err)
			}

			var got string
			for line := range strings.SplitSeq(unit, "\n") {
				if strings.HasPrefix(line, "SupplementaryGroups=") {
					got = line
				}
			}

			if got != test.want {
				t.Errorf("SupplementaryGroups line = %q, want %q", got, test.want)
			}
		})
	}
}

func TestRenderEnvWritesTheFourKeysAndKeepsTheLinesItDoesNotOwn(t *testing.T) {
	existing := strings.Join(
		[]string{
			"WATCHOOLS_CLOUD=https://old.example.test",
			`WATCHOOLS_WORKER_ROOTS="/old"`,
			"WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token",
			"WATCHOOLS_WORKER_REMOTE_URL=https://media.example.test",
		},
		"\n",
	) + "\n"

	env := renderEnv(sampleSettings(), existing)

	want := strings.Join(
		[]string{
			`WATCHOOLS_CLOUD="https://api.example.test/api/v1"`,
			`WATCHOOLS_WORKER_ROOTS="/srv/media/movies:/mnt/tv shows"`,
			`WATCHOOLS_WORKER_NAME="Living room"`,
			`WATCHOOLS_WORKER_RESCAN_INTERVAL="45m0s"`,
			"WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token",
			"WATCHOOLS_WORKER_REMOTE_URL=https://media.example.test",
		},
		"\n",
	) + "\n"

	if env != want {
		t.Errorf("env =\n%s\nwant\n%s", env, want)
	}
}

func TestParseEnvReadsWhatRenderEnvWrote(t *testing.T) {
	settings := sampleSettings()
	settings.Name = `Anil's "den" \ office`

	got, err := parseEnv(renderEnv(settings, "WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token\n"))
	if err != nil {
		t.Fatalf("parseEnv: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("parseEnv = %+v, want %+v", got, settings)
	}
}

func TestParseEnvReadsTheInstallScriptFileWithDefaults(t *testing.T) {
	got, err := parseEnv("WATCHOOLS_CLOUD=https://api.example.test/api/v1\nWATCHOOLS_WORKER_ROOTS=\"/a:/b\"\n")
	if err != nil {
		t.Fatalf("parseEnv: %v", err)
	}

	want := Settings{
		Cloud: "https://api.example.test/api/v1",
		Roots: []string{
			"/a",
			"/b",
		},
		RescanInterval: DefaultRescanInterval,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseEnv = %+v, want %+v", got, want)
	}
}

func TestRenderDropInHasOneOptionalReadOnlyPathPerRoot(t *testing.T) {
	got := renderDropIn(sampleSettings())
	want := "[Service]\n" +
		`ReadOnlyPaths="-/srv/media/movies"` + "\n" +
		`ReadOnlyPaths="-/mnt/tv shows"` + "\n"

	if got != want {
		t.Errorf("drop-in =\n%s\nwant\n%s", got, want)
	}
}

func TestRenderDropInMakesOnlyTheUploadRootWritable(t *testing.T) {
	settings := sampleSettings()
	settings.UploadRoot = "/srv/uploads"

	got := renderDropIn(settings)
	want := "[Service]\n" +
		`ReadOnlyPaths="-/srv/media/movies"` + "\n" +
		`ReadOnlyPaths="-/mnt/tv shows"` + "\n" +
		`ReadWritePaths="-/srv/uploads"` + "\n"

	if got != want {
		t.Errorf("drop-in =\n%s\nwant\n%s", got, want)
	}
}

func TestCheckLinuxRootRefusesWhatTheEnvFileAndUnitWouldMangle(t *testing.T) {
	for _, root := range []string{
		`/a"b`,
		"/a:b",
		"/a%b",
		`/a\b`,
		"/a\nb",
	} {
		if err := checkLinuxRoot(root); err == nil {
			t.Errorf("checkLinuxRoot(%q) = nil, want an error", root)
		}
	}

	if err := checkLinuxRoot("/srv/media/tv shows"); err != nil {
		t.Errorf("checkLinuxRoot(plain) = %v", err)
	}
}

func TestRenderPlistCarriesTheRunFlags(t *testing.T) {
	paths := newDarwinPaths("/Users/owner")
	plist := renderPlist(paths, sampleSettings(), agentExtras{})

	agent, err := parsePlist([]byte(plist))
	if err != nil {
		t.Fatalf("parsePlist: %v", err)
	}

	args := agent.args

	want := []string{
		"/Users/owner/.watchools-worker/bin/watchools-worker",
		"run",
		"--cloud",
		"https://api.example.test/api/v1",
		"--root",
		"/srv/media/movies",
		"--root",
		"/mnt/tv shows",
		"--state",
		"/Users/owner/.watchools-worker",
		"--name",
		"Living room",
		"--rescan-interval",
		"45m0s",
	}

	if !slices.Equal(args, want) {
		t.Errorf("ProgramArguments = %q, want %q", args, want)
	}

	for _, fragment := range []string{
		"<string>com.watchools.worker</string>",
		"<string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin</string>",
		"<string>/Users/owner/Library/Logs/watchools-worker.log</string>",
		"<key>KeepAlive</key>",
	} {
		if !strings.Contains(plist, fragment) {
			t.Errorf("plist lacks %q", fragment)
		}
	}
}

func TestParseRunArgsReadsWhatTheRenderedPlistCarries(t *testing.T) {
	settings := sampleSettings()
	settings.Name = `<Tom & "Jerry">`

	agent, err := parsePlist([]byte(renderPlist(newDarwinPaths("/Users/owner"), settings, agentExtras{})))
	if err != nil {
		t.Fatalf("parsePlist: %v", err)
	}

	got, err := parseRunArgs(agent.args[1:])
	if err != nil {
		t.Fatalf("parseRunArgs: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("parseRunArgs = %+v, want %+v", got, settings)
	}
}

func TestParseRunArgsDefaultsWhatAnInstallScriptAgentLacks(t *testing.T) {
	got, err := parseRunArgs([]string{
		"run",
		"--cloud",
		"https://api.example.test/api/v1",
		"--root",
		"/Users/owner/Movies",
		"--state",
		"/Users/owner/.watchools-worker",
	})
	if err != nil {
		t.Fatalf("parseRunArgs: %v", err)
	}

	want := Settings{
		Cloud: "https://api.example.test/api/v1",
		Roots: []string{
			"/Users/owner/Movies",
		},
		RescanInterval: DefaultRescanInterval,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseRunArgs = %+v, want %+v", got, want)
	}
}

func TestWindowsConfigRunsAsTheVirtualServiceAccount(t *testing.T) {
	paths := newWindowsPaths(`C:\Program Files`, `C:\ProgramData`)
	settings := Settings{
		Cloud: "https://api.example.test/api/v1",
		Roots: []string{
			`D:\Media`,
			`\\nas\movies`,
		},
		RescanInterval: DefaultRescanInterval,
	}

	config := newWindowsConfig(paths, settings)

	if config.ServiceStartName != `NT SERVICE\WatchoolsWorker` {
		t.Errorf("ServiceStartName = %q", config.ServiceStartName)
	}

	if config.BinaryPath != `C:\Program Files\Watchools Worker\watchools-worker.exe` {
		t.Errorf("BinaryPath = %q", config.BinaryPath)
	}

	wantArgs := []string{
		"run",
		"--cloud",
		"https://api.example.test/api/v1",
		"--root",
		`D:\Media`,
		"--root",
		`\\nas\movies`,
		"--state",
		`C:\ProgramData\Watchools Worker`,
		"--rescan-interval",
		"30m0s",
	}

	if !slices.Equal(config.Args, wantArgs) {
		t.Errorf("Args = %q, want %q", config.Args, wantArgs)
	}

	if paths.log != `C:\ProgramData\Watchools Worker\worker.log` {
		t.Errorf("log = %q", paths.log)
	}

	got, err := parseRunArgs(config.Args)
	if err != nil {
		t.Fatalf("parseRunArgs: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("parseRunArgs = %+v, want %+v", got, settings)
	}
}

func TestCheckWindowsRootRefusesAMappedDriveWithAUNCHint(t *testing.T) {
	driveOf := func(drive string) driveKind {
		if drive == `Z:\` {
			return driveRemote
		}

		return driveLocal
	}

	err := checkWindowsRoot(`Z:\Media`, driveOf)
	if err == nil {
		t.Fatal(`checkWindowsRoot(Z:\Media) = nil, want a refusal`)
	}

	if !strings.Contains(err.Error(), `\\server\share`) {
		t.Errorf("error %q has no UNC hint", err)
	}

	for _, root := range []string{
		`C:\Media`,
		`d:/films`,
		`\\nas\movies`,
	} {
		if err := checkWindowsRoot(root, driveOf); err != nil {
			t.Errorf("checkWindowsRoot(%q) = %v", root, err)
		}
	}

	for _, root := range []string{
		`Media`,
		`C:Media`,
		`\Media`,
	} {
		if err := checkWindowsRoot(root, driveOf); err == nil {
			t.Errorf("checkWindowsRoot(%q) = nil, want a refusal", root)
		}
	}
}

func TestValidateRefusesAControlCharacterInTheName(t *testing.T) {
	for _, name := range []string{
		"Den\nroom",
		"Den\rroom",
		"Den\troom",
		"Den\x00room",
		"Den\x1b[31m",
		"Den\u0085room",
	} {
		settings := sampleSettings()
		settings.Name = name

		if err := validate(settings); err == nil {
			t.Errorf("validate(name %q) = nil, want a refusal", name)
		}
	}

	settings := sampleSettings()
	settings.Name = "Salon çatı"

	if err := validate(settings); err != nil {
		t.Errorf("validate(%q) = %v", settings.Name, err)
	}
}

func TestParseRunArgsReadsTheEqualsForm(t *testing.T) {
	got, err := parseRunArgs([]string{
		"run",
		"--cloud=https://api.example.test/api/v1",
		"--root=/srv/media",
		"--rescan-interval=1h",
	})
	if err != nil {
		t.Fatalf("parseRunArgs: %v", err)
	}

	want := Settings{
		Cloud: "https://api.example.test/api/v1",
		Roots: []string{
			"/srv/media",
		},
		RescanInterval: time.Hour,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("parseRunArgs = %+v, want %+v", got, want)
	}
}

func TestExtraRunArgsKeepsWhatTheInstallerDoesNotOwn(t *testing.T) {
	got := extraRunArgs([]string{
		"run",
		"--cloud",
		"https://api.example.test/api/v1",
		"--remote-url",
		"https://media.example.com",
		"--root",
		"/srv/media",
		"--state",
		"/Users/owner/.watchools-worker",
		"--advertise=192.168.1.5:8737",
		"--name=Den",
		"--rescan-interval",
		"30m0s",
		"--admin",
		"/tmp/w/admin.sock",
	})

	want := []string{
		"--remote-url",
		"https://media.example.com",
		"--advertise=192.168.1.5:8737",
		"--admin",
		"/tmp/w/admin.sock",
	}

	if !slices.Equal(got, want) {
		t.Errorf("extraRunArgs = %q, want %q", got, want)
	}
}

func TestRenderPlistKeepsTheOwnersFlagsAndEnvironment(t *testing.T) {
	extras := agentExtras{
		args: []string{
			"--remote-url",
			"https://media.example.com",
		},
		env: []envVar{
			{key: "WATCHOOLS_WORKER_TUNNEL_TOKEN", value: "invented-token"},
			{key: "LANG", value: "en_US.UTF-8"},
		},
	}

	agent, err := parsePlist([]byte(renderPlist(newDarwinPaths("/Users/owner"), sampleSettings(), extras)))
	if err != nil {
		t.Fatalf("parsePlist: %v", err)
	}

	if got := agent.args[len(agent.args)-2:]; !slices.Equal(got, extras.args) {
		t.Errorf("ProgramArguments end with %q, want %q", got, extras.args)
	}

	wantEnv := append([]envVar{{key: "PATH", value: agentPath}}, extras.env...)
	if !slices.Equal(agent.env, wantEnv) {
		t.Errorf("EnvironmentVariables = %+v, want %+v", agent.env, wantEnv)
	}

	shown := renderPlist(newDarwinPaths("/Users/owner"), sampleSettings(), extras.masked())
	if strings.Contains(shown, "invented-token") || strings.Contains(shown, "en_US.UTF-8") {
		t.Errorf("the masked plist shows an environment value:\n%s", shown)
	}

	if !strings.Contains(shown, "WATCHOOLS_WORKER_TUNNEL_TOKEN") || !strings.Contains(shown, agentPath) {
		t.Errorf("the masked plist lost a key or PATH:\n%s", shown)
	}
}

func TestPathEntriesAreAddedOnceAndRemovedInAnyCase(t *testing.T) {
	entry := `C:\Program Files\Watchools Worker`
	system := `%SystemRoot%\system32;%SystemRoot%`

	added := withPathEntry(system, entry)
	if added != system+";"+entry {
		t.Errorf("withPathEntry = %q", added)
	}

	if again := withPathEntry(added, entry); again != added {
		t.Errorf("withPathEntry twice = %q, want %q", again, added)
	}

	if trailing := withPathEntry(system+";", entry); trailing != system+";"+entry {
		t.Errorf("withPathEntry after a trailing ; = %q", trailing)
	}

	other := `c:\program files\watchools worker\;` + system
	if got := withPathEntry(other, entry); got != other {
		t.Errorf("withPathEntry with the entry in another case = %q", got)
	}

	if empty := withPathEntry("", entry); empty != entry {
		t.Errorf("withPathEntry of an empty PATH = %q", empty)
	}

	removed := withoutPathEntry(`C:\Tools;c:\program files\watchools worker\;`+system+";"+entry, entry)
	if removed != `C:\Tools;`+system {
		t.Errorf("withoutPathEntry = %q", removed)
	}

	if same := withoutPathEntry(system, entry); same != system {
		t.Errorf("withoutPathEntry without the entry = %q, want it unchanged", same)
	}
}

func TestTrustedStateOwnerIsSystemOrAdministrators(t *testing.T) {
	for sid, want := range map[string]bool{
		"S-1-5-18":            true,
		"S-1-5-32-544":        true,
		"S-1-5-32-545":        false,
		"S-1-5-21-1-2-3-1001": false,
		"S-1-1-0":             false,
		"S-1-5-80-1-2-3-4-5":  false,
		"":                    false,
	} {
		if got := trustedStateOwner(sid); got != want {
			t.Errorf("trustedStateOwner(%q) = %t, want %t", sid, got, want)
		}
	}
}

func TestMissingWindowsToolsLooksOnTheMachinePath(t *testing.T) {
	present := map[string]bool{
		`C:\ffmpeg\bin\ffprobe.exe`: true,
	}
	exists := func(path string) bool {
		return present[path]
	}

	got := missingWindowsTools(`C:\Windows\system32;;C:\ffmpeg\bin\`, exists)
	if !slices.Equal(got, []string{"ffmpeg"}) {
		t.Errorf("missingWindowsTools = %q, want [ffmpeg]", got)
	}

	present[`C:\ffmpeg\bin\ffmpeg.exe`] = true

	if got := missingWindowsTools(`C:\ffmpeg\bin`, exists); len(got) != 0 {
		t.Errorf("missingWindowsTools = %q, want none", got)
	}

	if got := missingWindowsTools("", exists); !slices.Equal(got, []string{"ffmpeg", "ffprobe"}) {
		t.Errorf("missingWindowsTools of an empty PATH = %q", got)
	}
}

func TestRelayAllowLANIsAnOwnedEnvKeyWrittenOnlyWhenOn(t *testing.T) {
	settings := sampleSettings()
	settings.RelayAllowLAN = true

	env := renderEnv(settings, "WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token\n")
	if !slices.Contains(strings.Split(env, "\n"), `WATCHOOLS_WORKER_RELAY_ALLOW_LAN="true"`) {
		t.Fatalf("env lacks the relay-allow-lan line:\n%s", env)
	}

	got, err := parseEnv(env)
	if err != nil {
		t.Fatalf("parseEnv: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("parseEnv = %+v, want %+v", got, settings)
	}

	settings.RelayAllowLAN = false

	if off := renderEnv(settings, env); strings.Contains(off, "RELAY_ALLOW_LAN") {
		t.Fatalf("turning relay-allow-lan off kept its line:\n%s", off)
	}
}

func TestRelayAllowLANRidesTheRunFlagsOfTheAgentAndTheWindowsService(t *testing.T) {
	settings := sampleSettings()
	settings.RelayAllowLAN = true

	args := runArgs(settings, "/state")
	if !slices.Contains(args, "--relay-allow-lan=true") {
		t.Fatalf("runArgs = %q, want --relay-allow-lan=true", args)
	}

	got, err := parseRunArgs(args[1:])
	if err != nil {
		t.Fatalf("parseRunArgs: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("parseRunArgs = %+v, want %+v", got, settings)
	}

	if extra := extraRunArgs(args); len(extra) != 0 {
		t.Errorf("extraRunArgs = %q, want the installer's flag owned", extra)
	}

	settings.RelayAllowLAN = false

	if off := runArgs(settings, "/state"); slices.ContainsFunc(off, func(arg string) bool {
		return strings.HasPrefix(arg, "--relay-allow-lan")
	}) {
		t.Fatalf("runArgs = %q, want no relay-allow-lan flag when off", off)
	}
}

func TestABareRelayAllowLANFlagIsOnAndTakesNoValue(t *testing.T) {
	args := []string{
		"run",
		"--relay-allow-lan",
		"--advertise",
		"192.168.1.20:8737",
	}

	got, err := parseRunArgs(args[1:])
	if err != nil || !got.RelayAllowLAN {
		t.Fatalf("parseRunArgs = %+v, %v; want relay-allow-lan on", got, err)
	}

	if extra := extraRunArgs(args); !slices.Equal(extra, []string{"--advertise", "192.168.1.20:8737"}) {
		t.Fatalf("extraRunArgs = %q, want the owner's --advertise kept whole", extra)
	}
}

func TestUploadRootIsAnOwnedEnvKeyWrittenOnlyWhenSet(t *testing.T) {
	settings := sampleSettings()
	settings.UploadRoot = `/srv/up "loads"`

	env := renderEnv(settings, "WATCHOOLS_WORKER_TUNNEL_TOKEN=invented-token\n")
	if !slices.Contains(strings.Split(env, "\n"), `WATCHOOLS_WORKER_UPLOAD_ROOT="/srv/up \"loads\""`) {
		t.Fatalf("env lacks the upload root line:\n%s", env)
	}

	got, err := parseEnv(env)
	if err != nil {
		t.Fatalf("parseEnv: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("parseEnv = %+v, want %+v", got, settings)
	}

	settings.UploadRoot = ""

	if off := renderEnv(settings, env); strings.Contains(off, "UPLOAD_ROOT") {
		t.Fatalf("clearing the upload root kept its line:\n%s", off)
	}
}

func TestUploadRootRidesTheRunFlagsOfTheAgentAndTheWindowsService(t *testing.T) {
	settings := sampleSettings()
	settings.UploadRoot = "/Users/anil/Uploads"

	args := runArgs(settings, "/state")
	if !slices.Contains(args, "--upload-root") {
		t.Fatalf("runArgs = %q, want --upload-root", args)
	}

	got, err := parseRunArgs(args[1:])
	if err != nil {
		t.Fatalf("parseRunArgs: %v", err)
	}

	if !reflect.DeepEqual(got, settings) {
		t.Errorf("parseRunArgs = %+v, want %+v", got, settings)
	}

	if extra := extraRunArgs(args); len(extra) != 0 {
		t.Errorf("extraRunArgs = %q, want the installer's flag owned", extra)
	}

	settings.UploadRoot = ""

	if off := runArgs(settings, "/state"); slices.Contains(off, "--upload-root") {
		t.Fatalf("runArgs = %q, want no upload-root flag when unset", off)
	}
}

func TestAnInstallKeepsTheInstalledUploadRoot(t *testing.T) {
	installed := sampleSettings()
	installed.UploadRoot = "/srv/uploads"

	got, _, err := settle(&installed, Settings{}, "", io.Discard)
	if err != nil || got.UploadRoot != "/srv/uploads" {
		t.Fatalf("settle = %+v, %v; want the upload root kept", got, err)
	}
}

func TestAnInstallKeepsTheInstalledRelayAllowLAN(t *testing.T) {
	installed := sampleSettings()
	installed.RelayAllowLAN = true

	got, _, err := settle(&installed, Settings{}, "", io.Discard)
	if err != nil || !got.RelayAllowLAN {
		t.Fatalf("settle = %+v, %v; want relay-allow-lan kept", got, err)
	}
}
