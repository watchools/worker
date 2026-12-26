# Watchools Worker

A small Go program that pairs with the Watchools cloud by device code, indexes the media folders the owner allows, and serves byte ranges of those files on the home network and, when remote access is on, from outside it. The cloud only sees the index and signs short-lived grants; video bytes travel from the worker to the app over the LAN or through a Cloudflare tunnel, never through the Watchools API. One static binary, no CGO. `ffprobe` is optional and used to read container, codecs and duration.

## Device fit

| Device | Target | How |
| --- | --- | --- |
| macOS (Apple silicon or Intel) | `darwin/arm64`, `darwin/amd64` | binary + launchd user agent via `install.sh` |
| Linux, NAS or Docker host | `linux/amd64`, `linux/arm64` | binary + systemd service via `install.sh`, or the Docker image with `deploy/docker/compose.yaml` |
| Raspberry Pi or router | `linux/arm64` or `linux/arm` (GOARM=7) | binary via `install.sh`; without systemd it prints how to run it by hand. `mips` is not built yet |
| Windows | `windows/amd64` | binary + Windows service via `install.ps1` |

## Install

Every default points at production (`https://api.watchools.com/api/v1`); the options below are optional.

### macOS and Linux

```sh
curl -fsSL https://watchools.com/worker/install.sh | sh
```

The script downloads the release binary for this machine, checks it against the release's `checksums.txt` and runs `watchools-worker install`, which copies the binary into place, writes the service and starts it. Running it again upgrades in place and keeps the installed cloud and roots unless `--cloud` or `--root` is given. The default media folder is `~/Movies` on macOS and `/srv/media` on Linux. Options go after `sh -s --`:

```sh
curl -fsSL https://watchools.com/worker/install.sh | sh -s -- --root /mnt/movies --root /mnt/tvshows
curl -fsSL https://watchools.com/worker/install.sh | sh -s -- --cloud http://<backend-host>:<port>/api/v1
curl -fsSL https://watchools.com/worker/install.sh | sh -s -- --uninstall    # keeps the state; add --purge to delete it
```

The script owns `--version <tag>` (pin a release), `--binary <path>` (use a local file instead of downloading), `--dry-run` (print the install plan and change nothing), `--yes`, `--uninstall` and `--purge`; every other option goes to `watchools-worker install` (`--root` is repeatable, `--cloud` points the worker at another API, `--name` sets the name shown in the app). Under `curl | sh` the binary asks on the terminal; without one, pass `--yes`. `sh install.sh --help` lists them all.

On macOS it is a launchd user agent (runs at login and restarts on exit, no sudo): the binary goes to `~/.watchools-worker/bin`, the log to `~/Library/Logs/watchools-worker.log`. The agent's `PATH` includes `/opt/homebrew/bin` so `ffprobe` and `cloudflared` are found; the installer warns when either is missing. A user agent runs only while that user is logged in: on a headless Mac turn on automatic login, and run the installer from a logged-in session (it refuses over SSH with nobody logged in on the screen).

On Linux it is a systemd service and needs root (the script runs the binary with sudo when not run as root). It creates the `watchools-worker` system user, writes `/etc/watchools-worker.env` (`WATCHOOLS_CLOUD` and the `:` separated `WATCHOOLS_WORKER_ROOTS`), adds a `ReadOnlyPaths` drop-in for the roots and starts the unit. Other lines you add to the env file (`WATCHOOLS_WORKER_TUNNEL_TOKEN`, say) survive an upgrade, and the installer warns when the service user cannot read a root. Logs: `journalctl -u watchools-worker`. Without systemd (a Raspberry Pi on a minimal image, a router) the installer prints how to run the binary by hand.

### Docker

```sh
docker run -d --name watchools-worker --restart unless-stopped --network host \
  -v watchools-worker:/var/lib/watchools-worker \
  -v /path/to/media:/media:ro \
  ghcr.io/watchools/worker
```

The image indexes `/media` (`WATCHOOLS_WORKER_ROOTS` defaults to it; pass `-e WATCHOOLS_WORKER_ROOTS=/media/movies:/media/tv` for other paths). It is multi-arch (`linux/amd64`, `linux/arm64`); on 32-bit ARM use the one-liner above. Host networking lets the worker report the host's LAN addresses to the app. Or with Compose, from a checkout of this repository:

```sh
docker compose -f deploy/docker/compose.yaml up -d    # serves ./media next to the compose file
```

Put overrides in `deploy/docker/.env`: `MEDIA_DIR` (host folder mounted read-only at `/media`), `WATCHOOLS_WORKER_ROOTS` (container paths, `:` separated, default `/media`) and `WATCHOOLS_CLOUD`. The container runs as a non-root user; media must be world-readable.

### Hardware acceleration

When a file needs a video transcode, the worker uses a hardware encoder only if one passes a test encode at startup and runs fast enough for the file; without one it remuxes and converts audio, and falls back to software video at a lower session cap. A remux reads the file's keyframes when playback starts, so its segments match the source exactly; on a very large file on a slow disk that read can take up to two minutes.

- **Docker (Linux host with an Intel or AMD GPU):** pass the render device and join the host's render group. With `docker run` add `--device /dev/dri:/dev/dri --group-add "$(stat -c %g /dev/dri/renderD128)"`; in `deploy/docker/compose.yaml` uncomment `devices` and `group_add` and put the group id there. Take the id from the device, not from `getent group render`: on some hosts the two differ (one Docker server reports 104 for the name while the device belongs to group 993), and a wrong id leaves the render node unreadable. The amd64 image carries the Intel iHD driver (QuickSync and VAAPI) and Mesa's VAAPI drivers; the arm64 image carries Mesa's only.
- **Linux service:** `install` writes the `render` and `video` groups (those that exist on the host) into the unit as supplementary groups, so `/dev/dri` is readable with no extra step. The host needs its GPU's VA-API driver (`intel-media-va-driver` or `mesa-va-drivers`) and an ffmpeg built with VAAPI.
- **macOS:** VideoToolbox is built into the system and ffmpeg's `h264_videotoolbox` uses it; there is nothing to configure.
- **Raspberry Pi and other small boards:** remux and audio conversion only. A video transcode is not offered unless an encoder passes the test.

### Windows

In PowerShell opened as Administrator:

```powershell
irm https://watchools.com/worker/install.ps1 | iex
```

The script downloads `watchools-worker-windows-amd64.exe` from the release, checks its sha256 against `checksums.txt` and runs `watchools-worker install`. Run from a saved file in a PowerShell that is not elevated, it relaunches itself as Administrator; piped through `iex` it has no file to relaunch and asks you to open PowerShell as Administrator. Options take a script block:

```powershell
& ([scriptblock]::Create((irm https://watchools.com/worker/install.ps1))) -Root D:\Movies, \\nas\tv
& ([scriptblock]::Create((irm https://watchools.com/worker/install.ps1))) -Uninstall    # add -Purge to delete the state
```

The parameters are `-Root` (repeatable as a list), `-Cloud`, `-Name`, `-Version`, `-Yes`, `-DryRun`, `-Uninstall` and `-Purge`. Windows has no default media folder, so a fresh install without `-Root` asks for one (with `-Yes` it stops and asks for `-Root` instead). A root is a local path (`D:\Media`) or a UNC path (`\\nas\media`): the service runs as `NT SERVICE\WatchoolsWorker` and does not see the drive letters a user mapped, so the installer refuses them. The binary goes to `%ProgramFiles%\Watchools Worker`, which the installer adds to the machine `PATH` (open a new terminal to use `watchools-worker`), and the state and `worker.log` to `%ProgramData%\Watchools Worker`, which only SYSTEM, Administrators and the service can open.

A share is read as the computer account, not as you: a service under `NT SERVICE\...` reaches the network as `<DOMAIN or WORKGROUP>\<PC name>$`. The share and its folders must grant that account (or `Everyone`) read access; a NAS that only knows user logins cannot do that, so copy the media to a local disk or use a share open to guests. `watchools-worker doctor` names each root that it cannot read.

`ffprobe` comes with FFmpeg, which the worker needs for codec details (and for transcoding later). Install it for the whole machine, so the service finds it on the machine `PATH`: `winget install --scope machine Gyan.FFmpeg`. The installer warns when `ffmpeg` or `ffprobe` is missing there; the service sees a `PATH` change after Windows restarts.

## Pairing

1. Install and start the worker, then open its status page: `http://localhost:8737/`, or `http://<this machine>:8737/` from another device on the same network.
2. The page shows the `Pair code: XXXX-XXXX` while the worker waits for approval, to a request from the worker's own network only. The same line is in its log (macOS log file, `docker logs watchools-worker`, or `journalctl`).
3. In the Watchools app, choose Add source > Watchools Server, then tap the worker found on your network or type the code.
4. Pick the folders to index on the worker's page. The worker refuses folder paths outside its roots (`--root`, or `WATCHOOLS_WORKER_ROOTS` when no flag is given).

`watchools-worker pair` prints the same code from the terminal.

## Managing the worker

The installed binary manages its own service, and the installer puts it on `PATH`: on Linux it is `/usr/local/bin/watchools-worker`; on macOS the binary is `~/.watchools-worker/bin/watchools-worker` and the installer links it from `/usr/local/bin` when that folder exists and is writable, else it prints the `export PATH=...` line to add to your shell profile; on Windows `%ProgramFiles%\Watchools Worker` joins the machine `PATH` (a terminal opened before the install does not see it). `uninstall` removes the link and the `PATH` entry. On Linux the commands that change something need root: run them with `sudo`. On Windows run them from an Administrator terminal.

| Command | What it does |
| --- | --- |
| `install [--root <dir>]... [--cloud <url>] [--name <name>] [--dry-run] [--yes]` | Prints the plan, asks, copies the binary into place, writes the service and starts it. Again on an installed worker, it keeps the cloud, roots and name unless they are given. |
| `uninstall [--purge] [--yes]` | Stops and removes the service and the binary. `--purge` also deletes the state, after unpairing through the running worker. |
| `start`, `stop`, `restart` | Control the service. |
| `status [--json]` | The worker's phase, name, version, roots, folder count, remote access and LAN addresses. |
| `logs [-f]` | Prints the worker's log; `-f` follows it. |
| `pair` | Gets a pair code for Add source > Watchools Server in the app. |
| `unpair [--yes]` | Deletes the worker from the cloud and forgets the pairing; it waits for `pair`. |
| `roots list`, `roots add <dir>`, `roots remove <dir>` | The folders the worker may expose. A change rewrites the service and restarts it. |
| `config get <key>`, `config set <key> <value>` | `name`, `rescan-interval`, `cloud` or `relay-allow-lan`. `set` rewrites the service and restarts it. |
| `doctor` | Checks the tools, the admin socket, the cloud and the roots. |
| `update [--version <vX>] [--check]` | Replaces the binary with the latest release (or the one named) and restarts the service. A downgrade needs `--version`; inside Docker it refuses and prints the `docker pull` line. |
| `version` | Prints the version and protocol. |
| `run` | Serves the library and polls the cloud: what the service runs. `watchools-worker run -h` lists its flags. |

The management commands talk to the running worker over a local socket (a named pipe on Windows), never over the LAN port.

## Remote access

The app tries the worker's LAN addresses first (3 s each) and then its remote https address (8 s), so the worker is reachable away from home when it reports a `remote` endpoint. The worker reports one only while it is reachable. There are three modes, picked in this order on every poll:

1. **Cloud-managed (default).** The worker reports the port it listens on. The cloud gives it its own Cloudflare tunnel and a `w-<id>.watchools.com` name and hands the connector token back on a poll. The worker runs `cloudflared` for it (http2 transport, token in the `TUNNEL_TOKEN` environment variable only) and reports `https://w-<id>.watchools.com` once cloudflared has a connection to the edge. Nothing to configure beyond having `cloudflared` on `PATH`, or naming it with `--cloudflared <bin>` (`WATCHOOLS_WORKER_CLOUDFLARED`). Without the binary the worker logs it once and serves the LAN only. Unpairing removes the tunnel and the name.
2. **Your own tunnel.** Set `WATCHOOLS_WORKER_TUNNEL_TOKEN` (an environment variable only, there is no flag so the token never sits in argv) together with `--remote-url https://<your hostname>` (`WATCHOOLS_WORKER_REMOTE_URL`). The worker runs `cloudflared` with your token and reports that URL while the connector is ready. The token alone is refused: the worker has to know the tunnel's public hostname.
3. **Your own reverse proxy.** Set `--remote-url https://<host>[:port]` alone. The worker reports that URL always and runs nothing; the proxy has to forward to the worker's port. The URL must be https with no path. The proxy must pass the public `Host` header through unchanged (nginx: `proxy_set_header Host $host;`): the worker builds an https session URL only for a request whose `Host` is the remote host, and answers anything else with an http URL the app refuses.

A tunnel (modes 1 and 2) reaches the worker at `http://localhost:<port>`, so the worker has to listen on a wildcard address (the default `:8737`, or `0.0.0.0:<port>`) or on loopback. With `--listen` bound to one LAN address, cloudflared cannot connect and every remote request fails.

Every stream and subtitle byte still needs a grant from the cloud, whichever path it travels.

## Web player and the IPTV relay

The Watchools web app plays a worker's films and episodes in the browser (HLS, through hls.js, or natively on Safari). A page on https can only reach the worker's https remote address, never a LAN address (mixed content, and Chrome's Local Network Access), so a worker with remote access off cannot be played from the web.

The web app also reads an Xtream or M3U list through the worker, because a browser cannot call a provider directly. It asks the cloud for a relay grant (protocol 3 workers only) and posts it to `POST /v1/relay/sessions` with the provider login and User-Agent in the body. The worker keeps the login in memory for the session (6 hours at most) and never writes it to disk or to a log; the app never puts it in a URL. The session's routes are `/v1/r/<token>/{api,playlist,guide,live}`; every list or guide fetch is a GET or HEAD with a 64 MB cap, 30 s to the answer headers and 30 s for a stalled body (a body that keeps moving has no total deadline), and no cookie, authorization or Referer header is forwarded. A live channel is read from the provider by the worker, as an MPEG-TS stream or as an HLS playlist of MPEG-TS segments (an Xtream channel is tried as `.ts`, then `.m3u8`; fMP4 and encrypted segments are refused with 422 `unsupported_format`), and piped into ffmpeg (video copied when it is H.264, encoded otherwise, audio as stereo AAC) as an HLS playlist of 4 s segments; an encoded channel takes one of the worker's transcode slots, shared with file transcodes, and is refused with 503 `busy` when none is free. Starting a channel answers once its first segment exists (45 s at most); a session holds one upstream at a time, starting a channel stops the previous one, and a stream nobody reads stops after 12 s.

The relay is not an open proxy. The dial policy runs when each connection is made, for every redirect hop too (at most 3), and refuses loopback, private (RFC 1918), link-local, CGNAT (100.64.0.0/10), unique local and site-local (IPv6), unspecified, multicast and broadcast addresses and IPv4-mapped forms of them. An Xtream API or EPG request reaches only the host the cloud bound to the login. If the provider is on your own network (a local mock, a provider box at home), turn the exception on:

```sh
watchools-worker config set relay-allow-lan true    # or --relay-allow-lan, or WATCHOOLS_WORKER_RELAY_ALLOW_LAN=true
```

It opens loopback, private, link-local, CGNAT, unique local and site-local ranges for the session's own provider host only (the Xtream panel, or the M3U playlist's host, on any port); a guide, channel or redirect target on another host stays public-only, and unspecified, multicast and broadcast stay refused.

The relay answers browsers from the origins in the cloud's poll answer (`web_origins`, `https://watchools.com` by default). To walk a local web build, add its origin to `WATCHOOLS_WORKER_CORS_ORIGINS` (comma separated). Credentials mode is never allowed: the token in the path is the only key.

## Rescans

The worker rescans every folder `--rescan-interval` (`WATCHOOLS_WORKER_RESCAN_INTERVAL`) after the last timed rescan ended, a Go duration such as `30m` or `2h`; the default is 30 minutes and `0` turns it off. The rescan runs beside the poll loop, so a slow walk of a network share does not make the worker read offline, and it never overlaps a scan the app asked for. A rescan probes only files whose size or mtime changed, and probes again a file whose earlier probe failed. A timed rescan uploads a folder only when its files (path, size, mtime) changed since the last upload; new or removed subtitles are served at once without one. A timed rescan that finds no file in a folder where the last scan found files keeps the index and uploads nothing, because an unmounted share looks empty; a `scan` request from the app always uploads and trusts the disk.

## Recordings

A viewer schedules a recording in the app and the worker records the channel; the video never leaves your network. Recording is off until the worker has a directory for it: `--recordings-root <dir>` (`WATCHOOLS_WORKER_RECORDINGS_ROOT`, or `watchools-worker install --recordings-root <dir>`), which must not be or hold a media or uploads root and must be writable by the worker (the `watchools-worker` user on Linux, uid 10001 in Docker). It needs `ffmpeg`: the stream is cut into segments and joined into one Matroska file without encoding.

While a recording runs it can be watched from its start or at the live edge, over the same single connection to your provider. A recording a browser cannot play (other than H.264 with AAC sound) is converted as it is served. A recording is at most 6 hours, and the worker stops it rather than leave less than 2 GiB free beside what assembling it needs. Recordings the app marks for deletion are removed; the worker only ever deletes files it recorded itself.

## Subtitles

A subtitle file beside a video (`.srt`, `.ass`, `.ssa`, `.vtt`) is served with it when its name is the video's name without the extension, then `.<ext>` or `.<tokens>.<ext>`: `Movie.srt`, `Movie.en.srt`, `Movie.tr.forced.srt`. Dot separated tokens are read as follows: `forced` or `foreign`, `default` and `sdh` or `cc` are flags; the first 2 or 3 letter token is the language; `hi` is Hindi when no other token is a language (`Movie.hi.srt`) and the hearing impaired flag otherwise (`Movie.en.hi.srt`); anything else is the track title, which falls back to the extension in upper case (`SRT`). When two videos could own a file the longer name wins. The subtitle names and paths stay on the worker; the cloud never sees them. Files are sent as UTF-8 (UTF-16 by byte order mark, else Windows-1254, is converted), and each is served only inside the playback session of its video.

## Security notes

- LAN traffic is plain http for now. Use it on a trusted home network only. Remote traffic is https to Cloudflare's edge and then through the tunnel to the worker.
- `--root` is an allowlist: the cloud can only ask for folders inside it, and the worker opens only paths from its own scan.
- The worker never holds a user token. It keeps a worker token and the cloud's public keys, and verifies Ed25519-signed grants offline.
- Every response carries `Cache-Control: no-store`; session tokens and the tunnel token never appear in logs.
- A relay session's provider login and User-Agent live in memory only; relay logs name stream ids, never URLs. Relay fetches are denied private and special addresses at connect time unless `relay-allow-lan` is on.

## Building from source

```sh
make test    # go vet + go test
make cross   # dist/watchools-worker-<os>-<arch>, version from git describe
```

`scripts/cross-build.sh darwin/arm64` builds a single target; every binary lands in `dist/` (gitignored). `sh install.sh --binary dist/watchools-worker-darwin-arm64` installs a local build.

## Releasing

Push a `vX.Y.Z` tag. The release workflow runs the tests, builds every binary and `checksums.txt`, attaches them, `install.sh` and `install.ps1` to a GitHub Release (a tag with a `-`, such as `v1.2.0-rc.1`, is a prerelease and never moves the image's `latest`) and pushes the multi-arch image to `ghcr.io/watchools/worker`.

## Contract

The wire format between worker and cloud is in [contract/worker-cloud/README.md](contract/worker-cloud/README.md).
