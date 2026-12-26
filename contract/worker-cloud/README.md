# Worker contract v1 (protocol 5)

Canonical spec shared by the worker, the backend and the app. The backend keeps copies of the JSON files in
`backend/tests/Fixtures/worker/`. Each `*.json` file here is one example exchange:
`{endpoint, auth, request, status, response}` with invented values.

Bodies are JSON. Backend errors are `{error|code, message}` with an explicit status.

## Worker to cloud

Base: `{api}/api/v1/worker`. Auth `worker` is the worker token (`Authorization: Bearer`), separate from Sanctum.

| Method and path | Auth | Request | Success | Errors |
| --- | --- | --- | --- | --- |
| `POST /pair/start` | none | `{protocol, name, platform:{os, arch}, version, lan?:[url]}` | 200 `{device_code, user_code "XXXX-XXXX", expires_in 900, interval 5}` | 426 `{error:"protocol_too_old", required_protocol}` when protocol is below `watchools.worker.min_protocol` |
| `POST /pair/token` | none | `{device_code}` | 200 `{worker_id, token, cloud_keys:[{kid, pub}], server_time, poll_after}` | 400 `{error, interval}` with error one of `authorization_pending`, `slow_down`, `expired_token`, `access_denied` |
| `POST /poll` | worker | `{protocol, version, endpoints:[{transport:"lan"\|"remote", url}], capability?, listen_port?, uploads?}` | 200 `{commands:[{id, type, payload}], cloud_keys, server_time, poll_after 10, tunnel?:{token, hostname}, remote_access?:bool, web_origins?:[string]}` | 426 as above; 401 when the token is unknown (worker unpaired) |
| `PUT /tree` | worker | `{roots:[{path, dirs:[string]}]}` (at most 16 roots, 2000 dirs in total) | 204 | 404 or 405 from a cloud that predates it: the worker stops sending the tree for the rest of the process |
| `POST /commands/{id}/ack` | worker | `{status: done \| failed \| unsupported, detail?}` | 204 | |
| `POST /index` | worker | `{folder_id, scan_id, items:[{path_hash, rel_path, size, mtime, duration?, container?, video_codec?, audio_codecs?, width?, height?, bitrate?, video_profile?, bit_depth?, video_range?, frame_rate?, audio_streams?, subtitle_streams?}] (at most 500), done}` | 200 `{items:[{path_hash, id, revision}]}` | |
| `DELETE /` | worker | | 204, no body; the worker is deleted as by the app's `DELETE /workers/{worker}` (tokens, folders, items, commands and its tunnel go with it) | 401 when the token is unknown (worker already unpaired) |
| `POST /relay-credentials` | worker | `{grant}`, a `kind: "relay"` grant an app posted alone to the worker (protocol 4) | 200 `{credential, max_connections}`: `credential` is `{kind:"xtream", base_url, username, password, user_agent}` or `{kind:"m3u", playlist_url, user_agent}`; `max_connections` an int >= 1 | `{code}`: 401 `invalid_grant`, 403 `wrong_worker`, 404 `source_gone`, 409 `grant_used`, `host_changed` or `worker_outdated` |

Notes:

- `/relay-credentials` (protocol 4) is how the worker learns a source's provider login without the app holding it. The
  cloud verifies the grant itself (signature, `exp`, `kind: "relay"`), answers 403 `wrong_worker` when the grant's
  `wid` is not the calling worker, 404 `source_gone` when `src` names a source that no longer exists or is not
  xtream or m3u, 409 `host_changed` when the source's canonical host is no longer the grant's `host`, 409
  `worker_outdated` when the worker's last reported protocol is below 4, and 401 `invalid_grant` for any other
  grant it refuses. It records the `jti` and answers a second call with the same grant 409 `grant_used`. `user_agent`
  is the source's stored user agent, `""` when none (at most 512 characters, no control character). `max_connections`
  is the provider login's connection limit (the source's stored value, 1 when unknown); the worker reads 0 or an
  absent key as 1. The worker validates the answer as it validates an app's protocol 3 credential (http(s) URLs, no
  userinfo, the fields of the kind present) and answers the app 502 `cloud_unavailable` for an answer it refuses, a
  transport failure, or any status or code not listed here. A refusal code is mapped to the same status and code
  for the app. Nothing in the answer is logged by the worker.

- `/pair/start` `lan` (optional, at most 8, omitted when empty; a cloud that predates it ignores it): the worker's
  LAN URLs that meet the LAN URL rule, so the app on the same network can offer the worker without a typed code.
  LAN URL rule: scheme `http`, host an IP literal in 10/8, 172.16/12, 192.168/16, 127/8, 169.254/16, fc00::/7,
  fe80::/10 or ::1 (IPv6 bracketed, no zone), an explicit port, no path, query, fragment or userinfo. An
  `--advertise` name is left out of `lan` and still reported on poll.
- `/pair/token` stays repeatable after approval until the worker's first authenticated poll; each success rotates
  the token (old hash replaced under `lockForUpdate`). A poll earlier than `interval` seconds after the previous
  one answers `slow_down` and adds 5 to the stored interval.
- `/index` upserts by `(folder_id, path_hash)`: a new row gets the next bigint id, a size or mtime change bumps
  `revision`, a reappearing tombstoned row clears `tombstoned_at` and keeps its id. `done: true` tombstones the
  folder's rows not seen in `scan_id` and stamps the folder's `last_scan_at`.
- `/index` media facts (protocol 2) come from ffprobe and each is omitted when unknown: `bitrate` bits per second
  of the whole file; `video_profile` ffprobe's profile name (e.g. `Main 10`); `bit_depth` from the pixel format;
  `video_range` one of `sdr`, `hdr10` (transfer `smpte2084`), `hlg` (`arib-std-b67`), `dv` (Dolby Vision
  configuration side data, whatever the transfer); `frame_rate` frames per second to three decimals;
  `audio_streams` `[{index, codec, channels, language?, default}]` and `subtitle_streams`
  `[{index, codec, language?, forced, default}]` (embedded streams only, sidecars are never uploaded). `index` is
  ffprobe's stream index in the file, the number a stream grant names; `language` is the stream's tag, omitted when
  absent or `und`. The video fields describe the first video stream.
- `/poll` `capability` (protocol 2; `null` or absent from an older worker): `{os, arch, cpus,
  encoders:[{name, codec, hw, fps_1080p}], hash_mbps, depth}`, measured once at worker start. `encoders` lists only
  the encoders that passed a test encode (120 frames of `testsrc2` at 1920x1080, 30 fps, to `-f null`, 20 s
  timeout) among `h264_`/`hevc_` + `videotoolbox`, `qsv`, `vaapi`, `nvenc`, `v4l2m2m`, and `libx264`, hardware
  first; `[]` without ffmpeg. `codec` is `h264` or `hevc`, `hw` false only for `libx264`, `fps_1080p` the test
  encode's frames per second (ffmpeg's progress figure, or frames over wall time for a run under one second).
  `hash_mbps` is one core's sha256 throughput in MB/s; `depth` is `short`.
- `/poll` `listen_port` (int 1 to 65535, optional) is the port the worker's LAN server actually bound, which a
  tunnel's ingress points at.
- `/poll` `uploads` (protocol 4, optional): `true` while the worker runs with an uploads root (`--upload-root`,
  `WATCHOOLS_WORKER_UPLOAD_ROOT`), absent otherwise; the cloud stores it on the worker (`false` when absent) and the
  app reads it as the worker's `uploads`.
- `/poll` endpoint transports: `lan` is `http://<private IPv4>:<port>` (or the `--advertise` value); `remote` is
  `https://<host>` with no path, reported only while it is reachable: for a tunnel once cloudflared's `/ready`
  answers 200, for the owner's own reverse proxy (`WATCHOOLS_WORKER_REMOTE_URL` without a tunnel token) always.
  `lan` endpoints come first.
- `/poll` answer key `tunnel` (optional, absent from `poll.json` because the backend's contract test runs with no
  tunnel configured): `{token, hostname}`, present only once the backend provisioned a Cloudflare Tunnel for the
  worker. `hostname` is `w-<16 [a-z0-9]>.watchools.com`. The worker runs
  `cloudflared tunnel --no-autoupdate --protocol http2 --metrics 127.0.0.1:<port> run` with the token in the
  `TUNNEL_TOKEN` environment variable only (never argv, a log line or `state.json`), restarts it with backoff
  (1 s doubling to 60 s), and stops it when the token changes, on unpair and on shutdown. Without a `tunnel` key the
  worker falls back to `WATCHOOLS_WORKER_TUNNEL_TOKEN` with `WATCHOOLS_WORKER_REMOTE_URL`, then to
  `WATCHOOLS_WORKER_REMOTE_URL` alone. A worker without the cloudflared binary logs it once and serves the LAN.
- `/poll` answer key `remote_access` (optional): `false` makes the worker stop cloudflared and report no `remote`
  endpoint, whatever its own tunnel token, `WATCHOOLS_WORKER_REMOTE_URL` or the cloud's `tunnel` say, until a
  poll answers `true`. An answer without the key changes nothing, so a cloud that predates it leaves remote
  access on. The first poll after a start goes out before any answer, under the start-up sources.
- `/poll` answer key `web_origins` (protocol 3, optional): the web app origins (backend config
  `watchools.worker.web_origins`, env `WATCHOOLS_WORKER_WEB_ORIGINS`, default `https://watchools.com`) the LAN
  server answers with CORS headers. Each answer replaces the list; an answer without the key, or `[]`, leaves only
  the worker's own `WATCHOOLS_WORKER_CORS_ORIGINS` (comma separated, for a walk of a local web build).
- `/tree` is the directory tree of the worker's roots, for the app's folder browser. Each root is the path as
  configured (POSIX `/...` or Windows `C:\...`); `dirs` are relative to it, `/`-separated on every OS, with no
  empty, `.` or `..` segment and at most 1024 characters each. The worker walks each root breadth first, all roots
  level by level, at most 3 levels down and 2000 directories in total, within 30 s: it skips dot names and
  symlinks (never following one), lists a directory on another device than its parent (a mount point below a
  root) without entering it, skips a name that is not valid UTF-8, and sends no file name. A root that cannot be
  read is sent with `dirs:[]`. The walk runs beside the poll loop; one that misses the deadline is abandoned and
  nothing is sent. It uploads after pairing and after each scan (commanded or timed), only when the tree differs
  from what it last uploaded for this pairing. The worker remains the authority on paths: a `set_folders` path
  is still checked against the roots on the worker.

### Commands

| `type` | `payload` |
| --- | --- |
| `set_folders` | `{folders:[{id, path}]}`; the worker scans every folder it keeps and uploads each |
| `scan` | `{folder_id?}` |
| `revoke` | `{jti?}` (absent `jti` revokes all sessions) |
| `set_recordings` (protocol 5) | `{recordings:[{id, source_id, source_kind, channel_ref, title, starts_at, ends_at}]}`, the whole upcoming schedule; see Recordings |
| `delete_recordings` (protocol 5) | `{ids:[uuid]}`; see Recordings |

An unknown type is acked `unsupported`.

## Recordings (protocol 5)

The worker records a live channel into its recordings directory (`--recordings-root`,
`WATCHOOLS_WORKER_RECORDINGS_ROOT`; unset, it records nothing). Video never goes to the cloud. A worker that was
never sent a `set_recordings` sends nothing new, so a cloud that predates protocol 5 is unaffected.

### `set_recordings` (`recording-poll.json`)

`id` and `source_id` are UUIDs, `source_kind` is `xtream` or `m3u`, `channel_ref` is a decimal integer for both (the
Xtream stream id, or the M3U channel id below, under 2^52), `starts_at` and `ends_at` are RFC 3339 times with the
padding already inside them. The payload replaces the schedule the worker keeps, and it survives a restart.

- A recording that is no longer in the set and whose `ends_at` has not passed is cancelled: it is stopped and what
  was recorded is kept and reported `done`; with nothing recorded yet, nothing more is reported. One whose `ends_at`
  has passed is finishing, never cancelled.
- Two recordings of one channel at once are not made: the second waits for the first to end.
- An M3U entry's address is found in the source's playlist at the start of a slot, and again after the provider
  refuses the stream; it is kept in memory only. A channel the list does not hold fails a recording that has nothing
  yet; one that goes missing later is looked for until the slot ends.
- A recording already `done` or `failed` is not started again. New times of a running recording count at once.
- A recording is cut at 6 hours. A cut stream is reopened until the slot ends; the gap stays in the playlist.
- Ack `done`; `failed` with a `detail` for a payload that cannot be read, for an entry that is not as above (the
  others are still kept), or when the worker has no recordings directory (the schedule is kept, and each slot then
  reports `failed`).

### The M3U channel id

The app computes it from the entry and the worker does the same to find the entry again.

- An entry's address is the first line after an `#EXTINF:` line that is neither empty nor a comment, trimmed and cut
  at the first `|`. The marker is case-insensitive, a leading BOM is dropped, and an `#EXTINF:` followed by another
  before an address is skipped.
- `bare` is the address without everything from the first `?` or `#`. Its path segments are what follows
  `scheme://host`, split on `/`, empty ones dropped; `stem` is the last one up to its last dot, `extension` the rest,
  lower case.
- An entry is not a channel when it has more than one segment and the first is `movie` or `series` in any case, or
  its extension is mp4, mkv, avi, mov, m4v, wmv, flv or webm.
- The id is `stem` as a number when it is 1 to 15 digits, else `hash52(bare)`: the low 52 bits of the 64-bit FNV-1a
  of its UTF-8 bytes. `hash52("a")` is 1086646154030220.
- Channels of different addresses that would share an id are each named by `hash52` of their whole address, query and
  fragment included, so an id counts as found only once the whole list is read.

### `delete_recordings`

Safe to send twice. The worker deletes only a file it recorded itself, found by `id` in its own record, inside the
recordings directory, and only while it is still the regular file it wrote. A recording that is being recorded or
watched is deleted once that ends; watched means served within the last 30 minutes, from its segments or from its
file, so `deleted` may come long after the ack. Each id is reported `deleted`, also when the file was gone already or
the worker never held one. Ack `done`; `failed` for a payload that cannot be read or an id that is no UUID.

### The recordings folder (`recording-poll.json`)

- `/poll` request `recordings` (object, optional): `{path}`, the resolved recordings directory. Sent from the first
  `set_recordings` on, while the worker has a recordings directory; absent otherwise. The cloud keeps one
  `worker_folders` row for it per worker.
- `/poll` answer `recordings_folder_id` (uuid, optional): that row's id. Send it on every answer to a request that
  carries `recordings`. The worker indexes the directory as that folder, whether or not a `set_folders` lists it,
  and a `set_folders` cannot remove it. Unfinished recordings are in a dot directory, which is never indexed; a
  file appears in the folder only when it is whole.

### `POST /worker/recordings/{id}/relay-grant` (`recording-relay-grant.json`)

Worker token. 200 or 201 `{grant, expires_at}`, a `kind: "relay"` grant for this worker and the recording's source.

| Answer | Meaning | What the worker does |
| --- | --- | --- |
| 404 | the recording is not this worker's | gives up, reports `failed` |
| 409 | the slot is over | stops, keeps what it has |
| 422 | the source has no login | gives up, reports `failed` |
| 429, 5xx, no answer | try later | asks again until the slot ends |

`/relay-credentials` then answers as for an app's grant. A recording counts against `max_connections`: it takes a
connection from a viewer of the same channel, never from a viewer of another one, for which it waits.

### `POST /worker/recordings/{id}/report` (`recording-report.json`, `recording-report-failed.json`)

Worker token. Body `{status, size_bytes, folder_id, path_hash, error}`, every key present, `null` when unknown.

| `status` | When | `size_bytes`, `folder_id`, `path_hash` | `error` |
| --- | --- | --- | --- |
| `recording` | the stream is being written | `null` | `null` |
| `done` | the file is in the folder and indexed | set | `null` |
| `failed` | nothing was recorded, or the recording was cut short | set only when a partial file exists | a short reason |
| `deleted` | `delete_recordings` was carried out | `null` | `null` |

Any 2xx is success. 404 (not this worker's) and 422 end the report. 429, any other status and no answer make the
worker send it again, after 5 s doubling to 5 minutes, also after a restart. Only the newest report of a recording
is sent.

### Watching a running recording (`lan-recording-live.json`)

`POST /v1/r/{token}/live` for a channel that is being recorded answers 200 `{hls_url, recording}` and opens no
upstream; the app finds a recording by asking for its channel, `{stream_id}` or `{entry_url}` as ever. An M3U entry
is matched by its channel id within the source, so a rotated query token still finds it (not for an entry named by
its whole address, whose id changes with the token). `recording` is `{id, started_at, live_edge_at,
duration}` and is absent for an ordinary live channel. `hls_url` serves an HLS `EVENT` playlist of the whole
recording: `#EXT-X-PROGRAM-DATE-TIME` on the first segment and after each gap, `#EXT-X-DISCONTINUITY` at each gap,
`#EXT-X-ENDLIST` once the recording ended. A recording is kept as the provider sends it. One that is H.264 with AAC
sound is served as kept; any other is converted segment by segment as it is served, as an ordinary live channel would
be (H.264 video, stereo AAC), over the same playlist, with that channel's 409 `no_encoder` and 503 `busy`. Video that
is encoded this way, from an open-GOP source, can lose a few frames where two segments meet. A viewer
who is watching when the slot ends keeps the segments for as long as they keep asking (30 minutes without a request
frees them). `GET /v1/r/{token}/pass/live/{id}.ts` of a recorded channel streams the recording from its live edge,
as kept.

## App to cloud

Base: `{api}/api/v1/workers`. Auth `auth:sanctum` with `RequireAppAbility`, non-guest users only, else
403 `{code:"guest_not_allowed"}`.

| Method and path | Request | Success | Errors |
| --- | --- | --- | --- |
| `POST /approve` | `{user_code}` (hyphen and case ignored) | 201 `{data: worker}` | 404 `{code:"pairing_not_found"}` unknown or expired; 409 `{code:"worker_limit"}` at 2 workers per user; throttle 10/min per user |
| `GET /` | | 200 `{data:[worker]}` | |
| `DELETE /{worker}` | | 204; cascade deletes tokens, folders, items, commands | |
| `PUT /{worker}/folders` | `{paths:[string]}` (1 to 20 absolute paths) | 200 `{data:[folder]}`; queues `set_folders`, and the worker scans the folders it keeps | |
| `GET /{worker}/items?after=<id>&limit=<1..500, default 200>` | | 200 `{data:[item], next_after}` | |
| `POST /{worker}/items/{item}/grants` | | 201 `{grant, expires_at, endpoints}` | 404 for a tombstoned item or another user's item |
| `POST /{worker}/relay-grants` | `{source_id}` | 201 `{grant, expires_at, endpoints}` (`relay-grant.json`), a `kind: "relay"` grant | 404 for another user's, a deleted or an unknown source, or another user's worker; 409 `{code:"worker_outdated"}` below protocol 3; 422 on `source_id` for a source that is not xtream or m3u or has no panel URL |
| `POST /{worker}/upload-grants` | `{name, size}`: `name` the file name to upload (1 to 255 characters), `size` its length in bytes (1 to 1099511627776) | 201 `{grant, endpoints}`, a `kind: "upload"` grant | 404 for another user's worker; 409 `{code:"worker_outdated"}` below protocol 4; 422 on `name` or `size` |

Shapes:

- worker: `{id, name, platform:{os, arch}, version, protocol, last_seen_at, endpoints, capability, uploads, folders:[{id, path, last_scan_at}]}`;
  `uploads` is the worker's last poll `uploads` (`false` until one says `true`): offer an upload only then
- item: `{id, folder_id, rel_path, title, size, duration, revision, container, video_codec, width, height}`;
  tombstoned rows are excluded; `title` is the basename without extension.
- Grant items are resolved only through the user's own worker.

## Grant

`<b64url(payload)>.<b64url(sig)>`, RFC 4648 base64url without padding.

- payload JSON: `{v:1, kid, wid, folder, item, path_hash, rev, kind:"file", iat, exp (iat+60), jti (uuid)}`.
  `folder` is the item's folder id (a UUID string, required): a `path_hash` is unique only within its folder, so the
  worker finds the file by both. `rev` is informational for clients; the worker does not compare it.
- `kind` is `file`, `stream` (adds `play`, the backend's playback decision) or `relay` (protocol 3): payload
  `{v:1, kid, wid, src, host, kind:"relay", iat, exp (iat+60), jti}`, `src` the source id (UUID) and `host` the
  canonical host of the stored credential's `base_url` (xtream) or `playlist_url` (m3u): lowercase scheme and host,
  default port elided, no userinfo or path, e.g. `http://panel.example.test:8080`. `relay-grant.json` carries a
  signed vector at `response.grant` with its public key at `pub`. A grant of the wrong kind for a route is refused
  403 `wrong_kind` before its jti is spent.
- `kind: "upload"` (protocol 4): payload `{v:1, kid, wid, name, size, iat, exp (iat+60), jti}`, `name` the file name
  the app asked for (the worker sanitises it) and `size` the upload's length in bytes, at least 1.
- `sig`: Ed25519 detached signature over the ASCII bytes of the first segment (the b64url payload text).
- `kid`: first 16 hex chars of `sha256(raw 32-byte public key)`.
- `cloud_keys[].pub`: b64url of the raw 32-byte public key.
- Backend signing secret: env `WATCHOOLS_WORKER_SIGNING_KEY` = base64 of the 64-byte sodium secret key, read only
  through `config('watchools.worker.signing_key')`; `php artisan worker:keygen` prints a fresh one.

## Worker LAN server

Default listen `:8737`. Every response carries `Cache-Control: no-store`.

| Method and path | Request | Success | Errors |
| --- | --- | --- | --- |
| `GET /` | | 200 `text/html; charset=utf-8` status page: name, version, state (`connecting`, `pairing` or `paired`); the pair code (while pairing) and the roots only for a local request, otherwise a line saying to open the page on the worker's own network. Answered in every state, paired or not | |
| `GET /v1/pairing` | | 200 `{user_code, name}` while the worker waits for approval and the request is local. Answered in every state | 404 `{error:"not_pairing"}` otherwise (no code yet, paired, or not local) |
| `GET /v1/ping` | | 200 `{worker_id, protocol, version}` | |
| `POST /v1/sessions` | `{grant}` | 201 `{session_url, hls_url?, expires_at, subtitles}`, `session_url` = `https://<remote host>/v1/s/<token>/stream` when the request Host (port and case aside) is the remote host, else `http://<request Host>/v1/s/<token>/stream`; no request header (`X-Forwarded-Proto`, `Forwarded`) ever sets the scheme. `hls_url` = `<session base>/v1/s/<token>/master.m3u8`, present only for a `kind: "stream"` grant whose `play.mode` is `remux` or `transcode` (a `direct` stream grant is a file session). `subtitles` is `[{url, language, title}]` (`[]` when none): the sidecars first, `url` = `<session base>/v1/s/<token>/subs/<n>` on the same origin as `session_url`, `language` a lowercase 2 or 3 letter code or null, `title` never empty (the name's title tokens, else the extension in upper case, e.g. `SRT`); then, for an HLS session, each `play.subs` index that is an embedded text subtitle (image subtitles are left out), in grant order, `url` = `<session base>/v1/s/<token>/vtt/<i>.vtt` (`i` its position among them), `language` the stream's tag or null, `title` `VTT` | 401 `{error}` for bad signature, unknown kid, wrong wid, expired (cloud-offset clock, 30 s slack) or reused jti, `malformed_grant` for a missing claim (`folder` included); 404 for a folder and path_hash the worker did not index; 409 `unknown_facts` (no probe facts, no duration, or a hardware encode without a known frame rate), `no_encoder` (no passing encoder for the video codec) or `unplayable` (an audio index that is no audio stream); 503 `busy` when every video transcode slot is taken; 403 `wrong_kind` for a relay grant |
| `DELETE /v1/s/{token}` | | 204: the session ends at once, its ffmpeg killed and its transcode slot freed | 404 for an unknown, expired or revoked token |
| `POST /v1/relay/sessions` | protocol 3 (the web app): `{grant, credential, user_agent}` (`lan-relay-session.json`); `credential` is `{kind:"xtream", base_url, username, password}` or `{kind:"m3u", playlist_url, guide_url?}`, `user_agent` at most 512 characters. Protocol 4 (the phone): `{grant}` alone; the worker checks the grant, posts it to the cloud's `/relay-credentials` and opens the session with the answer's `credential`, `user_agent` and `max_connections` | 201 `{relay_url, pass_url}`: `relay_url` = `<session base>/v1/r/<token>`, the base chosen as for `session_url`; `pass_url` = `<relay_url>/pass`. The credential and user agent live in memory only, for 6 h | 400 `invalid_request` (a body without `credential` that carries `user_agent` too), 413 `request_too_large`; 422 `invalid_credential` for a missing field, a URL that is not http(s) or carries userinfo, or a user agent with a control character (checked before the grant, so its jti is not spent); 401 as for `/v1/sessions`; 403 `wrong_kind` for a file or stream grant (checked before the cloud is asked); for `{grant}` alone the cloud's refusal as listed under `/relay-credentials` and 502 `cloud_unavailable`; 403 `wrong_host` when the credential's canonical host is not the grant's `host`. A grant refused before the last step keeps its jti unspent on the worker |
| `DELETE /v1/r/{token}` | | 204, the relay session and its live stream end | 404 |
| `GET\|HEAD /v1/r/{token}/api?path=<path and query>` | | xtream session: `player_api.php` or `xmltv.php` (the only paths) from the panel `base_url`, the session's `username` and `password` set in the query, replacing any in `path` | 400 `invalid_path` for another script, a host, a scheme or a fragment; 404 for an m3u session |
| `GET\|HEAD /v1/r/{token}/playlist`, `/guide` | | m3u session: its `playlist_url` (host bound to the grant) or `guide_url` (any public host) | 404 for an xtream session, or `/guide` without a `guide_url` |
| `POST\|DELETE /v1/r/{token}/live`, `GET /v1/r/{token}/live/...` | `POST`: `{stream_id}` (xtream) or `{entry_url}` (m3u) | `POST` 200 `{hls_url}` once the first segment exists (45 s at most). The upstream is an MPEG-TS stream or an HLS playlist (media or master) of MPEG-TS segments, which the worker fetches itself; an xtream channel tries `<id>.ts`, then `<id>.m3u8`. `DELETE` 204 | 503 `provider_busy` (upstream 509, or the login at its connection limit), 503 `busy` (no transcode slot for an encode), 502 `upstream_status` with `upstream`, 422 `unsupported_format` (not MPEG-TS, an fMP4 `EXT-X-MAP`, an `EXT-X-KEY` other than `NONE`, an `EXT-X-BYTERANGE`), 409 `no_encoder`, 409 `replaced` (a newer `POST`, a `DELETE` or the session's end stopped the channel while it opened), 500 `ffmpeg_failed` (ffmpeg did not start, or ended before its first segment) |
| `GET\|HEAD /v1/r/{token}/pass/{kind}/{id}.{ext}` (protocol 4) | `kind` `live` with `ext` `ts`, or `movie` or `series` with a video extension of the allowlist below; `id` ASCII digits | xtream session: `<base_url>/<kind>/<username>/<password>/<id>.<ext>` fetched by the worker with the session's `user_agent` and streamed through unencoded and unbuffered (for native mpv); the answer is 200 or 206 with the provider's `Content-Type`, `Content-Length`, `Content-Range` and `Accept-Ranges` only. `Range` is forwarded for `movie` and `series`, never for `live`; no other request header reaches the provider. The URL and the answer carry no login | 400 `invalid_stream`; 404 for an m3u session or another `kind`; 503 `provider_busy` (upstream 509, or the login at its connection limit); 502 `upstream_status` for any other non-2xx; 403 `blocked_redirect`; 504 `upstream_timeout`; a body that is cut or stalls aborts the answer |
| `POST /v1/uploads` | `{grant}`, a `kind: "upload"` grant (protocol 4) | 201 `{upload_url, token}`: `upload_url` = `<session base>/v1/uploads/<id>`, the base chosen as for `session_url`; `token` the session's bearer credential. The session lives 24 h from its grant and survives a worker restart | 404 `uploads_off` when the worker runs without an uploads root (the grant is not checked); 401 as for `/v1/sessions` (a spent `jti` is `replayed`); 403 `wrong_kind` for any other kind; 400 `invalid_request`, 413 `request_too_large`; 507 `insufficient_storage` when the volume has less free space than `size` |
| `HEAD /v1/uploads/{id}` | `Authorization: Bearer <token>` | 200, `Upload-Offset` the bytes received so far and `Upload-Length` the size | 404 for an unknown id, a wrong token, an expired or finished session, or uploads off |
| `PATCH /v1/uploads/{id}` | `Authorization: Bearer <token>`, `Content-Type: application/offset+octet-stream`, `Upload-Offset` (canonical decimal) the bytes the app believes the worker has, `Content-Length` at most 33554432 (32 MiB), or no length (a chunked body, which is how cloudflared forwards a tunnel request): the worker then reads it to its end, up to 32 MiB and the bytes left to `size`; the body the next bytes | 204 with the new `Upload-Offset`. The chunk that reaches `size` finishes the upload: the file is renamed into the uploads root and the worker rescans the folders at that root | 409 `offset_mismatch` when `Upload-Offset` is not the bytes on disk, or another `PATCH` of the session is under way: `HEAD`, then resume from its offset; 416 `past_size` when offset plus length passes `size`; 413 `chunk_too_large`, with the new `Upload-Offset` when a chunked body ran past what fits (the bytes that fit are kept); 415 `unsupported_media_type`; 400 `invalid_offset`; 400 `incomplete_body` with the new `Upload-Offset` when the body ended early; 404 as for `HEAD` (`uploads_off` when off) |
| `GET\|HEAD /v1/s/{token}/stream` | | `http.ServeContent` through `os.OpenRoot(folder).Open(rel)`, explicit Content-Type from an extension map, strong ETag; every session, a stream grant's included | 404 unknown or expired token; `Cache-Control: no-store` also on 404 and 416 |
| `GET\|HEAD /v1/s/{token}/subs/{n}` | | the session video's n-th sidecar through `os.OpenRoot(folder)`, as UTF-8 (a file that is not valid UTF-8 is decoded as UTF-16 by its byte order mark, else Windows-1254); `.srt .ass .ssa` as `text/plain; charset=utf-8`, `.vtt` as `text/vtt; charset=utf-8` | 404 for an unknown, expired or revoked token, an `n` the scan did not record, or a file that is no longer the regular file scanned |
| `GET\|HEAD /v1/s/{token}/speed?bytes=<n>` | | n random bytes, `application/octet-stream`, `1 <= n <= 10485760` (10 MiB), on every session | 400 `invalid_request` for a missing, non-canonical or out-of-range `n`; 404 unknown, expired or revoked token |
| `GET\|HEAD /v1/s/{token}/master.m3u8` | | `application/vnd.apple.mpegurl`: one `#EXT-X-STREAM-INF` (`BANDWIDTH`, `RESOLUTION` when the size is known, `CODECS` when every stream has an RFC 6381 name, `VIDEO-RANGE`: the source's `PQ`/`HLG`/`SDR` for copied video and for an hevc encode of an HDR10 or HLG source (encoded Main10, BT.2020), else `SDR` for an encode, tagged BT.709) pointing at `v.m3u8` | 404 for a token without an HLS session |
| `GET\|HEAD /v1/s/{token}/v.m3u8` | | VOD playlist computed at session open: an encode's 6 s segments; a remux's segments open on the source's keyframes (read with ffprobe at open), each source GOP run of at least 5.5 s one segment, `#EXT-X-TARGETDURATION` the longest rounded up. `seg/<n>.ts` (TS, version 3) or `seg/<n>.m4s` after `#EXT-X-MAP:URI="init.mp4"` (fMP4, version 6), the last one the remainder, `#EXT-X-ENDLIST` | as above |
| `GET /v1/s/{token}/init.mp4` | | the fMP4 init segment, once the run's second segment exists | 404 for a TS session; 405 for HEAD |
| `GET /v1/s/{token}/seg/<n>.<ts\|m4s>` | | segment n (`video/mp2t` or `video/mp4`), answered only once complete: segment n+1 exists or the ffmpeg run that wrote it exited cleanly. A request waits while the running encoder is writing n or at most 4 segments short of it; otherwise (nothing running, further ahead, or n missing from disk behind the encoder or after a run that ended) ffmpeg restarts at n | 404 for a name that is not a canonical integer with the session's extension, n past the last segment, or a run started for n that ended without it; 405 for HEAD, which would start ffmpeg; 502 `transcode_failed` when ffmpeg exited with an error; 503 `busy` when a restart finds no transcode slot |
| `GET /v1/s/{token}/vtt/<i>.vtt` | | the i-th listed embedded text subtitle as `text/vtt; charset=utf-8`; the first request extracts every listed one in one ffmpeg run of the session | 404 for an unlisted `i`; 405 for HEAD; 502 `transcode_failed` |

HLS sessions (worker side):

- One ffmpeg per session, started at the first segment request, `-copyts`, reading the item as fd 3 (`/dev/fd/3`,
  opened through `os.OpenRoot(folder)`, `-protocol_whitelist file,pipe`); on Windows, which has no fd passing, the
  verified absolute path. An encode runs the HLS muxer (`-ss n*6`, `-start_number n`) with a keyframe forced every
  6 s (`expr:gte(t,n_forced*6)`, also on VideoToolbox, QSV and NVENC with `-forced-idr 1`; v4l2m2m takes a fixed GOP).
  A remux runs the segment muxer cut at the playlist's keyframe times (`-segment_times`, `-segment_start_number n`),
  a restart seeking to its keyframe with `-copypriorss 0`. Each run is its own process group (a Job object on
  Windows; `Pdeathsig` on Linux) and is killed with its children 60 s after the session's last request ends, on
  revoke, on session expiry and when the worker stops. The subtitle extraction is a second, short run killed the
  same way. A failed run's error keeps the last lines of ffmpeg's stderr, paths stripped.
- A session is refused 409 `unknown_facts` for a duration over 48 h, and for a remux whose keyframes ffprobe cannot
  read within 2 minutes.
- Files live in `<cache>/hls/<internal id>/` (never the token): `<cache>` is the first `CACHE_DIRECTORY` entry
  (systemd) else `<state dir>/cache`; `hls` is emptied when a pairing's server starts, after the previous server was
  closed. Segments more than 2 minutes (20 segments) behind the playhead are deleted; a session's files are capped at
  2 GiB, past which the run is stopped and restarted when the player reaches the end of what is on disk, and all
  sessions together at 8 GiB, past which the largest sessions stop their runs and drop what is ahead of the
  playhead. An idle session's directory is removed.
- The encoder follows the backend's rule: of the passing encoders for the codec, only those that keep up
  (`fps_1080p * min(4, (1080/height)^2) >= 1.5 * frame_rate`, 30 when unknown) and, without a known frame rate, none
  of the fixed-GOP families (videotoolbox, qsv, nvenc, v4l2m2m); hardware first, then libx264.
- Concurrent video transcodes (`play.video.codec` not `copy`): 3 with a passing hardware encoder, 1 with libx264 only,
  none without an encoder. A remux or an audio-only conversion takes no slot. A transcode holds its slot from the session
  answer until it idles; it takes one again on its next segment request.
- A play that copies the video runs as a remux whatever its `mode` says; AAC with `channels` 0 keeps the source
  stream's channel count (at most 8).

Relay fetches (worker side):

- Every fetch goes through one client: GET or HEAD over http or https only, no proxy, cookie jar, userinfo,
  `Cookie` or `Authorization`, the session's `user_agent`, at most 3 redirects. Each connection, redirect hops
  included, is checked at dial time on the resolved address (a `net.Dialer` `Control` hook): loopback, RFC 1918,
  link-local, CGNAT `100.64/10`, ULA, unspecified, `0/8`, multicast, broadcast and their IPv4-mapped forms are
  refused 403 `blocked_address`, and a name with any such address is refused whole. The owner's
  `config set relay-allow-lan true` (`--relay-allow-lan`, `WATCHOOLS_WORKER_RELAY_ALLOW_LAN`) opens loopback,
  private, link-local, CGNAT and ULA addresses; unspecified, multicast and broadcast stay refused.
- Each answer is streamed through with its `Content-Type`, capped at 64 MiB and 30 s: 502 `too_large` for a declared
  length over the cap (a stream that passes it is cut), 504 `upstream_timeout`, 502 `upstream_status` for a non-2xx
  answer (its body is not forwarded), 502 `too_many_redirects`, 502 `upstream_unreachable`.
- A live channel's HLS fetches are read whole instead: at most 1 MiB per playlist and 32 MiB per segment, 30 s per
  request. A failure before the first segment answers the `POST`; after it, a 5xx answer or a transport failure is
  retried after 1 s, 2 s and 4 s, a segment answering 404 or 410 is skipped, and a playlist that adds no segment for
  six target durations (at least 60 s) ends the channel.
- NAT64 (`64:ff9b::/96`), 6to4 (`2002::/16`) and IPv4-compatible addresses are judged by the IPv4 inside them as well;
  NAT64 local-use (`64:ff9b:1::/48`) counts as a local network.
- The `api` and `playlist` routes stay on the grant's bound scheme, host and port: a redirect off it answers 403
  `blocked_redirect`. A live channel's fetches and a pass-through (protocol 4) stay on the scheme, host and port each
  fetch starts on (an HLS segment may live on another host than its playlist; a redirect of either to another host
  answers 403 `blocked_redirect`). The `guide` follows redirects to any host the dial policy allows.
- Connection limit (protocol 4): the worker counts the stream upstreams (live channels and pass-throughs, never an
  `api`, `playlist` or `guide` fetch) open per login, the login being the canonical provider host plus the username
  (an m3u list's `username` query parameter, empty when absent), across every session and source. A protocol 4
  session may open one only while its login holds fewer than its `max_connections`, else 503 `provider_busy` before
  anything is fetched; a protocol 3 session names no limit and is never refused, but its upstreams count. A session
  holds one stream upstream at a time: a new channel or pass-through stops the session's previous one and takes its
  connection over, so a one-connection login switches channels or seeks without `provider_busy`. The connection is
  given back when the upstream ends: upstream error, the player hanging up, a timeout, an aborted answer, the idle
  stop, `DELETE` or the session's end.
- A live channel idle for 12 s (no playlist or segment request, and not still opening) stops; a later request on it
  answers 409 `live_idle`. A relay session is dropped, its credential with it, when its 6 h expiry passes, whether or
  not another request comes.
- Relay log lines name the relay session's internal id and the source id only: never the token, a URL, a path, a
  host or a credential.

Uploads (worker side):

- The uploads root is the owner's `--upload-root` (`WATCHOOLS_WORKER_UPLOAD_ROOT`), off by default. It must be an
  existing directory that neither is, lies below nor holds a media root, so no media root is ever written. It is
  added to the roots, so the app offers it in the folder tree; a finished upload reaches the library through a folder
  the owner added at that root, which the worker rescans after each finished upload (on the next poll).
- Bytes go to `<uploads root>/.partial/<id>.part`, created with `O_CREATE|O_EXCL` through `os.Root`; the dot
  directory is never scanned. `.partial/sessions.json` holds each session's id, the sha256 of its token, its name,
  size and expiry, written atomically. At start, expired sessions, sessions whose partial is gone and every other file
  in `.partial` are removed.
- The finished file is renamed to a name the worker chooses from the grant's `name`: invalid UTF-8, control
  characters and `/ \ : * ? " < > |` become `_`, leading dots and trailing dots and spaces go, a Windows device name
  (`CON`, `NUL`, `COM1`, `LPT1` ...) gets a `_` prefix, the name is cut to 255 bytes with its extension kept, and an
  empty result is `upload`. A name already present (a link included, never followed) gets ` (1)`, ` (2)` ... before
  the extension.

The session token never appears in a log line. Before pairing, every route but `GET /` and `GET /v1/pairing`
answers 503 `{error:"not_paired"}`.

CORS (protocol 3): a request whose `Origin` (case and a trailing slash aside, never `null`) is in the last poll's
`web_origins` or `WATCHOOLS_WORKER_CORS_ORIGINS` gets `Access-Control-Allow-Origin: <origin>` and
`Access-Control-Expose-Headers: Content-Length, Content-Range, Accept-Ranges` on every answer, 206, 416 and errors
included; every answer carries `Vary: Origin`. `OPTIONS` is answered 204, with `Access-Control-Allow-Methods: GET,
HEAD, POST, DELETE`, `Access-Control-Allow-Headers: Range, Content-Type` and `Access-Control-Max-Age: 600` for an
allowed origin's preflight. No credentials mode is allowed; another origin gets no `Access-Control-*` header.

Local request (decides what `GET /` and `GET /v1/pairing` reveal), all of:

- the worker was not started with `--remote-url` or a tunnel token (`WATCHOOLS_WORKER_REMOTE_URL`,
  `WATCHOOLS_WORKER_TUNNEL_TOKEN`), which publish the listener;
- no `Forwarded`, `X-Forwarded-*`, `X-Real-Ip`, `Cf-Connecting-Ip` or `Cf-Ray` header;
- the peer address is private, loopback or link-local (IPv4-mapped IPv6 read as IPv4);
- the `Host` (port stripped, case ignored) is an IP literal, `localhost`, a `*.local` name or the `--advertise`
  host: a positive allowlist, so a DNS rebinding page, whose Host is its own name, is refused.

The rule reads only the configuration the worker started with, never the remote host a poll brings (unknown
while unpaired). The device code, worker token, tunnel token and worker id never appear on either route.

## Files, hashes, roots

- Video extension allowlist (scan and serve): `.mkv .mp4 .m4v .avi .mov .webm .ts .m2ts .mpg .mpeg .wmv .flv`.
- The scanner indexes regular files only; it skips symlinks and dot files.
- Sidecar subtitles: a regular `.srt .ass .ssa .vtt` file (extension in any case) in a video's directory named
  `<stem>.<ext>` or `<stem>.<tokens>.<ext>`, `<stem>` being the video's name without its extension; the longest
  matching stem wins. Dot separated tokens: `forced`/`foreign`, `default` and `sdh`/`cc`/`hi` are flags, the first
  2 or 3 letter token is the language, the rest the title. Sidecars live in the worker's index only: no sidecar
  name or path is uploaded.
- Rescan: besides the `scan` command, the worker rescans and uploads every folder each `--rescan-interval`
  (`WATCHOOLS_WORKER_RESCAN_INTERVAL`, default 30m, 0 off), probing only files whose size or mtime changed. A
  timed rescan that finds no file in a folder the last scan found files in is a failure: the index is kept and
  nothing is uploaded, since an unmounted share reads as empty. A `scan` command still empties it.
- `path_hash` = hex sha256 of the raw relative path bytes, slash separated. `rel_path` for display is NFC with
  invalid UTF-8 replaced.
- The worker opens only paths from its own scan, found by folder id and `path_hash`.
- Roots: `--root <dir>` (repeatable) or `roots` in config. A `set_folders` path outside every root is refused
  (ack `failed`) by a lexical check before the worker touches the filesystem for it, with one error text whether or
  not the path exists.
- A 401 on poll wipes sessions, the jti set, cloud keys and state, and restarts pairing.
- Endpoints reported on poll: every private IPv4 of up, non-loopback interfaces, ordered `en*`/`eth*` first;
  `--advertise host:port` overrides. A `remote` endpoint follows them (see `/poll` above).

## Unit conventions used by the examples

Ids: worker, folder and command ids are UUID strings (the backend uses uuid keys); item ids are integers
(stable bigint sequence); `jti` and `scan_id` are UUID strings. `container` is ffprobe's first `format_name`
token (for example `matroska`, `mov`). `size` bytes; `mtime` unix seconds; `duration` seconds (number); `server_time` unix seconds; `last_seen_at`,
`last_scan_at`, `expires_at` ISO 8601 UTC strings; `capability` the object described under `/poll`, or `null`.
