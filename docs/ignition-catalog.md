# Ignition CDLC catalog plugin

`IgnitionCatalogPlugin` discovers CustomsForge Ignition CDLC through the public
RSPlaylist catalog, downloads one song per run with
[riffgrep](https://github.com/muradbu/riffgrep), and converts each `.psarc` to
`.feedpak` for Haven's normal pipeline.

It is a built-in plugin. Its defaults are:

- one song per discovery run (`max_sources_per_run = 1`)
- one-hour default schedule (`--interval-seconds 3600` for watch mode, or an
  hourly job), which is also the recommended interval
- no daily download cap unless `daily_limit` is set to a positive number
- exact Ignition ID selection when `cdlc_id` is set
- downloads on (`download_enabled = true`); `false` is metadata-only
- user-controlled `pipeline_options`, with `generic_files_enabled` defaulting
  to `true` so Haven accepts the feedpak

## Build the downloader

The current implementation needs browser `Sec-Fetch-*` metadata for Ignition's
signed collection and download requests. [riffgrep PR #1](https://github.com/muradbu/riffgrep/pull/1)
contains that fix. The bundled build script also applies Haven's hard-stop
handling for login redirects, challenges, unexpected origins, and protected
HTTP responses.

Build from a clean pinned checkout (this does not modify the checkout):

```sh
git clone https://github.com/muradbu/riffgrep.git
git -C riffgrep checkout e572a59b84a7c76d3e3886cf72e8a48c5e787d53
sh scripts/build-ignition-riffgrep.sh ./riffgrep ./riffgrep-ignition
```

Then set `riffgrep_path` to the resulting binary. Keep the binary out of Git.
When upstream contains equivalent behavior, update the pinned revision and
retire the local patch.

## Feedpak conversion

Each download is converted to `.feedpak`, the `.psarc` is then deleted, and only
the feedpak is published.
Players need no keys to open it. The conversion uses
[psarc2feedpak](https://github.com/carelesshangman/psarc2feedpak):

```sh
pip install 'haven-cli[guitar]'
sh scripts/build-vgmstream.sh /usr/local/bin/vgmstream-cli
```

`ffmpeg` must be on `PATH` too. A conversion without audio fails the run.
A song that fails to convert is not downloaded again on its own; its `.psarc`
stays in `download_dir`.

## Configure

Add this to `config.toml` and adjust the paths:

```toml
[plugins.settings.IgnitionCatalogPlugin]
db = "~/haven/ignition/catalog.db"
download_dir = "~/haven/downloads/ignition"
riffgrep_path = "/absolute/path/to/riffgrep-ignition"
search_query = "artist title"
cdlc_id = 12345
download_enabled = true
max_sources_per_run = 1
daily_limit = 0             # 0 = unlimited; set a positive daily budget if wanted
platform = "pc"
pipeline_options = { vlm_enabled = false }
```

The plugin reads its authentication cookie from
`HAVEN_IGNITION_REMEMBER_COOKIE` by default. The variable must contain one
`remember_web_<hash>=<value>` pair. Supply it through the environment only; do
not put it in TOML, command arguments, fixtures, logs, or source control. The
plugin passes it only to the downloader child process.

It never automates login or handles challenges, and it runs unattended. HTTP
401/403/429, login redirects, CAPTCHA/human checks, and unexpected hosts end the
current run; the next run starts again on its own, and the refused song keeps
its retries. Any other failure, including a dead file link, affects only that
song, which is tried up to three times, a day apart.

The downloader stores its own state under the download directory.

## Follow the newest list

Without a `search_query`, each run reads Ignition's own newest list with your
login and fetches what is new (`feed = "newest"`). Setting `search_query` uses
RSPlaylist instead. The first run records one page (25 songs); later runs read
until they reach songs they have already seen.

The job schedule controls how often the list is read. **Once per hour is
recommended** for normal use. Faster user-selected schedules remain available,
but they are usually unnecessary and create more requests. Discovery offers only
one song per run by default (`max_sources_per_run = 1`), and the downloader
refuses to run two downloads concurrently. To keep a daily budget, set
`daily_limit` to a positive number; `0` leaves the choice to the schedule.

## Schedule and operate

```sh
haven jobs create \
  --plugin IgnitionCatalogPlugin \
  --schedule "0 * * * *" \
  --on-success archive_new
```

This runs once per hour, the recommended interval. The scheduler accepts other
user-selected intervals, but hourly checks are sufficient for normal use. Each
run still downloads at most one new song with the default `max_sources_per_run = 1`.
Watch mode uses the same one-hour default:

```sh
haven guitar-feed poll-catalog --watch
# Equivalent to --interval-seconds 3600
```

To run unattended on Linux, put `config.toml` in a service directory and start
the daemon with its checker. The script restarts the daemon if it exits, and
every 10 minutes verifies new songs end to end, writing `data/status.json`.
Create the job with `HAVEN_CONFIG_DIR` and `HAVEN_DATA_DIR` pointing at the
same directory.

```sh
scripts/run-ignition-service.sh /path/to/service /path/to/env-file
```

Useful maintenance commands:

```sh
# Fetch one exact Ignition ID through the plugin's downloader.
haven guitar-feed download --id 73388 \
  --download-dir ~/haven/downloads/ignition \
  --riffgrep /absolute/path/to/riffgrep-ignition

# Inspect local catalog events and export pending Arkiv drafts.
haven guitar-feed events --db ~/haven/ignition/catalog.db
haven guitar-feed events --db ~/haven/ignition/catalog.db \
  --outbox ~/haven/ignition/outbox
```

`haven guitar-feed download --db <catalog.db>` offers the next pending song
when `cdlc_id` is not used. A scheduled job calls the plugin itself; no manual
browser download step is part of the workflow.

## Verification

The integrated implementation is covered by offline unit tests in
`tests/plugins/`. The prototype also completed an authenticated live run on
2026-12-30: Jonathan Coulton's "Code Monkey" (CDLC `73388`) was discovered via
RSPlaylist, downloaded through Ignition/MediaFire, encrypted, uploaded to
Filecoin Calibration, and synced to Arkiv Rabdi.

- PSARC: 2,968,080 bytes, SHA-256
  `dc863fd824e799d5d0bfee934c43f668e0f6d0c6823394d59ebb3018c810ec3d`
- Filecoin root CID:
  `bafkreidnj5frksl5k6b5tpwdngvaguu2bne6hai4j7slxnem2x2zrt6wru`
- Filecoin piece CID:
  `bafkzcibexhueqelq4rwlovwud5or4k2t6mgo3ujmvwzhqfyvmfz5hrnk4rbdlxseh4`
- Arkiv entity:
  `0xf90cbcbd3a165edda6f919ad1e4cadd8fd63da7cb8e7ef31da129851e87076ec`

The live run verified FOC commit, piece retrievability, and a separate public
Arkiv read. It did not validate chart playability or a decrypt/playback
round-trip. The EIP-712 attestation was omitted because no verifying contract
was configured; that omission was non-fatal.