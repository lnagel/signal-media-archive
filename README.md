# Signal Media Archive (SMA)

SMA archives photos and videos sent as media in approved Signal groups into
Immich, one album per group. It talks to a
[signal-cli-rest-api](https://github.com/bbernhard/signal-cli-rest-api)
container (json-rpc mode, manual receive) logged in as a dedicated bot account,
and to Immich over HTTPS. A small web UI lets an admin approve groups and pick
albums. Once a message's media is in Immich, the sender gets a read receipt.

## Development

Requires [uv](https://docs.astral.sh/uv/); Python 3.15 is pinned in
`.python-version`.

```bash
uv sync                    # create .venv with runtime + dev deps
uv run python -m sma serve # run the service
uv run python -m sma health
```

Gate (all must be clean before committing; CI runs the same):

```bash
uv run ruff format --check
uv run ruff check
uv run ty check
uv run pytest
```

Image:

```bash
docker build -t sma:dev .  # non-root user `sma`, data in /data
```

### CI and images

- `.github/workflows/ci.yml` runs the gate above on every push and pull request.
- `.github/workflows/image.yml` runs on push to `main` (or manually): it
  requires the gate, then builds `linux/amd64` + `linux/arm64` and pushes
  `ghcr.io/lnagel/signal-media-archive` with tags `main` and `sha-<short sha>`.
  `latest` and version tags come with releases.
- The job summary lists the pushed tags (and the digest, for reference).
  `compose.yaml` uses the `main` tag; switch it to a release tag once
  releases exist.

TODO: the Immich contract test in CI, and Renovate (pin action digests).

## Deploy

Production uses `compose.yaml` behind [Traefik](https://traefik.io/). The
compose project name is the name of the directory holding `compose.yaml`
(called `<project>` below, e.g. `signal-media-archive`); the named volumes are
`<project>_signal-cli` and `<project>_sma-data`. There is no `.env`: edit
`compose.yaml` directly.

- **Traefik**: `sma` joins an existing external Docker network `traefik`
  (`traefik.docker.network=traefik`) and an internal network `sma` shared
  with signal-api. The entrypoint (`websecure`), cert resolver
  (`letsencrypt`) and ``Host(`sma.example.org`)`` in the labels are
  placeholders: adapt them to your Traefik.
- **Images by tag**: `ghcr.io/lnagel/signal-media-archive:main` for now,
  release tags later; signal-api is `bbernhard/signal-cli-rest-api`.
- **Start order**: `sma` waits for signal-api's healthcheck
  (`depends_on: condition: service_healthy`).
- **`SMA_FORWARDED_ALLOW_IPS`**: the address range Traefik connects from;
  set it to match your Docker networks.

One-time setup:

1. Register the bot account (no phone number) in Signal Android; keep the
   Account ID and Recovery Key in the password manager.
2. In Immich, create the user `signal-archive` and an API key with only these
   5 permissions: `asset.upload`, `asset.update`, `album.read`, `album.create`,
   `albumAsset.create`. SMA makes 6 Immich calls: `GET /albums`,
   `POST /albums`, `POST /assets/bulk-upload-check`, `POST /assets`,
   `PATCH /assets/{id}` (description: the message text, then the sender's
   name; skipped with a warning if `asset.update` is missing) and
   `PUT /albums/{id}/assets`.
3. Adapt the Traefik labels in `compose.yaml` (see above).
4. `docker compose up -d`; read the setup token in `docker compose logs sma`.
5. The owner, and only the owner, recovers the bot into signal-api:

   ```bash
   docker compose stop signal-api
   read -rp  'Account ID: ' ACI
   read -rsp 'Recovery Key: ' RK; echo
   docker compose run --rm --entrypoint signal-cli signal-api -a "$ACI" register --recovery-key "$RK"
   unset RK
   docker compose start signal-api
   ```
6. Open `https://sma.example.org` (your host): token, admin password, Immich
   URL + key, bot ACI; then set the profile name and re-claim the username
   (stores the invite link).
7. Message the bot, add it to a group, approve the group, send a test photo:
   expect it in the album, then a read receipt. Share albums in Immich.

Activity page: `held` and `failed` jobs need attention and can be retried.
`trashed` is final (the earlier copy is in Immich's trash on purpose); Retry is
only for held and failed. Dismiss acknowledges a `failed` job for good
(`dismissed`: final, no receipt, no retry).

Update: `docker compose pull && docker compose up -d`. When the signal-api
image changes, back up the registration first (see below).

### Forgot the admin password

```bash
docker compose exec sma python -m sma reset-password
# without compose (e.g. a terminal in a UI like Arcane):
docker exec $(docker ps -qf label=com.docker.compose.service=sma) python -m sma reset-password
```

It deletes only the admin password hash, stores a new one-time setup token
(as a hash) and prints the token. Open the admin UI: every page now redirects
to the setup page, which asks only for the token and a new password (at least
12 characters). Nothing else changes: Immich URL and key, bot ACI, profile,
username, groups and jobs stay, and the workers keep running. Existing browser
sessions are **not** revoked (the session signing key is kept): they work again
once the new password is set. Wrong tokens count toward the login lockout. If
`sma` restarts before the password is set, a fresh token is in
`docker compose logs sma`. The command exits 1 without changes if setup was
never completed.

This is the one sanctioned write to SQLite from a second process while
`serve` runs: a single short `BEGIN IMMEDIATE` transaction through the normal
`Store` (busy retry), so it cannot interleave with the service's writes.

**The `signal-cli` volume is the bot's registration.** Rules:

- Stop signal-api before any signal-cli command (`stop`, then
  `run --rm --entrypoint signal-cli signal-api …`, then `start`); use the CLI
  for recovery only.
- Never run two copies of the registration (dev and production, or a restored
  backup next to the live one), and never downgrade signal-cli-rest-api.
- Never attach a second subscriber to the receive WebSocket.
- Back up before any change; restore only with signal-api stopped, into an
  empty volume. The archive holds identity keys: keep it encrypted, off the
  server.

  ```bash
  docker compose stop signal-api
  docker run --rm -v <project>_signal-cli:/v -v "$PWD":/b busybox tar czf /b/signal-cli-$(date +%F).tgz -C /v .
  docker compose start signal-api
  ```

  Restore (signal-api stopped, empty volume; `-p` keeps ownership, uid 1000):

  ```bash
  docker compose stop signal-api
  docker run --rm -v <project>_signal-cli:/v -v "$PWD":/b busybox tar xzpf /b/signal-cli-<date>.tgz -C /v
  docker compose start signal-api
  ```

  `<project>` is the compose project name (the directory of `compose.yaml`);
  `docker volume ls` shows the exact volume name.

### Debug trace

To investigate a problem, uncomment `SMA_TRACE: redacted` in `compose.yaml`
(or set `full`) and apply it: `docker compose up -d sma`. Each start then writes one file,
`/data/trace/sma-trace-<UTC start>.jsonl` (for example
`sma-trace-20261221T091403Z.jsonl`), with one JSON object per line: every
received envelope (`"type": "envelope"`) and debug lines at every decision
point (`"type": "log"`: routing, each uploader step, receipts, group syncs).
Debug lines also go to `docker compose logs sma`. Copy a file out with:

```bash
docker compose exec sma ls /data/trace
docker compose cp sma:/data/trace/sma-trace-20261221T091403Z.jsonl .
```

- `redacted` replaces message texts, names, phone numbers and group names with
  placeholders (the same person maps to the same placeholder within one file);
  everything routing decides on stays.
- `full` keeps everything, including private message content: treat the file
  as private.
- One file per start: an issue spanning restarts needs each file. There is no
  size cap or rotation; delete old files yourself and comment `SMA_TRACE` out
  again when done.
- Secrets (Immich key, admin password, setup token, session key) are never
  written to the trace.

## Layout

```
sma/
  __main__.py      CLI: `serve`, `health`, `reset-password`
  config.py        env config needed before the UI exists
  store.py         SQLite (WAL) schema and all DB access; the only writer
  signal_client.py signal-cli-rest-api REST + receive WebSocket
  immich_client.py the Immich calls SMA uses
  route.py         pure envelope -> jobs/drops decision
  trace.py         SMA_TRACE debug trace file and its redaction
  uploader.py      job pipeline: fetch, dedupe, upload, description, album add, receipt
  groups.py        groups.sync() against GET /v1/groups; admin group actions
  orphans.py       attachments no job references: list, delete, 7-day cleanup
  health.py        the healthcheck behind `python -m sma health`
  service.py       `serve`: receiver + uploader + startup work + web in one loop
  web/             admin UI: FastAPI + Jinja, plain forms (no JavaScript),
                   uvicorn inside the service's event loop
tests/             pytest (hermetic; Immich integration tests are opt-in:
                   SMA_IT_IMMICH_URL=... SMA_IT_IMMICH_KEY=... uv run pytest)
```

## Configuration (environment)

| Variable | Default | |
|---|---|---|
| `SMA_DATA_DIR` | `/data` | SQLite database |
| `SMA_SIGNAL_API` | `http://signal-api:8080` | signal-cli-rest-api |
| `SMA_HOST`, `SMA_PORT` | `0.0.0.0`, `8000` | web UI |
| `SMA_FORWARDED_ALLOW_IPS` | empty | IPs/CIDRs (Traefik) whose `X-Forwarded-*` headers are trusted; empty trusts none |
| `SMA_TRACE` | empty | debug trace: `redacted` or `full`, see "Debug trace"; any other value fails at startup |
| `SMA_INSECURE_HTTP` | `false` | local testing without TLS only: no `Secure` cookie flag, no HSTS, and an `http://` Immich URL is accepted (otherwise only `https://`) |

Everything else (Immich URL and key, bot ACI, admin password, profile name,
username) is set in the web UI and stored in SQLite. On first start the log
shows a one-time setup token for the Setup page.
