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

## Layout

```
sma/
  __main__.py      CLI: `serve`, `health`
  config.py        env config needed before the UI exists
  store.py         SQLite (WAL) schema and all DB access; the only writer
  signal_client.py signal-cli-rest-api REST + receive WebSocket
  immich_client.py the Immich calls SMA uses
  route.py         pure envelope -> jobs/drops decision
  uploader.py      job pipeline: fetch, dedupe, upload, album add, receipt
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
| `SMA_INSECURE_HTTP` | `false` | sandbox without TLS only: no `Secure` cookie flag, no HSTS |

Everything else (Immich URL and key, bot ACI, admin password, profile name,
username) is set in the web UI and stored in SQLite. On first start the log
shows a one-time setup token for the Setup page.
