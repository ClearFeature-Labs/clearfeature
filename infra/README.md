# Local Infrastructure (dev only)

This directory holds the Postgres schema (`infra/postgres/*.sql`) and this page, which
documents the three local storage services and the backend classes that use them. The
services are defined in the repository-root `docker-compose.yml`. `FSP_BACKEND=local`
wires them into the API and the workers (see "API backend mode" below). The full stack
with the broker, the API and the workers is described in
`docs/deployment/docker_compose.md`.

## Services

| Service  | Purpose                                            | Host port(s)        |
|----------|----------------------------------------------------|---------------------|
| postgres | `raw_reports_meta`, `features_offline`, jobs, etc. | `5432`              |
| valkey   | online feature store (CAS by `data_ts`)            | `6379`              |
| minio    | raw report payload storage                         | `9000` (API), `9001` (console) |

## Default dev credentials

These are **not secret** — local development only.

```text
POSTGRES_USER=fsp
POSTGRES_PASSWORD=fsp_dev_password
POSTGRES_DB=fsp

MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin
```

Valkey runs without authentication (local dev).

## Overriding values

`docker-compose.yml` uses `${VAR:-default}` interpolation, so it runs with no
configuration. To override, copy `.env.example` to `.env` at the repository root and
edit it (Compose reads `.env` automatically). `.env` is git-ignored.

```text
# .env (local, not committed)
POSTGRES_PASSWORD=something_else
MINIO_ROOT_PASSWORD=something_else_long
```

## Start / stop

```bash
docker compose config                          # validate the file (no containers)
docker compose up -d postgres valkey minio     # start in the background
docker compose ps                              # show status / health
docker compose down                            # stop (keeps named volumes)
docker compose down -v                         # stop and delete data volumes
```

Data persists in named volumes: `pgdata`, `valkeydata`, `miniodata`.

If a port is already in use (`Bind for 127.0.0.1:6379 failed: port is already
allocated`), stop whatever is using it locally, or override the host port in `.env`
(`POSTGRES_PORT`, `VALKEY_PORT`, `MINIO_API_PORT`, `MINIO_CONSOLE_PORT`) before
`docker compose up`.

If you change the Postgres major version, the existing `pgdata` volume (written by
the old version) is incompatible — postgres will log `database files are
incompatible with server` and exit. Reset it with `docker compose down -v` (this
deletes local data).

## Healthchecks

- **postgres** — `pg_isready` (reports `healthy` once the DB accepts connections).
- **valkey** — `valkey-cli ping`.
- **minio** — `mc ready local` (the bundled MinIO client). The console is at
  `http://localhost:9001`; the health endpoint at `http://localhost:9000/minio/health/live`.

## Postgres schema

The schema is the set of files `infra/postgres/*.sql`, applied in filename order.

- `docker-compose.yml` mounts that directory into the Postgres container, so Postgres
  applies every file when it initialises an **empty** `pgdata` volume.
- On a volume that already exists nothing is applied automatically. After pulling a
  change that adds a file, run `bash scripts/apply_postgres_migrations.sh` (safe to
  re-run).
- The application never applies the schema at startup.

## MinIO payload store

`fs_core.raw.minio_payload_store.MinIOPayloadStore` implements the payload-store
contract against MinIO, addressed by `s3://bucket/key`. Local mode uses it; memory
mode uses the in-memory store. Its unit tests use a fake client and need neither
Docker nor the `minio` SDK, so `uv run make verify` stays Docker-free.

Optional live round-trip against the local MinIO above:

```bash
uv sync --extra dev --extra storage           # installs the minio SDK
docker compose up -d --wait minio
FSP_MINIO_INTEGRATION=1 uv run pytest tests/fs_core/raw/test_minio_payload_store.py
docker compose down
```

Without `FSP_MINIO_INTEGRATION=1` the live test is skipped.

## Postgres metadata repository

`fs_core.raw.postgres_meta_repository.PostgresRawReportMetaRepository` implements the
raw-metadata seam (`get_meta(report_ref)` + `add(meta)` as an upsert) against the
`raw_reports_meta` table (see "Postgres schema" above). Local mode uses it. Its unit
tests use a fake connection and need neither Docker nor the `psycopg` SDK, so
`uv run make verify` stays Docker-free.

Optional live round-trip against the local Postgres:

```bash
uv sync --extra dev --extra postgres          # installs psycopg
docker compose up -d --wait postgres
FSP_POSTGRES_INTEGRATION=1 uv run pytest tests/fs_core/raw/test_postgres_meta_repository.py
docker compose down
```

Without `FSP_POSTGRES_INTEGRATION=1` the live test is skipped.

## Postgres offline feature store

`fs_core.stores.postgres_offline.PostgresOfflineStore` implements the offline store
seam (`append`/`append_many`/`get`) over a tall, **append-only** `features_offline`
table (see "Postgres schema" above). Recomputation appends new rows; `get` returns
matching rows in append order or `[]`. Feature values must be JSON-serializable. Local
mode uses it; unit tests use a fake connection and need neither Docker nor `psycopg`.

Optional live round-trip against the local Postgres:

```bash
uv sync --extra dev --extra postgres
docker compose up -d --wait postgres
FSP_POSTGRES_INTEGRATION=1 uv run pytest tests/fs_core/stores/test_postgres_offline_store.py
docker compose down
```

Without `FSP_POSTGRES_INTEGRATION=1` the live test is skipped.

## Valkey online feature store

`fs_core.stores.valkey_online.ValkeyOnlineStore` implements the online store seam
(`write`/`write_many`/`get`) against Valkey. One hash per entity+view
(`fs:online:{view}:v{view_version}:{entity_key_encoded}`, field
`{feature_name}:v{feature_version}`); writes use an **atomic Lua compare-and-set** so
only a strictly newer `data_ts` overwrites (equal/older is skipped). Freshness compares
integer `data_ts_epoch_us`. `entity_type` is not yet part of the key (the current seam
does not carry it). Local mode uses it; unit tests use a fake client and need neither
Docker nor `redis`.

Optional live round-trip against the local Valkey:

```bash
uv sync --extra dev --extra online             # installs the redis client
docker compose up -d --wait valkey
FSP_VALKEY_INTEGRATION=1 uv run pytest tests/fs_core/stores/test_valkey_online_store.py
docker compose down
```

Without `FSP_VALKEY_INTEGRATION=1` the live test is skipped.

## API backend mode (FSP_BACKEND)

The FastAPI app selects its backend via `FSP_BACKEND` (default `memory`). Memory mode
is fully in-process and needs none of the services above. `FSP_BACKEND=local` wires the
real backends — MinIO payloads, Postgres metadata + offline history, Valkey online —
behind the same routes. Local mode is opt-in; the API and every worker of the Compose
stack run in it.

Local-mode env vars (`FSP_POSTGRES_DSN`, `FSP_MINIO_*`, `FSP_VALKEY_*`) default to the
services above. Notes:

- Required extras: `api`, `storage`, `postgres` and `online` (command below).
- Postgres connections come from one `psycopg_pool` pool per process
  (`FSP_DB_POOL_SIZE`, default 4); `0` opens a fresh connection per operation.
- The MinIO bucket is created on the first payload write (`create_bucket=True`).
- The app does not apply the schema at startup; see "Postgres schema" above.

Run the app in local mode:

```bash
uv sync --extra api --extra storage --extra postgres --extra online
docker compose up -d --wait postgres minio valkey
FSP_BACKEND=local FSP_SECURITY_MODE=disabled FSP_ENVIRONMENT=development \
  uv run uvicorn fintech_feature_platform.api.app:app --reload
```

The API refuses to start without API keys. The two security variables above are the
development-only bypass; to keep authentication on, set `FSP_API_KEYS` instead (see
`docs/security/minimum_security.md`).

## Local backend smoke

`bash scripts/run_local_backend_smoke.sh` is the end-to-end smoke of the Compose stack
(containers, schema, one Kafka-first request, Valkey/Postgres results). It is described in
`docs/deployment/local_backend_smoke.md`. It does **not** run the pytest suites below.

## Gated integration tests

Some tests talk to real Postgres, MinIO and Valkey. They are skipped unless their
`FSP_*_INTEGRATION` variable is `1`. `make verify` and the CI job `verify` start no
services and set none of these variables, so they never run these tests. The CI job
`integration` runs them on every pull request and on `main` with the same four gates.
Run the command below locally after changing a store, the local backend wiring or the
schema:

```bash
uv sync --extra dev --extra storage --extra postgres --extra online
docker compose up -d --wait postgres minio valkey
FSP_LOCAL_BACKEND_INTEGRATION=1 FSP_POSTGRES_INTEGRATION=1 \
  FSP_MINIO_INTEGRATION=1 FSP_VALKEY_INTEGRATION=1 \
  uv run python -m pytest tests -rs
docker compose down
```

The run passes when nothing fails and the `-rs` skip report lists only three tests: the
two broker tests (gate `FSP_KAFKA_INTEGRATION`, see below) and the Parquet export test
(needs `pyarrow`). A skip that names one of the four variables above means that variable
was not set.

The broker tests talk to Redpanda through the Kafka-protocol client of the `kafka`
extra. Run them on their own: with that extra installed, the tests that check the error
message for a missing extra fail. The CI job `integration` does the same in a separate
step.

```bash
uv sync --extra dev --extra storage --extra postgres --extra online --extra kafka
docker compose up -d --wait redpanda
FSP_KAFKA_INTEGRATION=1 uv run python -m pytest -rs \
  tests/fs_core/events/test_kafka_integration.py tests/api/test_online_admission.py
docker compose down
```

The stores need the current schema. Compose applies `infra/postgres/*.sql` only when it
initialises an empty Postgres volume; on an existing volume run
`bash scripts/apply_postgres_migrations.sh` after `docker compose up` and before pytest.

The tests use the default local credentials from `docker-compose.yml` and write test rows
and objects into that stack's Postgres, MinIO and Valkey. Point them only at a disposable
local stack.

## Troubleshooting: Valkey host port 6379 in use

If `docker compose up` fails to bind Valkey (`Bind for 127.0.0.1:6379 failed: port is
already allocated`), find and stop the conflicting process/container:

```bash
docker ps --format 'table {{.Names}}\t{{.Ports}}' | grep 6379
lsof -nP -iTCP:6379 -sTCP:LISTEN
```

Then stop it (`docker stop <name>`), or stop your local Redis/Valkey. Notes:

- `VALKEY_PORT` (in `.env`) changes the host port that `docker-compose.yml` publishes.
- `FSP_VALKEY_PORT` changes the port the app connects to. A host process needs both
  set to the same value; containers of the Compose stack always use `valkey:6379`.
