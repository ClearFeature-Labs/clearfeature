# Known limitations (beta)

Honest list of what is gated, in-memory, deferred, or a client-side responsibility.
Nothing here contradicts a beta promise; each item states its impact and path forward.

## Gated / manual evidence (needs local services)

- **Postgres COPY/jsonb smoke is gated**: the real bulk-writer proof runs only with
  `FSP_POSTGRES_INTEGRATION=1` + a local Postgres (`tests/fs_core/stores/
  test_postgres_offline_store.py`); same for Kafka/Valkey/MinIO integration gates and
  `scripts/run_local_backend_smoke.sh`. The default suite and the acceptance runner are
  deliberately Docker-free.
- **20–30M-scale run is not executed**: there is no local execution of a real 20M-item
  job, and no check measures scale. The acceptance runner
  (`scripts/run_beta_acceptance.py`) only prints the scale triggers below as a watch
  list; they are not counted in its pass total.

## Scale triggers (watch list, not verified)

Signals that a deployment is outgrowing the beta sizing. Each trigger fires when either
of its two conditions holds. They are for operators to watch; no test or runner check
measures them, and the figures are design-time planning thresholds, not measured limits.
The SLO and SLA named below are the deployment's own targets; the platform defines none.

- T1: a single batch job above 20M items, or batch wall-clock time above 8 h with workers at maximum scale
- T2: sustained online load above 2k RPS, or a p95 latency SLO breach with growing consumer lag at maximum scale-out
- T3: offline history above 5-10 TB, or PIT dataset builds exceeding the agreed SLA

What each trigger gates: T1 — a Spark/Ray batch runtime; T2 — replacing the custom
online runtime with a streaming engine; T3 — a ClickHouse/Iceberg offline backend. None
of these is part of beta (`non_goals.md` lists the Spark/Ray and ClickHouse/Iceberg
rows), and none is to be adopted without its trigger.

## Deferred hardening

- **In-memory debounce**: propagation debounce is per-process; a crash between
  observe and flush replays safely (idempotent) but re-does work. Durable/timed debounce
  is post-beta hardening.
- **F3 in the propagation daemon defers**: the beta daemon wires no model runner, so F3
  wave units are counted `skipped` (explicit, visible in wave accounting). Nightly F3
  batches call `compute_model_feature_batch` with their runner directly.
- **No value→source lineage index**: lineage resolves `report_refs` only from
  caller-supplied refs or a `manifest_id`; otherwise it returns an explicit
  `source_report_refs_not_available` gap. Auto-derivation is future lineage hardening.
- **fsctl process metrics**: publish/promote/rollback run in a separate CLI process, so
  the in-process metrics recorder does not count them; promotion **records** are the audit
  trail instead.
- **Inline batch mode carries payloads in Kafka events by design** (alpha convenience,
  capped at 1000 items). The beta-scale path is the ref-only manifest job; inline stays
  for small ad-hoc batches only.

## Security baseline

- **API-key auth is the pilot baseline, not enterprise IAM**: fail-closed
  `Authorization: Bearer` with service/operator roles on both HTTP services,
  separate per-service key registries, authenticated model-service→API calls, docs
  disabled in secure mode (`docs/security/minimum_security.md`). Still external to
  the platform: **TLS termination and rate limiting (reverse proxy)**, secrets
  manager, OAuth/OIDC/SSO, mTLS, signed audit logs. Keys are env-delivered; rotation
  = overlapping keys + restart. The development bypass exists but is startup-gated
  to `FSP_ENVIRONMENT=development` and loudly logged.

## Resolved since beta

- **Historical availability**: the beta had no availability clock (calc_ts strictness
  only). Trusted ``available_at`` is supported end to end (PIT
  ``COALESCE(available_at, calc_ts)``); operator ingestion may backdate, online
  requests cannot; legacy rows keep the conservative fallback.
- **`metadata_write_status`** now truthfully transitions ``pending → written`` after
  the durable metadata projection (it previously stayed pending forever).

## Client-side responsibilities (by design)

- **No real MLflow runner**: the `ModelRunner` seam + digest verification are in place and
  tested with the deterministic fake; loading real artifacts from MLflow is a deployment
  concern (the seam already encodes the pinned `uri` + `digest` and batch-only scoring).
- **No production Grafana/Prometheus deployment and no alert routing**: metrics exist
  (endpoint + instrumentation; `docs/21_observability_contract.md`); the
  monitoring/alerting stack is the client's choice.
  "Metrics exist **and alert**" therefore reads: metrics exist
  and are alert-*able* via the snapshot endpoint.
- **No hosted registry / real VCS approval API**: bundles + pointers are local filesystem;
  approvals are recorded from `--approved-by` input. Bank-grade approval *rules* are
  enforced; identity verification integrates with the client's forge post-beta.
- **pyarrow optional**: Parquet dataset export needs the optional dependency (JSONL/CSV
  work without it).

## Escalation

If a limitation above blocks a concrete client scenario, escalate to the platform owner
with the affected scenario + failing expectation; do not work around a listed limitation
by disabling a guard (D9, pause, budget, lifecycle) — the guards are the product.
