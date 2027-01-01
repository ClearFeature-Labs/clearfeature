# Non-goals — verification status

The table below lists what beta must NOT contain. The second column names the supporting
test (`tests/...::test_name`) or acceptance-runner check (id in
`scripts/run_beta_acceptance.py`) where one exists, and says where automated verification
is absent.

| Non-goal | Verified by |
|---|---|
| **Online F3** (model inference in the online path) | planner rejects direct + transitive F3 (runner A8–A9); after the batch flows the online worker rejects a request for an F3 feature, writing no online value and emitting no offline-write event, while it computes a UDF feature of the same view (runner C8); `online_worker.py` contains no `ModelRunner` reference (no automated test — verification absent) |
| **Spark / Ray runtime** | no `pyspark`/`ray` import anywhere in `src` (no automated test — verification absent); the T1 scale trigger gates future adoption (defined in `known_limitations.md`; a watch-list item, not an automated check) |
| **ClickHouse / Iceberg backend** | no `clickhouse` import in `src` (no automated test — verification absent); the T3 scale trigger gates adoption (defined in `known_limitations.md`; a watch-list item, not an automated check) |
| **AutoML / model training platform** | `fs_core/training.py` builds PIT *datasets*; no training/fit code exists; models arrive pinned by URI+digest |
| **UI / feature marketplace** | no frontend/UI code; catalog remains read-only API surface |
| **Arbitrary online SQL** | DWH is an ingestion boundary: `online_worker.py` has no DWH/SQL reference (no automated test — verification absent; the batch-worker equivalent is `tests/api/test_batch_manifest_jobs.py::test_worker_never_imports_dwh_reader`); workers never execute SQL from requests |
| **Raw payloads in Kafka** (beta-scale path) | dataset-scoped chunk events carry `source_refs` only (runner D1); compute events carry report *descriptors*; the capped inline mode is a documented alpha convenience, not the scale path |
| **Feature values / payloads in status, metrics, lineage, or propagation events** | `FeatureUpdated` serialization carries no value/payload/storage key (`tests/fs_core/events/test_feature_updated_event.py::test_serialization_carries_no_value_or_payload`); metric labels reject payload-like content (`tests/fs_core/observability/test_metrics.py::test_forbidden_label_values_rejected`); lineage output scanned values-free (runner A14); acceptance output itself scanned for leaks (no automated test — verification absent) |
| **Hosted registry service / approval-API integration** | bundles + pointers are local filesystem; no HTTP registry service exists |

Manual grep spot-checks a reviewer can run (a reviewer aid, not automated verification):

```bash
rg -n "import (pyspark|ray|clickhouse)" src            # expect: no hits
rg -n "ModelRunner|DwhReader" src/fintech_feature_platform/api/online_worker.py  # no hits
rg -n '"payload_json"|"object_key"|"storage_uri"' src/fintech_feature_platform/fs_core/observability
# expect: exactly one hit, the forbidden-label deny-list `_FORBIDDEN_LABEL_SUBSTRINGS` in
# metrics.py (it names the substrings in order to reject them); any other hit needs review
```
