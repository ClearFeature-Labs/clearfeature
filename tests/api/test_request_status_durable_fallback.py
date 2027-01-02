"""GET /v1/feature-requests/{id} after the operational status entry is gone.

The status store (Valkey) keeps a request status for a bounded time. The durable
request projection (PostgreSQL) stays. Once the status entry has expired the endpoint
answers from the projection instead of reporting the request as unknown.
"""

import dataclasses
import os
import uuid
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from fintech_feature_platform.api.app import create_app
from fintech_feature_platform.api.backend import build_backend
from fintech_feature_platform.api.security import SecurityConfig
from fintech_feature_platform.api.settings import load_settings
from fintech_feature_platform.fs_core.stores.metadata import RequestMetadata
from fintech_feature_platform.fs_core.stores.request_status import RequestStatus

_CREATED = datetime(2026, 7, 19, 12, tzinfo=UTC)
_FINISHED = datetime(2026, 7, 19, 12, 0, 1, tzinfo=UTC)
_ENTITY = {"user_id": "1", "application_id": "A1"}


def _durable(request_id: str = "freq_old_1", **overrides) -> RequestMetadata:
    fields = {
        "request_id": request_id,
        "updated_at": _FINISHED,
        "job_id": "job_1",
        "status": "completed",
        "entity_type": "application",
        "entity_key": dict(_ENTITY),
        "view": "user_credit_risk",
        "view_version": 1,
        "requested_features": ["declared_income"],
        "requested_feature_groups": ["income"],
        "online_write_status": "written",
        "offline_write_status": "pending",
        "created_at": _CREATED,
        "finished_at": _FINISHED,
    }
    fields.update(overrides)
    return RequestMetadata(**fields)


def _backend():
    return build_backend(load_settings({"FSP_BACKEND": "memory"}))


def _client(backend) -> TestClient:
    return TestClient(create_app(
        backend,
        security=SecurityConfig(mode="disabled", environment="development", keys=()),
    ))


def test_expired_status_is_answered_from_the_durable_projection():
    backend = _backend()
    backend.metadata.upsert_request(_durable())

    response = _client(backend).get("/v1/feature-requests/freq_old_1")

    assert response.status_code == 200
    body = response.json()
    # The store stamps the row's own last change.
    assert body.pop("updated_at") is not None
    assert body == {
        "request_id": "freq_old_1",
        "job_id": "job_1",
        "status": "completed",
        "entity_type": "application",
        "entity_key": _ENTITY,
        "view": "user_credit_risk",
        "view_version": 1,
        "requested_features": ["declared_income"],
        "requested_feature_groups": ["income"],
        "online_write_status": "written",
        # The projection never learns that the offline write finished: see below.
        "offline_write_status": None,
        # The row exists, so the metadata write happened.
        "metadata_write_status": "written",
        "created_at": "2026-07-19T12:00:00Z",
        "started_at": None,
        "finished_at": "2026-07-19T12:00:01Z",
        "error": None,
    }


def test_fallback_does_not_report_a_stale_pending_offline_status():
    # The projection records "pending" when the offline write is requested and nothing
    # updates it when the write completes. Repeating it days later would be false.
    backend = _backend()
    backend.metadata.upsert_request(_durable(offline_write_status="pending"))
    body = _client(backend).get("/v1/feature-requests/freq_old_1").json()
    assert body["offline_write_status"] is None


def test_fallback_reports_a_dead_lettered_offline_write():
    backend = _backend()
    backend.metadata.upsert_request(
        _durable(offline_write_status="failed_dlq", error="append_failed")
    )
    body = _client(backend).get("/v1/feature-requests/freq_old_1").json()
    assert body["offline_write_status"] == "failed_dlq"
    assert body["error"] == "append_failed"


def test_fallback_reports_the_last_state_the_projection_recorded():
    # Only the request event was projected (the completion never reached the
    # projection): the row is complete, so it is served, with the state it holds.
    backend = _backend()
    backend.metadata.upsert_request(_durable(
        status="accepted", online_write_status=None, offline_write_status=None,
        finished_at=None,
    ))
    response = _client(backend).get("/v1/feature-requests/freq_old_1")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "accepted"
    assert body["finished_at"] is None
    assert body["online_write_status"] is None


def test_live_status_entry_still_wins_over_the_projection():
    backend = _backend()
    backend.metadata.upsert_request(_durable(status="completed"))
    backend.status.put(RequestStatus(
        request_id="freq_old_1", job_id="job_1", status="running",
        entity_type="application", entity_key=dict(_ENTITY),
        view="user_credit_risk", view_version=1,
        created_at=_CREATED, updated_at=_CREATED, started_at=_CREATED,
        offline_write_status="written",
    ))
    body = _client(backend).get("/v1/feature-requests/freq_old_1").json()
    assert body["status"] == "running"
    assert body["offline_write_status"] == "written"
    assert body["started_at"] == "2026-07-19T12:00:00Z"


def test_unknown_request_is_still_404():
    response = _client(_backend()).get("/v1/feature-requests/freq_missing")
    assert response.status_code == 404
    assert response.json()["detail"] == "unknown or expired request_id 'freq_missing'"


@pytest.mark.parametrize(
    "missing",
    ["job_id", "status", "entity_type", "entity_key", "view", "view_version", "created_at"],
)
def test_incomplete_projection_row_is_404(missing):
    # A row built from only some of the request's events cannot fill the response.
    class _IncompleteRow:
        def get_request(self, request_id):
            return _durable(**{missing: None})

    backend = dataclasses.replace(_backend(), metadata=_IncompleteRow())
    response = _client(backend).get("/v1/feature-requests/freq_old_1")
    assert response.status_code == 404
    assert response.json()["detail"] == "unknown or expired request_id 'freq_old_1'"


def test_projection_read_failure_is_503_not_404():
    class _BrokenMetadata:
        def get_request(self, request_id):
            raise RuntimeError("postgres down: password=hunter2")

    backend = dataclasses.replace(_backend(), metadata=_BrokenMetadata())
    response = _client(backend).get("/v1/feature-requests/freq_old_1")
    assert response.status_code == 503
    assert response.json()["detail"] == "request metadata store unavailable"
    assert "hunter2" not in response.text


@pytest.mark.skipif(
    os.getenv("FSP_LOCAL_BACKEND_INTEGRATION") != "1",
    reason="set FSP_LOCAL_BACKEND_INTEGRATION=1 (and run local backends) to enable",
)
def test_live_expired_valkey_status_is_answered_from_postgres(monkeypatch):
    pytest.importorskip("minio")
    pytest.importorskip("psycopg")
    pytest.importorskip("redis")

    from fintech_feature_platform.api.local_backend import build_local_backend
    from fintech_feature_platform.fs_core.stores.request_status import status_key
    from fintech_feature_platform.fs_core.stores.valkey_online import connect_valkey

    monkeypatch.setenv("FSP_BACKEND", "local")
    backend = build_local_backend(load_settings())
    client = _client(backend)
    request_id = f"freq_it_{uuid.uuid4().hex}"

    backend.metadata.upsert_request(_durable(request_id))
    backend.status.put(RequestStatus(
        request_id=request_id, job_id="job_1", status="completed",
        entity_type="application", entity_key=dict(_ENTITY),
        view="user_credit_risk", view_version=1,
        created_at=_CREATED, updated_at=_FINISHED, started_at=_CREATED,
        online_write_status="written", offline_write_status="written",
        metadata_write_status="written",
    ))
    live = client.get(f"/v1/feature-requests/{request_id}").json()
    assert live["started_at"] is not None and live["offline_write_status"] == "written"

    # Expiry of the status entry.
    assert connect_valkey("localhost", 6379).delete(status_key(request_id)) == 1

    response = client.get(f"/v1/feature-requests/{request_id}")
    assert response.status_code == 200
    body = response.json()
    assert body["request_id"] == request_id
    assert body["status"] == "completed"
    assert body["entity_key"] == _ENTITY
    assert body["requested_features"] == ["declared_income"]
    assert body["online_write_status"] == "written"
    assert body["offline_write_status"] is None
    assert body["metadata_write_status"] == "written"
    assert body["started_at"] is None
    assert body["created_at"] == "2026-07-19T12:00:00Z"

    assert client.get(f"/v1/feature-requests/freq_it_{uuid.uuid4().hex}").status_code == 404
