"""Admission control on the online accept endpoints.

When the online worker's queue is longer than a configured number of messages, the API
refuses new online work with 429 instead of accepting requests that would expire in the
queue. The rule is off by default and admits whenever the queue length is unknown.
"""

import dataclasses
import os
import uuid
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from fintech_feature_platform.api.admission import CachedLag, lag_from_offsets
from fintech_feature_platform.api.app import create_app
from fintech_feature_platform.api.backend import build_memory_backend
from fintech_feature_platform.api.settings import load_settings

_REQUEST = {
    "entity_type": "application",
    "entity_key": {"user_id": "1", "application_id": "A1"},
    "view": "user_credit_risk",
    "view_version": 1,
    "requested_features": ["declared_income"],
    "reports": [
        {
            "source_name": "credit_report",
            "report_type": "credit_report",
            "report_ts": "2026-06-27T10:00:00Z",
            "payload": {"declared_income": 4_200_000, "monthly_obligations": 800_000},
        }
    ],
}
_ENDPOINTS = ["/v1/feature-requests", "/v1/feature-requests/compute"]


class _RecordingPayloads:
    def __init__(self, inner):
        self._inner = inner
        self.puts = 0

    def put(self, storage_uri, payload):
        self.puts += 1
        self._inner.put(storage_uri, payload)

    def get_payload(self, storage_uri):
        return self._inner.get_payload(storage_uri)


class _RecordingStatus:
    def __init__(self, inner):
        self._inner = inner
        self.puts = 0

    def put(self, status):
        self.puts += 1
        self._inner.put(status)

    def get(self, request_id):
        return self._inner.get(request_id)

    def update(self, request_id, **changes):
        return self._inner.update(request_id, **changes)


def _backend(lag):
    """Memory backend whose online lag source is ``lag`` (a callable or None)."""
    base = build_memory_backend()
    return dataclasses.replace(
        base,
        online_lag=lag,
        payloads=_RecordingPayloads(base.payloads),
        status=_RecordingStatus(base.status),
    )


def _post(backend, endpoint, body=_REQUEST):
    # A short hybrid wait: nothing consumes in these tests.
    if endpoint.endswith("/compute"):
        body = {**body, "wait_timeout_ms": 1}
    return TestClient(create_app(backend)).post(endpoint, json=body)


def _assert_nothing_accepted(backend):
    assert backend.events.published == []
    assert backend.payloads.puts == 0
    assert backend.status.puts == 0


# --- the rule ----------------------------------------------------------------

@pytest.mark.parametrize("endpoint", _ENDPOINTS)
def test_lag_above_the_limit_is_429_and_nothing_is_accepted(monkeypatch, endpoint):
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "100")
    monkeypatch.setenv("FSP_ONLINE_ADMISSION_RETRY_AFTER_S", "7")
    backend = _backend(lambda: 101)

    response = _post(backend, endpoint)

    assert response.status_code == 429
    assert response.json() == {"detail": "online queue lag exceeds the admission limit"}
    assert response.headers["retry-after"] == "7"
    _assert_nothing_accepted(backend)


@pytest.mark.parametrize("endpoint", _ENDPOINTS)
def test_lag_at_the_limit_is_admitted(monkeypatch, endpoint):
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "100")
    backend = _backend(lambda: 100)
    response = _post(backend, endpoint)
    assert response.status_code in (200, 202)
    assert len(backend.events.published) == 1


@pytest.mark.parametrize("endpoint", _ENDPOINTS)
def test_rule_is_off_by_default(monkeypatch, endpoint):
    monkeypatch.delenv("FSP_ONLINE_MAX_CONSUMER_LAG", raising=False)
    reads = []

    def lag():
        reads.append(1)
        return 10**6

    backend = _backend(lag)
    assert _post(backend, endpoint).status_code in (200, 202)
    assert len(backend.events.published) == 1
    assert reads == []  # the lag source is not even read while the rule is off


@pytest.mark.parametrize("endpoint", _ENDPOINTS)
def test_unknown_lag_is_admitted(monkeypatch, endpoint):
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "100")
    backend = _backend(lambda: None)
    assert _post(backend, endpoint).status_code in (200, 202)
    assert len(backend.events.published) == 1


def test_failing_lag_source_is_admitted(monkeypatch):
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "100")

    def lag():
        raise RuntimeError("broker unreachable")

    backend = _backend(lag)
    assert _post(backend, "/v1/feature-requests").status_code == 200
    assert len(backend.events.published) == 1


def test_backend_without_a_lag_source_is_admitted(monkeypatch):
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "100")
    backend = _backend(None)
    assert _post(backend, "/v1/feature-requests").status_code == 200
    assert build_memory_backend().online_lag is None


def test_an_invalid_request_is_400_even_when_the_queue_is_long(monkeypatch):
    # The caller's own mistake is reported first: a retry would not fix it.
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "100")
    backend = _backend(lambda: 101)
    response = _post(
        backend, "/v1/feature-requests", {**_REQUEST, "requested_features": ["nope"]}
    )
    assert response.status_code == 400
    _assert_nothing_accepted(backend)


def test_rejection_is_logged_without_request_values(monkeypatch, capsys):
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "100")
    monkeypatch.setenv("FSP_LOG_FORMAT", "json")
    _post(_backend(lambda: 250), "/v1/feature-requests")
    out = capsys.readouterr()
    text = out.out + out.err
    assert "feature_request_rejected_lag" in text
    assert "4200000" not in text


# --- settings ----------------------------------------------------------------

def test_settings_defaults_and_overrides():
    defaults = load_settings({})
    assert defaults.online_max_consumer_lag == 0
    assert defaults.online_lag_refresh_s == 1.0
    assert defaults.online_admission_retry_after_s == 5
    custom = load_settings({
        "FSP_ONLINE_MAX_CONSUMER_LAG": "250",
        "FSP_ONLINE_LAG_REFRESH_S": "0.5",
        "FSP_ONLINE_ADMISSION_RETRY_AFTER_S": "9",
    })
    assert custom.online_max_consumer_lag == 250
    assert custom.online_lag_refresh_s == 0.5
    assert custom.online_admission_retry_after_s == 9


# --- lag arithmetic and cache ------------------------------------------------

def test_lag_is_the_sum_over_partitions_of_end_minus_committed():
    assert lag_from_offsets({0: 10, 1: 5}, {0: (0, 25), 1: (0, 5)}) == 15


def test_partition_without_a_committed_offset_counts_from_its_start():
    # A group that has not committed yet starts at the earliest retained message.
    assert lag_from_offsets({0: None, 1: -1001}, {0: (3, 10), 1: (0, 4)}) == 11


def test_committed_offset_past_the_end_is_not_negative_lag():
    assert lag_from_offsets({0: 12}, {0: (0, 10)}) == 0


def test_a_latest_group_without_a_commit_has_nothing_queued():
    # Such a worker starts at the end of the partition. Counting from the start would
    # report messages it never reads; refusing on that number would keep it from
    # falling, because no new message could arrive to make the worker commit.
    offsets = ({0: None, 1: -1001, 2: 4}, {0: (0, 10), 1: (0, 4), 2: (0, 9)})
    for from_end in ("latest", "largest", "end"):  # librdkafka's aliases
        assert lag_from_offsets(*offsets, auto_offset_reset=from_end) == 5
    assert lag_from_offsets(*offsets, auto_offset_reset="earliest") == 19


def test_committed_offset_below_the_retained_range_counts_from_its_start():
    assert lag_from_offsets({0: 2}, {0: (6, 10)}) == 4


def test_negative_retry_after_setting_is_sent_as_one_second(monkeypatch):
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "1")
    monkeypatch.setenv("FSP_ONLINE_ADMISSION_RETRY_AFTER_S", "-3")
    response = _post(_backend(lambda: 2), "/v1/feature-requests")
    assert response.status_code == 429
    assert response.headers["retry-after"] == "1"


# --- wiring ------------------------------------------------------------------

def test_lag_source_exists_only_for_kafka_events_with_the_rule_on(monkeypatch):
    from fintech_feature_platform.api import admission

    calls = []

    def fake_reader(*args):
        calls.append(args)
        return lambda: 42

    monkeypatch.setattr(admission, "kafka_group_lag_reader", fake_reader)
    on = {"FSP_EVENTS": "kafka", "FSP_ONLINE_MAX_CONSUMER_LAG": "10",
          "FSP_KAFKA_BOOTSTRAP_SERVERS": "broker:1", "FSP_KAFKA_CONSUMER_GROUP": "workers",
          "FSP_KAFKA_CLIENT_ID": "cid", "FSP_KAFKA_AUTO_OFFSET_RESET": "latest",
          "FSP_ONLINE_LAG_REFRESH_S": "3"}

    off = load_settings({**on, "FSP_ONLINE_MAX_CONSUMER_LAG": "0"})
    assert admission.build_online_lag(off) is None
    assert admission.build_online_lag(load_settings({**on, "FSP_EVENTS": "memory"})) is None
    assert calls == []

    lag = admission.build_online_lag(load_settings(on))
    # The online worker's own group, topic and start position.
    assert calls == [("broker:1", "workers", "fp.feature-compute.online", "cid", "latest")]
    assert lag() == 42
    assert lag._ttl_s == 3.0


def test_compose_passes_the_admission_settings_to_the_app():
    from pathlib import Path

    import yaml

    root = Path(__file__).resolve().parents[2]
    env = yaml.safe_load((root / "docker-compose.yml").read_text(encoding="utf-8"))["x-app-env"]
    assert env["FSP_ONLINE_MAX_CONSUMER_LAG"] == "${FSP_ONLINE_MAX_CONSUMER_LAG:-0}"
    assert env["FSP_ONLINE_LAG_REFRESH_S"] == "${FSP_ONLINE_LAG_REFRESH_S:-1}"
    assert env["FSP_ONLINE_ADMISSION_RETRY_AFTER_S"] == "${FSP_ONLINE_ADMISSION_RETRY_AFTER_S:-5}"
    example = (root / ".env.example").read_text(encoding="utf-8")
    for name in env:
        if name.startswith("FSP_ONLINE_"):
            assert f"{name}=" in example


def test_cached_lag_reads_the_source_once_per_interval():
    now = [100.0]
    reads = []

    def read():
        reads.append(now[0])
        return len(reads)

    lag = CachedLag(read, ttl_s=2.0, clock=lambda: now[0])
    assert lag() == 1
    now[0] = 101.9
    assert lag() == 1
    now[0] = 102.0
    assert lag() == 2
    assert reads == [100.0, 102.0]


def test_cached_lag_turns_a_failed_read_into_unknown_for_the_interval():
    now = [0.0]
    outcomes = [RuntimeError("broker unreachable"), 7]

    def read():
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    lag = CachedLag(read, ttl_s=1.0, clock=lambda: now[0])
    assert lag() is None
    assert lag() is None  # not retried within the interval
    now[0] = 1.0
    assert lag() == 7


@pytest.mark.parametrize(("age", "expected"), [(1.5, 500), (2.0, None), (600.0, None)])
def test_cached_lag_during_a_refresh_uses_only_a_recent_previous_reading(age, expected):
    # A caller that arrives while another thread refreshes never waits. It gets the
    # previous reading while that is younger than two intervals; an older one (hours
    # old after an idle period) is "unknown".
    import threading

    now = [0.0]
    entered, release = threading.Event(), threading.Event()
    readings = [500]

    def read():
        if readings:
            return readings.pop(0)
        entered.set()
        assert release.wait(5)
        return 0

    lag = CachedLag(read, ttl_s=1.0, clock=lambda: now[0])
    assert lag() == 500
    now[0] = age
    refreshed = []
    refresher = threading.Thread(target=lambda: refreshed.append(lag()))
    refresher.start()
    assert entered.wait(5)
    assert lag() == expected  # returns at once; the refresh is still in progress
    release.set()
    refresher.join(5)
    assert refreshed == [0]
    assert lag() == 0


# --- real broker ---------------------------------------------------------------

@pytest.mark.skipif(
    os.getenv("FSP_KAFKA_INTEGRATION") != "1",
    reason="set FSP_KAFKA_INTEGRATION=1 (and run Redpanda) to enable",
)
def test_live_broker_lag_of_a_group_whose_worker_is_stopped(monkeypatch):
    pytest.importorskip("confluent_kafka")
    from confluent_kafka import Consumer

    from fintech_feature_platform.api.admission import kafka_group_lag_reader
    from fintech_feature_platform.fs_core.events.models import (
        EntityRef,
        FeatureComputeRequested,
    )
    from fintech_feature_platform.fs_core.events.publisher import KafkaEventPublisher

    bootstrap = os.getenv("FSP_KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    topic = f"fp.test.{uuid.uuid4().hex}"
    group = f"itest-{uuid.uuid4().hex}"
    publisher = KafkaEventPublisher(bootstrap, "itest")
    for i in range(5):
        event = FeatureComputeRequested(
            request_id=f"freq_{i}", job_id=f"job_{i}", priority="online", deadline_ms=1000,
            entity=EntityRef("application", {"user_id": f"u{i}"}),
            view="user_credit_risk", view_version=1, reports=[],
            write_policy="online_first", idempotency_key=f"idem_{i}",
            correlation_id=f"corr_{i}", occurred_at=datetime(2026, 6, 27, 10, tzinfo=UTC),
        )
        assert publisher.publish(topic, event.entity.encoded(), event).delivered is True

    read = kafka_group_lag_reader(bootstrap, group, topic, "itest-admission")
    assert read() == 5  # nothing consumed: the whole topic is the queue

    # The worker consumes and commits two messages, then stops.
    worker = Consumer({
        "bootstrap.servers": bootstrap, "group.id": group,
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    worker.subscribe([topic])
    try:
        done = 0
        for _ in range(100):
            message = worker.poll(1.0)
            if message is None or message.error():
                continue
            worker.commit(message=message, asynchronous=False)
            done += 1
            if done == 2:
                break
        assert done == 2
    finally:
        worker.close()
    assert read() == 3

    # The API refuses online work while that queue is longer than the limit.
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "2")
    refused = _backend(CachedLag(read, ttl_s=0.0))
    assert _post(refused, "/v1/feature-requests").status_code == 429
    _assert_nothing_accepted(refused)
    monkeypatch.setenv("FSP_ONLINE_MAX_CONSUMER_LAG", "3")
    assert _post(_backend(CachedLag(read, ttl_s=0.0)), "/v1/feature-requests").status_code == 200
