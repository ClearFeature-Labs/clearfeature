"""Tests for the request status store (model + in-memory + Valkey)."""

import os
from datetime import UTC, datetime

import pytest

from fintech_feature_platform.fs_core.stores.request_status import (
    InMemoryRequestStatusStore,
    RequestStatus,
    ValkeyRequestStatusStore,
    status_key,
)

_TS = datetime(2026, 6, 27, 10, tzinfo=UTC)


def _status(request_id: str = "freq_1", status: str = "accepted") -> RequestStatus:
    return RequestStatus(
        request_id=request_id,
        job_id="job_1",
        status=status,
        entity_type="application",
        entity_key={"user_id": "1", "application_id": "A1"},
        view="user_credit_risk",
        view_version=1,
        requested_features=["declared_income"],
        created_at=_TS,
        updated_at=_TS,
        metadata_write_status="pending",
    )


def test_request_status_round_trip():
    s = _status()
    assert RequestStatus.from_dict(s.to_dict()) == s
    assert RequestStatus.from_json(s.to_json()) == s


def test_request_status_rejects_naive_datetime():
    with pytest.raises(ValueError, match="timezone-aware"):
        RequestStatus(
            request_id="x",
            job_id="j",
            status="accepted",
            entity_type="application",
            entity_key={"user_id": "1"},
            view="v",
            view_version=1,
            created_at=datetime(2026, 6, 27, 10),  # naive
            updated_at=_TS,
        )


# --- in-memory store --------------------------------------------------------

def test_in_memory_put_get():
    store = InMemoryRequestStatusStore()
    store.put(_status())
    assert store.get("freq_1").status == "accepted"


def test_in_memory_get_missing_is_none():
    assert InMemoryRequestStatusStore().get("nope") is None


def test_in_memory_update_merges_and_refreshes():
    store = InMemoryRequestStatusStore()
    store.put(_status())
    merged = store.update("freq_1", status="running", started_at=_TS)
    assert merged.status == "running"
    assert merged.started_at == _TS
    assert merged.created_at == _TS  # preserved
    assert merged.updated_at >= _TS  # refreshed


def test_in_memory_update_missing_without_create_fields_is_none():
    store = InMemoryRequestStatusStore()
    assert store.update("ghost", status="running") is None


def test_in_memory_update_missing_with_create_fields_upserts():
    store = InMemoryRequestStatusStore()
    created = store.update(
        "freq_2",
        job_id="job_2",
        status="completed",
        entity_type="application",
        entity_key={"user_id": "9"},
        view="user_credit_risk",
        view_version=1,
    )
    assert created is not None
    assert store.get("freq_2").status == "completed"


# --- Valkey store (fake client) ---------------------------------------------

class _FakeRedis:
    """get/set plus the optimistic transaction of redis-py (WATCH, MULTI, EXEC).

    ``after_read`` callbacks run once each, after a read has taken its value: a test
    uses them to let another writer change the key between a store's read and its write.
    """

    def __init__(self):
        self.store: dict = {}
        self.ttls: dict = {}
        self.versions: dict = {}
        self.after_read: list = []

    def set(self, name, value, ex=None):
        self.store[name] = value
        self.ttls[name] = ex
        self.versions[name] = self.versions.get(name, 0) + 1

    def get(self, name):
        value = self.store.get(name)
        if self.after_read:
            self.after_read.pop(0)()
        return value

    def transaction(self, func, *watches, value_from_callable=False):
        while True:
            watched = {name: self.versions.get(name, 0) for name in watches}
            pipe = _FakePipeline(self)
            result = func(pipe)
            if all(self.versions.get(name, 0) == seen for name, seen in watched.items()):
                for name, value, ex in pipe.queued:
                    self.set(name, value, ex=ex)
                return result if value_from_callable else []


class _FakePipeline:
    def __init__(self, client: _FakeRedis):
        self._client = client
        self._buffering = False
        self.queued: list = []

    def get(self, name):
        assert not self._buffering, "read after MULTI returns no value"
        return self._client.get(name)

    def multi(self):
        self._buffering = True

    def set(self, name, value, ex=None):
        assert self._buffering, "write before MULTI is not part of the transaction"
        self.queued.append((name, value, ex))


def test_valkey_status_store_uses_key_and_ttl():
    client = _FakeRedis()
    store = ValkeyRequestStatusStore(client, ttl_s=99)
    store.put(_status())
    assert status_key("freq_1") == "fs:request-status:freq_1"
    assert "fs:request-status:freq_1" in client.store
    assert client.ttls["fs:request-status:freq_1"] == 99


def test_valkey_status_store_get_round_trip_and_missing():
    client = _FakeRedis()
    store = ValkeyRequestStatusStore(client, ttl_s=99)
    store.put(_status())
    assert store.get("freq_1").status == "accepted"
    assert store.get("missing") is None


def test_valkey_status_store_update_merges():
    client = _FakeRedis()
    store = ValkeyRequestStatusStore(client, ttl_s=99)
    store.put(_status())
    merged = store.update("freq_1", offline_write_status="written")
    assert merged.offline_write_status == "written"
    assert store.get("freq_1").offline_write_status == "written"


# --- concurrent writers of one status ---------------------------------------
# The online worker publishes the offline-write and completion events and only then
# records "completed" with both sub-statuses "pending". The offline writer and the
# metadata writer are separate processes and can finish first.

def _stores():
    return [InMemoryRequestStatusStore(), ValkeyRequestStatusStore(_FakeRedis(), ttl_s=99)]


@pytest.mark.parametrize("field", ["offline_write_status", "metadata_write_status"])
@pytest.mark.parametrize("reached", ["written", "retrying", "failed_dlq"])
def test_late_pending_does_not_replace_a_reached_sub_status(field, reached):
    for store in _stores():
        store.put(_status())
        store.update("freq_1", **{field: reached})
        merged = store.update(
            "freq_1", status="completed", online_write_status="written",
            offline_write_status="pending", metadata_write_status="pending",
        )
        assert getattr(merged, field) == reached
        stored = store.get("freq_1")
        assert getattr(stored, field) == reached
        assert stored.status == "completed"
        assert stored.online_write_status == "written"


def test_pending_still_replaces_an_unset_or_pending_sub_status():
    for store in _stores():
        store.put(_status())  # offline None, metadata "pending"
        merged = store.update(
            "freq_1", offline_write_status="pending", metadata_write_status="pending"
        )
        assert merged.offline_write_status == "pending"
        assert merged.metadata_write_status == "pending"


def test_a_reached_sub_status_can_still_change_to_another_value():
    for store in _stores():
        store.put(_status())
        store.update("freq_1", offline_write_status="retrying")
        written = store.update("freq_1", offline_write_status="written")
        assert written.offline_write_status == "written"
        assert store.update("freq_1", offline_write_status=None).offline_write_status is None


def test_valkey_update_keeps_a_write_made_between_its_read_and_its_write():
    client = _FakeRedis()
    store = ValkeyRequestStatusStore(client, ttl_s=99)
    other_writer = ValkeyRequestStatusStore(client, ttl_s=99)
    store.put(_status())
    client.after_read.append(
        lambda: other_writer.update("freq_1", offline_write_status="written")
    )

    merged = store.update("freq_1", status="completed", online_write_status="written")

    assert merged.offline_write_status == "written"
    stored = store.get("freq_1")
    assert stored.offline_write_status == "written"
    assert stored.status == "completed"
    assert stored.online_write_status == "written"
    assert client.ttls["fs:request-status:freq_1"] == 99


def test_valkey_update_of_a_missing_status_without_create_fields_writes_nothing():
    client = _FakeRedis()
    store = ValkeyRequestStatusStore(client, ttl_s=99)
    assert store.update("missing", offline_write_status="written") is None
    assert client.store == {}


@pytest.mark.skipif(
    os.getenv("FSP_VALKEY_INTEGRATION") != "1",
    reason="set FSP_VALKEY_INTEGRATION=1 (and run local Valkey) to enable",
)
def test_live_valkey_concurrent_updates_lose_no_field():
    import threading
    import uuid

    from fintech_feature_platform.fs_core.stores.valkey_online import connect_valkey

    rounds = 40
    for _ in range(rounds):
        request_id = f"freq_it_{uuid.uuid4().hex}"
        ValkeyRequestStatusStore(connect_valkey("localhost", 6379), ttl_s=60).put(
            _status(request_id)
        )
        updates = [
            {"status": "completed", "online_write_status": "written",
             "offline_write_status": "pending", "metadata_write_status": "pending"},
            {"offline_write_status": "written"},
            {"metadata_write_status": "written"},
        ]
        start = threading.Barrier(len(updates))

        def writer(changes, request_id=request_id, start=start):
            store = ValkeyRequestStatusStore(connect_valkey("localhost", 6379), ttl_s=60)
            start.wait()
            store.update(request_id, **changes)

        threads = [threading.Thread(target=writer, args=(u,)) for u in updates]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        client = connect_valkey("localhost", 6379)
        final = ValkeyRequestStatusStore(client, ttl_s=60).get(request_id)
        assert 0 < client.ttl(status_key(request_id)) <= 60
        client.delete(status_key(request_id))
        assert (
            final.status, final.online_write_status,
            final.offline_write_status, final.metadata_write_status,
        ) == ("completed", "written", "written", "written")
