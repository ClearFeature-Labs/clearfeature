"""Admission control for online work: the length of the online worker's queue.

The API refuses new online requests while the online worker group is more than a
configured number of messages behind on ``fp.feature-compute.online`` (see
``_check_online_admission`` in ``api/app.py``). This module provides the queue length:

- ``kafka_group_lag_reader`` asks the broker for the group's committed offsets and the
  topic's end offsets;
- ``CachedLag`` keeps one reading for a short interval, so the accept path asks the
  broker at most once per interval, and turns a failed reading into "unknown".

"Unknown" (``None``) always means admit: this check must not stop intake on its own.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Mapping

# Values of librdkafka's auto.offset.reset that start a group without a committed
# offset at the end of the partition.
_FROM_END = ("latest", "largest", "end")


def lag_from_offsets(
    committed: Mapping[int, int | None],
    watermarks: Mapping[int, tuple[int, int]],
    auto_offset_reset: str = "earliest",
) -> int:
    """Messages the group still has to consume, summed over the topic's partitions.

    ``committed`` maps a partition to the group's committed offset (``None`` or a
    negative value when it has none); ``watermarks`` maps it to ``(low, high)``.

    A partition without a committed offset counts from where the worker will start:
    ``high`` (nothing to consume) when ``auto_offset_reset`` is ``latest`` or one of
    its aliases, ``low`` otherwise. Counting a ``latest`` group from ``low`` would
    report a queue the worker never reads, and the refusals it causes would keep that
    number from falling.
    A committed offset below ``low`` counts from ``low``: those messages are gone.
    """
    total = 0
    for partition, (low, high) in watermarks.items():
        offset = committed.get(partition)
        if offset is None or offset < 0:
            position = high if auto_offset_reset in _FROM_END else low
        else:
            position = max(low, offset)
        total += max(0, high - position)
    return total


def kafka_group_lag_reader(
    bootstrap_servers: str,
    group_id: str,
    topic: str,
    client_id: str,
    auto_offset_reset: str = "earliest",
    timeout_s: float = 1.0,
) -> Callable[[], int]:
    """Return a function that reads ``group_id``'s lag on ``topic`` from the broker.

    The client is created on the first call (``confluent-kafka`` is imported lazily,
    ``kafka`` extra). It only fetches offsets: it never subscribes, so it does not
    join the group or take partitions from the worker. ``auto_offset_reset`` must be
    the worker's own setting (see ``lag_from_offsets``). Every broker call is bounded
    by ``timeout_s``; a failure raises. Not safe for concurrent calls: use ``CachedLag``.
    """
    consumer = None

    def read() -> int:
        nonlocal consumer
        from confluent_kafka import Consumer, TopicPartition

        if consumer is None:
            consumer = Consumer({
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "client.id": client_id,
                "enable.auto.commit": False,
            })
        metadata = consumer.list_topics(topic, timeout=timeout_s).topics[topic]
        if metadata.error is not None:
            raise RuntimeError(f"topic metadata unavailable: {metadata.error}")
        partitions = [TopicPartition(topic, p) for p in metadata.partitions]
        committed = {
            tp.partition: tp.offset for tp in consumer.committed(partitions, timeout=timeout_s)
        }
        watermarks = {
            tp.partition: consumer.get_watermark_offsets(tp, timeout=timeout_s, cached=False)
            for tp in partitions
        }
        return lag_from_offsets(committed, watermarks, auto_offset_reset)

    return read


def build_online_lag(settings) -> CachedLag | None:
    """The API's lag source for online admission control, or None when there is none.

    There is one only when events go through Kafka and the rule is switched on. It
    reads the online worker's own group on the online topic.
    """
    if settings.events != "kafka" or settings.online_max_consumer_lag <= 0:
        return None
    from fintech_feature_platform.fs_core.events.topics import FEATURE_COMPUTE_ONLINE

    return CachedLag(
        kafka_group_lag_reader(
            settings.kafka_bootstrap_servers,
            settings.kafka_consumer_group,
            FEATURE_COMPUTE_ONLINE,
            settings.kafka_client_id,
            settings.kafka_auto_offset_reset,
        ),
        settings.online_lag_refresh_s,
    )


class CachedLag:
    """One reading of ``read`` per ``ttl_s`` seconds; a failed reading is ``None``.

    While one thread refreshes, the others do not wait for the broker: they get the
    previous reading while it is younger than two intervals, and ``None`` (unknown, so
    they are admitted) once it is older. A reading older than that is never returned.
    """

    def __init__(
        self,
        read: Callable[[], int | None],
        ttl_s: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._read = read
        self._ttl_s = ttl_s
        self._clock = clock
        self._lock = threading.Lock()
        self._value: int | None = None
        self._read_at: float | None = None

    def __call__(self) -> int | None:
        read_at = self._read_at
        if read_at is not None and self._clock() - read_at < self._ttl_s:
            return self._value
        if not self._lock.acquire(blocking=False):
            if read_at is not None and self._clock() - read_at < 2 * self._ttl_s:
                return self._value
            return None
        try:
            try:
                value = self._read()
            except Exception:  # noqa: BLE001 - unknown lag admits; see module docstring
                value = None
            self._value = value
            self._read_at = self._clock()
            return value
        finally:
            self._lock.release()
