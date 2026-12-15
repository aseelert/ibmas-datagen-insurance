"""Streaming Analytics: a live look at the Kafka topics. It reads Kafka only, PostgreSQL is not needed.

GET /api/analytics/overview?minutes=15   events per second per topic over time, KPIs with the change since the last look,
                                         customers vs defective per source system (gold) and violations per rule (silver)
GET /api/analytics/topic/{key}?limit=15  the newest records of one topic, newest first

The rates come from a small sampler in this pod: a background thread reads the end offsets of the topics every few seconds
(metadata only, nothing is consumed) into a ring buffer in memory. It starts with the first request and stops when nobody asks
for a while. Every pod has its own buffer, a restart empties it. The gold topic and the tail of the violations topic are read
with a throwaway consumer group that never commits, each read is limited to a few seconds. An unreachable Kafka or a topic that
does not exist is an answer ({available: false, reason}), never an error.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import decimal
import json
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

import structlog
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.concurrency import run_in_threadpool

from .. import kube
from ..config import settings
from ..redact import scrub
from ..sinks.kafka import client_config, schema_registry_client
from .history import LABELS as RULE_LABELS, RULES

router = APIRouter()
log = structlog.get_logger()

SAMPLE_SECONDS = 5
MAX_MINUTES = 24 * 60
BUFFER_MAX = MAX_MINUTES * 60 // SAMPLE_SECONDS + 64      # 24 hours of samples
IDLE_STOP_SECONDS = 30 * 60                               # the sampler stops when nobody asked for this long
GAP_SECONDS = 60                                          # two samples further apart than this say nothing about the time between
READ_TIMEOUT = 3.0                                        # seconds for one read of one topic
CACHE_SECONDS = 3.0
POINTS = 90                                               # about this many points per chart
TAIL_VIOLATIONS = 1500
MAX_LIMIT = 50

# key -> (settings attribute, label, who writes it). Only these keys can be asked for.
TOPICS: dict[str, tuple[str, str, str]] = {
    "bronze_customers": ("CDC_CUSTOMER_TOPIC", "Bronze customers (CDC)", "Debezium, from PostgreSQL"),
    "bronze_policies": ("CDC_POLICY_TOPIC", "Bronze policies (CDC)", "Debezium, from PostgreSQL"),
    "direct_customers": ("KAFKA_CUSTOMER_TOPIC", "Direct customers", "the generator, straight to Kafka"),
    "direct_policies": ("KAFKA_POLICY_TOPIC", "Direct policies", "the generator, straight to Kafka"),
    "silver_customers": ("CURATED_CUSTOMER_TOPIC", "Silver customers", "Flink SQL, only the rows that pass every rule"),
    "silver_policies": ("CURATED_POLICY_TOPIC", "Silver policies enriched", "Flink SQL, policy joined with customer"),
    "silver_violations": ("GOVERNANCE_TOPIC", "Silver violations", "Flink SQL, one record per broken rule"),
    "gold_kpis": ("AGGREGATE_TOPIC", "Gold customer KPIs", "Flink SQL, one row per source system, from silver"),
    "gold_segments": ("GOLD_SEGMENT_TOPIC", "Gold income by segment", "Flink SQL, one row per marital status and age group, from silver"),
    "gold_minute": ("GOLD_MINUTE_TOPIC", "Gold customers per minute", "Flink SQL, one row per source and minute, from silver"),
}
_SECRET_FIELDS = ("password", "passwd", "secret", "token", "apikey", "api_key", "credential")


class Unavailable(Exception):
    """A read that cannot be done, with the sentence for the reader."""


def topic_name(key: str) -> str:
    return getattr(settings, TOPICS[key][0])


def _short(e: BaseException) -> str:
    return scrub((str(e).strip().splitlines() or [type(e).__name__])[0])[:200]


# =============================================================================================================================
# Reading Kafka. These three functions are the only ones that talk to the brokers; the tests replace them.
# =============================================================================================================================
def read_end_offsets(topics: list[str], timeout: float = READ_TIMEOUT) -> dict[str, int | None]:
    """Sum of the end offsets of all partitions per topic, None for a topic that does not exist. One metadata call, one offsets call."""
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import OffsetSpec
    admin = _admin()
    md = admin.list_topics(timeout=timeout)
    out: dict[str, int | None] = {}
    tps = []
    for t in topics:
        meta = md.topics.get(t)
        if meta is None or meta.error is not None:
            out[t] = None
        else:
            out[t] = 0
            tps += [TopicPartition(t, p) for p in meta.partitions]
    if tps:
        res = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps}, request_timeout=timeout)
        for tp, fut in res.items():
            out[tp.topic] = (out[tp.topic] or 0) + fut.result(timeout=timeout).offset
    return out


_admin_lock = threading.Lock()
_admin_client: Any = None
_start_lock = threading.Lock()            # one thread per reader: a page load fires several requests at the same moment
_settings_lock = threading.Lock()
_settings_seen: Any = None


def _follow_settings() -> None:
    """The Kafka or registry connection, or a topic name, was changed on the Connections page (or Kafka switched off): the clients built for the
    old one are dropped and the live reader is stopped, so the next request works with what is set now."""
    global _settings_seen, _admin_client, _deser
    try:
        now = (settings.KAFKA_ENABLED, repr(sorted(client_config("signature").items())), settings.registry_url, settings.schema_registry_auth,
               tuple(topic_name(k) for k in TOPICS))      # a topic renamed on the Connections page must be read from now on
    except Exception:                      # settings that give no client configuration: nothing to follow
        return
    with _settings_lock:
        if now == _settings_seen:
            return
        first, _settings_seen = _settings_seen is None, now
    if first:
        return
    with _admin_lock:
        _admin_client = None
    with _deser_lock:
        _deser = None
    live.stop(wait=0)
    with sampler.lock:
        sampler.samples.clear()
    log.info("analytics_follows_new_settings", kafka="on" if settings.KAFKA_ENABLED else "off")


def _admin():
    global _admin_client
    _follow_settings()
    with _admin_lock:
        if _admin_client is None:
            from confluent_kafka.admin import AdminClient
            _admin_client = AdminClient(client_config("datagen-analytics-admin"))
        return _admin_client


KAFKA_OFF = "Kafka is switched off. Switch it on under Connections to see the topics."


def _at_end(m: Any) -> bool:
    """True for the event "the end of this partition is reached". A topic that Flink writes exactly-once ends with a transaction
    marker, so its last record sits at end - 2 and comparing offsets would never see the end."""
    try:
        from confluent_kafka import KafkaError
        return m.error().code() == KafkaError._PARTITION_EOF
    except Exception:
        return False


def _consume(topic: str, start: Callable[[int, int], int], timeout: float, cap: int) -> tuple[list[tuple], bool]:
    """Read from `start(low, high)` of every partition up to the end offsets of this moment, at most `cap` messages and `timeout` seconds.
    Returns ([(partition, offset, timestamp_ms, key_bytes, value_bytes)], complete). A throwaway group that never commits."""
    from confluent_kafka import Consumer, TopicPartition
    cfg = client_config("datagen-analytics")
    cfg.update({"group.id": f"datagen-analytics-{uuid.uuid4().hex[:10]}", "enable.auto.commit": False, "auto.offset.reset": "earliest",
                "enable.partition.eof": True})      # topics written in transactions end with a marker, not with a record: see _at_end
    c = Consumer(cfg)
    try:
        md = c.list_topics(topic, timeout=timeout)
        meta = md.topics.get(topic)
        if meta is None or meta.error is not None:
            raise Unavailable(f"The topic {topic} does not exist yet.")
        end: dict[int, int] = {}
        tps = []
        for p in meta.partitions:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout, cached=False)
            if hi > lo:
                end[p] = hi
                tps.append(TopicPartition(topic, p, max(lo, start(lo, hi))))
        if not tps:
            return [], True
        c.assign(tps)
        out: list[tuple] = []
        deadline = time.time() + timeout
        while end and len(out) < cap and time.time() < deadline:
            m = c.poll(0.3)
            if m is None:
                continue
            if m.error():
                if _at_end(m):
                    end.pop(m.partition(), None)
                continue
            out.append((m.partition(), m.offset(), max(m.timestamp()[1], 0), m.key(), m.value()))
            if m.offset() >= end.get(m.partition(), 0) - 1:
                end.pop(m.partition(), None)
        return out, not end
    finally:
        try:
            c.close()
        except Exception:
            pass


_deser: Any = None
_deser_lock = threading.Lock()


def _deserializer():
    global _deser
    with _deser_lock:
        if _deser is None:
            if not settings.registry_url:
                return None
            from confluent_kafka.schema_registry.avro import AvroDeserializer
            _deser = AvroDeserializer(schema_registry_client())
        return _deser


def plain(v: Any) -> Any:
    """Make a decoded value JSON safe: dates as text, decimals as numbers, bytes as a size, secrets as ***."""
    if isinstance(v, dict):
        return {str(k): "***" if any(s in str(k).lower() for s in _SECRET_FIELDS) and val else plain(val) for k, val in v.items()}
    if isinstance(v, (list, tuple)):
        return [plain(x) for x in v]
    if isinstance(v, (dt.datetime, dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (bytes, bytearray)):
        return f"<{len(v)} bytes>"
    if isinstance(v, float) and v != v:
        return None
    return v


def decode(topic: str, data: bytes | None, is_key: bool = False) -> Any:
    """Avro (magic byte 0, Schema Registry) or JSON; anything else as text. None stays None (a tombstone)."""
    if data is None:
        return None
    if len(data) > 5 and data[0] == 0:
        des = _deserializer()
        if des is None:
            return {"_raw": f"Avro message, {len(data)} bytes (no Schema Registry configured)"}
        from confluent_kafka.serialization import MessageField, SerializationContext
        try:
            return plain(des(data, SerializationContext(topic, MessageField.KEY if is_key else MessageField.VALUE)))
        except Exception as e:
            return {"_raw": f"Avro message, {len(data)} bytes, not decoded: {_short(e)}"}
    try:
        return plain(json.loads(data))
    except Exception:
        return data.decode("utf-8", errors="replace")[:200]


def merge_key(key: Any, val: Any) -> Any:
    """Flink upsert topics keep the primary key columns only in the Kafka key. Put them back into the row: key fields first, the key wins."""
    if isinstance(key, dict) and isinstance(val, dict):
        return {**key, **{k: v for k, v in val.items() if k not in key}}
    return val


def read_tail(topic: str, limit: int, timeout: float = READ_TIMEOUT) -> list[dict]:
    """The newest `limit` records (newest first): [{partition, offset, ts, key, value}]. Missing topic: Unavailable. Empty topic: []."""
    # Tombstones (a null value, written when a key is deleted) carry no values: leave them out and read a little further back
    # so that the newest `limit` real records are still there.
    msgs, _ = _consume(topic, lambda lo, hi: hi - limit * 3, timeout, limit * 24)
    msgs = [m for m in msgs if m[4] is not None]
    msgs.sort(key=lambda m: (m[2], m[1]), reverse=True)
    out = []
    for p, o, ts, k, v in msgs[:limit]:
        key = decode(topic, k, True)
        out.append({"partition": p, "offset": o, "ts": ts, "key": key, "value": merge_key(key, decode(topic, v))})
    return out


def read_latest_by_key(topic: str, timeout: float = READ_TIMEOUT) -> tuple[dict[str, Any], bool]:
    """A compacted topic from the beginning: the last value of every key (a tombstone removes the key). Returns (values, complete)."""
    msgs, complete = _consume(topic, lambda lo, hi: lo, timeout, 100000)
    msgs.sort(key=lambda m: (m[2], m[1]))
    out: dict[str, Any] = {}
    for _, _, _, k, v in msgs:
        dk = decode(topic, k, True)
        key = json.dumps(dk, sort_keys=True) if isinstance(dk, (dict, list)) else str(dk)
        val = decode(topic, v)
        if val is None:
            out.pop(key, None)
        else:
            out[key] = merge_key(dk, val)
    return out, complete


# =============================================================================================================================
# The sampler: end offsets over time, in memory
# =============================================================================================================================
class Sampler:
    def __init__(self, maxlen: int = BUFFER_MAX):
        self.samples: deque[tuple[float, dict[str, int | None]]] = deque(maxlen=maxlen)
        self.lock = threading.Lock()
        self.thread: threading.Thread | None = None
        self.last_request = 0.0
        self.error: str | None = None
        self.last_values_request = 0.0

    def sample_once(self, now: float | None = None) -> None:
        names = {k: topic_name(k) for k in TOPICS}
        try:
            ends = read_end_offsets(sorted(set(names.values())))
            row = {k: ends.get(t) for k, t in names.items()}
            with self.lock:
                self.samples.append((now if now is not None else time.time(), row))
            self.error = None
            live.bump()
        except Exception as e:
            self.error = _short(e)
            log.warning("analytics_sample_failed", error=self.error)

    def snapshot(self) -> list[tuple[float, dict[str, int | None]]]:
        with self.lock:
            return list(self.samples)

    def touch(self) -> None:
        """A request came in: make sure the thread runs and there is at least one sample."""
        self.last_request = time.time()
        if not self.samples:
            self.sample_once()
        with _start_lock:
            if self.thread is None or not self.thread.is_alive():
                self.thread = threading.Thread(target=self._run, name="analytics-sampler", daemon=True)
                self.thread.start()

    def _run(self) -> None:
        while time.time() - self.last_request < IDLE_STOP_SECONDS:
            time.sleep(SAMPLE_SECONDS)
            if not settings.KAFKA_ENABLED:
                continue
            self.sample_once()
            if time.time() - self.last_values_request < VALUES_ACTIVE_SECONDS:      # the page with the values was open lately
                try:
                    build_values(5, viewer=False)
                except Exception as e:
                    log.warning("analytics_values_sample_failed", error=_short(e))


sampler = Sampler()


def step_for(minutes: int) -> int:
    """Seconds per point: about POINTS points over the window, a multiple of the sampling interval."""
    return max(SAMPLE_SECONDS, -(-minutes * 60 // POINTS // SAMPLE_SECONDS) * SAMPLE_SECONDS)


def build_series(samples: list[tuple[float, dict[str, int | None]]], minutes: int, now: float) -> list[dict]:
    """Events per second per topic key, one point per bucket of step_for(minutes). The offsets of two neighbouring samples give the
    events between them, which count for the bucket of the later sample. A drop of the offset (topic recreated) and a long gap count as 0 s."""
    step = step_for(minutes)
    first = now - minutes * 60
    events: dict[int, dict[str, float]] = {}
    seconds: dict[int, float] = {}
    prev = None
    for ts, row in samples:
        if prev is not None and ts >= first:
            dt_s = ts - prev[0]
            if 0 < dt_s <= GAP_SECONDS:
                b = int(ts // step)
                seconds[b] = seconds.get(b, 0.0) + dt_s
                acc = events.setdefault(b, {})
                for k, v in row.items():
                    p = prev[1].get(k)
                    if v is not None and p is not None:
                        acc[k] = acc.get(k, 0.0) + max(0, v - p)
        prev = (ts, row)
    out = []
    for b in range(int(first // step), int(now // step) + 1):
        s = seconds.get(b)
        out.append({"t": b * step, "rates": {k: (round(events[b].get(k, 0.0) / s, 3) if k in events.get(b, {}) else None) for k in TOPICS} if s else None})
    return out


def delta(cur: float | int | None, prev: float | int | None) -> dict:
    """The value, the value of the last look and the change. dir is up, down, flat, or None when there is nothing to compare."""
    if cur is None or prev is None:
        return {"value": cur, "prev": prev, "delta": None, "dir": None}
    d = cur - prev
    return {"value": cur, "prev": prev, "delta": d, "dir": "up" if d > 0 else "down" if d < 0 else "flat"}


# ---- gold and violations: read with a short cache, the previous look is kept for the deltas -------------------------------------
_cache: dict[str, tuple[float, Any]] = {}
CACHE_KEEP_SECONDS = 600
_cache_lock = threading.Lock()
_snaps: list[tuple[float, dict]] = []
SNAP_GAP = 8.0


def cached(name: str, fn: Callable[[], Any], ttl: float = CACHE_SECONDS) -> Any:
    now = time.time()
    with _cache_lock:
        hit = _cache.get(name)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = fn()
    with _cache_lock:
        _cache[name] = (time.time(), value)
        for k in [k for k, (t, _) in _cache.items() if now - t > CACHE_KEEP_SECONDS]:      # one entry per window and topic: old ones go
            del _cache[k]
    return value


def drop_cached(prefix: str) -> None:
    with _cache_lock:
        for k in [k for k in _cache if k.startswith(prefix)]:
            del _cache[k]


def gold_row(v: dict) -> dict:
    """One gold_kpis row as the page reads it."""
    return {"source_system": str(v["source_system"]), "customers": int(_num(v.get("customers")) or 0),
            "avg_age": None if _num(v.get("avg_age")) is None else round(_num(v.get("avg_age")), 1),
            "avg_income": None if _num(v.get("avg_income")) is None else round(_num(v.get("avg_income")), 2),
            "total_income": None if _num(v.get("total_income")) is None else round(_num(v.get("total_income")), 2),
            "updated_at": _num(v.get("updated_at"))}


def gold_section() -> dict:
    topic = topic_name("gold_kpis")
    try:
        values, complete = live.view("gold_kpis") if live.serving() else read_latest_by_key(topic)
    except Unavailable as e:
        return {"available": False, "reason": str(e)}
    except Exception as e:
        return {"available": False, "reason": f"Cannot read {topic}: {_short(e)}"}
    sources = [gold_row(v) for v in values.values() if isinstance(v, dict) and v.get("source_system")]
    sources.sort(key=lambda s: s["source_system"])
    return {"available": True, "topic": topic, "sources": sources, "complete": complete,
            "reason": "" if sources else f"{topic} holds no rows yet."}


def violations_section(minutes: int = 15) -> dict:
    topic = topic_name("silver_violations")
    window = None
    detail: dict = {}
    try:
        if live.serving():
            counts, n = live.violation_counts(minutes, time.time())
            rows, window = [None] * n, minutes
            live.view_exists("silver_violations")
            detail = live.violation_detail(minutes, time.time())
        else:
            rows = read_tail(topic, TAIL_VIOLATIONS)
            counts = {}
            for r in rows:
                v = r["value"]
                rule = v.get("rule") if isinstance(v, dict) else None
                if rule:
                    counts[str(rule)] = counts.get(str(rule), 0) + 1
    except Unavailable as e:
        return {"available": False, "reason": str(e)}
    except Exception as e:
        return {"available": False, "reason": f"Cannot read {topic}: {_short(e)}"}
    counts = {**{r: 0 for r in RULES}, **counts}
    return {"available": True, "topic": topic, "sample": len(rows), "window": window, **detail, "rules": [{"rule": k, "label": RULE_LABELS.get(k, k), "count": n} for k, n in counts.items()],
            "reason": "" if rows else f"{topic} holds no records yet."}


def pod_info() -> dict:
    return {"pod": settings.POD_NAME, "pod_url": kube.pod_url(settings.POD_NAME)}


def build_overview(minutes: int, now: float | None = None) -> dict:
    now = now if now is not None else time.time()
    samples = sampler.snapshot()
    if not samples:
        return {"available": False, "reason": sampler.error or "No sample of the topics yet.", "minutes": minutes, **pod_info()}
    with ThreadPoolExecutor(max_workers=2) as pool:
        fg, fv = pool.submit(cached, "gold", gold_section), pool.submit(cached, f"violations{minutes}", lambda: violations_section(minutes))
        gold, viol = fg.result(), fv.result()
    last = samples[-1][1]
    flat = {"merged": last.get("silver_customers"), "violations": last.get("silver_violations"),
            "enriched": last.get("silver_policies"),
            "gold_total": sum(s["customers"] for s in gold["sources"]) if gold.get("available") and gold["sources"] else None,
            "gold": {s["source_system"]: {"customers": s["customers"]} for s in gold.get("sources", [])},
            "rules": {r["rule"]: r["count"] for r in viol.get("rules", [])}}
    with _cache_lock:
        prev = next((snap for ts, snap in reversed(_snaps) if ts <= now - SNAP_GAP), {})
        if not _snaps or _snaps[-1][0] <= now - SNAP_GAP:
            _snaps.append((now, flat))
            del _snaps[:-50]
    kpis = {k: delta(flat[k], prev.get(k)) for k in ("merged", "violations", "enriched", "gold_total")}
    for s in gold.get("sources", []):
        p = prev.get("gold", {}).get(s["source_system"], {})
        s["customers_d"] = delta(s["customers"], p.get("customers"))
    for r in viol.get("rules", []):
        r["d"] = delta(r["count"], prev.get("rules", {}).get(r["rule"]))
    series, step = build_series(samples, minutes, now), step_for(minutes)
    fine = live.rate_series(minutes, now) if minutes <= 5 and live.serving() else None
    if fine:
        series, step = fine, 1
    topics = {}
    latest = [p["rates"] for p in series if p["rates"]]
    for k, (_, label, who) in TOPICS.items():
        topics[k] = {"topic": topic_name(k), "label": label, "writer": who, "end": last.get(k),
                     "exists": last.get(k) is not None, "rate": next((r[k] for r in reversed(latest) if r.get(k) is not None), None)}
        if live.serving():
            topics[k]["rate"] = live.recent_rate(k, now)
    return {"available": True, "minutes": minutes, "step": step, "interval": SAMPLE_SECONDS, "now": int(now),
            "sampled_since": int(samples[0][0]), "points": series, "topics": topics, "kpis": kpis, "gold": gold, "violations": viol,
            "prev_age": None if not prev else round(now - next(ts for ts, snap in reversed(_snaps) if snap is prev), 1), **pod_info()}


# =============================================================================================================================
# Business values: what the silver and gold topics say, as an end user reads them
# =============================================================================================================================
VALUE_SAMPLE_SECONDS = 15
VALUES_ACTIVE_SECONDS = 600
VALUES_TTL = 4.0
VALUE_POINTS = 60
value_history: deque = deque(maxlen=MAX_MINUTES * 60 // VALUE_SAMPLE_SECONDS + 16)    # (ts, active, premium, coverage, customers)
value_ring: deque = deque(maxlen=300)                      # one sample per second for the last 5 minutes: (ts, active, premium, customers)
_vsnaps: list[tuple[float, dict]] = []
_vlock = threading.Lock()
AGE_BUCKET = 10
AGE_GROUPS = ("18-29", "30-39", "40-49", "50-59", "60-69", "70+")
INCOME_WIDTHS = (5000, 10000, 20000, 25000, 50000, 100000, 250000, 500000, 1000000)


def _num(v: Any) -> float | None:
    try:
        return None if v is None or isinstance(v, bool) else float(v)
    except (TypeError, ValueError):
        return None


def _slim_all(key: str, got: tuple[dict, bool]) -> tuple[dict, bool]:
    values, complete = got
    return {k: slim(key, v) for k, v in values.items()}, complete


def latest_rows(key: str) -> tuple[list[dict], bool, str]:
    """The current rows of a compacted topic: the last record per key, no tombstones, no change_type 'delete'.
    Returns (rows, complete, reason). A missing or empty topic gives ([], True, sentence)."""
    topic = topic_name(key)
    try:
        values, complete = cached("latest:" + key, lambda: _slim_all(key, read_latest_by_key(topic)), VALUES_TTL)
    except Unavailable as e:
        return [], True, str(e)
    except Exception as e:
        return [], True, f"Cannot read {topic}: {_short(e)}"
    rows = [v for v in values.values() if isinstance(v, dict) and str(v.get("change_type") or "").lower() not in ("delete", "d")]
    return rows, complete, "" if rows else f"{topic} holds no rows yet."


def histogram(values: list[float], width: float, lo: float = 0, top: float | None = None) -> list[dict]:
    """Buckets [lo, lo+width), ... ; values at or above `top` go to the last bucket (open end). [{lo, n}]."""
    if not values:
        return []
    hi = max(values) if top is None else top
    n = int(max(hi - lo, 0) // width) + 1
    counts = [0] * n
    for v in values:
        counts[max(0, min(n - 1, int((v - lo) // width)))] += 1
    return [{"lo": lo + i * width, "n": c} for i, c in enumerate(counts)]


def income_width(values: list[float]) -> float:
    top = max(values) if values else 0
    return next((w for w in INCOME_WIDTHS if top // w + 1 <= 12), INCOME_WIDTHS[-1])


def _top(counter: dict, n: int | None = None) -> list[dict]:
    items = sorted(counter.items(), key=lambda kv: (-kv[1], str(kv[0])))
    return [{"label": str(k), "n": v} for k, v in (items[:n] if n else items)]


# The generator writes the status in the language of the job. The dashboard counts one status, whatever the language.
STATUS_NAMES = {"active": "Active", "aktiv": "Active", "pending": "Pending", "ausstehend": "Pending",
                "expired": "Expired", "abgelaufen": "Expired", "cancelled": "Cancelled", "canceled": "Cancelled", "gekündigt": "Cancelled"}


def normal_status(value: Any) -> str:
    """The English name of a policy status ("Aktiv" -> "Active"); an unknown text is kept as it is, no text becomes "unknown"."""
    text = str(value or "").strip()
    return STATUS_NAMES.get(text.lower(), text or "unknown")


def compute_values(policies: list[dict], customers: list[dict], gold: list[dict], segments: list[dict] | None = None,
                   minute_rows: list[dict] | None = None) -> dict:
    """Pure part: every aggregate of the dashboard from the current rows. Money counts policies with status Active.
    `customers` are the silver customers (only rows that pass every rule), `gold` the gold_kpis rows, `segments` the gold_segments rows,
    `minute_rows` the gold_minute rows."""
    active = [p for p in policies if normal_status(p.get("policy_status")) == "Active"]
    prem = [_num(p.get("premium_amount")) or 0.0 for p in active]
    cov = [_num(p.get("coverage_amount")) or 0.0 for p in active]
    ages = [a for a in (_num(c.get("age")) for c in customers) if a is not None]
    incomes = [v for v in (_num(c.get("annual_income")) for c in customers) if v is not None]
    kpis = {"active": len(active), "premium": round(sum(prem), 2), "coverage": round(sum(cov), 2),
            "avg_premium": round(sum(prem) / len(prem), 2) if prem else None,
            "avg_age": round(sum(ages) / len(ages), 1) if ages else None,
            "avg_income": round(sum(incomes) / len(incomes), 2) if incomes else None,
            "customers": len(customers),
            "claims": int(sum(_num(p.get("claim_count")) or 0 for p in policies))}
    types: dict[str, dict] = {}
    for p in policies:
        t = types.setdefault(str(p.get("policy_type") or "unknown"), {"type": str(p.get("policy_type") or "unknown"), "premium": 0.0, "coverage": 0.0, "policies": 0, "claims": 0})
        t["claims"] += int(_num(p.get("claim_count")) or 0)
        if normal_status(p.get("policy_status")) == "Active":
            t["policies"] += 1
            t["premium"] += _num(p.get("premium_amount")) or 0.0
            t["coverage"] += _num(p.get("coverage_amount")) or 0.0
    by_type = sorted(({**t, "premium": round(t["premium"], 2), "coverage": round(t["coverage"], 2)} for t in types.values()), key=lambda t: -t["premium"])
    status: dict[str, int] = {}
    for p in policies:
        k = normal_status(p.get("policy_status"))
        status[k] = status.get(k, 0) + 1
    w = income_width(incomes)
    claim_counts = [min(int(_num(p.get("claim_count")) or 0), 5) for p in policies]
    marital: dict[str, int] = {}
    domains: dict[str, int] = {}
    silver_src: dict[str, int] = {}
    for c in customers:
        m = c.get("marital_status")
        if m:
            marital[str(m)] = marital.get(str(m), 0) + 1
        d = c.get("email_domain")
        if d:
            domains[str(d)] = domains.get(str(d), 0) + 1
        silver_src[str(c.get("source_system") or "unknown")] = silver_src.get(str(c.get("source_system") or "unknown"), 0) + 1
    sources = sorted((gold_row(g) for g in gold if g.get("source_system")), key=lambda s: s["source_system"])
    n_all = sum(s["customers"] for s in sources)
    gold_tot = {"customers": n_all,
                "avg_age": round(sum((s["avg_age"] or 0) * s["customers"] for s in sources) / n_all, 1) if n_all and any(s["avg_age"] is not None for s in sources) else None,
                "avg_income": round(sum((s["avg_income"] or 0) * s["customers"] for s in sources) / n_all, 2) if n_all and any(s["avg_income"] is not None for s in sources) else None,
                "total_income": round(sum(s["total_income"] or 0 for s in sources), 2) if sources else None}
    segs = [{"segment_type": str(g.get("segment_type")), "segment": str(g.get("segment")), "customers": int(_num(g.get("customers")) or 0),
             "avg_income": None if _num(g.get("avg_income")) is None else round(_num(g.get("avg_income")), 2)}
            for g in (segments or []) if g.get("segment_type") and g.get("segment") is not None]
    segs.sort(key=lambda g: (g["segment_type"], AGE_GROUPS.index(g["segment"]) if g["segment"] in AGE_GROUPS else 0, g["segment"]))
    per_min: dict[int, int] = {}
    for r in minute_rows or []:
        ws = _num(r.get("window_start"))
        if ws is not None:
            per_min[int(ws)] = per_min.get(int(ws), 0) + int(_num(r.get("new_customers")) or 0)
    per_minute = [[t, per_min[t]] for t in sorted(per_min)][-60:]
    return {"kpis": kpis, "by_type": by_type, "status": [{"status": k, "n": n} for k, n in sorted(status.items(), key=lambda kv: -kv[1])],
            "age_hist": histogram(ages, AGE_BUCKET, 0, 100), "income_hist": {"width": w, "buckets": histogram(incomes, w)},
            "claims_hist": histogram([float(c) for c in claim_counts], 1, 0, 5), "by_source": sources, "gold_total": gold_tot,
            "marital": _top(marital), "domains": _top(domains, 5), "silver_sources": _top(silver_src), "segments": segs, "per_minute": per_minute,
            "policies_n": len(policies), "customers_n": len(customers)}


def value_series(minutes: int, now: float) -> list[list]:
    """The KPI history of the window, at most about VALUE_POINTS points (the last sample of every bucket): [t, active, premium, customers]."""
    with _vlock:
        fine = [[int(ts), a, p, n] for ts, a, p, n in value_ring if ts >= now - minutes * 60]
    if minutes <= 5 and len(fine) >= 2:
        return fine
    step = max(VALUE_SAMPLE_SECONDS, -(-minutes * 60 // VALUE_POINTS // VALUE_SAMPLE_SECONDS) * VALUE_SAMPLE_SECONDS)
    last: dict[int, list] = {}
    with _vlock:
        rows = list(value_history)
    for ts, active, premium, _cov, n in rows:
        if ts >= now - minutes * 60:
            last[int(ts // step)] = [int(ts), active, premium, n]
    return [last[b] for b in sorted(last)]


def record_value_sample(kp: dict, now: float) -> None:
    with _vlock:
        if value_history and now - value_history[-1][0] < VALUE_SAMPLE_SECONDS - 1:
            return
        value_history.append((now, kp["active"], kp["premium"], kp["coverage"], kp["customers"]))


def record_ring_sample(kp: dict, now: float) -> None:
    with _vlock:
        if not value_ring or now - value_ring[-1][0] >= 1.0:
            value_ring.append((now, kp["active"], kp["premium"], kp["customers"]))


def build_values(minutes: int, now: float | None = None, viewer: bool = True) -> dict:
    """`viewer` False: the sampler keeps the value history going; that alone must not count as someone looking at the page."""
    now = now if now is not None else time.time()
    if viewer:
        sampler.last_values_request = now
    if live.serving():
        drop_cached("latest:")                   # the full reads of the fallback are not needed while the live consumer serves
        d, notes, partial = live.aggregate(now)
        if d is None:
            return {"available": False, "minutes": minutes, **pod_info(), "reason": notes[0]}
        d = dict(d)
    else:
        with ThreadPoolExecutor(max_workers=5) as pool:
            fs = [pool.submit(latest_rows, k) for k in ("silver_policies", "silver_customers", "gold_kpis", "gold_segments", "gold_minute")]
            (pol, pc, pr), (cus, cc, cr), (gld, gc, gr), (seg, sc, _), (mrows, mc, _) = [f.result() for f in fs]
        if not pol and not cus:
            return {"available": False, "minutes": minutes, **pod_info(),
                    "reason": "The silver topics hold no rows yet. They are filled by the Flink SQL statements; if Flink is not running, nothing shows here. "
                              + " ".join(x for x in (pr, cr) if x)}
        d = compute_values(pol, cus, [g for g in gld if g.get("source_system")], seg, mrows)
        notes, partial = [x for x in (pr, cr) if x], not (pc and cc and gc and sc and mc)
    kp = d["kpis"]
    record_value_sample(kp, now)
    if live.serving():
        record_ring_sample(kp, now)
    with _vlock:
        prev = next((snap for ts, snap in reversed(_vsnaps) if ts <= now - SNAP_GAP), {})
        if not _vsnaps or _vsnaps[-1][0] <= now - SNAP_GAP:
            _vsnaps.append((now, kp))
            del _vsnaps[:-50]
    d["kpis"] = {k: delta(v, prev.get(k)) for k, v in kp.items()}
    return {"available": True, "minutes": minutes, "as_of": int(now), "partial": partial, "notes": notes,
            "history": value_series(minutes, now), "history_step": VALUE_SAMPLE_SECONDS, **d, **pod_info()}


def flatten(value: Any) -> dict:
    """A record as one row: a Debezium envelope shows its `after` (or `before` for a delete) plus the operation, other nesting is joined with dots."""
    if isinstance(value, dict) and isinstance(value.get("after") or value.get("before"), dict):
        row = dict(value.get("after") or value.get("before"))
        if value.get("op"):
            row = {"op": value["op"], **row}
        value = row
    out: dict[str, Any] = {}

    def walk(prefix: str, v: Any, depth: int) -> None:
        if isinstance(v, dict) and depth < 2:
            for k, x in v.items():
                walk(f"{prefix}{k}.", x, depth + 1)
        else:
            out[prefix[:-1] if prefix else "value"] = v if not isinstance(v, (dict, list)) else json.dumps(v)[:200]
    if isinstance(value, dict):
        walk("", value, 0)
    else:
        out["value"] = value
    return out


def build_topic(key: str, limit: int) -> dict:
    topic = topic_name(key)
    base = {"key": key, "topic": topic, "limit": limit, **pod_info()}
    if not settings.KAFKA_ENABLED:
        return {**base, "available": False, "reason": KAFKA_OFF}
    try:
        if live.serving():
            out = live.recent(key, limit)
            rows = out
        else:
            rows = read_tail(topic, limit)
            out = [{"id": f"{r['partition']}:{r['offset']}", "ts": r["ts"], "key": r["key"], "row": flatten(r["value"])} for r in rows if r["value"] is not None]
    except Unavailable as e:
        return {**base, "available": False, "reason": str(e)}
    except Exception as e:
        return {**base, "available": False, "reason": f"Cannot read {topic}: {_short(e)}"}
    columns: list[str] = []
    for r in out[:5]:
        columns += [c for c in r["row"] if c not in columns]
    reading = live.serving() and not live.topics[key].caught_up        # an empty answer while still reading does not mean an empty topic
    return {**base, "available": True, "columns": columns[:20], "rows": out,
            "reason": "" if out else f"Still reading {topic}. Its records show here in a moment." if reading else f"{topic} holds no records yet."}


# =============================================================================================================================
# The live consumer: one long-lived consumer per pod keeps the topics as a materialised view in memory
# =============================================================================================================================
COMPACTED = ("silver_customers", "silver_policies", "gold_kpis", "gold_segments", "gold_minute")      # read from the beginning, one row per key
TAIL_START = {"silver_violations": 2000}                                  # every other topic: this many records before the end (default 200)
MAX_ROWS = 50_000                                                         # rows per compacted topic; the least recently updated go first
# What the values need of a silver row. Only these fields are kept in memory: a full row costs about 2.4 KB, these about 0.8 KB, so
# two silver topics at the limit stay near 80 MB instead of 500 MB and more (the pod has 768 MiB).
KEEP_FIELDS = {"silver_policies": ("policy_status", "premium_amount", "coverage_amount", "claim_count", "policy_type", "source_system", "change_type"),
               "silver_customers": ("age", "annual_income", "marital_status", "email_domain", "source_system", "change_type")}


def slim(tkey: str, val: Any) -> Any:
    keep = KEEP_FIELDS.get(tkey)
    return {k: val[k] for k in keep if k in val} if keep and isinstance(val, dict) else val
RECENT = 200                                                              # newest records per topic for the live table
VIEWER_IDLE_SECONDS = 600                                                 # the consumer stops when nobody watched for this long
VIOLATION_BUCKET = 5                                                      # seconds per bucket of the violation window
DELETE_TYPES = ("delete", "d")


def _is_delete(v: Any) -> bool:
    return isinstance(v, dict) and str(v.get("change_type") or "").lower() in DELETE_TYPES


class TopicState:
    def __init__(self, key: str):
        self.key = key
        self.exists = True
        self.rows: dict[str, Any] = {}
        self.recent: deque = deque(maxlen=RECENT)
        self.arrivals: deque = deque(maxlen=400)       # [second, count] of messages that arrived after the catch-up
        self.read = 0                                   # messages read since the consumer started (tombstones included)
        self.total = 0                                  # messages to read before the topic counts as caught up (an estimate for compacted topics)
        self.end: dict[int, int] = {}                   # partition -> end offset at the start, until the partition is read up to it
        self.caught_up = False


class Live:
    def __init__(self, factory: Callable[[], Any] | None = None, idle_seconds: float = VIEWER_IDLE_SECONDS, poll_seconds: float = 0.3):
        self.factory = factory or self._default_factory
        self.idle_seconds, self.poll_seconds = idle_seconds, poll_seconds
        self.lock = threading.RLock()
        self.thread: threading.Thread | None = None
        self.stop_event = threading.Event()
        self.last_viewer = 0.0
        self.state = "off"
        self.error: str | None = None
        self.starts = 0
        self.messages = 0
        self.version = 0                  # changes with every message and every sample: the stream sends when it moved
        self.data_version = 0             # changes with every message
        self.lag: int | None = None
        self.assigned = 0
        self.started_at = 0.0
        self._agg: tuple[int, float, Any] | None = None
        self.viol: deque = deque()        # [bucket start, {rule: n}]
        self.topics: dict[str, TopicState] = {}
        self._reset()

    @staticmethod
    def _default_factory():
        from confluent_kafka import Consumer
        cfg = client_config("datagen-analytics-live")
        cfg.update({"group.id": f"datagen-analytics-live-{uuid.uuid4().hex[:10]}", "enable.auto.commit": False, "auto.offset.reset": "earliest",
                    "enable.partition.eof": True})
        return Consumer(cfg)

    def _reset(self) -> None:
        with self.lock:
            self.topics = {k: TopicState(k) for k in TOPICS}
            self.viol.clear()
            self._agg = None
            self.lag, self.assigned, self.messages = None, 0, 0
            self.behind: dict[tuple[str, int], float] = {}      # partition -> since when it has unread records (cleared at its end)
            self.bump()

    def bump(self) -> None:
        self.version += 1

    # ---- lifecycle ----
    def touch(self) -> None:
        """A viewer is there: start the consumer if it does not run."""
        self.last_viewer = time.time()
        _follow_settings()
        if not settings.KAFKA_ENABLED:                 # switched off while a page is still open: nothing reads on
            self.stop_event.set()
            return
        with _start_lock:
            if self.thread is None or not self.thread.is_alive():
                self.stop_event.clear()
                self.state = "starting"
                self.thread = threading.Thread(target=self._run, name="analytics-live", daemon=True)
                self.thread.start()

    def stop(self, wait: float = 5.0) -> None:
        self.stop_event.set()
        t = self.thread
        if t is not None and t is not threading.current_thread():
            t.join(wait)

    def serving(self) -> bool:
        return self.thread is not None and self.thread.is_alive() and self.state in ("catching_up", "running") and not self.stop_event.is_set()

    # ---- the thread ----
    def _run(self) -> None:
        self._reset()
        self.starts += 1
        self.started_at = time.time()
        log.info("analytics_consumer_started", starts=self.starts)
        try:
            while not self.stop_event.is_set() and settings.KAFKA_ENABLED and time.time() - self.last_viewer < self.idle_seconds:
                try:
                    self._consume_loop()
                except Exception as e:
                    self.state, self.error = "error", _short(e)
                    log.warning("analytics_consumer_failed", error=self.error)
                    self.stop_event.wait(10)                      # the view is rebuilt from the beginning after an error
                    self._reset()
                    self.state = "starting"
        finally:
            self.state = "stopped" if self.state != "error" else "error"
            log.info("analytics_consumer_stopped", messages=self.messages)

    def _consume_loop(self) -> None:
        from confluent_kafka import TopicPartition
        c = self.factory()
        pos: dict[tuple[str, int], int] = {}
        pending = set(TOPICS)
        last_discover = last_lag = 0.0
        try:
            while not self.stop_event.is_set() and time.time() - self.last_viewer < self.idle_seconds:
                now = time.time()
                if pending and now - last_discover >= (0.0 if last_discover == 0 else 15.0):
                    last_discover = now
                    if self._discover(c, pending, pos):
                        c.assign([TopicPartition(t, p, o) for (t, p), o in pos.items()])
                        self.assigned = len(pos)
                    self._update_state()
                m = c.poll(self.poll_seconds)
                n = 0
                while m is not None and n < 2000:
                    if not m.error():
                        self.handle(m.topic(), m.partition(), m.offset(), max(m.timestamp()[1], 0) if m.timestamp() else 0, m.key(), m.value())
                        pos[(m.topic(), m.partition())] = m.offset() + 1
                    elif _at_end(m):
                        self.reached_end(m.topic(), m.partition())
                    n += 1
                    m = c.poll(0)
                if n:
                    self._update_state()
                if time.time() - last_lag >= 5.0 and pos:
                    # cached: the end offsets the consumer already knows from its own fetches. Asking the broker for each of the
                    # 30 partitions took about five seconds and ran after every batch, so the consumer read ten times too slowly.
                    lag = 0
                    for (t, p), o in pos.items():
                        try:
                            hi = c.get_watermark_offsets(TopicPartition(t, p), cached=True)[1]
                            if hi is not None and hi >= 0:
                                lag += max(hi - o, 0)
                        except Exception:
                            pass
                    self.lag = lag
                    self.bump()
                    last_lag = time.time()
        finally:
            try:
                c.close()
            except Exception:
                pass

    def _discover(self, c: Any, pending: set, pos: dict) -> bool:
        """Find the topics that exist and give each partition its start offset. Returns True when something was added."""
        from confluent_kafka import TopicPartition
        md = c.list_topics(timeout=5)
        added = False
        by_name = {topic_name(k): k for k in TOPICS}
        for name, key in by_name.items():
            if key not in pending:
                continue
            meta = md.topics.get(name)
            st = self.topics[key]
            if meta is None or meta.error is not None:
                st.exists, st.caught_up = False, True
                continue
            st.exists = True
            pending.discard(key)
            for part in meta.partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(name, part), timeout=5, cached=False)
                start = lo if key in COMPACTED else max(lo, hi - TAIL_START.get(key, RECENT))
                pos[(name, part)] = start
                if hi > start:
                    st.end[part] = hi
                    st.total += hi - start
                added = True
            st.caught_up = not st.end
        if added:
            self.bump()
        return added

    def _update_state(self) -> None:
        with self.lock:
            done = all(st.caught_up for st in self.topics.values())
            self.state = "running" if done else "catching_up"
            self.bump()

    def reached_end(self, topic: str, partition: int) -> None:
        """The consumer has read this partition to its end (also when the end is a transaction marker and not a record)."""
        tkey = next((k for k in TOPICS if topic_name(k) == topic), None)
        if tkey is None:
            return
        with self.lock:
            if self.behind.pop((topic, partition), None) is not None:
                self.data_version += 1           # "still reading" must leave the cached answer, also when no further record comes
            st = self.topics[tkey]
            if partition in st.end:
                del st.end[partition]
                st.caught_up = not st.end
                self.data_version += 1

    # ---- one message ----
    def handle(self, topic: str, partition: int, offset: int, ts_ms: int, key_b: bytes | None, value_b: bytes | None) -> None:
        tkey = next((k for k in TOPICS if topic_name(k) == topic), None)
        if tkey is None:
            return
        dk = decode(topic, key_b, True)
        key = json.dumps(dk, sort_keys=True) if isinstance(dk, (dict, list)) else str(dk)
        val = merge_key(dk, decode(topic, value_b))
        now = time.time()
        with self.lock:
            self.behind.setdefault((topic, partition), now)
            st = self.topics[tkey]
            st.read += 1
            self.messages += 1
            if tkey in COMPACTED:
                if val is None or _is_delete(val):
                    st.rows.pop(key, None)
                    val = None
                else:
                    st.rows.pop(key, None)
                    st.rows[key] = slim(tkey, val)
                    if len(st.rows) > MAX_ROWS:
                        st.rows.pop(next(iter(st.rows)))
            elif val is not None and _is_delete(val):
                val = None
            if val is not None:
                st.recent.append({"id": f"{partition}:{offset}", "ts": ts_ms, "key": key, "row": flatten(val)})
                if tkey == "silver_violations" and isinstance(val, dict) and val.get("rule"):
                    self._count_violation(str(val["rule"]), (ts_ms / 1000) if ts_ms else now, val.get("entity_id"), val.get("source_system"))
            if partition in st.end and offset >= st.end[partition] - 1:
                del st.end[partition]
                st.caught_up = not st.end
            elif st.caught_up:
                sec = int(now)
                if st.arrivals and st.arrivals[-1][0] == sec:
                    st.arrivals[-1][1] += 1
                else:
                    st.arrivals.append([sec, 1])
            self.data_version += 1
            self.bump()

    def _count_violation(self, rule: str, ts: float, entity: Any = None, source: Any = None) -> None:
        b = int(ts // VIOLATION_BUCKET) * VIOLATION_BUCKET
        if self.viol and self.viol[-1][0] == b:
            slot = self.viol[-1]
        elif self.viol and self.viol[-1][0] > b:                      # an older message: find its bucket or put it in front of a newer one
            slot = next((x for x in reversed(self.viol) if x[0] == b), None)
            if slot is None:
                slot = [b, {}, set(), {}]
                self.viol.append(slot)
                self.viol = deque(sorted(self.viol, key=lambda x: x[0]))
        else:
            slot = [b, {}, set(), {}]
            self.viol.append(slot)
        d = slot[1]
        d[rule] = d.get(rule, 0) + 1
        if entity is not None:
            slot[2].add((str(source), str(entity)))
        if source is not None:
            slot[3][str(source)] = slot[3].get(str(source), 0) + 1
        while self.viol and self.viol[0][0] < time.time() - MAX_MINUTES * 60 - VIOLATION_BUCKET:
            self.viol.popleft()

    # ---- reading the view ----
    def view_exists(self, key: str) -> None:
        if not self.topics[key].exists:
            raise Unavailable(f"The topic {topic_name(key)} does not exist yet.")

    def view(self, key: str) -> tuple[dict, bool]:
        """A copy of the current rows of a compacted topic and whether the consumer has read up to the end offsets of its start."""
        self.view_exists(key)
        with self.lock:
            st = self.topics[key]
            return dict(st.rows), st.caught_up

    def recent(self, key: str, limit: int) -> list[dict]:
        self.view_exists(key)
        with self.lock:
            return list(reversed(self.topics[key].recent))[:limit]

    def violation_detail(self, minutes: int, now: float) -> dict:
        """For the failed dashboard: rejected customers (distinct), per source, newest time and broken rules per minute in the window."""
        since = now - minutes * 60
        ents: set = set()
        by_src: dict[str, int] = {}
        per_min: dict[int, int] = {}
        newest = 0
        with self.lock:
            for slot in self.viol:
                b = slot[0]
                if b + VIOLATION_BUCKET <= since:
                    continue
                ents |= slot[2]
                for k, n in slot[3].items():
                    by_src[k] = by_src.get(k, 0) + n
                m = int(b // 60) * 60
                per_min[m] = per_min.get(m, 0) + sum(slot[1].values())
                newest = max(newest, b)
        return {"customers": len(ents), "by_source": [{"source_system": k, "n": n} for k, n in sorted(by_src.items())],
                "per_minute": [[t, per_min[t]] for t in sorted(per_min)], "newest": newest or None}

    def violation_counts(self, minutes: int, now: float) -> tuple[dict[str, int], int]:
        since = now - minutes * 60
        out: dict[str, int] = {}
        with self.lock:
            for b, d, *_ in self.viol:
                if b + VIOLATION_BUCKET > since:
                    for r, n in d.items():
                        out[r] = out.get(r, 0) + n
        return out, sum(out.values())

    def recent_rate(self, key: str, now: float, span: int = 10) -> float | None:
        st = self.topics[key]
        if not st.exists:
            return None
        if not st.caught_up:
            return 0.0
        with self.lock:
            n = sum(c for s, c in st.arrivals if s > now - span)
        return round(n / span, 2)

    def rate_series(self, minutes: int, now: float) -> list[dict] | None:
        """Events per second measured from the messages that arrived, one point per second (for windows up to 5 minutes)."""
        if not any(st.caught_up and st.exists for st in self.topics.values()):
            return None
        end = int(now)
        with self.lock:
            counts = {k: {s: c for s, c in st.arrivals if s > end - minutes * 60} for k, st in self.topics.items()}
        return [{"t": t, "rates": {k: (float(counts[k].get(t, 0)) if self.topics[k].exists and self.topics[k].caught_up else None) for k in TOPICS}}
                for t in range(end - minutes * 60 + 1, end + 1)]

    def aggregate(self, now: float) -> tuple[dict | None, list[str], bool]:
        """The business values from the rows in memory, recomputed at most once a second and only when a message came in.
        Returns (values or None, notes or [reason], partial)."""
        with self.lock:
            cached_ = self._agg
            if cached_ and (cached_[0] == self.data_version or now - cached_[1] < 1.0):
                return cached_[2]
            version = self.data_version
            sts = {k: self.topics[k] for k in ("silver_policies", "silver_customers", "gold_kpis", "gold_segments", "gold_minute")}
            pol = [v for v in sts["silver_policies"].rows.values() if isinstance(v, dict) and not _is_delete(v)]
            cus = [v for v in sts["silver_customers"].rows.values() if isinstance(v, dict) and not _is_delete(v)]
            gld = [v for v in sts["gold_kpis"].rows.values() if isinstance(v, dict) and v.get("source_system")]
            seg = [v for v in sts["gold_segments"].rows.values() if isinstance(v, dict)]
            mrows = [v for v in sts["gold_minute"].rows.values() if isinstance(v, dict)]
            # Behind: a partition that has delivered records for more than ten seconds without reaching its end. The lag number is
            # no measure for this: it counts up to the high watermark, which includes the records of Flink's open transactions,
            # and those are not readable before the next checkpoint commits them.
            mine = {topic_name(k) for k in (*sts, "silver_violations")}      # the topics these values are made of, not bronze or direct
            late = any(now - since > 10 for (t, _), since in self.behind.items() if t in mine)
            partial = not all(st.caught_up for st in sts.values()) or late
            notes = [f"{topic_name(k)} does not exist yet." for k, st in sts.items() if not st.exists]
            if late:
                notes.append("Still reading new records from the topics.")
            progress = self._progress_text()
        if not pol and not cus:
            why = (f"Catching up with the topics: {progress}." if partial else
                   "The silver topics hold no rows yet. They are filled by the Flink SQL statements; if Flink is not running, nothing shows here. " + " ".join(notes))
            result: tuple = (None, [why.strip()], partial)
        else:
            result = (compute_values(pol, cus, gld, seg, mrows), notes, partial)
        with self.lock:
            self._agg = (version, now, result)
        return result

    def stale(self) -> bool:
        a = self._agg
        return a is not None and a[0] != self.data_version

    def _progress_text(self) -> str:
        read = sum(min(st.read, st.total) for st in self.topics.values() if not st.caught_up)
        total = sum(st.total for st in self.topics.values() if not st.caught_up)
        return f"{fmt_n(read)} of {fmt_n(total)} records read"

    def info(self) -> dict:
        with self.lock:
            prog = {k: {"read": st.read, "total": st.total, "done": st.caught_up, "exists": st.exists} for k, st in self.topics.items()}
            caught = all(st.caught_up for st in self.topics.values())
        return {"state": self.state, "assigned": self.assigned, "caught_up": caught, "progress": prog, "progress_text": "" if caught else self._progress_text(),
                "starts": self.starts, "messages": self.messages, "error": self.error, "uptime": round(time.time() - self.started_at) if self.started_at else 0}


def fmt_n(n: int) -> str:
    return f"{int(n):,}"


live = Live()


# ---- Server-Sent Events ---------------------------------------------------------------------------------------------------------
STREAM_TICK = 1.0
SECTION_TOPICS = ("silver_customers", "silver_violations", "gold_minute")      # the three 10-row tables of the dashboard
KEEPALIVE_SECONDS = 15.0


def sse_event(seq: int, payload: dict, event: str = "state") -> str:
    """One event in the text/event-stream format. The data is one line of JSON."""
    return f"id: {seq}\nevent: {event}\ndata: {json.dumps(payload, separators=(',', ':'), default=str)}\n\n"


def sse_comment(text: str = "keepalive") -> str:
    return f": {text}\n\n"


def build_stream_payload(minutes: int, topic: str, vtopic: str, now: float | None = None) -> dict:
    """What the page needs for one redraw: the same structures the polling endpoints answer, plus the state of the consumer."""
    now = now if now is not None else time.time()
    sampler.touch()
    return {"pod": settings.POD_NAME, "pod_url": kube.pod_url(settings.POD_NAME), "ts": now, "minutes": minutes, "consumer": live.info(), "lag": live.lag,
            "overview": build_overview(minutes, now), "values": build_values(minutes, now), "table": build_topic(topic, 15), "vtable": build_topic(vtopic, 50),
            "sections": {k: build_topic(k, 10) for k in SECTION_TOPICS}}


async def stream_events(is_gone: Callable[[], Any], minutes: int, topic: str, vtopic: str, tick: float = STREAM_TICK, keepalive: float = KEEPALIVE_SECONDS):
    """The body of the event stream: an event when something changed (at most one a second), else a comment now and then."""
    seq, last_v, last_out = 0, -1, time.time()
    yield "retry: 3000\n\n"
    while not await is_gone():
        await run_in_threadpool(live.touch)
        v = live.version
        if v != last_v or live.stale():
            last_v = v
            seq += 1
            try:
                payload = await run_in_threadpool(build_stream_payload, minutes, topic, vtopic)
            except Exception as e:
                payload = {"pod": settings.POD_NAME, "overview": {"available": False, "reason": _short(e)}, "values": {"available": False, "reason": _short(e)},
                           "consumer": live.info(), "lag": live.lag}
            last_out = time.time()
            yield sse_event(seq, payload)
        elif time.time() - last_out >= keepalive:
            last_out = time.time()
            yield sse_comment()
        await asyncio.sleep(tick)


# =============================================================================================================================
# Endpoints
# =============================================================================================================================
@router.get("/api/analytics/stream")
async def analytics_stream(request: Request, minutes: int = 15, topic: str = "silver_customers", vtopic: str = "silver_policies"):
    """Server-Sent Events: the overview, the business values and the newest records, pushed when they change."""
    for k in (topic, vtopic):
        if k not in TOPICS:
            raise HTTPException(404, f"Unknown topic key. Use one of: {', '.join(TOPICS)}")
    minutes = max(1, min(int(minutes), MAX_MINUTES))
    if not settings.KAFKA_ENABLED:
        async def off():
            yield "retry: 60000\n\n"
            off_ = {"available": False, "reason": KAFKA_OFF, "minutes": minutes, **pod_info()}
            yield sse_event(1, {**pod_info(), "overview": off_, "values": off_, "consumer": live.info(), "lag": None})
            while not await request.is_disconnected():
                yield sse_comment()
                await asyncio.sleep(KEEPALIVE_SECONDS)
        return StreamingResponse(off(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
    return StreamingResponse(stream_events(request.is_disconnected, minutes, topic, vtopic), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@router.get("/api/analytics/overview")
async def analytics_overview(minutes: int = 15):
    minutes = max(1, min(int(minutes), MAX_MINUTES))
    if not settings.KAFKA_ENABLED:
        return JSONResponse({"available": False, "reason": KAFKA_OFF, "minutes": minutes, **pod_info()})
    try:
        await run_in_threadpool(sampler.touch)
        await run_in_threadpool(live.touch)
        return JSONResponse(await run_in_threadpool(build_overview, minutes))
    except Exception as e:
        reason = _short(e)
        log.warning("analytics_overview_failed", error=reason)
        return JSONResponse({"available": False, "reason": reason, "minutes": minutes, **pod_info()})


@router.get("/api/analytics/values")
async def analytics_values(minutes: int = 15):
    minutes = max(1, min(int(minutes), MAX_MINUTES))
    if not settings.KAFKA_ENABLED:
        return JSONResponse({"available": False, "reason": KAFKA_OFF, "minutes": minutes, **pod_info()})
    try:
        await run_in_threadpool(live.touch)
        return JSONResponse(await run_in_threadpool(build_values, minutes))
    except Exception as e:
        reason = _short(e)
        log.warning("analytics_values_failed", error=reason)
        return JSONResponse({"available": False, "reason": reason, "minutes": minutes, **pod_info()})


@router.get("/api/analytics/topic/{key}")
async def analytics_topic(key: str, limit: int = 15):
    if key not in TOPICS:
        raise HTTPException(404, f"Unknown topic key. Use one of: {', '.join(TOPICS)}")
    limit = max(1, min(int(limit), MAX_LIMIT))
    try:
        await run_in_threadpool(live.touch)
        return JSONResponse(await run_in_threadpool(build_topic, key, limit))
    except Exception as e:
        return JSONResponse({"available": False, "reason": _short(e), "key": key, "limit": limit, **pod_info()})
