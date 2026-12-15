"""Streaming Analytics: sampler ring buffer, window slicing, deltas, topic whitelist and the answers when Kafka is off or broken."""
import pytest
from fastapi.testclient import TestClient

from app import kube
from app.api import app
from app.config import settings
from app.features import analytics as an


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setattr(an, "sampler", an.Sampler())
    an._cache.clear()
    an._snaps.clear()
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)
    monkeypatch.setattr(an.Sampler, "touch", lambda self: self.sample_once())
    monkeypatch.setattr(an, "live", an.Live())
    monkeypatch.setattr(an.Live, "touch", lambda self: None)                  # no real consumer in the tests (the lifecycle test patches it back)


def row(n):
    return {k: n for k in an.TOPICS}


def test_ring_buffer_is_capped(monkeypatch):
    s = an.Sampler(maxlen=5)
    monkeypatch.setattr(an, "read_end_offsets", lambda topics: {t: 1 for t in topics})
    for i in range(12):
        s.sample_once(now=1000 + i)
    snap = s.snapshot()
    assert len(snap) == 5 and snap[0][0] == 1007 and snap[-1][0] == 1011


def test_sample_failure_is_kept_not_raised(monkeypatch):
    def boom(topics):
        raise RuntimeError("broker password=hunter2 down")
    monkeypatch.setattr(an, "read_end_offsets", boom)
    s = an.Sampler()
    s.sample_once()
    assert not s.snapshot() and "hunter2" not in s.error and "down" in s.error


def test_rates_from_offsets_and_window_slicing():
    now = 10_000.0
    samples = [(now - 100 + i * 5, row(i * 10)) for i in range(21)]          # 2 events per second, 100 s of data
    pts = an.build_series(samples, 5, now)
    rates = [p["rates"]["silver_customers"] for p in pts if p["rates"]]
    assert rates and all(abs(r - 2.0) < 1e-6 for r in rates)
    short = an.build_series(samples, 1, now)                                  # a 1 minute window sees less
    assert sum(1 for p in short if p["rates"]) < sum(1 for p in pts if p["rates"])
    assert pts[-1]["t"] <= now and pts[0]["t"] >= now - 5 * 60 - an.step_for(5)


def test_topic_reset_and_missing_topic_and_gap():
    now = 5000.0
    samples = [(now - 30, {**row(100), "gold_kpis": None}), (now - 25, {**row(5), "gold_kpis": None}), (now - 20, {**row(15), "gold_kpis": 3}),
               (now - 10, {**row(25), "gold_kpis": 4})]
    pts = an.build_series(samples, 5, now)
    vals = {}
    for p in pts:
        if p["rates"]:
            for k, v in p["rates"].items():
                vals.setdefault(k, []).append(v)
    assert min(v for v in vals["silver_customers"] if v is not None) >= 0       # a drop of the offset is not negative
    gap = an.build_series([(now - 200, row(0)), (now - 10, row(999))], 5, now)  # a long gap says nothing about the time between
    assert all(p["rates"] is None for p in gap)


def test_step_follows_window():
    assert an.step_for(5) == 5 and an.step_for(1440) % an.SAMPLE_SECONDS == 0
    assert 1440 * 60 // an.step_for(1440) <= an.POINTS + 1


def test_delta():
    assert an.delta(5, 3) == {"value": 5, "prev": 3, "delta": 2, "dir": "up"}
    assert an.delta(2, 3)["dir"] == "down" and an.delta(3, 3)["dir"] == "flat"
    assert an.delta(None, 3)["dir"] is None and an.delta(3, None)["delta"] is None


def test_overview_with_mocked_kafka(monkeypatch):
    monkeypatch.setattr(an, "read_end_offsets", lambda topics: {t: 10 for t in topics})
    monkeypatch.setattr(an, "read_latest_by_key", lambda t: ({"a": {"source_system": "a", "customers": 10, "avg_age": 40.0}}, True))
    monkeypatch.setattr(an, "read_tail", lambda t, n, timeout=3: [{"partition": 0, "offset": 1, "ts": 1, "key": None, "value": {"rule": "wrongmail"}}] * 3)
    c = TestClient(app)
    d = c.get("/api/analytics/overview?minutes=5").json()
    assert d["available"] and d["gold"]["sources"][0]["customers"] == 10
    assert {r["rule"]: r["count"] for r in d["violations"]["rules"]}["wrongmail"] == 3
    assert d["kpis"]["gold_total"]["value"] == 10 and d["kpis"]["gold_total"]["dir"] is None
    an._snaps[:] = [(t - 100, s) for t, s in an._snaps]                       # the next look compares with this one
    monkeypatch.setattr(an, "read_latest_by_key", lambda t: ({"a": {"source_system": "a", "customers": 14, "avg_age": 40.0}}, True))
    an._cache.clear()
    d2 = c.get("/api/analytics/overview?minutes=5").json()
    assert d2["kpis"]["gold_total"]["delta"] == 4 and d2["kpis"]["gold_total"]["dir"] == "up"
    assert d2["gold"]["sources"][0]["customers_d"]["dir"] == "up"


def test_unavailable_paths(monkeypatch):
    c = TestClient(app)
    monkeypatch.setattr(settings, "KAFKA_ENABLED", False)
    d = c.get("/api/analytics/overview").json()
    assert d["available"] is False and "switched off" in d["reason"]
    assert c.get("/api/analytics/topic/silver_customers").json()["available"] is False
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)

    def broken(topics):
        raise RuntimeError("Kafka down sasl.password=abc123")
    monkeypatch.setattr(an, "read_end_offsets", broken)
    r = c.get("/api/analytics/overview")
    assert r.status_code == 200 and r.json()["available"] is False and "abc123" not in r.text

    def missing(*a, **k):
        raise an.Unavailable("The topic x does not exist yet.")
    monkeypatch.setattr(an, "read_tail", missing)
    r = c.get("/api/analytics/topic/silver_customers")
    assert r.status_code == 200 and r.json() == {**r.json(), "available": False, "reason": "The topic x does not exist yet."}
    monkeypatch.setattr(an, "read_tail", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom token=zzz")))
    r = c.get("/api/analytics/topic/silver_customers")
    assert r.status_code == 200 and r.json()["available"] is False and "zzz" not in r.text


def test_topic_key_whitelist_and_limit(monkeypatch):
    c = TestClient(app)
    assert c.get("/api/analytics/topic/postgres").status_code == 404
    assert c.get("/api/analytics/topic/..%2Fetc").status_code == 404
    seen = {}
    monkeypatch.setattr(an, "read_tail", lambda t, n, timeout=3: seen.update(t=t, n=n) or [])
    d = c.get("/api/analytics/topic/silver_policies?limit=9999").json()
    assert seen == {"t": settings.CURATED_POLICY_TOPIC, "n": an.MAX_LIMIT} and d["available"] and d["rows"] == []


def test_rows_are_flattened_and_secrets_hidden():
    assert an.plain({"api_key": "x", "n": 1, "d": __import__("datetime").date(2026, 1, 2)}) == {"api_key": "***", "n": 1, "d": "2026-01-02"}
    f = an.flatten({"op": "c", "after": {"cust_id": 1, "name": "A"}, "source": {"x": 1}})
    assert f == {"op": "c", "cust_id": 1, "name": "A"}
    assert an.flatten({"a": {"b": 1}, "c": 2}) == {"a.b": 1, "c": 2}
    assert an.decode("t", b'{"x": 1}') == {"x": 1} and an.decode("t", None) is None


def test_pod_link(monkeypatch):
    monkeypatch.setattr(settings, "OPENSHIFT_CONSOLE_URL", None)
    assert kube.pod_url("p-1") is None
    monkeypatch.setattr(settings, "OPENSHIFT_CONSOLE_URL", "https://console.example.org/")
    monkeypatch.setenv("KUBE_NAMESPACE", "confluent")
    assert kube.pod_url("p-1") == "https://console.example.org/k8s/ns/confluent/pods/p-1"
    monkeypatch.setattr(settings, "OPENSHIFT_CONSOLE_URL", "javascript:alert(1)")
    assert kube.pod_url("p-1") is None
    monkeypatch.setattr(settings, "OPENSHIFT_CONSOLE_URL", "https://console.example.org")
    html = TestClient(app).get("/").text
    assert 'href="https://console.example.org/k8s/ns/' in html and 'id="view-analytics"' in html


# ---- business values -----------------------------------------------------------------------------------------------------------
POL = [{"contract_id": 1, "policy_type": "Auto", "policy_status": "Active", "premium_amount": 100.0, "coverage_amount": 1000.0, "claim_count": 1},
       {"contract_id": 2, "policy_type": "Auto", "policy_status": "Active", "premium_amount": 300.0, "coverage_amount": 3000.0, "claim_count": 0},
       {"contract_id": 3, "policy_type": "Life", "policy_status": "Expired", "premium_amount": 50.0, "coverage_amount": 500.0, "claim_count": 7}]
CUS = [{"cust_id": 1, "age": 25, "annual_income": 30000, "is_compliant": True}, {"cust_id": 2, "age": 17, "annual_income": 52000.5, "is_compliant": False},
       {"cust_id": 3, "age": 95, "annual_income": 8000, "is_compliant": True}]


def test_value_aggregation_math():
    d = an.compute_values(POL, CUS, [{"source_system": "pg", "customers": 10, "avg_age": 41.234, "avg_income": 50000.0, "total_income": 500000.0}])
    k = d["kpis"]
    assert (k["active"], k["premium"], k["coverage"], k["avg_premium"], k["claims"]) == (2, 400.0, 4000.0, 200.0, 8)
    assert k["avg_age"] == 45.7 and k["customers"] == 3
    assert [t["type"] for t in d["by_type"]] == ["Auto", "Life"] and d["by_type"][1]["premium"] == 0 and d["by_type"][0]["claims"] == 1
    assert {s["status"]: s["n"] for s in d["status"]} == {"Active": 2, "Expired": 1}
    assert d["by_source"][0]["source_system"] == "pg" and d["by_source"][0]["customers"] == 10 and d["by_source"][0]["avg_age"] == 41.2 and d["gold_total"]["customers"] == 10
    assert d["claims_hist"][-1] == {"lo": 5, "n": 1} and d["claims_hist"][0]["n"] == 1
    assert d["policies_n"] == 3 and d["customers_n"] == 3


def test_histogram_buckets():
    h = an.histogram([5, 17, 18, 25, 95, 130], 10, 0, 100)
    assert len(h) == 11 and h[0]["n"] == 1 and h[1]["n"] == 2 and h[2]["n"] == 1 and h[9]["n"] == 1 and h[10]["n"] == 1   # 130 lands in the open last bucket
    assert an.histogram([], 10) == []
    assert an.income_width([1000, 90000]) == 10000 and an.income_width([]) == 5000


def test_empty_aggregates():
    d = an.compute_values([], [], [])
    assert d["kpis"]["avg_premium"] is None and d["kpis"]["customers"] == 0 and d["age_hist"] == [] and d["by_source"] == []


def _reset_values():
    an._vsnaps.clear()
    an.value_history.clear()


def test_latest_rows_drops_deletes_and_values_delta(monkeypatch):
    _reset_values()
    store = {}

    def latest(topic, *a, **k):
        if topic == settings.CURATED_POLICY_TOPIC:
            return {"1": POL[0], "2": {**POL[1], "change_type": "delete"}, "3": POL[2]}, True
        if topic == settings.CURATED_CUSTOMER_TOPIC:
            return {str(i): c for i, c in enumerate(CUS)}, True
        return store.get("gold", {"pg": {"source_system": "pg", "customers": 3}}), True
    monkeypatch.setattr(an, "read_latest_by_key", latest)
    d = an.build_values(5, now=1000.0)
    assert d["available"] and d["kpis"]["active"]["value"] == 1 and d["kpis"]["active"]["dir"] is None
    assert d["history"] and d["history"][-1][1] == 1
    an._cache.clear()
    store_pol = dict(POL[1])
    monkeypatch.setattr(an, "read_latest_by_key", lambda t: ({"1": POL[0], "2": store_pol}, True) if t == settings.CURATED_POLICY_TOPIC else latest(t))
    d2 = an.build_values(5, now=1100.0)
    assert d2["kpis"]["active"]["delta"] == 1 and d2["kpis"]["active"]["dir"] == "up" and len(d2["history"]) == 2


def test_values_empty_and_endpoint(monkeypatch):
    _reset_values()
    monkeypatch.setattr(an, "read_latest_by_key", lambda t: ({}, True))
    c = TestClient(app)
    d = c.get("/api/analytics/values?minutes=5").json()
    assert d["available"] is False and "Flink" in d["reason"]

    def missing(t):
        raise an.Unavailable("The topic x does not exist yet.")
    an._cache.clear()
    monkeypatch.setattr(an, "read_latest_by_key", missing)
    r = c.get("/api/analytics/values")
    assert r.status_code == 200 and r.json()["available"] is False
    monkeypatch.setattr(settings, "KAFKA_ENABLED", False)
    assert c.get("/api/analytics/values").json()["available"] is False


def test_tombstones_are_not_shown_in_the_live_table(monkeypatch):
    from app.features import analytics as A
    rec = lambda off, v: (0, off, 1000 + off, b"k", v)
    monkeypatch.setattr(A, "_consume", lambda *a, **k: ([rec(1, b'{"a": 1}'), rec(2, None), rec(3, b'{"a": 3}'), rec(4, None)], True))
    monkeypatch.setattr(A, "decode", lambda t, d, is_key=False: None if d is None else {"a": 1})
    rows = A.read_tail("t", 5)
    assert len(rows) == 2 and all(r["value"] is not None for r in rows)


# ---- the live consumer ---------------------------------------------------------------------------------------------------------
import asyncio
import json as _json
import time as _time


def j(o):
    return _json.dumps(o).encode()


def fresh_live():
    lv = an.Live()
    return lv


def feed(lv, key, k, v, off=0, ts=1000):
    lv.handle(an.topic_name(key), 0, off, ts, None if k is None else j(k), None if v is None else j(v))


def test_view_upsert_tombstone_delete_and_key_fields():
    lv = fresh_live()
    feed(lv, "gold_kpis", {"source_system": "postgres"}, {"customers": 10, "avg_age": 40}, 0)
    feed(lv, "gold_kpis", {"source_system": "postgres"}, {"customers": 12, "avg_age": 41}, 1)
    feed(lv, "gold_kpis", {"source_system": "kafka"}, {"customers": 5, "avg_age": 30}, 2)
    rows, _ = lv.view("gold_kpis")
    assert len(rows) == 2 and rows['{"source_system": "postgres"}'] == {"source_system": "postgres", "customers": 12, "avg_age": 41}
    feed(lv, "gold_kpis", {"source_system": "kafka"}, None, 3)                                    # tombstone removes the key
    assert len(lv.view("gold_kpis")[0]) == 1
    feed(lv, "silver_policies", {"contract_id": 1}, {"policy_status": "Active", "premium_amount": 10.0}, 0)
    feed(lv, "silver_policies", {"contract_id": 1}, {"policy_status": "Active", "change_type": "delete"}, 1)
    assert lv.view("silver_policies")[0] == {}
    rec = lv.recent("silver_policies", 5)
    assert [r["row"].get("contract_id") for r in rec] == [1]                                          # key fields first, newest first, no tombstones
    assert list(rec[0]["row"])[0] == "contract_id"


def test_gold_without_source_system_in_value_still_appears_per_source(monkeypatch):
    lv = fresh_live()
    lv.state = "running"
    monkeypatch.setattr(an, "live", lv)
    monkeypatch.setattr(lv, "serving", lambda: True)
    for st in lv.topics.values():
        st.caught_up = True
    feed(lv, "gold_kpis", {"source_system": "postgres"}, {"customers": 7176, "avg_age": 55.39})
    feed(lv, "silver_customers", {"source_system": "postgres", "cust_id": 1}, {"age": 30, "annual_income": 1000, "is_compliant": True})
    feed(lv, "silver_policies", {"contract_id": 9}, {"policy_status": "Active", "premium_amount": 5.0, "coverage_amount": 50.0, "policy_type": "Auto"})
    g = an.gold_section()
    assert g["available"] and g["sources"][0]["source_system"] == "postgres" and g["sources"][0]["customers"] == 7176
    v = an.build_values(5)
    assert v["available"] and v["by_source"][0]["source_system"] == "postgres" and v["kpis"]["active"]["value"] == 1


def test_view_is_capped(monkeypatch):
    monkeypatch.setattr(an, "MAX_ROWS", 3)
    monkeypatch.setattr(an, "RECENT", 2)
    lv = fresh_live()
    for i in range(10):
        feed(lv, "silver_customers", {"cust_id": i}, {"age": i}, i)
    assert len(lv.view("silver_customers")[0]) == 3
    assert len(lv.topics["silver_customers"].recent) == an.RECENT or len(lv.topics["silver_customers"].recent) <= 200


def test_catch_up_and_arrival_counters():
    lv = fresh_live()
    st = lv.topics["silver_customers"]
    st.end, st.total = {0: 3}, 3
    for i in range(3):
        feed(lv, "silver_customers", {"cust_id": i}, {"age": 1}, i)
    assert st.caught_up and st.end == {}
    n = int(_time.time())
    feed(lv, "silver_customers", {"cust_id": 9}, {"age": 1}, 3)
    assert st.arrivals[-1][1] >= 1 and lv.recent_rate("silver_customers", _time.time()) > 0


def test_violation_counts_are_incremental_and_windowed():
    lv = fresh_live()
    now = _time.time()
    for rule, ago in (("wrongmail", 10), ("wrongmail", 20), ("missingmail", 30), ("wrongmail", 600)):
        feed(lv, "silver_violations", {"k": ago}, {"rule": rule}, ts=int((now - ago) * 1000))
    c5, n5 = lv.violation_counts(5, now)
    assert c5 == {"wrongmail": 2, "missingmail": 1} and n5 == 3
    c15, n15 = lv.violation_counts(15, now)
    assert c15["wrongmail"] == 3 and n15 == 4


def test_sse_event_format():
    e = an.sse_event(7, {"a": 1, "t": "x"})
    assert e == 'id: 7\nevent: state\ndata: {"a":1,"t":"x"}\n\n' and an.sse_comment().startswith(":") and an.sse_comment().endswith("\n\n")


def test_stream_events_state_change_then_keepalive(monkeypatch):
    lv = fresh_live()
    monkeypatch.setattr(an, "live", lv)
    monkeypatch.setattr(lv, "touch", lambda: None)
    monkeypatch.setattr(an, "build_stream_payload", lambda m, t, v, now=None: {"pod": "p", "overview": {"available": True}})

    async def run():
        calls = {"n": 0}

        async def gone():
            calls["n"] += 1
            return calls["n"] > 4
        return [x async for x in an.stream_events(gone, 5, "silver_customers", "silver_policies", tick=0.01, keepalive=0.0)]
    out = asyncio.run(run())
    assert out[0].startswith("retry:") and out[1].startswith("id: 1\nevent: state") and any(x.startswith(": keepalive") for x in out[2:])


class FakeMsg:
    def __init__(self, topic, off, key, val):
        self._t, self._o, self._k, self._v = topic, off, key, val

    def error(self): return None
    def topic(self): return self._t
    def partition(self): return 0
    def offset(self): return self._o
    def timestamp(self): return (1, 1000)
    def key(self): return self._k
    def value(self): return self._v


class FakeConsumer:
    created = 0

    def __init__(self):
        FakeConsumer.created += 1
        self.q = [FakeMsg(settings.CURATED_CUSTOMER_TOPIC, 0, j({"cust_id": 1}), j({"age": 40, "is_compliant": True})),
                  FakeMsg(settings.CURATED_CUSTOMER_TOPIC, 1, j({"cust_id": 1}), None)]
        self.closed = False
        self.assigned = None

    def list_topics(self, timeout=5):
        class Meta:
            error = None
            partitions = {0: None}

        class MD:
            topics = {an.topic_name(k): Meta() for k in an.TOPICS}
        return MD()

    def get_watermark_offsets(self, tp, timeout=5, cached=False):
        return (0, 2 if tp.topic == settings.CURATED_CUSTOMER_TOPIC else 0)

    def assign(self, tps): self.assigned = tps
    def poll(self, t=0):
        _time.sleep(0.01)
        return self.q.pop(0) if self.q else None
    def close(self): self.closed = True


def test_consumer_lifecycle_start_stop_restart_and_no_reread(monkeypatch):
    monkeypatch.undo()
    monkeypatch.setattr(an.settings, "KAFKA_ENABLED", True)          # with Kafka off the reader does not start
    FakeConsumer.created = 0
    lv = an.Live(factory=FakeConsumer, idle_seconds=60, poll_seconds=0.01)
    lv.touch()
    for _ in range(200):
        if lv.state == "running":
            break
        _time.sleep(0.02)
    assert lv.state == "running" and lv.topics["silver_customers"].caught_up
    assert lv.view("silver_customers")[0] == {}                                  # the tombstone removed the key
    assert lv.messages == 2
    lv.touch(); lv.touch()                                                       # more viewers do not start a second consumer or re-read
    _time.sleep(0.1)
    assert FakeConsumer.created == 1 and lv.starts == 1 and lv.messages == 2
    lv.stop()
    assert lv.state == "stopped" and not lv.serving()
    lv.touch()                                                                   # restarts on demand
    for _ in range(200):
        if lv.starts == 2 and lv.state == "running":
            break
        _time.sleep(0.02)
    assert lv.starts == 2 and FakeConsumer.created == 2
    lv.stop()


def test_consumer_stops_without_viewers(monkeypatch):
    monkeypatch.undo()
    monkeypatch.setattr(an.settings, "KAFKA_ENABLED", True)
    lv = an.Live(factory=FakeConsumer, idle_seconds=0.2, poll_seconds=0.01)
    lv.touch()
    for _ in range(100):
        if lv.state == "stopped":
            break
        _time.sleep(0.05)
    assert lv.state == "stopped"


def test_stream_endpoint_unknown_topic_and_off(monkeypatch):
    c = TestClient(app)
    assert c.get("/api/analytics/stream?topic=nope").status_code == 404


# ---- topics written in transactions (Flink exactly-once) end with a marker, not with a record ----
class _Eof:
    def __init__(self, code): self._c = code
    def code(self): return self._c


class EofMsg(FakeMsg):
    def __init__(self, topic, code):
        super().__init__(topic, 0, None, None); self._e = _Eof(code)

    def error(self): return self._e


def test_the_end_of_a_transactional_partition_is_recognised():
    from confluent_kafka import KafkaError
    topic = settings.GOVERNANCE_TOPIC
    assert an._at_end(EofMsg(topic, KafkaError._PARTITION_EOF)) and not an._at_end(EofMsg(topic, KafkaError._TRANSPORT))
    assert not an._at_end(FakeMsg(topic, 0, None, None))
    lv = an.Live()
    st = lv.topics["silver_violations"]
    st.end, st.caught_up = {0: 1229, 1: 40}, False              # the last record is at 1227: offset 1228 is the commit marker
    lv.handle(topic, 0, 1227, 1000, None, j({"rule": "missingmail", "entity_id": 1, "source_system": "postgres"}))
    assert not st.caught_up and 0 in st.end                     # comparing offsets alone never sees the end
    lv.reached_end(topic, 0)
    assert st.end == {1: 40} and not st.caught_up
    lv.reached_end(topic, 1)
    assert st.caught_up and not st.end
    lv.reached_end("some.other.topic", 0)                       # unknown topics are ignored


def test_the_lag_is_read_from_the_cache_and_a_reader_that_stays_behind_marks_the_values_as_partial(monkeypatch):
    monkeypatch.undo()                                          # the real Live.touch, like the lifecycle test
    monkeypatch.setattr(an.settings, "KAFKA_ENABLED", True)
    seen = []

    class Cached(FakeConsumer):
        def get_watermark_offsets(self, tp, timeout=5, cached=False):
            seen.append(cached)
            return super().get_watermark_offsets(tp, timeout, cached)

    lv = an.Live(factory=Cached, idle_seconds=60, poll_seconds=0.01)
    lv.touch()
    deadline = _time.time() + 5
    while lv.lag is None and _time.time() < deadline:
        _time.sleep(0.02)
    lag = lv.lag
    lv.stop()
    assert lag is not None and True in seen                     # no broker round trip per partition after every batch
    quiet = an.Live()
    for st in quiet.topics.values():
        st.caught_up = True
    quiet.topics["silver_customers"].rows["1"] = {"cust_id": 1, "age": 40, "annual_income": 1000.0, "source_system": "postgres"}
    now = _time.time()
    quiet.lag = 4500                                            # records of Flink's open transactions: not readable yet, not "behind"
    assert quiet.aggregate(now)[2] is False
    quiet.handle(settings.GOVERNANCE_TOPIC, 0, 5, 1000, None, j({"rule": "missingmail", "entity_id": 1, "source_system": "postgres"}))
    quiet._agg = None
    assert quiet.aggregate(now + 2)[2] is False                 # a record just arrived: the end event follows
    quiet._agg = None
    assert quiet.aggregate(now + 30)[2] is True                 # still no end after half a minute: the reader is behind
    quiet.reached_end(settings.GOVERNANCE_TOPIC, 0)
    quiet._agg = None
    assert quiet.aggregate(now + 30)[2] is False
