import time

import pytest
from fastapi.testclient import TestClient

from app.api import app
from app.config import settings


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


def test_health_and_ui(client):
    assert client.get("/healthz").json()["status"] == "ok"
    assert client.get("/readyz").status_code == 200
    html = client.get("/").text
    assert "Validate pipeline" in html and "/static/app.js" in html
    assert client.get("/static/app.js").status_code == 200
    for page in ("/app-docs", "/api-docs", "/docs"):
        assert client.get(page).status_code == 200


def test_generate_preview_download_and_old_routes(client):
    body = {"locale": "en_US", "record_count": 25, "quality_rules": {"missing_emails": 50}}
    jid = client.post("/generate", json=body).json()["job_id"]
    for _ in range(50):
        st = client.get(f"/status/{jid}").json()
        if st["status"] == "completed":
            break
        time.sleep(0.1)
    assert st["status"] == "completed" and st["customers"] == 25 and st["governance"].get("missingmail", 0) > 0
    assert len(client.get(f"/preview/{jid}?limit=5").json()["customers"]) == 5
    assert client.get(f"/download/{jid}/customers").text.startswith("CustID,FirstName")
    assert client.get(f"/download/{jid}").headers["content-type"] == "application/zip"
    # sinks are disabled in the test settings: a readable message, not a 500
    for route in (f"/send/postgres/{jid}", f"/send-to-kafka/{jid}", f"/send-to-oracle/{jid}"):
        r = client.post(route)
        assert r.status_code == 200 and r.json()["success"] is False


def test_errors(client):
    assert client.get("/status/doesnotexist").status_code == 404
    assert client.post("/send/mysql/x").status_code == 404
    assert client.post("/generate", json={"record_count": 5}).status_code == 422
    assert client.post("/generate", json={"locale": "fr"}).status_code == 422
    assert client.get("/download/..%2f..%2fetc").status_code in (400, 404)


def test_targets_and_validate_do_not_crash_when_everything_is_off(client):
    t = client.get("/api/targets").json()
    assert all(not v["enabled"] for v in t["targets"].values())
    v = client.get("/api/validate?canary=false").json()
    assert v["ok"] is False and v["counts"]["pass"] == 0
    assert client.get("/api/validate?scope=misspelled&canary=false").status_code == 422
    assert client.get("/api/validate?scope=&canary=false").status_code == 422


def test_stream_requires_valid_enabled_sinks(client, monkeypatch):
    monkeypatch.setattr(settings, "ORACLE_ENABLED", False)
    assert client.post("/api/stream/run", json={"sinks": ["unknown"]}).status_code == 422
    assert client.post("/api/stream/run", json={"sinks": []}).status_code == 422
    response = client.post("/api/stream/run", json={"sinks": ["oracle"], "customers": 1})
    assert response.status_code == 200 and response.json()["ok"] is False


def _wait(client, jid):
    for _ in range(50):
        st = client.get(f"/status/{jid}").json()
        if st["status"] in ("completed", "failed"):
            return st
        time.sleep(0.1)
    return st


def test_status_carries_the_language_and_jobs_are_listed(client):
    jid = client.post("/generate", json={"locale": "de", "record_count": 10}).json()["job_id"]
    st = _wait(client, jid)
    # The page labels a job by its own language, also when it is opened later from the history.
    assert st["status"] == "completed" and st["locale"] == "de" and st["record_count"] == 10
    jobs = client.get("/api/jobs").json()
    assert jobs["keep_hours"] > 0 and jobs["jobs"][0]["job_id"] == jid and jobs["jobs"][0]["locale"] == "de"
    assert client.get("/api/jobs?limit=-5").status_code == 200


def test_age_range_must_be_ordered(client):
    r = client.post("/generate", json={"record_count": 10, "age_ranges": {"normal": {"min": 90, "max": 18}}})
    assert r.status_code == 422 and "lowest age" in r.text
    # the lowest possible age is a valid choice, it must not be mistaken for "not set"
    jid = client.post("/generate", json={"record_count": 10, "age_ranges": {"normal": {"min": 0, "max": 0}}}).json()["job_id"]
    assert _wait(client, jid)["status"] == "completed"


def test_preview_reads_only_what_it_returns(client, monkeypatch):
    from app import records
    jid = client.post("/generate", json={"record_count": 50}).json()["job_id"]
    _wait(client, jid)
    assert len(records.read_jsonl(settings.OUTPUT_DIR / jid / "customers.jsonl", 3)) == 3
    assert len(records.read_jsonl(settings.OUTPUT_DIR / jid / "customers.jsonl")) == 50
    assert len(client.get(f"/preview/{jid}?limit=1000").json()["policies"]) == 50      # capped at 100, the file has 50


def test_stream_round_rejects_requests_that_cannot_do_anything(client):
    assert client.post("/api/stream/run", json={"customers": 0, "updates": 0}).status_code == 422
    r = client.post("/api/stream/run", json={"customers": 0, "updates": 3, "sinks": ["kafka"]})
    assert r.status_code == 422 and "PostgreSQL" in r.json()["detail"]
    assert client.post("/api/stream/run", json={"customers": 5001}).status_code == 422
    assert client.post("/api/stream/run", json={"sinks": []}).status_code == 422
    # every sink is off in the test settings: the round answers and reports the failure, it does not crash
    r = client.post("/api/stream/run", json={"customers": 2, "updates": 0, "sinks": ["postgres"]}).json()
    assert r["ok"] is False and r["results"][0]["message"] == "postgres is switched off (see Connections)"


def test_history_endpoints_answer_without_a_database(client):
    from app import runlog
    runlog.clear()
    d = client.get("/api/runs?limit=-1").json()
    assert d["runs"] == [] or len(d["runs"]) == 1          # limit is clamped to at least 1; the buffer is this pod's memory
    assert d["source"] == "this pod's memory" and d["stats"]["customers"] is None
    rows = client.get("/api/rows?flagged=true&changed=true&limit=100000").json()
    assert rows["rows"] == [] and rows["enabled"] is False


def test_validation_catalog_explains_every_area(client):
    cat = client.get("/api/validate/catalog").json()
    assert [a["id"] for a in cat["areas"]] == ["postgres", "kafka", "schema_registry", "connect", "flink", "reconcile"]
    assert cat["canary_topic"] == settings.KAFKA_CANARY_TOPIC
    for area in cat["areas"]:
        assert area["label"] and area["about"] and area["checks"]
        assert all(c["title"] and c["why"] for c in area["checks"])
    from app import validation
    assert validation.explain("kafka.canary")[0] == "Round-trip message"
    assert validation.explain("topic.some.topic.name")[0] == "Topic health"
    # an unknown check still gets a title, so the page never shows an empty line
    assert validation.explain("something.new")[0]


def test_cli_prints_one_start_line_for_every_command(capsys):
    from app import cli, logs
    logs.setup()
    before = logs.lines()["last"]
    cli.start_line("schemas", "export")
    ev = [e for e in logs.lines(after=before)["lines"] if e["event"] == "cli_started"]
    assert len(ev) == 1 and ev[0]["fields"]["command"] == "schemas export"


def test_stream_round_reports_a_failing_target_and_keeps_the_others(monkeypatch):
    """A target that raises or refuses is reported with its reason; the other targets of the round still write."""
    from app import service
    from app.sinks.base import WriteResult

    class Boom:
        enabled = True
        def write(self, *a, **k):
            raise RuntimeError("could not connect to server: password=secret123")

    class Fine:
        enabled = True
        def write(self, c, p, locale):
            return WriteResult("kafka", True, len(c), len(p), "ok")

    monkeypatch.setattr(service, "get_sink", lambda name, **k: Boom() if name == "postgres" else Fine())
    out = service.stream_round("ui", ["postgres", "kafka"], 3, 0)
    by = {r["sink"]: r for r in out["results"]}
    assert out["ok"] is False
    assert by["postgres"]["ok"] is False and "could not connect" in by["postgres"]["message"]
    assert "secret123" not in by["postgres"]["message"]
    assert by["kafka"]["ok"] is True and by["kafka"]["customers"] == 3


def test_verify_reports_a_json_message_on_an_avro_send(monkeypatch):
    from app.sinks import kafka as k

    class Msg:
        def __init__(s, v, key): s._v, s._k = v, key
        def value(s): return s._v
        def key(s): return s._k
        def error(s): return None

    class FakeConsumer:
        def __init__(s, cfg): s.m = [Msg(b'{"CustID": 1}', b"1")]
        def list_topics(s, t, timeout=0):
            class P: partitions = {0: None}
            class M: topics = {t: P()}
            return M()
        def get_watermark_offsets(s, tp, timeout=0, cached=False): return (0, 1)
        def assign(s, tps): pass
        def poll(s, t):
            return s.m.pop(0) if s.m else None
        def close(s): pass

    monkeypatch.setattr(k, "Consumer", FakeConsumer)
    monkeypatch.setattr(k, "client_config", lambda *a, **kw: {})
    monkeypatch.setattr(k, "schema_registry_client", lambda *a, **kw: object())
    monkeypatch.setattr(k.settings, "KAFKA_SCHEMA_REGISTRY_URL", "http://x:8081", raising=False)
    monkeypatch.setattr(k.settings, "KAFKA_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    sink = k.KafkaSink(message_format="avro")
    out = sink.verify_sent("t", "customers", [{"CustID": 1}], "CustID", k.CUSTOMER_SCHEMA["fields"])
    assert out["ok"] is False and any("JSON message" in p for p in out["problems"])


# ---- every sink on its own, in pairs and all together: one failing target never stops or hides the others -------------------------
import itertools


@pytest.mark.parametrize("combo", [c for r in (1, 2, 3) for c in itertools.combinations(["postgres", "kafka", "oracle"], r)])
@pytest.mark.parametrize("broken", [None, "postgres", "kafka", "oracle"])
def test_stream_round_sinks_are_independent(monkeypatch, combo, broken):
    from app import service
    from app.sinks.base import WriteResult

    class Fake:
        enabled = True
        def __init__(self, name): self.name = name
        def write(self, c, p, loc):
            if self.name == broken:
                raise RuntimeError(f"{self.name} down")
            return WriteResult(self.name, True, customers=len(c), policies=len(p))
        def apply_updates(self, m): return 0
        def trim(self, n): return 0

    monkeypatch.setattr(service, "get_sink", lambda name, **kw: Fake(name))
    monkeypatch.setattr(service, "PostgresSink", lambda: Fake("postgres-log"))
    out = service.stream_round("test", list(combo), customers=3, updates=0)
    by = {r["sink"] if "sink" in r else r.get("name"): r for r in out["results"]}
    assert len(out["results"]) == len(combo)                       # every chosen sink answered, none was skipped
    failed = [r for r in out["results"] if not r["ok"]]
    assert bool(failed) == (broken in combo)                         # only the broken one fails
    assert out["ok"] == (broken not in combo)


def test_cdc_endpoint_without_postgres_is_a_clean_answer(monkeypatch):
    """/api/cdc is read only and never fails the page: without PostgreSQL it says so."""
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    r = TestClient(app).get("/api/cdc")
    assert r.status_code == 200 and r.json() == {"enabled": False, "error": None}
