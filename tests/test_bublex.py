"""Logging, redaction, Schema Registry versions, the shape test and the rules both checks share."""
import pytest
import structlog
from fastapi.testclient import TestClient

from app import logs, probe, schemas, service, validation
from app.api import app
from app.config import settings
from app.redact import mask_url, scrub
from app.sinks.kafka import CUSTOMER_SCHEMA


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


def test_credentials_are_masked_in_urls_and_texts():
    assert mask_url("https://user:s3cret@connect:8083/x") == "https://user:***@connect:8083/x"
    assert mask_url("http://token@host/") == "http://***@host/"
    assert mask_url("http://host:8083") == "http://host:8083"
    text = scrub("HTTPError for url: http://u:pw@h/ password=abc sasl.password: 'x y' host=a")
    assert "pw@" not in text and "abc" not in text and "x y" not in text and "host=a" in text


def test_a_probe_never_shows_a_password_from_a_url():
    p = probe.Probe("connect", "Kafka Connect", "https://user:s3cret@connect:8083")
    assert "s3cret" not in p.result()["target"]
    assert "s3cret" not in probe._first_line(Exception("401 for url: https://user:s3cret@connect:8083/connectors"))


def test_log_lines_are_kept_scrubbed_and_filtered(client):
    logs.setup()
    log = structlog.get_logger()
    log.info("unit_test_line", password="hunter2", url="http://u:pw@h/x", note="fine")
    log.debug("unit_test_debug")                       # below the level: not kept
    kept = logs.lines(q="unit_test")["lines"]
    line = next(e for e in kept if e["event"] == "unit_test_line")
    assert line["fields"] == {"password": "***", "url": "http://u:***@h/x", "note": "fine"}
    assert not any(e["event"] == "unit_test_debug" for e in kept)
    assert logs.lines(min_level="ERROR", q="unit_test")["lines"] == []

    r = client.get("/api/logs?q=unit_test_line")
    assert r.status_code == 200 and r.json()["lines"][-1]["event"] == "unit_test_line"
    assert client.put("/api/logs/level", json={"level": "LOUD"}).status_code == 422
    try:
        assert client.put("/api/logs/level", json={"level": "DEBUG"}).json()["level"] == "DEBUG"
        log.debug("unit_test_debug")
        assert any(e["event"] == "unit_test_debug" for e in logs.lines(q="unit_test")["lines"])
    finally:
        logs.set_level("INFO")


def test_every_answer_has_a_request_id_and_a_refusal_is_logged_with_it(client):
    r = client.post("/api/stream/run", json={"customers": 0, "updates": 0}, headers={"X-Request-ID": "test-rid-1"})
    assert r.status_code == 422 and r.headers["X-Request-ID"] == "test-rid-1"
    line = logs.lines(rid="test-rid-1")["lines"][-1]
    assert line["event"] == "request" and line["level"] == "WARNING" and "Nothing to do" in line["fields"]["detail"]
    assert client.get("/healthz").headers["X-Request-ID"]


def test_schema_fields_and_what_a_version_changed():
    v1 = schemas.fields_of(CUSTOMER_SCHEMA)
    assert [f["name"] for f in v1][:2] == ["CustID", "FirstName"]
    assert next(f for f in v1 if f["name"] == "EmailAddress")["nullable"] is True
    assert next(f for f in v1 if f["name"] == "LastName")["nullable"] is False
    v2 = [f for f in v1 if f["name"] != "City"] + [{"name": "Country", "type": "null | string", "nullable": True, "has_default": True}]
    v2 = [dict(f, type="long") if f["name"] == "CustID" else f for f in v2]
    d = schemas.diff(v1, v2)
    assert d == {"added": ["Country"], "removed": ["City"], "changed": [{"name": "CustID", "from": "int", "to": "long"}]}
    assert schemas.fields_of("not json") == [] and schemas.fields_of('"string"') == []
    assert schemas.avro_type({"type": "int", "logicalType": "date"}) == "date (int)"
    assert schemas.avro_type({"type": "array", "items": ["null", "string"]}) == "array<null | string>"


def test_schemas_endpoint_without_a_registry(client, monkeypatch):
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", "")
    d = client.get("/api/schemas").json()
    assert d["configured"] is False and d["subjects"] == [] and d["error"] is None
    assert [len(x["fields"]) for x in d["local"]] == [17, 15]


def test_shape_test_damages_a_real_row_and_the_schema_rejects_it():
    from app.generator import InsuranceDataGenerator
    from app.records import customer_record
    cust, _ = InsuranceDataGenerator(service.build_config("en_US", 1, {}, None, seed=3, id_start=1)).generate_data()
    row = customer_record(cust[0])
    t = service.shape_test(row)
    assert t["rejected"] is True and "LastName" not in t["record"] and "LastName" in row       # the original row is untouched
    assert {p["field"] for p in t["problems"]} == {"LastName", "AnnualIncome"}
    assert service.shape_test(row)["record"]["CustID"] == row["CustID"]


def test_flink_statement_rule_is_the_same_for_check_and_validation():
    f = probe.flink_statement
    assert f("INSERT INTO a SELECT * FROM b", "RUNNING")[0] == "ok"
    assert f("INSERT INTO a SELECT * FROM b", "COMPLETED")[0] == "fail"       # a stream that ended
    assert f("INSERT INTO a SELECT * FROM b", "STOPPED")[0] == "fail"
    assert f("insert into a select 1", "PENDING")[0] == "warn"
    assert f("CREATE TABLE t (id INT)", "COMPLETED")[0] == "ok"
    assert f("CREATE VIEW insurance_ddl_view AS SELECT 1", "COMPLETED")[0] == "ok"   # decided by the SQL, not by the name
    assert f("CREATE TABLE t (id INT)", "FAILED")[0] == "fail"
    assert validation.flink_statement is probe.flink_statement


def test_a_validation_area_that_breaks_off_says_so():
    def boom():
        raise RuntimeError("401 for url: http://u:pw@registry/subjects")
    out = validation.guarded("schema_registry", boom)
    assert out[0]["name"] == "schema_registry.error" and out[0]["status"] == "fail" and "pw@" not in out[0]["detail"]
    assert validation.explain("schema_registry.error")[0] == "Could not be checked"
    assert validation.explain("schema_registry")[0] == "Not in use"


def test_an_address_that_cannot_be_read_is_a_config_failure_not_a_crash():
    p = probe.Probe("connect", "Kafka Connect")
    assert probe._address(p, "http://localhost:abc", 8083) is None
    assert p.stages[-1]["status"] == "fail" and "cannot be read" in p.stages[-1]["detail"]
    ok, msg = probe.tcp("a" * 70 + ".example", 80)
    assert ok is False


def test_a_round_uses_the_generate_settings_it_is_given():
    off = dict(missing_emails=100, malformed_emails=0, missing_marital_status=0, out_of_range_ages=0)
    r = service.stream_round("test", [], 6, 0, sample=6, locale="de", rules=off, ages={"normal": {"min": 30, "max": 31}})
    assert r["settings"]["source"] == "request" and r["settings"]["locale"] == "de"
    assert r["settings"]["quality_rules"]["missing_emails"] == 100 and r["settings"]["age_normal"] == {"min": 30, "max": 31}
    assert len(r["sample"]) == 6 and all(x["customer"]["EmailAddress"] is None for x in r["sample"])
    assert all(x["customer"]["MaritalStatus"] for x in r["sample"])


def test_a_round_without_settings_uses_the_environment(monkeypatch):
    monkeypatch.setattr(settings, "STREAM_MISSING_EMAILS", 0)
    monkeypatch.setattr(settings, "STREAM_MALFORMED_EMAILS", 0)
    monkeypatch.setattr(settings, "STREAM_MISSING_MARITAL", 100)
    r = service.stream_round("test", [], 5, 0, sample=5)
    assert r["settings"]["source"] == "environment" and r["settings"]["quality_rules"]["missing_marital_status"] == 100
    assert all(x["customer"]["MaritalStatus"] is None and x["customer"]["EmailAddress"] for x in r["sample"])
    # a request may set a single share: the others stay as the environment has them
    r = service.stream_round("test", [], 5, 0, sample=5, rules={"missing_marital_status": 0})
    assert all(x["customer"]["MaritalStatus"] for x in r["sample"])


def test_stream_request_checks_the_data_settings(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    bad_lang = client.post("/api/stream/run", json={"customers": 1, "sinks": ["kafka"], "locale": "fr"})
    assert bad_lang.status_code == 422
    reversed_age = client.post("/api/stream/run", json={"customers": 1, "sinks": ["kafka"], "age_ranges": {"normal": {"min": 60, "max": 20}}})
    assert reversed_age.status_code == 422 and "lowest age" in str(reversed_age.json())
    too_much = client.post("/api/stream/run", json={"customers": 1, "sinks": ["kafka"], "quality_rules": {"missing_emails": 140}})
    assert too_much.status_code == 422


def test_the_page_starts_with_the_environment_data_settings(client, monkeypatch):
    monkeypatch.setattr(settings, "STREAM_LOCALE", "de")
    monkeypatch.setattr(settings, "STREAM_MISSING_EMAILS", 12.5)
    html = client.get("/").text
    assert '"locale": "de"' in html and '"missing_emails": 12.5' in html
    assert "This page: one shot." in html and "Sending is by hand" in html


def test_console_shows_actions_and_refusals_but_no_request_that_worked(client):
    logs.set_level("INFO")
    before = logs.lines()["last"]
    assert client.get("/api/connections").status_code == 200
    assert client.post("/api/stream/run", json={"customers": 0, "updates": 0}).status_code == 422
    new = logs.lines(after=before)["lines"]
    assert [e for e in new if e["event"] == "request" and e["fields"]["status"] == 200] == []
    refused = [e for e in new if e["event"] == "request" and e["fields"]["status"] == 422]
    assert len(refused) == 1 and refused[0]["level"] == "WARNING" and "Nothing to do" in refused[0]["fields"]["detail"]


def test_start_block_names_release_address_and_targets(capsys, monkeypatch):
    from app import api
    monkeypatch.setenv("APP_RELEASE", "abc1234")
    monkeypatch.setenv("PUBLIC_URL", "https://bublex.example.test/")
    monkeypatch.setattr(settings, "POSTGRES_PASSWORD", "s3cret-not-shown", raising=False)
    api._startup_block("http://0.0.0.0:8087")
    out = capsys.readouterr().out
    assert "Insurance Bublex" in out and "abc1234" in out and "https://bublex.example.test" in out and "http://0.0.0.0:8087" in out
    assert "s3cret-not-shown" not in out
    started = [e for e in logs.lines()["lines"] if e["event"] == "started"][-1]
    assert started["fields"]["release"].startswith("abc1234") and started["fields"]["url"] == "https://bublex.example.test"


def test_server_chatter_is_dropped_and_the_address_is_handed_over():
    import logging
    seen = []
    logs.quiet_server(on_listen=seen.append)
    lg = logging.getLogger("uvicorn.error")
    before = logs.lines()["last"]
    lg.info("Started server process [%d]", 1)
    lg.info("Uvicorn running on %s://%s:%d (Press CTRL+C to quit)", "http", "0.0.0.0", 8087)
    lg.warning("Invalid HTTP request received.")
    new = [e["event"] for e in logs.lines(after=before)["lines"]]
    assert seen == ["http://0.0.0.0:8087"] and new == ["Invalid HTTP request received."]
    assert logging.getLogger("uvicorn.access").disabled
    logs.quiet_server()


def test_http_client_success_lines_only_at_debug():
    import logging
    logs.setup()
    logs.set_level("INFO")
    assert logging.getLogger("httpx").getEffectiveLevel() == logging.WARNING
    assert logging.getLogger("httpx2").getEffectiveLevel() == logging.WARNING
    logs.set_level("DEBUG")
    try:
        assert logging.getLogger("httpx").getEffectiveLevel() == logging.DEBUG
    finally:
        logs.set_level("INFO")


def test_round_quality_counts_every_row_on_the_real_fields():
    """The picture draws a sample of a round but counts all of its rows: the answer carries clean, defective and hits per rule."""
    from datetime import date
    from app import service
    ok = {"EmailAddress": "a@b.de", "MaritalStatus": "Single", "DateOfBirth": "1980-05-01", "Governance": "missingmail"}
    assert service.rule_hits(ok) == []                                  # the Governance column is never read
    assert service.rule_hits({**ok, "EmailAddress": None}) == ["missingmail"]
    assert service.rule_hits({**ok, "EmailAddress": "a@b"}) == ["wrongmail"]
    assert service.rule_hits({**ok, "MaritalStatus": None, "DateOfBirth": "2020-01-01"}) == ["missingmarital", "outofrangeage"]
    today = date(2026, 12, 11)
    assert service.rule_hits({**ok, "DateOfBirth": "2008-12-12"}, today) == ["outofrangeage"]      # 17, one day before the birthday
    assert service.rule_hits({**ok, "DateOfBirth": "2008-12-11"}, today) == []                     # 18 today
    q = service.round_quality([ok, {**ok, "EmailAddress": None, "MaritalStatus": ""}, {**ok, "EmailAddress": "x"}])
    assert q == {"clean": 1, "defective": 2, "rules": {"missingmail": 1, "wrongmail": 1, "missingmarital": 1, "outofrangeage": 0}}


def test_page_defaults_name_the_share_of_wrong_type_rows():
    from app import service
    from app.config import settings
    assert service.stream_defaults()["schema_breakers"] == settings.STREAM_SCHEMA_BREAKERS
