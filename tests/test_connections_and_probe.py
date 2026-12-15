import json
import stat

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app import connections, jdbc, probe
from app.api import app
from app.config import Settings, settings


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


def field(desc, service, key):
    svc = next(s for s in desc["services"] if s["id"] == service)
    return next(f for f in svc["fields"] if f["key"] == key)


# ---- JDBC ---------------------------------------------------------------------------------------------------------------------
def test_postgres_jdbc_url():
    p = jdbc.parse_postgres("jdbc:postgresql://db.example.com:6432/ins?sslmode=require&currentSchema=app")
    assert (p["host"], p["port"], p["db"], p["sslmode"], p["schema"]) == ("db.example.com", 6432, "ins", "require", "app")
    assert jdbc.parse_postgres("postgresql://u:p%40ss@h/d") | {} == {"host": "h", "port": 5432, "db": "d", "sslmode": None,
                                                                     "schema": None, "user": "u", "password": "p@ss"}
    assert jdbc.postgres_url("h", 5432, "d", "require", "s") == "jdbc:postgresql://h:5432/d?sslmode=require&currentSchema=s"
    for bad in ("jdbc:mysql://h/d", "jdbc:postgresql://h:5432", "jdbc:postgresql://h/d?sslmode=maybe", "jdbc:postgresql:///d"):
        with pytest.raises(ValueError):
            jdbc.parse_postgres(bad)


def test_oracle_jdbc_url():
    assert jdbc.parse_oracle("jdbc:oracle:thin:@//ora:1521/FREEPDB1") == {"dsn": "ora:1521/FREEPDB1", "user": None, "password": None}
    assert jdbc.parse_oracle("jdbc:oracle:thin:system/pw@ora/XEPDB1") == {"dsn": "ora:1521/XEPDB1", "user": "system", "password": "pw"}
    for bad in ("jdbc:oracle:thin:@ora:1521:XE", "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=...))", "jdbc:oracle:oci:@x", "ora:1521/x"):
        with pytest.raises(ValueError):
            jdbc.parse_oracle(bad)


def test_jdbc_urls_from_the_environment_fill_the_classic_variables():
    s = Settings(POSTGRES_JDBC_URL="jdbc:postgresql://pg:15432/demo?sslmode=disable", ORACLE_JDBC_URL="jdbc:oracle:thin:@//ora:1522/PDB")
    assert (s.POSTGRES_HOST, s.POSTGRES_PORT, s.POSTGRES_DB, s.POSTGRES_SSLMODE) == ("pg", 15432, "demo", "disable")
    assert s.ORACLE_CONNECTION_STRING == "ora:1522/PDB"
    with pytest.raises(ValidationError):
        Settings(POSTGRES_JDBC_URL="jdbc:postgresql://pg")


# ---- overrides ----------------------------------------------------------------------------------------------------------------
def test_override_roundtrip_and_secrets_stay_hidden(client, tmp_path):
    before = client.get("/api/connections").json()
    assert before["editable"] and before["overrides"] == 0
    assert field(before, "postgres", "POSTGRES_JDBC_URL")["source"] in ("env", "default")

    r = client.put("/api/connections", json={"values": {"POSTGRES_JDBC_URL": "jdbc:postgresql://other:6000/scratch?sslmode=require",
                                                        "POSTGRES_PASSWORD": "s3cret-value", "POSTGRES_ENABLED": True}})
    assert r.status_code == 200, r.text
    d = r.json()
    assert field(d, "postgres", "POSTGRES_JDBC_URL")["value"] == f"jdbc:postgresql://other:6000/scratch?sslmode=require&currentSchema={settings.POSTGRES_SCHEMA}"
    assert field(d, "postgres", "POSTGRES_JDBC_URL")["source"] == "ui"
    pw = field(d, "postgres", "POSTGRES_PASSWORD")
    assert pw["value"] is None and pw["is_set"] is True and pw["source"] == "ui"
    assert "s3cret-value" not in r.text
    # the running application uses it
    assert (settings.POSTGRES_HOST, settings.POSTGRES_PORT, settings.POSTGRES_DB, settings.POSTGRES_ENABLED) == ("other", 6000, "scratch", True)
    # stored on the shared volume, readable by the owner only
    f = tmp_path / connections.FILE_NAME
    assert json.loads(f.read_text())["POSTGRES_HOST"] == "other" and stat.S_IMODE(f.stat().st_mode) == 0o600

    # an empty secret keeps the stored one; null removes one override
    client.put("/api/connections", json={"values": {"POSTGRES_PASSWORD": "", "POSTGRES_PORT": None}})
    assert settings.POSTGRES_PASSWORD == "s3cret-value" and settings.POSTGRES_PORT == Settings().POSTGRES_PORT

    d = client.delete("/api/connections?service=postgres").json()
    assert d["overrides"] == 0 and not f.exists()
    assert settings.POSTGRES_HOST == Settings().POSTGRES_HOST and settings.POSTGRES_ENABLED == Settings().POSTGRES_ENABLED


def test_overrides_leave_other_services_alone(client):
    kafka_before = {k: getattr(settings, k) for k in Settings.model_fields if k.startswith(("KAFKA_", "ORACLE_"))}
    client.put("/api/connections", json={"values": {"POSTGRES_HOST": "elsewhere", "POSTGRES_DB": "x"}})
    assert kafka_before == {k: getattr(settings, k) for k in kafka_before}


def test_invalid_overrides_are_refused_and_nothing_is_stored(client, tmp_path):
    for values in ({"POSTGRES_JDBC_URL": "jdbc:mysql://h/d"}, {"KAFKA_CUSTOMER_TOPIC": "bad topic!"}, {"OUTPUT_DIR": "/tmp"},
                   {"POSTGRES_SCHEMA": "x; DROP TABLE y"}, {"KAFKA_BOOTSTRAP_SERVERS": ""}, {"KAFKA_FLAVOR": "redpanda"}):
        r = client.put("/api/connections", json={"values": values})
        assert r.status_code == 422, values
    assert not (tmp_path / connections.FILE_NAME).exists()
    assert client.delete("/api/connections?service=mysql").status_code == 422


def test_a_broken_override_file_does_not_take_the_app_down(client, tmp_path):
    (tmp_path / connections.FILE_NAME).write_text("{ not json")
    assert client.get("/healthz").status_code == 200 and client.get("/api/connections").json()["overrides"] == 0
    (tmp_path / connections.FILE_NAME).write_text(json.dumps({"POSTGRES_SCHEMA": "x; DROP", "OUTPUT_DIR": "/"}))
    assert client.get("/").status_code == 200 and settings.POSTGRES_SCHEMA == Settings().POSTGRES_SCHEMA


def test_another_replica_picks_up_the_file(client, tmp_path):
    client.get("/healthz")
    (tmp_path / connections.FILE_NAME).write_text(json.dumps({"POSTGRES_HOST": "written-by-another-pod"}))
    client.get("/healthz")
    assert settings.POSTGRES_HOST == "written-by-another-pod"


def test_read_only_deployment(client, monkeypatch, tmp_path):
    (tmp_path / connections.FILE_NAME).write_text(json.dumps({"POSTGRES_HOST": "ignored"}))
    monkeypatch.setattr(settings, "ALLOW_UI_CONNECTIONS", False)
    assert client.get("/api/connections").json()["editable"] is False
    assert settings.POSTGRES_HOST != "ignored"
    assert client.put("/api/connections", json={"values": {"POSTGRES_HOST": "x"}}).status_code == 403
    assert client.delete("/api/connections").status_code == 403
    assert client.post("/api/probe", json={"values": {"POSTGRES_HOST": "x"}}).status_code == 403
    assert client.post("/api/postgres/provision").status_code == 403
    assert client.get("/api/probe?service=postgres").status_code == 200      # looking is still allowed


# ---- probe --------------------------------------------------------------------------------------------------------------------
def test_probe_with_everything_off(client):
    r = client.get("/api/probe").json()
    states = {s["service"]: s["state"] for s in r["services"]}
    assert set(states) == {"postgres", "kafka", "schema_registry", "oracle", "connect", "flink"}
    assert set(states.values()) <= {"disabled", "unconfigured"} and "down" not in r["counts"]
    assert all(len(s["stages"]) == 4 for s in r["services"])
    assert client.get("/api/probe?service=mysql").status_code == 422


def test_probe_names_the_stage_that_fails(client):
    # port 1 on localhost: nothing listens, so the check stops at "reachable" and never tries a login
    r = client.post("/api/probe", json={"services": ["postgres", "kafka"], "force": True, "values": {
        "POSTGRES_JDBC_URL": "jdbc:postgresql://127.0.0.1:1/x", "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:1"}}).json()
    for s in r["services"]:
        st = {x["id"]: x["status"] for x in s["stages"]}
        assert s["state"] == "down" and st["config"] in ("ok", "warn") and st["network"] == "fail" and st["auth"] == "skip", s
    assert settings.POSTGRES_HOST != "127.0.0.1"                               # a test stores nothing
    bad = client.post("/api/probe", json={"services": ["kafka"], "force": True, "values": {"KAFKA_BOOTSTRAP_SERVERS": "https://broker:9092"}}).json()
    assert bad["services"][0]["stages"][0]["status"] == "fail" and "without a scheme" in bad["services"][0]["headline"]


def kafka(**kw):
    return Settings(KAFKA_ENABLED=True, **kw)


def test_kafka_string_checks_per_flavour():
    ok, hints = probe.kafka_config_problems(kafka(KAFKA_BOOTSTRAP_SERVERS="localhost:9092"))
    assert ok is None and hints == []

    cloud = dict(KAFKA_BOOTSTRAP_SERVERS="pkc-1.eu-central-1.aws.confluent.cloud:9092", KAFKA_SECURITY_PROTOCOL="SASL_SSL",
                 KAFKA_SASL_USERNAME="KEY", KAFKA_SASL_PASSWORD="SECRET")
    assert probe.kafka_config_problems(kafka(**cloud)) == (None, [])
    assert "SASL_SSL" in probe.kafka_config_problems(kafka(**{**cloud, "KAFKA_SECURITY_PROTOCOL": "PLAINTEXT"}))[0]
    assert "API key" in probe.kafka_config_problems(kafka(**{**cloud, "KAFKA_SASL_USERNAME": None}))[0]
    assert "PLAIN" in probe.kafka_config_problems(kafka(**{**cloud, "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512"}))[0]
    assert any("replication factor 3" in h for h in probe.kafka_config_problems(kafka(**cloud, KAFKA_REPLICATION_FACTOR=1))[1])
    assert any("9092" in h for h in probe.kafka_config_problems(kafka(**{**cloud, "KAFKA_BOOTSTRAP_SERVERS": "pkc-1.aws.confluent.cloud:9093"}))[1])

    platform = dict(KAFKA_FLAVOR="confluent_platform", KAFKA_BOOTSTRAP_SERVERS="kafka.confluent.svc:9071", KAFKA_SECURITY_PROTOCOL="SASL_SSL",
                    KAFKA_SASL_USERNAME="u", KAFKA_SASL_PASSWORD="p")
    problem, hints = probe.kafka_config_problems(kafka(**platform))
    assert problem is None and any("CA" in h for h in hints)
    assert "does not exist" in probe.kafka_config_problems(kafka(**platform, KAFKA_SSL_CA_LOCATION="/nonexistent/ca.crt"))[0]
    assert "KAFKA_SASL_USERNAME" in probe.kafka_config_problems(kafka(**{**platform, "KAFKA_SASL_PASSWORD": None}))[0]


def test_flavour_detection():
    assert Settings().kafka_flavor == "kafka"
    assert Settings(KAFKA_BOOTSTRAP_SERVERS="pkc-1.aws.confluent.cloud:9092").kafka_flavor == "confluent_cloud"
    assert Settings(KAFKA_SCHEMA_REGISTRY_URL="https://sr:8081").kafka_flavor in ("confluent_platform", "kafka")
    assert Settings(CONNECT_URL="https://connect:8083").kafka_flavor == "confluent_platform"
    assert Settings(KAFKA_FLAVOR="kafka", CONNECT_URL="https://connect:8083").kafka_flavor == "kafka"


def test_schema_registry_string_checks():
    def sr(**kw):
        return probe.probe_schema_registry(Settings(**{"KAFKA_ENABLED": True, **kw}))
    assert sr()["state"] == "unconfigured"
    off = sr(KAFKA_ENABLED=False, KAFKA_SCHEMA_REGISTRY_URL="http://sr:8081")             # follows Kafka
    assert off["state"] == "disabled" and "Kafka is switched off" in off["headline"]
    assert sr(SCHEMA_REGISTRY_ENABLED=False, KAFKA_SCHEMA_REGISTRY_URL="http://sr:8081")["state"] == "disabled"
    assert sr(KAFKA_SCHEMA_REGISTRY_URL="sr:8081")["stages"][0]["status"] == "fail"
    half = sr(KAFKA_SCHEMA_REGISTRY_URL="https://127.0.0.1:1", KAFKA_SCHEMA_REGISTRY_API_KEY="k")
    assert half["stages"][0]["status"] == "fail" and "secret" in half["headline"].lower()
    cloud = sr(KAFKA_SCHEMA_REGISTRY_URL="https://psrc-1.eu-central-1.aws.confluent.cloud", KAFKA_BOOTSTRAP_SERVERS="pkc-1.aws.confluent.cloud:9092")
    assert cloud["stages"][0]["status"] == "fail" and "API key" in cloud["headline"]


# ---- sample -------------------------------------------------------------------------------------------------------------------
def test_sample_shows_every_defect(client):
    for locale in ("en_US", "de"):
        s = client.post("/api/sample", json={"locale": locale}).json()
        flags = {c["_example"] for c in s["customers"]}
        assert {"missingmail", "wrongmail", "missingmarital", "outofrangeage"} <= flags and len(s["customers"]) == len(s["policies"])
        assert next(c for c in s["customers"] if c["_example"] == "missingmail")["EmailAddress"] in (None, "")
