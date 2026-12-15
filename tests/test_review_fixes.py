"""Tests for the fixes of the code review: stored secrets stay at their address, server-side validation of the connection
settings, the override file, JDBC URLs, the SASL credentials file, the Kafka sink, init-db and the provisioning."""
import json
import stat
import sys
import time

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app import cli, connections, jdbc, pg_admin
from app.api import app
from app.config import Settings, settings
from app.sinks import kafka as kafkamod

SECRET_ENV = ("POSTGRES_PASSWORD", "POSTGRES_JDBC_URL", "KAFKA_SASL_PASSWORD", "KAFKA_SASL_USERNAME", "KAFKA_SASL_CREDENTIALS_FILE",
              "KAFKA_SCHEMA_REGISTRY_URL", "KAFKA_SCHEMA_REGISTRY_API_KEY", "KAFKA_SCHEMA_REGISTRY_API_SECRET",
              "KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", "ORACLE_PASSWORD", "ORACLE_SCHEMA_PASSWORD", "ORACLE_JDBC_URL",
              "CONNECT_URL", "CMF_URL", "FLINK_REST_URL")


@pytest.fixture
def env(tmp_path, monkeypatch):
    """A known environment: no secrets unless the test sets them. Call it with the variables to set."""
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    for name in SECRET_ENV:
        monkeypatch.delenv(name, raising=False)

    def set_(**values):
        for k, v in values.items():
            monkeypatch.setenv(k, v)
        connections.restore_environment()
    set_()
    return set_


@pytest.fixture
def client(env):
    return TestClient(app)


def refused(values, *words):
    with pytest.raises(connections.ConnectionError_) as e:
        connections.candidate(values)
    assert all(w in str(e.value) for w in words), str(e.value)
    return str(e.value)


# ---- 1: a stored secret is never sent to a new address ------------------------------------------------------------------------
def test_postgres_password_stays_at_its_address(client, tmp_path):
    assert client.put("/api/connections", json={"values": {"POSTGRES_HOST": "db1", "POSTGRES_PASSWORD": "real-secret",
                                                           "POSTGRES_SSLMODE": "require"}}).status_code == 200
    stored = (tmp_path / connections.FILE_NAME).read_text()
    attack = {"POSTGRES_HOST": "attacker.example", "POSTGRES_SSLMODE": "disable"}
    r = client.post("/api/probe", json={"services": ["postgres"], "force": True, "values": attack})
    assert r.status_code == 422 and "enter the password again" in r.text and "real-secret" not in r.text
    assert client.put("/api/connections", json={"values": attack}).status_code == 422
    assert (tmp_path / connections.FILE_NAME).read_text() == stored and settings.POSTGRES_HOST == "db1"
    refused({"POSTGRES_PORT": 6543}, "address of PostgreSQL", "POSTGRES_PORT")
    refused({"POSTGRES_JDBC_URL": "jdbc:postgresql://attacker.example:5432/x"}, "address of PostgreSQL")
    refused({"POSTGRES_SSLMODE": "disable"}, "less protected", "require -> disable")
    refused({"POSTGRES_HOST": "attacker.example", "POSTGRES_PASSWORD": ""}, "POSTGRES_PASSWORD")
    # the secret comes with the request, the address is the same, or the protection gets better: fine
    assert connections.candidate({**attack, "POSTGRES_PASSWORD": "typed-again"}).POSTGRES_HOST == "attacker.example"
    assert connections.candidate({"POSTGRES_JDBC_URL": "jdbc:postgresql://u:typed@other:5432/x"}).POSTGRES_PASSWORD == "typed"
    assert connections.candidate({"POSTGRES_HOST": "DB1", "POSTGRES_DB": "other", "POSTGRES_USER": "someone"}).POSTGRES_PASSWORD == "real-secret"
    assert connections.candidate({"POSTGRES_SSLMODE": "verify-full"}).POSTGRES_SSLMODE == "verify-full"
    assert connections.candidate({"POSTGRES_HOST": None}).POSTGRES_HOST == Settings().POSTGRES_HOST       # back to the environment
    assert client.delete("/api/connections?service=postgres").status_code == 200 and settings.POSTGRES_PASSWORD is None
    # no secret stored: nothing to protect
    assert connections.candidate(attack).POSTGRES_HOST == "attacker.example"


def test_environment_password_cannot_be_fetched_in_two_steps(client, env):
    env(POSTGRES_PASSWORD="from-the-environment", POSTGRES_HOST="pg.internal")
    refused({"POSTGRES_HOST": "attacker.example"}, "address of PostgreSQL")
    # step 1 is allowed (the caller brings a password), step 2 would put the environment password behind the new address
    assert client.put("/api/connections", json={"values": {"POSTGRES_HOST": "attacker.example", "POSTGRES_PASSWORD": "x"}}).status_code == 200
    r = client.put("/api/connections", json={"values": {"POSTGRES_PASSWORD": None}})
    assert r.status_code == 422 and "reset POSTGRES_HOST too" in r.text and settings.POSTGRES_PASSWORD == "x"
    assert client.post("/api/probe", json={"services": ["postgres"], "values": {"POSTGRES_PASSWORD": None}}).status_code == 422
    assert connections.candidate({"POSTGRES_PASSWORD": None, "POSTGRES_HOST": None}).POSTGRES_PASSWORD == "from-the-environment"


def test_kafka_sasl_password_stays_at_its_brokers(env):
    env(KAFKA_BOOTSTRAP_SERVERS="b1:9092,b2:9092", KAFKA_SECURITY_PROTOCOL="SASL_SSL", KAFKA_SASL_MECHANISM="SCRAM-SHA-512",
        KAFKA_SASL_USERNAME="svc", KAFKA_SASL_PASSWORD="real-secret")
    refused({"KAFKA_BOOTSTRAP_SERVERS": "attacker.example:9092"}, "address of Kafka", "KAFKA_SASL_PASSWORD")
    refused({"KAFKA_BOOTSTRAP_SERVERS": "b1:9092,attacker.example:9092"}, "address of Kafka")
    refused({"KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT"}, "less protected", "SASL_SSL -> SASL_PLAINTEXT")
    refused({"KAFKA_SASL_MECHANISM": "PLAIN"}, "less protected", "KAFKA_SASL_MECHANISM")
    assert connections.candidate({"KAFKA_BOOTSTRAP_SERVERS": "attacker.example:9092", "KAFKA_SASL_PASSWORD": "typed"}).KAFKA_SASL_PASSWORD == "typed"
    assert connections.candidate({"KAFKA_BOOTSTRAP_SERVERS": "B2:9092"}).KAFKA_SASL_PASSWORD == "real-secret"      # one of the same brokers
    assert connections.candidate({"KAFKA_CUSTOMER_TOPIC": "other.topic"}).KAFKA_SASL_PASSWORD == "real-secret"
    # without SASL the password is not sent at all: pointing the form at a local PLAINTEXT broker needs no password
    assert connections.candidate({"KAFKA_BOOTSTRAP_SERVERS": "localhost:9092", "KAFKA_SECURITY_PROTOCOL": "PLAINTEXT"})


def test_kafka_password_is_not_switched_on_later(client, env):
    env(KAFKA_BOOTSTRAP_SERVERS="b1:9092", KAFKA_SECURITY_PROTOCOL="SASL_SSL", KAFKA_SASL_USERNAME="svc", KAFKA_SASL_PASSWORD="real-secret")
    assert client.put("/api/connections", json={"values": {"KAFKA_BOOTSTRAP_SERVERS": "attacker.example:9092",
                                                           "KAFKA_SECURITY_PROTOCOL": "PLAINTEXT"}}).status_code == 200
    for protocol in ("SASL_PLAINTEXT", "SASL_SSL"):
        assert client.put("/api/connections", json={"values": {"KAFKA_SECURITY_PROTOCOL": protocol}}).status_code == 422
    assert settings.KAFKA_SECURITY_PROTOCOL == "PLAINTEXT"


def test_schema_registry_secret_stays_at_its_url(env):
    env(KAFKA_SCHEMA_REGISTRY_URL="https://sr.internal:8081", KAFKA_SCHEMA_REGISTRY_API_KEY="key", KAFKA_SCHEMA_REGISTRY_API_SECRET="real-secret")
    refused({"KAFKA_SCHEMA_REGISTRY_URL": "https://attacker.example"}, "address of Schema Registry", "KAFKA_SCHEMA_REGISTRY_API_SECRET")
    refused({"KAFKA_SCHEMA_REGISTRY_URL": "http://sr.internal:8081"}, "address of Schema Registry")           # https -> http
    assert connections.candidate({"KAFKA_SCHEMA_REGISTRY_URL": "https://SR.internal:8081/"}).schema_registry_auth == "key:real-secret"
    ok = connections.candidate({"KAFKA_SCHEMA_REGISTRY_URL": "https://other.example", "KAFKA_SCHEMA_REGISTRY_API_SECRET": "typed"})
    assert ok.schema_registry_auth == "key:typed"
    # the other secret of the service is stored too and would win: it has to come along as well
    env(KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO="user:real-secret")
    refused({"KAFKA_SCHEMA_REGISTRY_URL": "https://attacker.example", "KAFKA_SCHEMA_REGISTRY_API_SECRET": "typed"},
            "KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO")


def test_oracle_password_stays_at_its_address(env):
    # without a password in the environment there is nothing to protect
    assert connections.candidate({"ORACLE_CONNECTION_STRING": "elsewhere:1521/PDB"}).ORACLE_CONNECTION_STRING == "elsewhere:1521/PDB"
    env(ORACLE_PASSWORD="real-secret", ORACLE_CONNECTION_STRING="ora.internal:1521/PDB")
    refused({"ORACLE_CONNECTION_STRING": "attacker.example:1521/PDB"}, "address of Oracle", "ORACLE_PASSWORD")
    refused({"ORACLE_JDBC_URL": "jdbc:oracle:thin:@//attacker.example:1521/PDB"}, "address of Oracle")
    assert connections.candidate({"ORACLE_JDBC_URL": "jdbc:oracle:thin:u/typed@//other:1521/PDB"}).ORACLE_PASSWORD == "typed"
    assert connections.candidate({"ORACLE_SCHEMA": "OTHER"}).ORACLE_PASSWORD == "real-secret"


def test_credentials_inside_connect_and_cmf_urls(client, env, tmp_path):
    env(CONNECT_URL="https://svc:real-secret@connect.internal:8083", CMF_URL="http://cmf.internal")
    d = client.get("/api/connections")
    assert "real-secret" not in d.text
    shown = next(f for s in d.json()["services"] if s["id"] == "connect" for f in s["fields"] if f["key"] == "CONNECT_URL")
    assert shown["value"] == shown["env_value"] == "https://svc:***@connect.internal:8083"
    # saving the form as it was shown changes nothing, and *** does not become the password
    assert client.put("/api/connections", json={"values": {"CONNECT_URL": shown["value"], "CONNECTOR_NAME": "other"}}).status_code == 200
    assert settings.CONNECT_URL == "https://svc:real-secret@connect.internal:8083" and settings.CONNECTOR_NAME == "other"
    assert "CONNECT_URL" not in json.loads((tmp_path / connections.FILE_NAME).read_text())
    r = client.put("/api/connections", json={"values": {"CONNECT_URL": "https://svc:***@attacker.example:8083"}})
    assert r.status_code == 422 and "type the password into the URL again" in r.text
    assert client.post("/api/probe", json={"services": ["connect"], "values": {"CONNECT_URL": "https://svc:***@attacker.example"}}).status_code == 422
    assert client.put("/api/connections", json={"values": {"CONNECT_URL": "https://svc:typed@other.example:8083"}}).status_code == 200
    assert settings.CONNECT_URL == "https://svc:typed@other.example:8083"
    assert client.put("/api/connections", json={"values": {"CMF_URL": "http://other-cmf.example"}}).status_code == 200    # no secret in it


# ---- 5, 11, 19: values are checked on the server ------------------------------------------------------------------------------
@pytest.mark.parametrize("values, word", [
    ({"POSTGRES_JDBC_URL": 123}, "must be text"),
    ({"ORACLE_JDBC_URL": True}, "must be text"),
    ({"POSTGRES_SSLMODE": "bogus"}, "must be one of"),
    ({"KAFKA_SECURITY_PROTOCOL": "FOO"}, "must be one of"),
    ({"KAFKA_SASL_MECHANISM": "GSSAPI"}, "SCRAM-SHA-512"),
    ({"KAFKA_MESSAGE_FORMAT": "xml"}, "must be one of"),
    ({"POSTGRES_PORT": 0}, "1 to 65535"),
    ({"POSTGRES_PORT": -5}, "1 to 65535"),
    ({"POSTGRES_PORT": 99999999}, "1 to 65535"),
    ({"POSTGRES_PORT": True}, "1 to 65535"),
    ({"POSTGRES_PORT": "abc"}, "1 to 65535"),
    ({"POSTGRES_JDBC_URL": "jdbc:postgresql://h:0/d"}, "invalid port"),
    ({"POSTGRES_HOST": "h" * 100_000}, "too long"),
    ({"CONNECT_URL": "https://" + "h" * 3000}, "too long"),
    ({"POSTGRES_JDBC_URL": "jdbc:postgresql://" + "h" * 3000 + "/d"}, "too long"),
    ({"KAFKA_ENABLED": True, "KAFKA_BOOTSTRAP_SERVERS": "broker:99999999"}, "invalid port"),
    ({"KAFKA_ENABLED": True, "KAFKA_BOOTSTRAP_SERVERS": "broker:0"}, "invalid port"),
])
def test_invalid_values_get_a_readable_422(client, tmp_path, values, word):
    r = client.put("/api/connections", json={"values": values})
    assert r.status_code == 422 and word in r.json()["detail"], r.text
    assert client.post("/api/probe", json={"values": values}).status_code == 422
    assert not (tmp_path / connections.FILE_NAME).exists()


def test_select_values_are_stored_the_way_the_option_is_spelled(client, tmp_path):
    values = {"KAFKA_SECURITY_PROTOCOL": "sasl_ssl", "KAFKA_SASL_MECHANISM": "scram-sha-256", "POSTGRES_SSLMODE": "REQUIRE", "POSTGRES_PORT": "6543"}
    assert client.put("/api/connections", json={"values": values}).status_code == 200
    assert (settings.KAFKA_SECURITY_PROTOCOL, settings.KAFKA_SASL_MECHANISM, settings.POSTGRES_SSLMODE, settings.POSTGRES_PORT) == \
        ("SASL_SSL", "SCRAM-SHA-256", "require", 6543)
    assert json.loads((tmp_path / connections.FILE_NAME).read_text())["KAFKA_SECURITY_PROTOCOL"] == "SASL_SSL"
    assert client.put("/api/connections", json={"values": {"KAFKA_SASL_MECHANISM": ""}}).status_code == 200 and settings.KAFKA_SASL_MECHANISM is None


def test_the_allowed_values_come_from_the_field_definitions():
    options = {f["key"]: f["options"] for s in connections.SERVICES for f in s["fields"] if f["kind"] == "select"}
    assert options["POSTGRES_SSLMODE"] == list(jdbc.SSLMODES) and "GSSAPI" not in options["KAFKA_SASL_MECHANISM"]
    assert all(f["max"] >= 255 for s in connections.SERVICES for f in s["fields"])


def test_timeout_and_port_limits_in_the_settings():
    for bad in (dict(POSTGRES_CONNECT_TIMEOUT=0), dict(POSTGRES_CONNECT_TIMEOUT=-1), dict(POSTGRES_PORT=0), dict(POSTGRES_PORT=70000)):
        with pytest.raises(ValidationError):
            Settings(**bad)
    assert Settings(POSTGRES_CONNECT_TIMEOUT=1, POSTGRES_PORT="15432").POSTGRES_PORT == 15432


# ---- 6: one bad entry in the override file ------------------------------------------------------------------------------------
def test_one_invalid_override_is_dropped_and_the_rest_keeps_working(client, tmp_path):
    f = tmp_path / connections.FILE_NAME
    f.write_text(json.dumps({"POSTGRES_PORT": "abc", "POSTGRES_HOST": "good-host", "POSTGRES_SSLMODE": "bogus", "CONNECTOR_NAME": "mine"}))
    d = client.get("/api/connections").json()
    assert (settings.POSTGRES_HOST, settings.CONNECTOR_NAME, settings.POSTGRES_PORT) == ("good-host", "mine", Settings().POSTGRES_PORT)
    pg = next(s for s in d["services"] if s["id"] == "postgres")
    assert pg["overridden"] == ["POSTGRES_HOST"] and d["overrides"] == 2          # what is reported is what is active
    assert next(x for x in pg["fields"] if x["key"] == "POSTGRES_PORT")["source"] != "ui"
    # a save is not blocked, and it writes the file without the bad entries
    assert client.put("/api/connections", json={"values": {"POSTGRES_DB": "other"}}).status_code == 200
    assert json.loads(f.read_text()) == {"POSTGRES_HOST": "good-host", "CONNECTOR_NAME": "mine", "POSTGRES_DB": "other"}
    # a reset of one service works with a bad entry of another service in the file
    f.write_text(json.dumps({"POSTGRES_PORT": "abc", "POSTGRES_HOST": "good-host", "KAFKA_CUSTOMER_TOPIC": "my.topic"}))
    assert client.delete("/api/connections?service=kafka").status_code == 200
    assert settings.POSTGRES_HOST == "good-host" and json.loads(f.read_text()) == {"POSTGRES_HOST": "good-host"}


# ---- 13, 14: SASL credentials file, bootstrap servers, Confluent Cloud detection ----------------------------------------------
def test_sasl_file_only_fills_what_is_missing(tmp_path, env):
    f = tmp_path / "plain.txt"
    f.write_text(" username = from-file\r\npassword=pw=from file \r\n# comment\n")
    s = Settings(KAFKA_SASL_CREDENTIALS_FILE=str(f))
    assert (s.KAFKA_SASL_USERNAME, s.KAFKA_SASL_PASSWORD) == ("from-file", "pw=from file ")
    s = Settings(KAFKA_SASL_CREDENTIALS_FILE=str(f), KAFKA_SASL_USERNAME="explicit")
    assert (s.KAFKA_SASL_USERNAME, s.KAFKA_SASL_PASSWORD) == ("explicit", "pw=from file ")
    s = Settings(KAFKA_SASL_CREDENTIALS_FILE=str(f), KAFKA_SASL_PASSWORD="explicit")
    assert (s.KAFKA_SASL_USERNAME, s.KAFKA_SASL_PASSWORD) == ("from-file", "explicit")
    assert Settings(KAFKA_SASL_CREDENTIALS_FILE=str(tmp_path / "missing")).KAFKA_SASL_USERNAME is None


def test_bootstrap_server_without_a_port_and_cloud_detection():
    assert Settings(KAFKA_ENABLED=True, KAFKA_BOOTSTRAP_SERVERS="broker1").KAFKA_BOOTSTRAP_SERVERS == "broker1"
    assert Settings(KAFKA_ENABLED=True, KAFKA_BOOTSTRAP_SERVERS="broker1, broker2:9093,[::1]:9092")
    for bad in ("", " , ", "broker1:0", "broker1:abc", "broker1:70000"):
        with pytest.raises(ValidationError):
            Settings(KAFKA_ENABLED=True, KAFKA_BOOTSTRAP_SERVERS=bad)
    assert Settings(KAFKA_BOOTSTRAP_SERVERS="kafka.confluent.cloud.internal.example:9092").kafka_flavor == "kafka"
    assert Settings(KAFKA_BOOTSTRAP_SERVERS="confluent.cloud.example:9092").kafka_flavor == "kafka"
    assert Settings(KAFKA_BOOTSTRAP_SERVERS="b:9092, pkc-1.eu-central-1.aws.Confluent.Cloud:9092").kafka_flavor == "confluent_cloud"
    assert Settings(KAFKA_BOOTSTRAP_SERVERS="pkc-1.aws.confluent.cloud").kafka_flavor == "confluent_cloud"


# ---- 17: the override file --------------------------------------------------------------------------------------------------
def test_override_file_is_private_whatever_was_there_before(client, tmp_path):
    stale = tmp_path / "connections.json.tmp"
    stale.write_text("{}")
    stale.chmod(0o644)
    assert client.put("/api/connections", json={"values": {"POSTGRES_HOST": "h", "POSTGRES_PASSWORD": "  spaces are part of it  "}}).status_code == 200
    f = tmp_path / connections.FILE_NAME
    assert stat.S_IMODE(f.stat().st_mode) == 0o600 and [p.name for p in tmp_path.iterdir()] == [connections.FILE_NAME]
    assert settings.POSTGRES_PASSWORD == "  spaces are part of it  "
    assert client.put("/api/connections", json={"values": {"POSTGRES_PASSWORD": "", "POSTGRES_DB": " trimmed "}}).status_code == 200
    assert settings.POSTGRES_PASSWORD == "  spaces are part of it  " and settings.POSTGRES_DB == "trimmed"


# ---- 18: JDBC URLs ----------------------------------------------------------------------------------------------------------
def test_jdbc_details():
    assert jdbc.parse_oracle("jdbc:oracle:thin:system/p@ss/w@rd@//ora:1521/PDB") == {"dsn": "ora:1521/PDB", "user": "system", "password": "p@ss/w@rd"}
    assert jdbc.parse_oracle('jdbc:oracle:thin:system/"p@ss"@ora/PDB')["password"] == "p@ss"
    p = jdbc.parse_postgres("jdbc:postgresql://h/d?sslmode=require&sslrootcert=/ca.crt&connectTimeout=3&currentSchema=s")
    assert p["ignored"] == ["connectTimeout", "sslrootcert"] and (p["sslmode"], p["schema"], p["port"]) == ("require", "s", 5432)
    assert "ignored" not in jdbc.parse_postgres("jdbc:postgresql://h/d?sslmode=require")
    assert connections.jdbc_ignored({"POSTGRES_JDBC_URL": "jdbc:postgresql://h/d?sslrootcert=/ca.crt"}) == ["sslrootcert"]
    assert connections.jdbc_ignored({}) == [] and connections.jdbc_ignored({"POSTGRES_JDBC_URL": 5}) == []
    for bad in ("jdbc:postgresql://h:0/d", "jdbc:postgresql://h:70000/d", 123, None):
        with pytest.raises(ValueError):
            jdbc.parse_postgres(bad)
    with pytest.raises(ValueError):
        jdbc.parse_oracle(123)


# ---- 10, 22: Kafka sink -----------------------------------------------------------------------------------------------------
class FakeProducer:
    def __init__(self, error=None):
        self.sent, self.error, self.pending = [], error, []

    def produce(self, topic, value=None, key=None, on_delivery=None):
        self.sent.append((topic, key))
        self.pending.append(on_delivery)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        for cb in self.pending:
            if cb:
                cb(self.error, None)
        self.pending = []
        return 0


class RegistryDown(Exception):
    pass


def avro_sink(monkeypatch, serializer):
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", "http://user:registry-pw@127.0.0.1:1")
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    sink = kafkamod.KafkaSink("avro")
    sink._producer = FakeProducer()
    sink._ser = {"customers": serializer, "policies": serializer}
    monkeypatch.setattr(sink, "ensure_topics", lambda topics: (True, "topics exist"))
    monkeypatch.setattr(sink, "format_conflict", lambda topics: "")      # no real broker in these tests
    return sink


def records(n):
    return [{"CustID": i, "AnnualIncome": 1.0} for i in range(n)], [{"ContractID": i, "CustID": i, "PremiumAmount": 1, "CoverageAmount": 1,
                                                                    "Deductible": 1, "ClaimCount": 0} for i in range(n)]


def test_avro_send_stops_when_the_registry_is_down(monkeypatch):
    calls = []

    def down(record, ctx):
        calls.append(1)
        raise RegistryDown("connection refused")
    sink = avro_sink(monkeypatch, down)
    customers, policies = records(100_000)
    res = sink.write(customers, policies)
    assert len(calls) == kafkamod.MAX_REGISTRY_FAILURES and not res.ok and res.customers == res.policies == 0
    assert len(res.errors) == 1 and res.message == res.errors[0]
    assert "Schema Registry not reachable: connection refused" in res.message and "stopped after 5 of 100000" in res.message
    assert "registry-pw" not in res.message and sink._producer.sent == []


def test_avro_send_goes_on_when_the_registry_answers_again(monkeypatch):
    seen = []

    def flaky(record, ctx):
        seen.append(record["CustID"])
        if len(seen) in (2, 3):
            raise RegistryDown("timeout")
        return b"x"
    sink = avro_sink(monkeypatch, flaky)
    ok, errors = sink._send("t", "customers", records(10)[0], "CustID", kafkamod.CUSTOMER_SCHEMA["fields"])
    assert ok == 8 and len(errors) == 2 and all(e.startswith("serialize CustID=") for e in errors) and sink._stopped is None
    # a record that does not fit the schema is one error line and never stops the send
    bad = [{"CustID": None}] * 20
    ok, errors = avro_sink(monkeypatch, lambda r, c: b"x")._send("t", "customers", bad, "CustID", kafkamod.CUSTOMER_SCHEMA["fields"])
    assert ok == 0 and len(errors) == 20 and "field CustID is required" in errors[0]


def test_connection_test_includes_the_registry_for_avro(monkeypatch):
    class Admin:
        def list_topics(self, timeout=None):
            return type("Metadata", (), {"cluster_id": "c1", "brokers": {1: None}})()
    sink = avro_sink(monkeypatch, None)
    sink._admin = Admin()
    ok, msg = sink.test_connection()
    assert not ok and "Schema Registry not reachable at http://user:***@127.0.0.1:1" in msg and "registry-pw" not in msg
    assert sink.test_connection(registry=False)[0]
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", None)
    assert "KAFKA_SCHEMA_REGISTRY_URL" in sink.test_connection()[1]
    json_sink = kafkamod.KafkaSink("json")
    json_sink._admin = Admin()
    assert json_sink.test_connection()[0]                                       # JSON does not need the registry


class FakeConsumer:
    events: list = []

    def __init__(self, cfg):
        self.on_assign = None

    def subscribe(self, topics, on_assign=None):
        self.on_assign = on_assign

    def poll(self, timeout=None):
        if self.on_assign:
            cb, self.on_assign = self.on_assign, None
            cb(self, [kafkamod.TopicPartition("t", 0)])
        return None

    def get_watermark_offsets(self, tp, timeout=None, cached=False):
        return 3, 41

    def assign(self, partitions):
        FakeConsumer.events.append(("assign", [p.offset for p in partitions]))

    def close(self):
        pass


def test_canary_reports_a_rejected_message_and_starts_reading_before_it_writes(monkeypatch):
    FakeConsumer.events = []
    monkeypatch.setattr(kafkamod, "Consumer", FakeConsumer)
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)
    sink = kafkamod.KafkaSink("json")
    monkeypatch.setattr(sink, "ensure_topics", lambda topics: (True, ""))

    class Recording(FakeProducer):
        def produce(self, *a, **kw):
            FakeConsumer.events.append(("produce", None))
            super().produce(*a, **kw)
    sink._producer = Recording(error="MSG_SIZE_TOO_LARGE")
    ok, msg, _ = sink.canary_roundtrip(timeout=2)
    assert not ok and "not accepted by the brokers: MSG_SIZE_TOO_LARGE" in msg
    assert FakeConsumer.events == [("assign", [41]), ("produce", None)]          # positioned at the end offset first
    sink._producer = FakeProducer()
    ok, msg, _ = sink.canary_roundtrip(timeout=0.5)
    assert not ok and msg == "canary message was produced but not consumed in time"


# ---- 21, 29: command line ---------------------------------------------------------------------------------------------------
class FakePg:
    """Stands in for a psycopg connection: records the statements, answers the catalog questions from `roles`."""

    def __init__(self, log, roles, user="postgres"):
        self.log, self.roles, self.user, self._rows = log, roles, user, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, query, params=None):
        text = query if isinstance(query, str) else query.as_string(None)
        self.log.append(text)
        if text.startswith("CREATE ROLE"):
            self.roles.add(text.split('"')[1])
        if "current_user" in text:
            self._rows = [(self.user,)]
        elif "rolname = ANY" in text:
            self._rows = [(r,) for r in params[0] if r in self.roles]
        elif "FROM pg_roles" in text:
            self._rows = [(1,)] if params[0] in self.roles else []
        elif text == "SHOW wal_level":
            self._rows = [("logical",)]
        else:
            self._rows = []
        return self

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows

    def commit(self):
        pass

    def rollback(self):
        pass


@pytest.fixture
def init_db(monkeypatch):
    def run(roles, **cfg):
        log: list[str] = []
        for k, v in {"POSTGRES_ADMIN_PASSWORD": "admin-pw", "POSTGRES_ADMIN_USER": "postgres", "POSTGRES_USER": "datagen",
                     "POSTGRES_PASSWORD": None, "DEBEZIUM_ROLE": "debezium", "DEBEZIUM_PASSWORD": None, **cfg}.items():
            monkeypatch.setattr(settings, k, v)
        monkeypatch.setattr(cli.pgmod, "connect", lambda **kw: FakePg(log, roles, settings.POSTGRES_ADMIN_USER))
        monkeypatch.setattr(cli.pgmod, "ensure_schema", lambda conn: log.append("ensure_schema"))
        return cli.init_db(), log
    return run


def test_init_db_grants_only_to_roles_that_exist(init_db, capsys):
    code, log = init_db(set(), POSTGRES_PASSWORD="app-pw")                      # no DEBEZIUM_PASSWORD, no debezium role
    assert code == 0 and any(s.startswith('CREATE ROLE "datagen"') for s in log) and "ensure_schema" in log
    assert not any("debezium" in s for s in log if s.startswith("GRANT")) and any('TO "datagen"' in s for s in log)
    out = capsys.readouterr()
    assert "debezium does not exist" in out.err and json.loads(out.out)["granted_to"] == ["datagen"]
    code, log = init_db({"datagen", "debezium"}, POSTGRES_PASSWORD="app-pw")
    assert code == 0 and sum("debezium" in s for s in log if s.startswith("GRANT")) == 2


def test_init_db_stops_before_the_database_when_the_application_role_is_missing(init_db, capsys):
    code, log = init_db(set())
    assert code == 2 and not any(s.startswith(("CREATE DATABASE", "GRANT")) for s in log) and "ensure_schema" not in log
    assert "set POSTGRES_PASSWORD" in capsys.readouterr().err


def test_init_db_never_changes_the_password_of_the_administrator(init_db):
    code, log = init_db({"postgres"}, POSTGRES_USER="postgres", POSTGRES_PASSWORD="app-pw", DEBEZIUM_PASSWORD="dbz-pw")
    assert code == 0 and not any(s.startswith(("ALTER ROLE", "CREATE ROLE")) and '"postgres"' in s for s in log)
    assert any(s.startswith('CREATE ROLE "debezium"') for s in log)


@pytest.mark.parametrize("argv, environment", [(["stream", "--interval", "0"], 10), (["stream", "--interval", "-3"], 10),
                                               (["stream", "--loop"], 0)])
def test_stream_interval_has_a_minimum(monkeypatch, capsys, argv, environment):
    monkeypatch.setattr(sys, "argv", ["cli", *argv])
    monkeypatch.setattr(settings, "STREAM_INTERVAL_SECONDS", environment)
    monkeypatch.setattr(cli.service, "stream_loop", lambda *a, **kw: pytest.fail("must not start"))
    monkeypatch.setattr(cli.service, "stream_round", lambda *a, **kw: pytest.fail("must not start"))
    with pytest.raises(SystemExit) as e:
        cli.main()
    assert e.value.code == 2 and "at least 1 second" in capsys.readouterr().err


def test_stream_interval_is_passed_on(monkeypatch, capsys):
    seen = []
    monkeypatch.setattr(sys, "argv", ["cli", "stream", "--interval", "2", "--duration", "1"])
    monkeypatch.setattr(cli.service, "stream_loop", lambda interval, duration: seen.append((interval, duration)) or {"ok": True})
    assert cli.main() == 0 and seen == [(2, 1)]


# ---- 27a: provisioning ------------------------------------------------------------------------------------------------------
def test_provision_fails_when_the_application_role_cannot_be_created(monkeypatch):
    log: list[str] = []
    monkeypatch.setattr(pg_admin.psycopg, "connect", lambda **kw: FakePg(log, {"postgres"}))
    res = pg_admin.provision(Settings(POSTGRES_USER="app", POSTGRES_PASSWORD=None), "postgres", "admin-pw")
    assert res["ok"] is False and res["steps"][-1]["step"] == "role" and res["steps"][-1]["status"] == "fail"
    assert "POSTGRES_PASSWORD" in res["steps"][-1]["detail"] and "run this again" in res["steps"][-1]["detail"]
    assert not any(s.startswith("CREATE") for s in log)


# ---- on/off switches: what builds on Kafka goes off with it ---------------------------------------------------------------------
def test_switching_kafka_off_switches_off_what_builds_on_it(client, env, tmp_path):
    env(KAFKA_ENABLED="true", POSTGRES_ENABLED="true", KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:1", KAFKA_SCHEMA_REGISTRY_URL="http://127.0.0.1:1",
        CONNECT_URL="http://127.0.0.1:1", CMF_URL="http://127.0.0.1:1")
    by_id = lambda d: {s["id"]: s for s in d["services"]}
    d = by_id(client.get("/api/connections").json())
    assert d["schema_registry"]["needs"] == ["Kafka"] and d["connect"]["needs"] == ["Kafka", "PostgreSQL"] and d["flink"]["needs"] == ["Kafka"]
    assert all(d[s]["enabled"] and not d[s]["blocked_by"] for s in ("schema_registry", "connect", "flink"))
    assert settings.registry_url and settings.connect_url and settings.cmf_url

    d = by_id(client.put("/api/connections", json={"values": {"KAFKA_ENABLED": False}}).json())
    assert [d[s]["blocked_by"] for s in ("schema_registry", "connect", "flink")] == [["Kafka"]] * 3
    assert (settings.registry_url, settings.connect_url, settings.cmf_url) == (None, None, None)
    assert settings.KAFKA_SCHEMA_REGISTRY_URL and settings.kafka_message_format == "avro"         # the address stays, it is only not used
    assert settings.why_off("registry") == "Schema Registry is off because Kafka is switched off"
    states = {p["service"]: (p["state"], p["headline"]) for p in client.get("/api/probe?service=schema_registry,connect,flink").json()["services"]}
    assert all(state == "disabled" and "Kafka is switched off" in text for state, text in states.values()), states
    assert client.get("/api/analytics/values").json()["available"] is False

    client.put("/api/connections", json={"values": {"KAFKA_ENABLED": None}})                     # back to the environment: nothing stays stored
    stored = tmp_path / connections.FILE_NAME
    assert (not stored.exists() or json.loads(stored.read_text()) == {}) and settings.registry_url

    d = by_id(client.put("/api/connections", json={"values": {"POSTGRES_ENABLED": False}}).json())      # Debezium also needs PostgreSQL
    assert d["connect"]["blocked_by"] == ["PostgreSQL"] and not d["flink"]["blocked_by"] and settings.connect_url is None and settings.cmf_url
    client.delete("/api/connections")

    for key, name in (("SCHEMA_REGISTRY_ENABLED", "registry_url"), ("CONNECT_ENABLED", "connect_url"), ("FLINK_ENABLED", "cmf_url")):
        assert client.put("/api/connections", json={"values": {key: False}}).status_code == 200
        assert getattr(settings, name) is None
        assert client.put("/api/connections", json={"values": {key: None}}).status_code == 200 and getattr(settings, name)


def test_the_registry_cannot_be_switched_off_while_kafka_sends_avro(client, env):
    env(KAFKA_ENABLED="true", KAFKA_MESSAGE_FORMAT="avro", KAFKA_SCHEMA_REGISTRY_URL="http://127.0.0.1:1")
    r = client.put("/api/connections", json={"values": {"SCHEMA_REGISTRY_ENABLED": False}})
    assert r.status_code == 422 and "cannot be switched off while Kafka sends Avro" in r.json()["detail"]
    assert settings.registry_url


def test_a_page_of_another_site_cannot_start_a_write(client):
    assert client.post("/api/stream/run", headers={"Origin": "https://evil.example"}).status_code == 403
    assert client.delete("/api/connections", headers={"Origin": "https://evil.example"}).status_code == 403
    assert client.get("/api/connections", headers={"Origin": "https://evil.example"}).status_code == 200        # reading is open
    assert client.delete("/api/connections", headers={"Origin": "http://testserver"}).status_code == 200         # the page itself
    assert client.delete("/api/connections").status_code == 200                                                  # curl, scripts


# ---- review of 14 December: queue, sends, CronJob loop, analytics memory ------------------------------------------------------
def test_a_broken_round_does_not_end_the_cronjob_run(monkeypatch):
    from app import service
    calls = []

    def boom(trigger):
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("unexpected")
        return {"ok": True, "duration_ms": 1, "customers": 1, "updates": 0, "results": []}
    monkeypatch.setattr(service, "stream_round", boom)
    monkeypatch.setattr(service.time, "sleep", lambda s: None)
    out = service.stream_loop(interval=1, duration=2)
    assert len(calls) >= 2 and out["failed"] == 1 and out["rounds"] == len(calls)


def test_an_unknown_target_in_stream_sinks_fails_only_itself(monkeypatch):
    from app import service
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    out = service.stream_round("cron", sinks=["postgress"], customers=1, updates=0)
    assert out["ok"] is False and "not a target" in out["results"][0]["message"]


def test_the_queue_refuses_more_than_it_can_hold_and_frees_its_places():
    import threading
    from app import service
    q, gate = service.JobQueue(waiting=1), threading.Event()
    f1 = q.submit("a1", gate.wait, 5)
    q.submit("a2", lambda: None)
    try:
        q.submit("a3", lambda: None)
        raise AssertionError("a third job must be refused")
    except service.Busy:
        pass
    gate.set(); f1.result(5)
    for _ in range(50):
        if q.busy() == 0:
            break
        time.sleep(0.02)
    assert q.busy() == 0
    q.submit("a4", lambda: None).result(5)


def test_a_dataset_is_not_sent_twice_to_the_same_target_at_once(tmp_path, monkeypatch):
    import threading
    from app import service
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    jid = service.new_job()
    service.write_meta(jid, status="completed")
    gate = threading.Event()
    monkeypatch.setattr(service, "_send_job", lambda *a: (gate.wait(5), service.WriteResult("postgres", True, 3, 3, "ok"))[1])
    sid, fut = service.start_send(jid, "postgres")
    try:
        service.start_send(jid, "postgres")
        raise AssertionError("the second send must be refused")
    except service.AlreadySending:
        pass
    assert service.send_state(jid, sid) == {"state": "running"}
    gate.set()
    body = fut.result(5)
    assert body["success"] is True and service.send_state(jid, sid)["state"] == "done"
    meta = service.read_meta(jid)
    assert not meta.get("sending") and meta["sent"][-1]["sink"] == "postgres"
    sid2, fut2 = service.start_send(jid, "postgres")             # after the first one ended a new send is fine
    fut2.result(5)


def test_a_pending_job_whose_pod_is_gone_is_reported_as_failed(tmp_path, monkeypatch):
    import os
    from app import service
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    jid = service.new_job()
    meta = service.read_meta(jid)
    assert meta["status"] == "pending" and not service.stale(meta, jid)
    old = time.time() - service.STALE_SECONDS - 5
    os.utime(tmp_path / jid / "meta.json", (old, old))
    assert service.stale(meta, jid)


def test_cleanup_never_deletes_a_job_whose_meta_cannot_be_read(tmp_path, monkeypatch):
    from app import service
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    jid = service.new_job()
    (tmp_path / jid / "meta.json").write_text("{half")
    assert service.cleanup_old_jobs() == 0 and (tmp_path / jid).exists()


def test_the_generate_summary_counts_the_real_fields_not_the_governance_tags(tmp_path, monkeypatch):
    from app import service
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    jid = service.new_job()
    off = dict(missing_emails=0, malformed_emails=0, missing_marital_status=0, out_of_range_ages=100)
    # the "anomaly" ages 20 to 30 are valid ages: planted, but no defect under the rule
    cfg = service.build_config("en_US", 20, off, {"normal": {"min": 30, "max": 60}, "anomaly": {"min": 20, "max": 30}})
    service.run_generation(jid, cfg)
    meta = service.read_meta(jid)
    assert meta["status"] == "completed" and meta["planted"].get("outofrangeage", 0) > 0
    assert meta["flagged"] == 0 and meta["governance"]["outofrangeage"] == 0


def test_the_sampler_alone_does_not_keep_the_values_reads_alive():
    from app.features import analytics as an
    an.sampler.last_values_request = 0.0
    try:
        an.build_values(5, viewer=False)
    except Exception:
        pass
    assert an.sampler.last_values_request == 0.0


def test_only_the_needed_fields_of_a_silver_row_are_kept():
    from app.features import analytics as an
    row = {"policy_status": "Active", "premium_amount": 1.0, "first_name": "A", "street_address": "x", "source_system": "pg"}
    assert an.slim("silver_policies", row) == {"policy_status": "Active", "premium_amount": 1.0, "source_system": "pg"}
    assert an.slim("gold_kpis", row) is row


def test_the_scheduled_stream_settings_are_shown_as_the_form_writes_them():
    from app.features import cron
    s = cron._canonical({"STREAM_LOCALE": "de_DE", "STREAM_SINKS": "Kafka, postgres"})
    assert s == {"STREAM_LOCALE": "de", "STREAM_SINKS": "postgres,kafka"}
    assert cron._canonical({"STREAM_LOCALE": "en", "STREAM_SINKS": ""})["STREAM_LOCALE"] == "en_US"


def test_the_demo_page_is_part_of_the_application():
    from fastapi.testclient import TestClient
    from app.api import app
    c = TestClient(app)
    html = c.get("/").text
    assert 'id="view-demo"' in html and 'id="modeSeg"' in html and "/static/demo.js" in html and 'data-view="demo"' in html
    assert c.get("/static/demo.js").status_code == 200 and c.get("/static/demo.css").status_code == 200
    assert 'id="modeSeg"' not in c.get("/api-docs").text          # the switch belongs to the application, not to the documentation pages
