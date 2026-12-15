"""Schema export, register-if-missing and the evolution demo. A fake registry stands in for the real one; a live check runs when
TEST_SCHEMA_REGISTRY points at one (a throwaway demo subject, deleted afterwards)."""
import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import schemas as schema_lib
from app.api import app
from app.config import Settings, settings
from app.features import schema_tools as st
from app.sinks.kafka import CUSTOMER_SCHEMA, POLICY_SCHEMA

ROOT = Path(__file__).resolve().parent.parent


class FakeRegistry:
    """The parts of a Schema Registry the tools use, with BACKWARD checking of added and retyped fields."""

    def __init__(self, level="BACKWARD"):
        self.subj: dict[str, list[str]] = {}
        self.ids: dict[str, int] = {}
        self.level, self.own = level, {}
        self.calls: list[tuple] = []

    def _id(self, text):
        canon = json.dumps(json.loads(text), sort_keys=True)
        return self.ids.setdefault(canon, len(self.ids) + 1)

    def subjects(self):
        return sorted(self.subj)

    def version_numbers(self, subject):
        return list(range(1, len(self.subj.get(subject, [])) + 1))

    def version(self, subject, version="latest"):
        vs = self.subj.get(subject)
        if not vs:
            raise st.RegistryError(404, 40401, f"Subject '{subject}' not found.")
        n = len(vs) if version == "latest" else int(version)
        return {"subject": subject, "version": n, "id": self._id(vs[n - 1]), "schema": vs[n - 1]}

    def lookup(self, subject, text):
        for n, v in enumerate(self.subj.get(subject, []), 1):
            if json.loads(v) == json.loads(text):
                return {"subject": subject, "version": n, "id": self._id(v)}
        return None

    def compatibility(self, subject=None):
        return self.own.get(subject) if subject else self.level

    def mode(self):
        return "READWRITE"

    def _check(self, subject, text):
        level = self.own.get(subject, self.level)
        if level == "NONE" or not self.subj.get(subject):
            return []
        old = {f["name"]: f for f in json.loads(self.subj[subject][-1])["fields"]}
        problems = []
        for f in json.loads(text)["fields"]:
            if f["name"] not in old and "default" not in f:
                problems.append(f"{{errorType:'READER_FIELD_MISSING_DEFAULT_VALUE', description:'The field {f['name']} has no default value', additionalInfo:'{f['name']}'}}")
            elif f["name"] in old and old[f["name"]]["type"] != f["type"]:
                problems.append("{errorType:'TYPE_MISMATCH', description:'The type of a field does not match', additionalInfo:'reader type: STRING not compatible with writer type: INT'}")
        return problems

    def register(self, subject, text):
        self.calls.append(("register", subject))
        if self._check(subject, text):
            raise st.RegistryError(409, 409, "Schema being registered is incompatible with an earlier schema")
        self.subj.setdefault(subject, []).append(text)
        return {"id": self._id(text)}

    def test_compatibility(self, subject, text):
        self.calls.append(("test", subject))
        problems = self._check(subject, text)
        if not problems:
            return {"is_compatible": True}
        return {"is_compatible": False, "messages": [*problems, "{oldSchemaVersion: 1}", "{oldSchema: '{...}'}", "{validateFields: 'false', compatibility: 'BACKWARD'}"]}

    def set_compatibility(self, subject, level):
        self.own[subject] = level

    def delete_config(self, subject):
        self.own.pop(subject, None)

    def delete_subject(self, subject, permanent=False):
        self.calls.append(("delete", subject, permanent))
        if subject not in self.subj:
            raise st.RegistryError(404, 40401, "not found")
        if permanent:
            del self.subj[subject]


def cfg(**kw):
    base = {"KAFKA_ENABLED": True, "KAFKA_SCHEMA_REGISTRY_URL": "http://registry:8081"}
    return Settings(**{**base, **kw})


@pytest.fixture
def client():
    return TestClient(app)


# ---- export ---------------------------------------------------------------------------------------------------------------------
def test_the_avsc_files_equal_the_code_constants():
    for name, code in (("customer.avsc", CUSTOMER_SCHEMA), ("policy.avsc", POLICY_SCHEMA)):
        text = (ROOT / "schemas" / name).read_text(encoding="utf-8")
        assert text == st.avsc_text(code), f"schemas/{name} is out of date: run python -m app.cli schemas export"
        assert json.loads(text) == code


def test_the_cli_writes_the_same_files(tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("KAFKA_", "POSTGRES_"))}
    r = subprocess.run([sys.executable, "-m", "app.cli", "schemas", "export", "--dir", str(tmp_path)], cwd=ROOT, env=env,
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    for name in ("customer.avsc", "policy.avsc"):
        assert (tmp_path / name).read_text() == (ROOT / "schemas" / name).read_text()


def test_the_cli_register_says_when_no_registry_is_set():
    env = {k: v for k, v in os.environ.items() if not k.startswith(("KAFKA_", "POSTGRES_"))}
    r = subprocess.run([sys.executable, "-m", "app.cli", "schemas", "register"], cwd=ROOT, env=env, capture_output=True, text=True)
    assert r.returncode == 2 and "No Schema Registry address" in (r.stdout + r.stderr)


def test_export_gives_schema_body_and_a_curl_without_credentials(client, monkeypatch):
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", "https://psrc-1.example.cloud")
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_API_KEY", "REALKEY123")
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_API_SECRET", "REALSECRET456")
    r = client.get("/api/schemas/export")
    assert r.status_code == 200
    raw = r.text
    assert "REALKEY123" not in raw and "REALSECRET456" not in raw
    items = r.json()["schemas"]
    assert [i["subject"] for i in items] == [f"{settings.KAFKA_CUSTOMER_TOPIC}-value", f"{settings.KAFKA_POLICY_TOPIC}-value"]
    c = items[0]
    assert c["schema"] == CUSTOMER_SCHEMA and c["avsc"] == st.avsc_text(CUSTOMER_SCHEMA)
    assert c["body"]["schemaType"] == "AVRO" and json.loads(c["body"]["schema"]) == CUSTOMER_SCHEMA
    assert f"https://psrc-1.example.cloud/subjects/{c['subject']}/versions" in c["curl"]
    assert '-u "<API_KEY>:<API_SECRET>"' in c["curl"]
    # the -d argument of the curl is exactly the request body
    data = c["curl"].split("-d '", 1)[1].rsplit("'", 1)[0]
    assert json.loads(data) == c["body"]


def test_curl_without_a_login_and_without_an_address(monkeypatch):
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", None)
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_API_KEY", None)
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", None)
    curl = st.export()["schemas"][0]["curl"]
    assert curl.startswith('curl -X POST "http://localhost:8081/subjects/') and "-u " not in curl


def test_an_address_with_a_password_is_masked_in_the_curl(monkeypatch):
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", "https://user:hunter2@registry.example")
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    assert "hunter2" not in json.dumps(st.export())


# ---- register ---------------------------------------------------------------------------------------------------------------------
def test_register_missing_registers_then_reports_existing():
    reg, c = FakeRegistry(), cfg()
    first = st.register_missing(c, reg)
    assert first["ok"] and first["outcome"] == "registered"
    assert [r["status"] for r in first["results"]] == ["registered", "registered"]
    assert all(r["version"] == 1 and r["id"] for r in first["results"])
    again = st.register_missing(c, reg)
    assert again["ok"] and again["outcome"] == "existed" and [r["status"] for r in again["results"]] == ["existed", "existed"]
    assert sum(1 for call in reg.calls if call[0] == "register") == 2          # the second run registered nothing


def test_register_missing_only_adds_the_missing_one_and_never_touches_a_changed_subject():
    reg, c = FakeRegistry(), cfg()
    customer, policy = st.generator_schemas(c)
    reg.subj[customer["subject"]] = [json.dumps(customer["schema"])]
    other = {**POLICY_SCHEMA, "fields": POLICY_SCHEMA["fields"][:-1]}
    reg.subj[policy["subject"]] = [json.dumps(other)]
    res = st.register_missing(c, reg)
    assert [r["status"] for r in res["results"]] == ["existed", "existed"]
    assert res["results"][0]["matches"] is True and res["results"][1]["matches"] is False
    assert reg.calls == [] and len(reg.subj[policy["subject"]]) == 1


def test_register_missing_without_a_registry_is_an_answer_not_an_error(client, monkeypatch):
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", None)
    r = client.post("/api/schemas/register")
    assert r.status_code == 200
    assert r.json()["configured"] is False and r.json()["ok"] is False and "No Schema Registry" in r.json()["message"]
    assert client.get("/api/schemas/demo").status_code == 200
    d = client.post("/api/schemas/demo", json={"step": "start"})
    assert d.status_code == 200 and d.json()["outcome"] == "unconfigured"


def test_register_missing_reports_the_registrys_reason():
    class Refusing(FakeRegistry):
        def register(self, subject, text):
            raise st.RegistryError(422, 42205, "Subject is in read-only mode")
    res = st.register_missing(cfg(), Refusing())
    assert not res["ok"] and res["outcome"] == "failed"
    assert all(r["status"] == "failed" and "read-only mode" in r["message"] for r in res["results"])


def test_register_missing_when_the_registry_is_not_reachable(client, monkeypatch):
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", "http://127.0.0.1:9")
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    r = client.post("/api/schemas/register")
    assert r.status_code == 200 and r.json()["ok"] is False and "not reachable" in r.json()["message"]
    d = client.get("/api/schemas/demo")
    assert d.status_code == 200 and d.json()["reachable"] is False


# ---- the evolution demo ---------------------------------------------------------------------------------------------------------
def test_the_demo_walks_through_all_steps_on_the_demo_subject_only():
    reg, c = FakeRegistry(), cfg()
    real = st.generator_schemas(c)[0]["subject"]
    reg.subj[real] = [json.dumps(CUSTOMER_SCHEMA)]
    subject = st.DEFAULT_DEMO_SUBJECT
    assert st.demo_state(c, reg)["next"] == "start"

    assert st.demo_step("compatible", c, reg)["outcome"] == "needs_start"
    r = st.demo_step("start", c, reg)
    assert r["outcome"] == "registered" and r["version"] == 1 and r["state"]["next"] == "compatible"
    assert reg.own[subject] == "BACKWARD"
    assert st.demo_step("start", c, reg)["outcome"] == "already"

    r = st.demo_step("compatible", c, reg)
    assert r["outcome"] == "registered" and r["version"] == 2 and r["diff"]["added"] == ["LoyaltyTier"]
    assert r["state"]["next"] == "incompatible" and [v["version"] for v in r["state"]["versions"]] == [1, 2]
    assert st.demo_step("compatible", c, reg)["outcome"] == "already"

    before, calls = list(reg.subj[subject]), len(reg.calls)
    r = st.demo_step("incompatible", c, reg)
    assert r["outcome"] == "refused" and len(r["attempts"]) == 2
    assert all(not a["compatible"] and a["messages"] for a in r["attempts"])
    assert not any("oldSchema" in m or "validateFields" in m for a in r["attempts"] for m in a["messages"])     # only reasons are shown
    assert r["attempts"][0]["diff"]["changed"] == [{"name": "CustID", "from": "int", "to": "string"}]
    assert r["attempts"][1]["diff"]["added"] == ["Segment"]
    assert reg.subj[subject] == before                                  # nothing incompatible was stored
    assert [call[0] for call in reg.calls[calls:]] == ["test", "test"]      # it only asked the registry, it never registered

    r = st.demo_step("reset", c, reg)
    assert r["outcome"] == "removed" and subject not in reg.subj and r["state"]["next"] == "start"
    assert [call for call in reg.calls if call[0] == "delete"] == [("delete", subject, False), ("delete", subject, True)]
    assert reg.subj[real] == [json.dumps(CUSTOMER_SCHEMA)]               # the real subject was never touched
    assert st.demo_step("reset", c, reg)["outcome"] == "nothing"


def test_the_demo_says_so_when_the_registry_would_accept_a_breaking_change():
    reg, c = FakeRegistry(level="NONE"), cfg()

    class NoSubjectRule(FakeRegistry):
        def set_compatibility(self, subject, level):
            raise st.RegistryError(403, 40301, "no rights")
    reg = NoSubjectRule(level="NONE")
    r = st.demo_step("start", c, reg)
    assert r["outcome"] == "registered" and "could not be set" in r["message"]
    st.demo_step("compatible", c, reg)
    r = st.demo_step("incompatible", c, reg)
    assert r["outcome"] == "not_refused" and "NONE" in r["message"]
    assert len(reg.subj[st.DEFAULT_DEMO_SUBJECT]) == 2                  # the check stored nothing


def test_the_demo_never_runs_on_a_real_subject_or_a_name_without_demo(monkeypatch):
    c = cfg()
    reg = FakeRegistry()
    real = st.generator_schemas(c)[0]["subject"]
    for name in (real, "insurance.cdc.customers-value", "something-value", "demo/../x"):
        monkeypatch.setenv("SCHEMA_DEMO_SUBJECT", name)
        monkeypatch.setattr(st.settings, "CDC_CUSTOMER_TOPIC", "insurance.cdc.customers")
        r = st.demo_step("reset", cfg(CDC_CUSTOMER_TOPIC="insurance.cdc.customers"), reg)
        assert r["outcome"] == "blocked" and not r["ok"], name
    assert reg.calls == []
    monkeypatch.setenv("SCHEMA_DEMO_SUBJECT", "my.demo.subject-value")
    assert st.demo_step("start", c, reg)["subject"] == "my.demo.subject-value" and "my.demo.subject-value" in reg.subj


def test_the_demo_endpoints(client, monkeypatch):
    reg = FakeRegistry()
    monkeypatch.setattr(st, "make_registry", lambda cfg=None: reg)
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", "http://registry:8081")
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    s = client.get("/api/schemas/demo").json()
    assert s["subject"] == "insurance.demo.evolution-value" and s["next"] == "start" and s["steps"]["start"] is True
    assert client.post("/api/schemas/demo", json={"step": "start"}).json()["outcome"] == "registered"
    assert client.post("/api/schemas/demo", json={"step": "nonsense"}).status_code == 422
    assert client.post("/api/schemas/register").json()["outcome"] == "registered"
    assert client.post("/api/schemas/register").json()["outcome"] == "existed"


# ---- the real registry, when there is one ---------------------------------------------------------------------------------------
@pytest.mark.skipif(not os.environ.get("TEST_SCHEMA_REGISTRY"), reason="set TEST_SCHEMA_REGISTRY=http://localhost:8081 to run against a real registry")
def test_demo_against_a_real_registry(monkeypatch):
    subject = f"insurance.demo.test-{uuid.uuid4().hex[:8]}-value"
    monkeypatch.setenv("SCHEMA_DEMO_SUBJECT", subject)
    c = cfg(KAFKA_SCHEMA_REGISTRY_URL=os.environ["TEST_SCHEMA_REGISTRY"])
    try:
        assert st.demo_step("start", c)["outcome"] == "registered"
        assert st.demo_step("compatible", c)["outcome"] == "registered"
        r = st.demo_step("incompatible", c)
        assert r["outcome"] == "refused" and all(a["messages"] for a in r["attempts"]), r
        assert [v["version"] for v in st.demo_state(c)["versions"]] == [1, 2]
    finally:
        assert st.demo_step("reset", c)["outcome"] in ("removed", "nothing")
    assert not st.demo_state(c)["exists"]


def test_diff_helper_still_describes_the_demo_change():
    old = schema_lib.fields_of(CUSTOMER_SCHEMA)
    new = schema_lib.fields_of(st._with_field(CUSTOMER_SCHEMA, st.NEW_OPTIONAL_FIELD))
    assert schema_lib.diff(old, new) == {"added": ["LoyaltyTier"], "removed": [], "changed": []}
