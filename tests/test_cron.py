"""Control of the scheduled stream: the Kubernetes client (app/kube.py) and the endpoints (app/features/cron.py), tested against a
small fake Kubernetes API on a local port. `PYTHONPATH=. python tests/test_cron.py 8799` starts the same fake for a look at the page."""
import json
import os
import re
import shutil
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import kube
from app.api import app
from app.config import Settings, settings

NS, CRON, CM = "confluent", "insurance-datagen-stream", "datagen-config"
TOKEN = "fake-token-number-one"


class Fake:
    """The state of the fake cluster and a record of what was asked."""
    def __init__(self):
        self.suspend = False
        self.data = {"STREAM_CUSTOMERS": "5", "STREAM_UPDATES": "3", "STREAM_INTERVAL_SECONDS": "10", "STREAM_SINKS": "postgres",
                     "STREAM_MISSING_EMAILS": "5", "POSTGRES_HOST": "db", "KAFKA_BOOTSTRAP_SERVERS": "kafka:9071"}
        self.forbid: set[str] = set()          # "get cronjob", "patch cronjob", "get configmap", "patch configmap", "list jobs", "review"
        self.missing: set[str] = set()         # "cronjob", "configmap"
        self.log: list[dict] = []
        self.allowed = {"patch cronjob": True, "patch configmap": True}
        self.jobs = [self.job(f"{CRON}-{n}", f"2026-12-10T10:0{n}:00Z", state) for n, state in
                     ((1, "ok"), (2, "ok"), (3, "failed"), (4, "ok"), (5, "ok"), (6, "ok"))]
        self.jobs.append(self.job("insurance-datagen-init", "2026-12-10T09:00:00Z", "ok", owner=None))
        self.jobs.append(self.job("other-" + CRON, "2026-12-10T10:09:00Z", "ok", owner="some-other-cronjob"))

    @staticmethod
    def job(name, created, state, owner=CRON):
        status = {"startTime": created, "completionTime": created.replace(":00Z", ":48Z"), "succeeded": 1,
                  "conditions": [{"type": "Complete", "status": "True"}]}
        if state == "failed":
            status = {"startTime": created, "failed": 1, "conditions": [{"type": "Failed", "status": "True", "reason": "DeadlineExceeded",
                                                                         "lastTransitionTime": created.replace(":00Z", ":58Z")}]}
        meta = {"name": name, "creationTimestamp": created}
        if owner:
            meta["ownerReferences"] = [{"kind": "CronJob", "name": owner}]
        return {"metadata": meta, "status": status}


def _handler(fake: Fake):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, body):
            raw = json.dumps(body).encode()
            self.send_response(code); self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw))); self.end_headers(); self.wfile.write(raw)

        def _denied(self, verb, what):
            self._send(403, {"kind": "Status", "code": 403, "message": f'{what}s "x" is forbidden: User "system:serviceaccount:{NS}:insurance-datagen" '
                                                                       f'cannot {verb} resource "{what}s" in the namespace "{NS}"'})

        def _handle(self, method):
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n)) if n else None
            fake.log.append({"method": method, "path": self.path, "body": body, "auth": self.headers.get("Authorization"),
                             "type": self.headers.get("Content-Type")})
            p = self.path
            if p.endswith("/selfsubjectaccessreviews"):
                a = body["spec"]["resourceAttributes"]
                key = f'{a["verb"]} {a["resource"][:-1]}'
                return self._send(201, {"status": {"allowed": fake.allowed.get(key, True)}})
            if f"/cronjobs/{CRON}" in p:
                key = f"{'get' if method == 'GET' else 'patch'} cronjob"
                if "cronjob" in fake.missing:
                    return self._send(404, {"kind": "Status", "code": 404, "message": "not found"})
                if key in fake.forbid:
                    return self._denied(key.split()[0], "cronjob")
                if method == "PATCH":
                    fake.suspend = bool(body["spec"]["suspend"])
                return self._send(200, {"metadata": {"name": CRON}, "spec": {"schedule": "* * * * *", "suspend": fake.suspend},
                                        "status": {"lastScheduleTime": "2026-12-10T10:06:00Z", "lastSuccessfulTime": "2026-12-10T10:05:48Z",
                                                   "active": [{"name": "x"}]}})
            if f"/configmaps/{CM}" in p:
                key = f"{'get' if method == 'GET' else 'patch'} configmap"
                if "configmap" in fake.missing:
                    return self._send(404, {"kind": "Status", "code": 404, "message": "not found"})
                if key in fake.forbid:
                    return self._denied(key.split()[0], "configmap")
                if method == "PATCH":
                    fake.data.update(body["data"])
                return self._send(200, {"metadata": {"name": CM}, "data": dict(fake.data)})
            if p.endswith("/jobs"):
                if "list jobs" in fake.forbid:
                    return self._denied("list", "job")
                return self._send(200, {"items": fake.jobs})
            self._send(404, {"message": "unknown path " + p})

        def do_GET(self): self._handle("GET")
        def do_PATCH(self): self._handle("PATCH")
        def do_POST(self): self._handle("POST")
    return H


def serve(port: int = 0):
    fake = Fake()
    srv = ThreadingHTTPServer(("127.0.0.1", port), _handler(fake))
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
    return fake, srv


@pytest.fixture
def cluster(tmp_path, monkeypatch):
    fake, srv = serve()
    token = tmp_path / "token"; token.write_text(TOKEN)
    ns = tmp_path / "namespace"; ns.write_text(NS)
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "KUBERNETES_SERVICE_HOST", "CRON_NAME", "CRON_CONFIGMAP"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    for k in ("POSTGRES_ENABLED", "KAFKA_ENABLED", "ORACLE_ENABLED"):          # the environment the CronJob would read
        monkeypatch.setenv(k, "true")
    monkeypatch.setenv("KUBE_API_URL", f"http://127.0.0.1:{srv.server_port}")
    monkeypatch.setenv("KUBE_TOKEN_FILE", str(token))
    monkeypatch.setenv("KUBE_NAMESPACE_FILE", str(ns))
    fake.token_file = token
    yield fake
    srv.shutdown()


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


def _asked(fake, method, kind):
    return [r for r in fake.log if r["method"] == method and kind in r["path"]]


# ---- available ----------------------------------------------------------------------------------------------------------------
def test_state_in_a_cluster_with_the_rights(client, cluster):
    r = client.get("/api/cron")
    assert r.status_code == 200
    s = r.json()
    assert s["available"] is True and s["reason"] == "" and s["namespace"] == NS
    assert s["cronjob"] == {"name": CRON, "schedule": "* * * * *", "suspended": False, "last_schedule": "2026-12-10T10:06:00Z",
                            "last_success": "2026-12-10T10:05:48Z", "active": 1}
    # only the allowlisted keys of the ConfigMap, never the database host or the Kafka address
    assert set(s["settings"]) == set(kube.SETTING_KEYS) and "POSTGRES_HOST" not in s["settings"]
    assert s["settings"]["STREAM_CUSTOMERS"] == "5" and s["settings"]["STREAM_SINKS"] == "postgres"
    # keys the ConfigMap does not hold show the application's default and are named
    assert "STREAM_LOCALE" in s["defaulted"] and s["settings"]["STREAM_LOCALE"] == "en_US" and s["settings"]["STREAM_OUT_OF_RANGE_AGES"] == "1"
    assert s["can"] == {"suspend": True, "settings": True}
    assert "next run" in s["note"] and "restart" in s["note"]


def test_the_last_five_jobs_of_this_cronjob_only(client, cluster):
    jobs = client.get("/api/cron").json()["jobs"]
    assert len(jobs) == 5
    assert [j["name"] for j in jobs] == [f"{CRON}-{n}" for n in (6, 5, 4, 3, 2)]       # newest first, init Job and foreign owner left out
    failed = next(j for j in jobs if j["name"] == f"{CRON}-3")
    assert failed["state"] == "failed" and failed["reason"] == "DeadlineExceeded" and failed["duration_s"] == 58
    ok = jobs[0]
    assert ok["state"] == "succeeded" and ok["duration_s"] == 48 and ok["start"] == "2026-12-10T10:06:00Z"


def test_the_token_is_read_on_every_call_and_never_shown(client, cluster):
    client.get("/api/cron")
    cluster.token_file.write_text("rotated-token")
    r = client.get("/api/cron")
    auths = {x["auth"] for x in cluster.log}
    assert auths == {"Bearer " + TOKEN, "Bearer rotated-token"}
    assert "rotated-token" not in r.text and TOKEN not in r.text


def test_names_come_from_the_environment(client, cluster, monkeypatch):
    monkeypatch.setenv("CRON_NAME", "another-cron")
    s = client.get("/api/cron").json()
    assert s["available"] is False and "another-cron" in s["reason"] and s["names"]["cronjob"] == "another-cron"


# ---- not available -------------------------------------------------------------------------------------------------------------
def test_not_in_kubernetes_is_a_plain_answer(client, monkeypatch, tmp_path):
    for k in ("KUBE_API_URL", "KUBERNETES_SERVICE_HOST"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("KUBE_TOKEN_FILE", str(tmp_path / "none"))
    r = client.get("/api/cron")
    assert r.status_code == 200
    s = r.json()
    assert s["available"] is False and "not running in Kubernetes" in s["reason"] and s["cronjob"] is None and s["jobs"] == []
    for call in (client.post("/api/cron/suspend", json={"suspended": True}), client.put("/api/cron/settings", json={"STREAM_CUSTOMERS": 3})):
        assert call.status_code == 409 and "not running in Kubernetes" in call.json()["detail"]


def test_no_token_in_the_pod(client, cluster, tmp_path, monkeypatch):
    monkeypatch.setenv("KUBE_TOKEN_FILE", str(tmp_path / "missing"))
    s = client.get("/api/cron").json()
    assert s["available"] is False and "token" in s["reason"] and cluster.log == []


def test_403_on_the_cronjob_names_the_missing_right(client, cluster):
    cluster.forbid = {"get cronjob"}
    r = client.get("/api/cron")
    assert r.status_code == 200
    s = r.json()
    assert s["available"] is False and s["cronjob"] is None
    assert "Missing right: get the CronJob insurance-datagen-stream" in s["reason"]
    assert f"system:serviceaccount:{NS}:insurance-datagen" in s["reason"] and "openshift/datagen.yaml" in s["reason"]


def test_404_on_the_cronjob(client, cluster):
    cluster.missing = {"cronjob"}
    s = client.get("/api/cron").json()
    assert s["available"] is False and "does not exist in namespace confluent" in s["reason"]


def test_the_cluster_cannot_be_reached(client, cluster, monkeypatch):
    monkeypatch.setenv("KUBE_API_URL", "http://127.0.0.1:9")                 # nothing listens on the discard port
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    r = client.get("/api/cron")
    assert r.status_code == 200 and r.json()["available"] is False and "cannot be reached" in r.json()["reason"]


def test_a_part_that_is_missing_does_not_hide_the_rest(client, cluster):
    cluster.forbid = {"get configmap", "list jobs"}
    s = client.get("/api/cron").json()
    assert s["available"] is True and s["settings"] is None and "Missing right: get the ConfigMap datagen-config" in s["settings_reason"]
    assert s["jobs"] == [] and "Missing right: list the Jobs" in s["jobs_reason"]
    assert s["can"] == {"suspend": True, "settings": False}


def test_a_read_only_service_account_sees_the_state_but_may_not_change_it(client, cluster):
    cluster.allowed = {"patch cronjob": False, "patch configmap": False}
    assert client.get("/api/cron").json()["can"] == {"suspend": False, "settings": False}
    cluster.forbid = {"patch cronjob", "patch configmap"}                       # and the cluster agrees when it is tried
    r = client.post("/api/cron/suspend", json={"suspended": True})
    assert r.status_code == 409 and "Missing right: patch the CronJob" in r.json()["detail"]
    r = client.put("/api/cron/settings", json={"STREAM_CUSTOMERS": 9})
    assert r.status_code == 409 and "Missing right: patch the ConfigMap" in r.json()["detail"]
    assert cluster.suspend is False and cluster.data["STREAM_CUSTOMERS"] == "5"


# ---- suspend and resume -------------------------------------------------------------------------------------------------------
def test_pause_and_resume(client, cluster):
    r = client.post("/api/cron/suspend", json={"suspended": True})
    assert r.status_code == 200 and r.json()["cronjob"]["suspended"] is True and cluster.suspend is True
    patch = _asked(cluster, "PATCH", "cronjobs")[-1]
    assert patch["body"] == {"spec": {"suspend": True}} and patch["type"] == "application/merge-patch+json"
    assert client.get("/api/cron").json()["cronjob"]["suspended"] is True
    r = client.post("/api/cron/suspend", json={"suspended": False})
    assert r.status_code == 200 and r.json()["cronjob"]["suspended"] is False and cluster.suspend is False
    assert "next run" in r.json()["note"]


@pytest.mark.parametrize("body", [{"suspended": "yes"}, {"suspended": 1}, {}, {"suspend": True}])
def test_suspend_wants_a_real_boolean(client, cluster, body):
    assert client.post("/api/cron/suspend", json=body).status_code == 422
    assert _asked(cluster, "PATCH", "cronjobs") == []


# ---- settings -----------------------------------------------------------------------------------------------------------------
def test_settings_are_patched_as_strings_and_nothing_else_changes(client, cluster):
    body = {"STREAM_CUSTOMERS": 12, "STREAM_UPDATES": "4", "STREAM_INTERVAL_SECONDS": 20, "STREAM_LOCALE": "de",
            "STREAM_MISSING_EMAILS": 7.5, "STREAM_MALFORMED_EMAILS": 0, "STREAM_MISSING_MARITAL": 100, "STREAM_OUT_OF_RANGE_AGES": "2",
            "STREAM_SINKS": ["postgres", "kafka"]}
    r = client.put("/api/cron/settings", json=body)
    assert r.status_code == 200, r.text
    patch = _asked(cluster, "PATCH", "configmaps")[-1]
    assert patch["type"] == "application/merge-patch+json"
    assert patch["body"] == {"data": {"STREAM_CUSTOMERS": "12", "STREAM_UPDATES": "4", "STREAM_INTERVAL_SECONDS": "20", "STREAM_LOCALE": "de",
                                      "STREAM_MISSING_EMAILS": "7.5", "STREAM_MALFORMED_EMAILS": "0", "STREAM_MISSING_MARITAL": "100",
                                      "STREAM_OUT_OF_RANGE_AGES": "2", "STREAM_SINKS": "postgres,kafka"}}
    assert cluster.data["POSTGRES_HOST"] == "db" and cluster.data["KAFKA_BOOTSTRAP_SERVERS"] == "kafka:9071"      # untouched
    out = r.json()
    assert out["settings"]["STREAM_SINKS"] == "postgres,kafka" and "POSTGRES_HOST" not in out["settings"]
    assert "restart" in out["note"] and "next run" in out["note"] and sorted(out["changed"]) == sorted(body)


def test_a_target_that_is_off_in_the_environment_is_refused(client, cluster, monkeypatch):
    monkeypatch.setenv("KAFKA_ENABLED", "false")
    r = client.put("/api/cron/settings", json={"STREAM_SINKS": "postgres,kafka"})
    assert r.status_code == 422 and "KAFKA_ENABLED" in r.text and not _asked(cluster, "PATCH", "configmaps")


def test_one_key_sends_one_key(client, cluster):
    assert client.put("/api/cron/settings", json={"STREAM_SINKS": "postgres, oracle,postgres"}).status_code == 200
    assert _asked(cluster, "PATCH", "configmaps")[-1]["body"] == {"data": {"STREAM_SINKS": "postgres,oracle"}}


@pytest.mark.parametrize("body", [
    {"POSTGRES_HOST": "evil"}, {"STREAM_CUSTOMERS": 3, "KAFKA_BOOTSTRAP_SERVERS": "x"}, {"STREAM_DURATION_SECONDS": 50},
    {"STREAM_MAX_CUSTOMERS": 5}, {}, [], "text",
])
def test_anything_outside_the_allowlist_is_422(client, cluster, body):
    r = client.put("/api/cron/settings", json=body)
    assert r.status_code == 422
    assert _asked(cluster, "PATCH", "configmaps") == []


@pytest.mark.parametrize("body", [
    {"STREAM_CUSTOMERS": -1}, {"STREAM_CUSTOMERS": 5001}, {"STREAM_CUSTOMERS": 2.5}, {"STREAM_CUSTOMERS": "many"}, {"STREAM_CUSTOMERS": True},
    {"STREAM_CUSTOMERS": ""}, {"STREAM_CUSTOMERS": None}, {"STREAM_UPDATES": 5001}, {"STREAM_INTERVAL_SECONDS": 0}, {"STREAM_INTERVAL_SECONDS": 3601},
    {"STREAM_LOCALE": "fr"}, {"STREAM_LOCALE": ""}, {"STREAM_MISSING_EMAILS": -0.1}, {"STREAM_MISSING_EMAILS": 100.1},
    {"STREAM_MALFORMED_EMAILS": "NaN"}, {"STREAM_MISSING_MARITAL": "inf"}, {"STREAM_OUT_OF_RANGE_AGES": None},
    {"STREAM_SINKS": []}, {"STREAM_SINKS": ""}, {"STREAM_SINKS": ["mysql"]}, {"STREAM_SINKS": [1]}, {"STREAM_SINKS": 5},
])
def test_values_outside_the_ranges_are_422(client, cluster, body):
    r = client.put("/api/cron/settings", json=body)
    assert r.status_code == 422, body
    assert isinstance(r.json()["detail"], str) and r.json()["detail"]
    assert _asked(cluster, "PATCH", "configmaps") == []


def test_the_ranges_stay_inside_what_the_application_accepts():
    for key in kube.SETTING_KEYS:
        assert key in Settings.model_fields
    assert kube.validate_settings({"STREAM_CUSTOMERS": 5000, "STREAM_UPDATES": 0, "STREAM_INTERVAL_SECONDS": 1}) == \
        {"STREAM_CUSTOMERS": "5000", "STREAM_UPDATES": "0", "STREAM_INTERVAL_SECONDS": "1"}


def test_the_service_never_answers_500_for_a_cluster_that_misbehaves(client, cluster, monkeypatch):
    monkeypatch.setenv("KUBE_API_URL", "http://127.0.0.1:9")
    assert client.get("/api/cron").status_code == 200
    assert client.post("/api/cron/suspend", json={"suspended": True}).status_code == 409
    assert client.put("/api/cron/settings", json={"STREAM_CUSTOMERS": 3}).status_code == 409


# ---- the manifest -------------------------------------------------------------------------------------------------------------
# The OpenShift manifest lives in ibmas-confluent-openshift (datagen/insurance/openshift/datagen.yaml). Point DATAGEN_MANIFEST at
# it to run these two checks; without it they are skipped.
MANIFEST = Path(os.environ.get("DATAGEN_MANIFEST", "openshift/datagen.yaml"))
needs_manifest = pytest.mark.skipif(not MANIFEST.is_file(), reason="set DATAGEN_MANIFEST to the manifest of ibmas-confluent-openshift")


@pytest.mark.skipif(not shutil.which("ruby"), reason="no YAML parser available (PyYAML is not installed, ruby is used)")
@needs_manifest
def test_the_manifest_parses_and_the_optional_rights_are_narrow():
    script = "require 'yaml'; require 'json'; puts JSON.generate(YAML.load_stream(File.read(ARGV[0])))"
    docs = json.loads(subprocess.run(["ruby", "-e", script, str(MANIFEST)], capture_output=True, text=True, check=True).stdout)
    by = {(d["kind"], d["metadata"]["name"]): d for d in docs}
    role = by[("Role", "insurance-datagen-stream-control")]
    rules = {(tuple(r["apiGroups"]), tuple(r["resources"])): r for r in role["rules"]}
    assert rules[(("batch",), ("cronjobs",))]["resourceNames"] == [CRON] and sorted(rules[(("batch",), ("cronjobs",))]["verbs"]) == ["get", "patch"]
    assert rules[(("",), ("configmaps",))]["resourceNames"] == [CM] and sorted(rules[(("",), ("configmaps",))]["verbs"]) == ["get", "patch"]
    assert rules[(("batch",), ("jobs",))]["verbs"] == ["list"] and len(role["rules"]) == 3
    bind = by[("RoleBinding", "insurance-datagen-stream-control")]
    assert bind["subjects"] == [{"kind": "ServiceAccount", "name": "insurance-datagen", "namespace": "confluent"}]
    assert ("ServiceAccount", "insurance-datagen") in by
    assert by[("Deployment", "insurance-datagen")]["spec"]["template"]["spec"]["serviceAccountName"] == "insurance-datagen"
    cron_spec = by[("CronJob", CRON)]["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    assert "serviceAccountName" not in cron_spec                                    # the CronJob and the init Job keep working as before
    data = by[("ConfigMap", CM)]["data"]
    assert (data["STREAM_LOCALE"], data["STREAM_MISSING_EMAILS"], data["STREAM_MALFORMED_EMAILS"], data["STREAM_MISSING_MARITAL"],
            data["STREAM_OUT_OF_RANGE_AGES"]) == ("en_US", "5", "2", "3", "1")
    for k in kube.SETTING_KEYS:
        assert k in data                                                           # every editable value is visible in the manifest


@needs_manifest
def test_the_optional_block_is_marked():
    text = MANIFEST.read_text()
    assert re.search(r"delete this block", text, re.I)                             # the optional block is marked as such


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8799
    fake, srv = serve(port)
    print("fake Kubernetes API on", port, flush=True)
    threading.Event().wait()
