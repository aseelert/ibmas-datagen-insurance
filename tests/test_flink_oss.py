"""Open source Flink (the Docker stack): the JobManager REST API instead of Confluent Manager for Flink (CMF)."""
import time

import pytest

from app import probe, validation
from app.config import settings
from app.features import pipeline

T0 = 1_797_000_000_000          # ms, a start time

OVERVIEW = {"jobs": [
    {"jid": "old1", "name": "insurance-pipeline", "state": "CANCELED", "start-time": T0, "tasks": {"running": 0, "total": 14}},
    {"jid": "new1", "name": "insurance-pipeline", "state": "RUNNING", "start-time": T0 + 60_000, "tasks": {"running": 14, "total": 14}},
    {"jid": "else", "name": "someone-elses-job", "state": "FAILED", "start-time": T0, "tasks": {"running": 0, "total": 1}}]}
CLUSTER = {"flink-version": "2.3.1", "taskmanagers": 1, "slots-total": 8, "slots-available": 2}


class Resp:
    def __init__(self, body, code=200):
        self.body, self.status_code = body, code

    def json(self):
        return self.body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def fake_get(jobs=OVERVIEW, cluster=CLUSTER):
    def get(url, **_):
        return Resp(jobs if url.endswith("/jobs/overview") else cluster)
    return get


@pytest.fixture
def oss(monkeypatch):
    """Kafka on, no CMF, the JobManager of the Docker stack; DNS and TCP answer."""
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)
    monkeypatch.setattr(settings, "FLINK_ENABLED", True)
    monkeypatch.setattr(settings, "CMF_URL", None)
    monkeypatch.setattr(settings, "FLINK_REST_URL", "http://flink-jobmanager:8081")
    monkeypatch.setattr(settings, "FLINK_STATEMENT_PREFIX", "insurance-")
    monkeypatch.setattr(probe, "resolves", lambda host: True)
    monkeypatch.setattr(validation, "resolves", lambda host: True)
    monkeypatch.setattr(probe, "tcp", lambda host, port, timeout=None: (True, f"{host}:{port} open"))
    return monkeypatch


def test_newest_job_per_name_wins_and_the_prefix_filters():
    jobs = probe.flink_jobs(OVERVIEW, "insurance-")
    assert [(j["name"], j["jid"], j["state"]) for j in jobs] == [("insurance-pipeline", "new1", "RUNNING")]
    assert jobs[0]["started"].startswith("2026-") and jobs[0]["running"] == 14
    # a finished or cancelled job is named like a statement that ended, which a streaming pipeline must never do
    ended = probe.flink_jobs({"jobs": [{"name": "insurance-x", "state": "FINISHED", "start-time": T0}]}, "insurance-")[0]
    assert ended["phase"] == "COMPLETED" and probe.flink_statement("INSERT", ended["phase"])[0] == "fail"


def test_settings_cmf_wins_and_either_address_means_flink_is_in_use(oss):
    assert settings.flink_in_use and settings.flink_rest_url and settings.cmf_url is None
    oss.setattr(settings, "CMF_URL", "http://cmf")
    assert settings.flink_in_use and settings.flink_rest_url is None and settings.cmf_url == "http://cmf"
    oss.setattr(settings, "CMF_URL", None)
    oss.setattr(settings, "FLINK_REST_URL", None)
    assert not settings.flink_in_use and "FLINK_REST_URL" in settings.why_off("flink")
    oss.setattr(settings, "FLINK_REST_URL", "http://flink-jobmanager:8081")
    oss.setattr(settings, "KAFKA_ENABLED", False)
    assert not settings.flink_in_use


def test_probe_reads_the_jobmanager(oss):
    oss.setattr(probe, "_http", lambda cfg, url, auth=None: fake_get()(url))
    r = probe.probe_flink(settings)
    assert r["state"] == "ready" and r["label"] == "Flink SQL (Apache Flink)"
    assert "Flink 2.3.1 answers" in [s for s in r["stages"] if s["id"] == "auth"][0]["detail"]
    assert r["facts"]["items"][0]["name"] == "insurance-pipeline" and r["facts"]["items_label"] == "jobs"
    assert r["headline"].startswith("1 job(s): 1 running")


def test_probe_without_a_taskmanager_or_with_a_failed_job(oss):
    oss.setattr(probe, "_http", lambda cfg, url, auth=None: fake_get(cluster={**CLUSTER, "taskmanagers": 0})(url))
    assert probe.probe_flink(settings)["state"] == "attention"
    failed = {"jobs": [{"jid": "j", "name": "insurance-pipeline", "state": "FAILED", "start-time": T0, "tasks": {}}]}
    oss.setattr(probe, "_http", lambda cfg, url, auth=None: fake_get(jobs=failed)(url))
    assert probe.probe_flink(settings)["state"] == "attention"
    oss.setattr(probe, "_http", lambda cfg, url, auth=None: fake_get(jobs={"jobs": []})(url))
    r = probe.probe_flink(settings)
    assert r["state"] == "attention" and "bin/demo flink" in r["headline"]


def test_flink_not_started_is_not_in_this_setup(oss):
    """The Flink containers are an optional profile on Docker: a JobManager name that does not resolve is not a failure."""
    oss.setattr(probe, "resolves", lambda host: False)
    oss.setattr(validation, "resolves", lambda host: False)
    r = probe.probe_flink(settings)
    assert r["state"] == "unconfigured" and "bin/demo flink" in r["headline"]
    assert [c["status"] for c in validation.check_flink()] == ["skip"]
    # and the topics Flink would fill are not expected: no warning about missing silver topics, no "Flink is behind"
    c = validation._flink_stage_check("reconcile.curated.customers", "insurance.silver.customers", None, 500, 450.0,
                                      (None, None), "customers", "ok", "short")
    assert c["status"] == "skip" and "not part of this setup" in c["detail"]
    oss.setattr(pipeline, "pg_customer_count", lambda: (10, ""))
    oss.setattr(pipeline, "kafka_counts", lambda topics: {t: (None, f"topic {t} does not exist") for t in topics})
    st = {s["id"]: s for s in pipeline.flow_counts()["stations"]}
    assert "Flink is not part of this setup" in st["curated"]["reason"]


def test_validation_one_check_per_job_and_the_job_stands_for_every_statement(oss):
    oss.setattr(validation, "_http", lambda: type("S", (), {"get": staticmethod(fake_get())})())
    checks = validation.check_flink()
    assert [(c["name"], c["status"], c["job"]) for c in checks] == [("flink.insurance-pipeline", "pass", True)]
    now = T0 / 1000 + 3600
    state, age = validation._statement(checks, "violations-postgres", now)
    assert state == "running" and 3500 < age < 3600          # the reconciliation knows the statement runs
    down = [{**checks[0], "status": "fail"}]
    assert validation._statement(down, "customers", now)[0] == "down"


def test_reconcile_judges_the_silver_topic_with_the_job_state(oss):
    oss.setattr(validation, "_http", lambda: type("S", (), {"get": staticmethod(fake_get())})())
    flink = validation.check_flink()
    c = validation._flink_stage_check("reconcile.curated.customers", "insurance.silver.customers", 0, 500, 450.0,
                                      validation._statement(flink, "customers", time.time()), "customers", "ok", "short")
    assert c["status"] == "fail" and "is running" in c["detail"]     # not "unknown": the job state reached the judgement


def test_pipeline_counts_do_not_call_flink_absent(oss):
    oss.setattr(pipeline, "pg_customer_count", lambda: (10, ""))
    oss.setattr(pipeline, "kafka_counts", lambda topics: {t: (None, f"topic {t} does not exist") for t in topics})
    st = {s["id"]: s for s in pipeline.flow_counts()["stations"]}
    assert "Flink is not part of this setup" not in st["curated"]["reason"]
