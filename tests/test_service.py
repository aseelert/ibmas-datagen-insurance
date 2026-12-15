import json

import pytest

from app import service
from app.config import settings


@pytest.fixture(autouse=True)
def out(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)


def run(locale="en_US", n=20):
    jid = service.new_job()
    service.run_generation(jid, service.build_config(locale, n, dict(missing_emails=20, malformed_emails=0, missing_marital_status=0, out_of_range_ages=0), seed=1))
    return jid


def test_job_lifecycle_and_csv_headers():
    jid = run("de")
    meta = service.read_meta(jid)
    assert meta["status"] == "completed" and meta["customers"] == 20 and meta["policies"] == 20
    head = (service.job_dir(jid) / "customers.csv").read_text(encoding="utf-8").splitlines()[0]
    assert head.startswith("KundenID,Vorname")
    row = (service.job_dir(jid) / "customers.csv").read_text(encoding="utf-8").splitlines()[1].split(",")
    assert row[4].count(".") == 2          # dd.mm.yyyy in German CSV
    c, p, loc = service.load_job_records(jid)
    assert loc == "de" and c[0]["DateOfBirth"].count("-") == 2   # canonical ISO inside


def test_jobs_are_shared_through_files_and_ids_are_unique():
    a, b = run(n=10), run(n=10)
    assert a != b and service.read_meta(a) and service.read_meta(b)


def test_job_id_cannot_escape_output_dir():
    with pytest.raises(ValueError):
        service.job_dir("../../etc")
    assert service.read_meta("nope") is None


def test_send_to_disabled_sink_is_a_clear_failure(monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    r = service.send_job(run(), "postgres")
    assert not r.ok and "switched off" in r.message


def test_cleanup_removes_only_old_jobs(monkeypatch):
    old, new = run(n=10), run(n=10)
    meta = json.loads((service.job_dir(old) / "meta.json").read_text()); meta["created_at"] = 0
    (service.job_dir(old) / "meta.json").write_text(json.dumps(meta))
    assert service.cleanup_old_jobs() == 1 and service.read_meta(old) is None and service.read_meta(new)
