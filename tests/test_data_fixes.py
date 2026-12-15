"""One status text per policy status, topic renames followed by the live reader, one age rule, fresh customer ids, strict requests."""
from datetime import date

import pytest
from fastapi.testclient import TestClient

from app import age_rule, service
from app.api import app
from app.config import settings
from app.features import analytics as an, history, pipeline
from app import validation


def pol(status, premium=1000.0, kind="Auto"):
    return {"policy_status": status, "premium_amount": premium, "coverage_amount": 10 * premium, "policy_type": kind, "claim_count": 0}


def test_german_status_counts_as_active():
    d = an.compute_values([pol("Aktiv"), pol("Active")], [], [])
    assert d["kpis"]["active"] == 2 and d["kpis"]["premium"] == 2000.0
    assert d["by_type"][0]["policies"] == 2 and d["by_type"][0]["premium"] == 2000.0


def test_status_names_are_one_bucket_per_status():
    assert an.normal_status("Ausstehend") == an.normal_status("pending") == "Pending"
    assert an.normal_status("Gekündigt") == "Cancelled" and an.normal_status("Abgelaufen") == "Expired"
    assert an.normal_status(None) == "unknown" and an.normal_status("Odd") == "Odd"


def test_topic_rename_changes_the_follow_signature(monkeypatch):
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)
    monkeypatch.setattr(an, "_settings_seen", None)
    stopped = []
    monkeypatch.setattr(an, "live", type("L", (), {"stop": lambda self, wait=0: stopped.append(1)})())
    an._follow_settings()                                           # first look: nothing to follow yet
    an._follow_settings()
    assert stopped == []
    monkeypatch.setattr(settings, "KAFKA_CUSTOMER_TOPIC", "renamed_customers")
    an._follow_settings()
    assert stopped == [1]


def test_age_is_judged_today_everywhere():
    born = date(2000, 6, 15)
    assert age_rule.age_on(born, date(2018, 6, 14)) == 17 and age_rule.age_out_of_range(born, date(2018, 6, 14))
    assert not age_rule.age_out_of_range(born, date(2018, 6, 15))
    assert not age_rule.age_out_of_range(date(1935, 1, 1), date(2025, 1, 1)) and age_rule.age_out_of_range(date(1934, 1, 1), date(2025, 1, 1))
    ok = {"EmailAddress": "a@b.co", "MaritalStatus": "Single", "DateOfBirth": "2000-06-15"}
    assert service.rule_hits(ok, date(2018, 6, 14)) == ["outofrangeage"] and service.rule_hits(ok, date(2018, 6, 15)) == []
    # the pages share one fragment, none of them looks at created_at
    for text in (validation.DEFECT_SQL, pipeline.RULES["outofrangeage"]["cond"], age_rule.out_of_range_sql("c.date_of_birth")):
        assert "current_date" in text and "created_at" not in text
    assert age_rule.out_of_range_sql() in validation.DEFECT_SQL and age_rule.out_of_range_sql() == pipeline.RULES["outofrangeage"]["cond"]
    import inspect
    assert "out_of_range_sql()" in inspect.getsource(history.query) and "created_at::date" not in inspect.getsource(history.query)


def test_every_id_range_is_fresh(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    ranges = [(s := service.next_id_start(n), s + n) for n in (2000, 100, 50000, 10, 2000)]
    for (a, b), (c, d) in zip(ranges, ranges[1:]):
        assert b == c                                               # the next job starts where the last one ended
    assert all(service.ID_LOW <= a and b < service.ID_HIGH for a, b in ranges)


def test_id_range_without_a_usable_volume_is_random(tmp_path, monkeypatch):
    blocker = tmp_path / "file"
    blocker.write_text("x")
    monkeypatch.setattr(settings, "OUTPUT_DIR", blocker / "sub")     # cannot be created
    a = service.next_id_start(10)
    assert service.ID_LOW <= a < service.ID_HIGH


def test_range_wraps_at_the_top(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    (tmp_path / ".next_cust_id").write_text(str(service.ID_HIGH - 5))
    s = service.next_id_start(100)
    assert service.ID_LOW <= s and s + 100 < service.ID_HIGH


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


def test_generate_gets_a_fresh_start_id(client):
    ids = []
    for _ in range(2):
        job = client.post("/generate", json={"record_count": 10}).json()["job_id"]
        for _ in range(100):
            if client.get(f"/status/{job}").json()["status"] == "completed":
                break
            import time; time.sleep(0.1)
        ids.append({r["CustID"] for r in client.get(f"/preview/{job}?limit=10").json()["customers"]})
    assert ids[0].isdisjoint(ids[1]) and min(ids[0] | ids[1]) >= service.ID_LOW


@pytest.mark.parametrize("path,body", [
    ("/generate", {"num_customers": 2000}),
    ("/generate", {"record_count": 10, "quality_rules": {"missing_mails": 5}}),
    ("/generate", {"record_count": 10, "age_ranges": {"normal": {"min": 18, "max": 90, "x": 1}}}),
    ("/api/sample", {"locale": "en", "agez": {}}),
    ("/api/stream/run", {"customer": 3}),
    ("/api/repair", {"rule": "missingmail"}),
])
def test_unknown_fields_answer_422_with_the_name(client, path, body):
    r = client.post(path, json=body)
    assert r.status_code == 422, r.text
    assert "extra_forbidden" in r.text or "Extra inputs" in r.text


def test_known_fields_still_pass(client):
    assert client.post("/generate", json={"record_count": 10, "locale": "de", "quality_rules": {"missing_emails": 5},
                                          "age_ranges": {"normal": {"min": 20, "max": 60}}}).status_code == 200
