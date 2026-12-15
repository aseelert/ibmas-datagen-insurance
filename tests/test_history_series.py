"""The series behind the charts on the History page: bucket sizes, zero filling, the defect counting and the answers when the database is off."""
import datetime as dt

import pytest
from fastapi.testclient import TestClient

from app.api import app
from app.config import settings
from app.features import history


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


NOW = dt.datetime(2026, 12, 10, 12, 4, 20, tzinfo=dt.timezone.utc).timestamp()


def test_the_bucket_size_follows_the_period():
    assert [history.bucket_seconds(m) for m in (15, 60, 360, 1440)] == [30, 60, 300, 1800]
    assert history.bucket_seconds(1) == 30 and history.bucket_seconds(20) == 60 and history.bucket_seconds(720) == 1800


def test_empty_period_is_zero_filled_and_ends_in_the_current_bucket():
    d = history.build(60, NOW, [], [])
    assert d["available"] and d["bucket_seconds"] == 60 and len(d["buckets"]) == 61
    assert d["buckets"][-1] == "2026-12-10T12:04:00Z" and d["buckets"][0] == "2026-12-10T11:04:00Z"
    assert d["to"] == "2026-12-10T12:05:00Z"
    assert all(v == 0 for v in d["customers"]["total"]) and all(v is None for v in d["customers"]["share_pct"])
    assert all(v is None for v in d["rounds"]["median_ms"]) and d["totals"] == {
        "customers": 0, "defective": 0, "rounds": 0, "failed_rounds": 0, "rows_written": 0}


def test_every_bucket_list_has_the_same_length():
    for m in (15, 60, 360, 1440):
        d = history.build(m, NOW, [], [])
        n = len(d["buckets"])
        assert all(len(v) == n for v in d["customers"].values()) and all(len(v) == n for v in d["rounds"].values())


def test_defects_are_counted_once_per_customer_and_the_share_follows():
    k = int(NOW // 60)
    rows = [(k, "clean", 6), (k, "missingmail", 2), (k, "outofrangeage", 2), (k - 3, "clean", 5), (k - 999, "clean", 9)]   # the last one is outside
    d = history.build(60, NOW, rows, [])
    c = d["customers"]
    assert c["total"][-1] == 10 and c["defective"][-1] == 4 and c["share_pct"][-1] == 40.0
    assert c["total"][-4] == 5 and c["share_pct"][-4] == 0.0 and c["share_pct"][-2] is None
    assert d["totals"]["customers"] == 15 and d["counting"] == "first_matching_rule"


def test_rounds_sum_rows_and_keep_failed_ones():
    k = int(NOW // 60)
    d = history.build(60, NOW, [], [(k, 3, 1, 120, 118, 9, 104.4, 150), (k - 1, 1, 0, None, None, None, None, None)])
    r = d["rounds"]
    assert (r["rounds"][-1], r["failed"][-1], r["customers"][-1], r["policies"][-1], r["rows"][-1]) == (3, 1, 120, 118, 238)
    assert r["median_ms"][-1] == 104 and r["max_ms"][-1] == 150 and r["median_ms"][-2] is None and r["rows"][-2] == 0
    assert d["totals"]["failed_rounds"] == 1 and d["totals"]["rows_written"] == 238


def test_the_defect_rules_are_the_real_columns_not_the_governance_column():
    import inspect
    src = inspect.getsource(history.query)
    assert "governance" not in src.lower()
    assert "email_address IS NULL" in src and "marital_status IS NULL" in src and "out_of_range_sql()" in src


def test_postgres_switched_off_is_an_answer(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    r = client.get("/api/history/series?minutes=60")
    assert r.status_code == 200 and r.json()["available"] is False and "off" in r.json()["reason"]


def test_unreachable_database_is_an_answer_without_the_password(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", True)

    def boom(minutes):
        raise RuntimeError('connection to server failed: password=hunter2 postgres://u:hunter2@db/x')
    monkeypatch.setattr(history, "query", boom)
    r = client.get("/api/history/series?minutes=60")
    assert r.status_code == 200 and r.json()["available"] is False and "hunter2" not in r.text


def test_the_period_is_limited_to_24_hours(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", True)
    seen = []
    monkeypatch.setattr(history, "query", lambda m: seen.append(m) or history.build(m, NOW, [], []))
    for q in (99999, 0, -5, 60):
        assert client.get(f"/api/history/series?minutes={q}").status_code == 200
    assert seen == [1440, 1, 1, 60]


def test_live_database_matches_a_direct_count(client):
    """Only when the local database answers: the buckets add up to what the table holds in the period."""
    from app.sinks.postgres import connect
    if not settings.POSTGRES_ENABLED:
        pytest.skip("PostgreSQL is not enabled")
    try:
        conn = connect()
    except Exception:
        pytest.skip("PostgreSQL is not reachable")
    with conn:
        d = client.get("/api/history/series?minutes=1440").json()
        if not d.get("available"):
            pytest.skip("series not available")
        since = dt.datetime.fromisoformat(d["from"].replace("Z", "+00:00"))
        n_c = conn.execute(f"SELECT count(*) FROM {settings.POSTGRES_SCHEMA}.customers WHERE created_at >= %s", (since,)).fetchone()[0]
    # rows written in the meantime can only add to the later answer
    assert d["totals"]["customers"] <= n_c
    assert sum(d["customers"][k][i] for k in ("clean", *history.RULES) for i in range(len(d["buckets"]))) == d["totals"]["customers"]
