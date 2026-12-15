import pytest
from fastapi.testclient import TestClient

from app import runlog
from app.api import app
from app.config import settings
from app.features import history


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


def test_ring_buffer_keeps_the_newest_and_reads_newest_first():
    runlog.clear()
    for i in range(runlog.RING_SIZE + 5):
        runlog.record("ui", "postgres", i, i, 0, i % 2 == 0, 10 + i, None if i % 2 == 0 else "boom", ts=1000.0 + i)
    rows = runlog.recent(5000)
    assert len(rows) == runlog.RING_SIZE
    assert rows[0]["customers"] == runlog.RING_SIZE + 4 and rows[-1]["customers"] == 5
    assert set(rows[0]) >= {"ts", "pod", "trigger", "sinks", "customers", "policies", "updates", "ok", "duration_ms", "error"}
    runlog.clear()


def test_runs_api_and_series_read_the_buffer(client):
    import time
    runlog.clear()
    now = time.time()
    runlog.record("ui", "postgres", 3, 3, 1, True, 120, None, ts=now - 5)
    runlog.record("cron", "kafka", 3, 3, 0, False, 80, "down", ts=now - 4)
    d = client.get("/api/runs?limit=10").json()
    assert d["source"] == "this pod's memory" and len(d["runs"]) == 2 and d["runs"][0]["trigger"] == "cron"
    assert d["stats"]["runs_last_hour"] == 2 and d["stats"]["failed_last_hour"] == 1
    rows = history.round_rows(60, now)
    assert sum(r[1] for r in rows) == 2 and sum(r[2] for r in rows) == 1
    runlog.clear()
