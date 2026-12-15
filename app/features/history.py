"""Time series for the charts on the History page.

GET /api/history/series?minutes=60 answers zero-filled buckets for two things:
  * the customers created in the period (table customers, by created_at), split into clean and the four defects;
  * the streaming rounds in the period (this pod's memory, see runlog.py; nothing is stored in the database).
The defects are judged on the real columns, never on the `governance` column (which is information only).
"""
from __future__ import annotations

import datetime as dt

import structlog
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from psycopg import sql
from starlette.concurrency import run_in_threadpool

from ..config import settings
from .. import runlog
from ..redact import scrub
from ..sinks.postgres import connect as pg_connect

router = APIRouter()
log = structlog.get_logger()

MAX_MINUTES = 24 * 60
EMAIL_RE = r"^[^@ ]+@[^@ ]+\.[^@ ]+$"
# The order is the order of the rules: a customer with several defects is counted once, under the first rule that matches.
RULES = ("missingmail", "wrongmail", "missingmarital", "outofrangeage")
LABELS = {"clean": "Clean", "missingmail": "Missing e-mail", "wrongmail": "Malformed e-mail",
          "missingmarital": "Missing marital status", "outofrangeage": "Age out of range"}


def bucket_seconds(minutes: int) -> int:
    """15 min -> 30 s, 1 h -> 1 min, 6 h -> 5 min, 24 h -> 30 min. Any other period takes the next larger step."""
    return 30 if minutes <= 15 else 60 if minutes <= 60 else 300 if minutes <= 360 else 1800


def _iso(epoch: int) -> str:
    return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build(minutes: int, now: float, customer_rows, round_rows) -> dict:
    """Pure part: turn the grouped rows into zero-filled series. customer_rows: (bucket_no, class, n);
    round_rows: (bucket_no, rounds, failed, customers, policies, updates, median_ms, max_ms)."""
    step = bucket_seconds(minutes)
    last = int(now // step)
    first = int((now - minutes * 60) // step)
    keys = list(range(first, last + 1))
    pos = {k: i for i, k in enumerate(keys)}
    n = len(keys)
    cust = {c: [0] * n for c in ("clean", *RULES)}
    for k, cls, cnt in customer_rows:
        if k in pos and cls in cust:
            cust[cls][pos[k]] += int(cnt)
    total = [sum(cust[c][i] for c in cust) for i in range(n)]
    defective = [total[i] - cust["clean"][i] for i in range(n)]
    share = [round(100 * defective[i] / total[i], 1) if total[i] else None for i in range(n)]
    rnd = {"rounds": [0] * n, "failed": [0] * n, "customers": [0] * n, "policies": [0] * n, "updates": [0] * n,
           "median_ms": [None] * n, "max_ms": [None] * n}
    for k, rounds, failed, c, p, u, med, mx in round_rows:
        if k in pos:
            i = pos[k]
            rnd["rounds"][i], rnd["failed"][i] = int(rounds), int(failed)
            rnd["customers"][i], rnd["policies"][i], rnd["updates"][i] = int(c or 0), int(p or 0), int(u or 0)
            rnd["median_ms"][i] = None if med is None else int(round(med))
            rnd["max_ms"][i] = None if mx is None else int(mx)
    rnd["rows"] = [rnd["customers"][i] + rnd["policies"][i] for i in range(n)]
    return {
        "available": True, "source": runlog.SOURCE, "minutes": minutes, "bucket_seconds": step,
        "from": _iso(keys[0] * step), "to": _iso((keys[-1] + 1) * step),
        "buckets": [_iso(k * step) for k in keys],
        "counting": "first_matching_rule", "rules": list(RULES), "labels": LABELS,
        "customers": {**cust, "total": total, "defective": defective, "share_pct": share},
        "rounds": rnd,
        "totals": {"customers": sum(total), "defective": sum(defective), "rounds": sum(rnd["rounds"]),
                   "failed_rounds": sum(rnd["failed"]), "rows_written": sum(rnd["rows"])},
    }


def round_rows(minutes: int, now: float) -> list[tuple]:
    """Group the rounds in this pod's memory into the tuples build() takes: (bucket_no, rounds, failed, customers, policies, updates, median_ms, max_ms)."""
    import statistics
    step = bucket_seconds(minutes)
    groups: dict[int, list[dict]] = {}
    for r in runlog.since((int((now - minutes * 60) // step)) * step):
        groups.setdefault(int(r["ts"] // step), []).append(r)
    out = []
    for k, rs in groups.items():
        good = [r for r in rs if r["ok"]]
        durs = [r["duration_ms"] for r in rs]
        out.append((k, len(rs), len(rs) - len(good), sum(r["customers"] or 0 for r in good), sum(r["policies"] or 0 for r in good),
                    sum(r["updates"] or 0 for r in good), statistics.median(durs), max(durs)))
    return out


def query(minutes: int) -> dict:
    schema = settings.POSTGRES_SCHEMA
    step = bucket_seconds(minutes)
    customers = sql.Identifier(schema, "customers")
    q_customers = sql.SQL("""
        SELECT k, cls, count(*) FROM (
          SELECT floor(extract(epoch FROM created_at) / %(step)s)::bigint AS k,
                 CASE WHEN email_address IS NULL THEN 'missingmail'
                      WHEN email_address !~ %(email_re)s THEN 'wrongmail'
                      WHEN marital_status IS NULL THEN 'missingmarital'
                      WHEN date_of_birth IS NOT NULL
                           AND extract(year FROM age(created_at::date, date_of_birth)) NOT BETWEEN 18 AND 90 THEN 'outofrangeage'
                      ELSE 'clean' END AS cls
          FROM {customers} WHERE created_at >= to_timestamp(%(since)s)) t
        GROUP BY k, cls""").format(customers=customers)
    with pg_connect() as conn:
        now = float(conn.execute("SELECT extract(epoch FROM now())").fetchone()[0])
        since = (int((now - minutes * 60) // step)) * step
        params = {"step": step, "email_re": EMAIL_RE, "since": since}
        c_rows = conn.execute(q_customers, params).fetchall()
    return build(minutes, now, c_rows, round_rows(minutes, now))


@router.get("/api/history/series")
async def history_series(minutes: int = 60):
    """Zero-filled buckets (ISO timestamps, UTC) for the charts on the History page. The period is limited to 24 hours.
    PostgreSQL off or not reachable is an answer, not an error: {available: false, reason}."""
    minutes = max(1, min(int(minutes), MAX_MINUTES))
    if not settings.POSTGRES_ENABLED:
        return JSONResponse({"available": False, "reason": "PostgreSQL is switched off.", "minutes": minutes})
    try:
        return JSONResponse(await run_in_threadpool(query, minutes))
    except Exception as e:
        reason = scrub((str(e).strip().splitlines() or [type(e).__name__])[0])
        log.warning("history_series_failed", error=reason)
        return JSONResponse({"available": False, "reason": reason, "minutes": minutes})
