"""Measured counts for the bubble view and the repair of defects in PostgreSQL.

GET  /api/flow/counts  what is really there: customers in PostgreSQL, events in four topics. Never raises.
GET  /api/defects      defective customers per rule, evaluated on the real columns.
POST /api/repair       repairs defective customers in one transaction; every update is a change event for Debezium.

The four rules are those of flink-sql/21-violations. The column `governance` is the generator's answer key and is never read to
decide whether a row is defective. It is only edited after a repair, so that the row reads consistently on screen.
"""
import random
import re
import time
from datetime import date
from typing import Any

import structlog
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from psycopg import sql
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from ..config import settings
from ..generator import TEXT, ascii_slug
from ..probe import flink_present
from ..redact import mask_url
from ..sinks.kafka import KafkaSink
from ..sinks.postgres import PostgresSink, connect as pg_connect

log = structlog.get_logger()
router = APIRouter()

EMAIL_RE = r"^[^@ ]+@[^@ ]+\.[^@ ]+$"          # the regular expression of the Flink statements and the generator

# ---- the four rules, as SQL on the real columns ------------------------------------------------------------------------------
# Static fragments: nothing here is built from a request. A null date of birth is not defective (Flink compares NULL, which is false).
_AGE = "date_part('year', age(current_date, date_of_birth))"
RULES: dict[str, dict[str, str]] = {
    "missingmail": {"label": "E-mail missing", "field": "email_address", "cond": "email_address IS NULL"},
    "wrongmail": {"label": "E-mail malformed", "field": "email_address",
                  "cond": f"(email_address IS NOT NULL AND email_address !~ %(email_re)s)"},
    "missingmarital": {"label": "Marital status missing", "field": "marital_status", "cond": "marital_status IS NULL"},
    "outofrangeage": {"label": "Age outside 18 to 90", "field": "date_of_birth",
                      "cond": f"(date_of_birth IS NOT NULL AND ({_AGE} < 18 OR {_AGE} > 90))"},
}


def _cond(rule: str) -> sql.Composable:
    return sql.SQL(RULES[rule]["cond"])


# =============================================================================================================================
# Task 1: the real numbers
# =============================================================================================================================
def kafka_counts(topics: list[str], timeout: float = 4.0) -> dict[str, tuple[int | None, str]]:
    """Messages per topic (latest minus earliest offset of every partition): {topic: (count, "")} or {topic: (None, reason)}.
    One admin client, one metadata call and two offset calls for all topics. Never raises."""
    k = KafkaSink()
    if not k.enabled:
        return {t: (None, "Kafka is switched off in this setup") for t in topics}
    if k.error:
        return {t: (None, k.error) for t in topics}
    try:
        from confluent_kafka import TopicPartition
        from confluent_kafka.admin import OffsetSpec
        md = k.admin.list_topics(timeout=timeout)
        out: dict[str, tuple[int | None, str]] = {}
        tps = []
        for t in topics:
            meta = md.topics.get(t)
            if meta is None or meta.error is not None:
                out[t] = (None, "the topic does not exist yet")
            elif not meta.partitions:
                out[t] = (0, "")
            else:
                tps += [TopicPartition(t, p) for p in meta.partitions]
        if tps:
            lo = k.admin.list_offsets({tp: OffsetSpec.earliest() for tp in tps}, request_timeout=timeout)
            hi = k.admin.list_offsets({tp: OffsetSpec.latest() for tp in tps}, request_timeout=timeout)
            total: dict[str, int] = {}
            failed: dict[str, str] = {}
            for tp in tps:
                try:
                    total[tp.topic] = total.get(tp.topic, 0) + hi[tp].result(timeout=timeout).offset - lo[tp].result(timeout=timeout).offset
                except Exception as e:
                    failed[tp.topic] = _short(e)
            for t in {tp.topic for tp in tps}:
                out[t] = (None, f"the offsets could not be read: {failed[t]}") if t in failed else (total.get(t, 0), "")
        return out
    except Exception as e:
        reason = f"Kafka does not answer: {_short(e)}"
        log.warning("flow_counts_kafka_failed", error=reason)
        return {t: (None, reason) for t in topics}


def _short(e: Exception) -> str:
    return mask_url(str(e).splitlines()[0] if str(e) else type(e).__name__)[:160]


def pg_customer_count() -> tuple[int | None, str]:
    pg = PostgresSink()
    if not pg.enabled:
        return None, "PostgreSQL is switched off in this setup"
    try:
        with pg_connect() as conn:
            return conn.execute(sql.SQL("SELECT count(*) FROM {t}").format(t=sql.Identifier(settings.POSTGRES_SCHEMA, "customers"))).fetchone()[0], ""
    except Exception as e:
        return None, f"PostgreSQL does not answer: {_short(e)}"


def flow_counts() -> dict[str, Any]:
    t0 = time.time()
    pg_n, pg_why = pg_customer_count()
    topics = {"direct": settings.KAFKA_CUSTOMER_TOPIC, "cdc": settings.CDC_CUSTOMER_TOPIC,
              "curated": settings.CURATED_CUSTOMER_TOPIC, "violations": settings.GOVERNANCE_TOPIC, "gold": settings.AGGREGATE_TOPIC}
    counts = kafka_counts(list(topics.values()))
    labels = {"direct": "Direct customer topic", "cdc": "Change topic, customers",
              "curated": "Silver customer topic (correct rows only)", "violations": "Violations topic (the rejected rows)", "gold": "Gold topic, customer KPIs"}
    flink = flink_present(settings)
    absent = {"cdc": (not settings.connect_url, "Debezium is not part of this setup, so nothing writes this topic"),
              "curated": (not flink, "Flink is not part of this setup, so nothing writes this topic"),
              "violations": (not flink, "Flink is not part of this setup, so nothing writes this topic"),
              "gold": (not flink, "Flink is not part of this setup, so nothing writes this topic"),
              "direct": (False, "")}
    stations = [{"id": "pg", "label": "Customers in PostgreSQL", "unit": "customers", "topic": None,
                 "value": pg_n, "measured": pg_n is not None, "reason": pg_why}]
    for sid, topic in topics.items():
        n, why = counts[topic]
        if n is None and "does not exist" in why and absent[sid][0]:
            why = absent[sid][1]
        elif n is None and sid == "direct" and "does not exist" in why:
            why = "the topic does not exist yet: the first send to Kafka creates it"
        stations.append({"id": sid, "label": labels[sid], "unit": "events", "topic": topic,
                         "value": n, "measured": n is not None, "reason": why})
    return {"stations": stations, "at": time.time(), "ms": int((time.time() - t0) * 1000)}


@router.get("/api/flow/counts")
async def api_flow_counts():
    try:
        return await run_in_threadpool(flow_counts)
    except Exception as e:                            # the contract: never an error, only stations that are not measured
        log.warning("flow_counts_failed", error=_short(e))
        why = f"the numbers could not be read: {_short(e)}"
        return {"stations": [{"id": i, "label": i, "unit": "events", "topic": None, "value": None, "measured": False, "reason": why}
                             for i in ("pg", "direct", "cdc", "curated", "violations", "gold")], "at": time.time(), "ms": 0}


# =============================================================================================================================
# Task 2: defects and repair
# =============================================================================================================================
def _defect_counts(conn) -> dict[str, Any]:
    sel = [sql.SQL("count(*)")]
    for r in RULES:
        sel.append(sql.SQL("count(*) FILTER (WHERE {c})").format(c=_cond(r)))
    any_ = sql.SQL(" OR ").join(_cond(r) for r in RULES)
    sel.append(sql.SQL("count(*) FILTER (WHERE {c})").format(c=any_))
    q = sql.SQL("SELECT {cols} FROM {t}").format(cols=sql.SQL(", ").join(sel), t=sql.Identifier(settings.POSTGRES_SCHEMA, "customers"))
    row = conn.execute(q, {"email_re": EMAIL_RE}).fetchone()
    return {"total": row[0], "rules": [{"id": r, "label": RULES[r]["label"], "count": row[1 + i]} for i, r in enumerate(RULES)],
            "defective": row[-1]}


def defects() -> dict[str, Any]:
    pg = PostgresSink()
    if not pg.enabled:
        return {"available": False, "reason": "PostgreSQL is switched off in this setup."}
    try:
        with pg_connect() as conn:
            return {"available": True, **_defect_counts(conn), "at": time.time()}
    except Exception as e:
        log.warning("defects_failed", error=_short(e))
        return {"available": False, "reason": f"PostgreSQL does not answer: {_short(e)}"}


@router.get("/api/defects")
async def api_defects():
    return await run_in_threadpool(defects)


# ---- the repair itself ------------------------------------------------------------------------------------------------------
GERMAN_WORDS = {w for key in ("marital", "health", "contact", "occupations", "statuses") for w in TEXT["de"][key]} - \
               {w for key in ("marital", "health", "contact", "occupations", "statuses") for w in TEXT["en_US"][key]}


def birth_date_for_age(age: int, rnd: random.Random, today: date | None = None) -> date:
    """A date of birth whose exact age today is `age` (calendar years), like the generator makes them."""
    today = today or date.today()
    month, day = rnd.randint(1, 12), rnd.randint(1, 28)
    return date(today.year - age - (1 if (month, day) > (today.month, today.day) else 0), month, day)


def row_language(row: dict[str, Any], table_language: str) -> str:
    """'de' or 'en_US': the language column of the row when it is set, else what its own words say, else what the table mostly uses."""
    loc = (row.get("locale") or "").lower()
    if loc.startswith("de"):
        return "de"
    if loc.startswith("en"):
        return "en_US"
    words = {row.get(k) for k in ("health_status", "preferred_contact", "occupation", "marital_status")}
    return "de" if words & GERMAN_WORDS else table_language


def fix_email(row: dict[str, Any], domains: list[str], rnd: random.Random) -> str:
    """A malformed address that only lacks the top-level domain gets '.com'; anything else is built from the name."""
    mail = (row.get("email_address") or "").strip()
    m = re.match(r"^([^@ .][^@ ]*)@([A-Za-z0-9-]+)$", mail)
    if m:
        return f"{m.group(1)}@{m.group(2)}.com"
    return f"{ascii_slug(row['first_name'])}.{ascii_slug(row['last_name'])}@{rnd.choice(domains)}"


def repair_row(row: dict[str, Any], rules: set[str], domains: list[str], table_language: str, today: date) -> dict[str, Any]:
    """The new values of the columns that the selected, broken rules cover. Empty when nothing needs repair."""
    rnd = random.Random(row["cust_id"])                  # the same row is repaired the same way twice
    new: dict[str, Any] = {}
    mail = row["email_address"]
    if "missingmail" in rules and mail is None:
        new["email_address"] = fix_email(row, domains, rnd)
    elif "wrongmail" in rules and mail is not None and not re.match(EMAIL_RE, mail):
        new["email_address"] = fix_email(row, domains, rnd)
    if "missingmarital" in rules and row["marital_status"] is None:
        new["marital_status"] = rnd.choice(TEXT[row_language(row, table_language)]["marital"])
    dob = row["date_of_birth"]
    if "outofrangeage" in rules and dob is not None:
        age = today.year - dob.year - ((today.month, today.day) < (dob.month, dob.day))
        if age < 18 or age > 90:
            new["date_of_birth"] = birth_date_for_age(rnd.randint(25, 70), rnd, today)
    return new


def tags_after(governance: str | None, fixed: set[str]) -> str:
    return ",".join(t for t in (governance or "").split(",") if t and t not in fixed)


class RepairIn(BaseModel):
    rules: list[str] | None = Field(default=None, description="a subset of the four rules; all when left out")
    limit: int = Field(default=100, ge=1, le=5000)


SHOWN = ("email_address", "marital_status", "date_of_birth", "governance")


def _jsonable(v: Any) -> Any:
    return v.isoformat() if hasattr(v, "isoformat") else v


def repair(rules: list[str], limit: int) -> dict[str, Any]:
    pg = PostgresSink()
    if not pg.enabled:
        return {"ok": False, "available": False, "reason": "PostgreSQL is switched off in this setup.", "repaired": 0, "by_rule": {}, "sample": []}
    wanted = set(rules)
    s = settings.POSTGRES_SCHEMA
    cols = ["cust_id", "first_name", "last_name", "email_address", "marital_status", "date_of_birth", "governance", "locale",
            "health_status", "preferred_contact", "occupation"]
    try:
        with pg_connect() as conn, conn.transaction():
            conn.execute("SET LOCAL lock_timeout = '5s'")
            where = sql.SQL(" OR ").join(_cond(r) for r in RULES if r in wanted)
            cur = conn.execute(sql.SQL("SELECT {c} FROM {t} WHERE {w} ORDER BY cust_id DESC LIMIT %(n)s FOR UPDATE").format(
                c=sql.SQL(", ").join(map(sql.Identifier, cols)), t=sql.Identifier(s, "customers"), w=where),
                {"n": limit, "email_re": EMAIL_RE})
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            domains = [d for (d,) in conn.execute(sql.SQL(
                "SELECT lower(split_part(email_address, '@', 2)) AS d FROM {t} WHERE email_address ~ %s GROUP BY d ORDER BY count(*) DESC LIMIT 12")
                .format(t=sql.Identifier(s, "customers")), (EMAIL_RE,)).fetchall()] or ["example.com"]
            de, en = (conn.execute(sql.SQL("SELECT count(*) FILTER (WHERE marital_status = ANY(%s)), count(*) FILTER (WHERE marital_status = ANY(%s)) FROM {t}")
                                   .format(t=sql.Identifier(s, "customers")), (TEXT["de"]["marital"], TEXT["en_US"]["marital"])).fetchone())
            table_language = "de" if de > en else "en_US"
            today = date.today()
            by_rule = dict.fromkeys(RULES, 0)
            sample, updates = [], []
            for row in rows:
                new = repair_row(row, wanted, domains, table_language, today)
                if not new:
                    continue
                fixed = set()
                if "email_address" in new:
                    fixed.add("missingmail" if row["email_address"] is None else "wrongmail")
                if "marital_status" in new:
                    fixed.add("missingmarital")
                if "date_of_birth" in new:
                    fixed.add("outofrangeage")
                for r in fixed:
                    by_rule[r] += 1
                after = {**{k: row[k] for k in SHOWN}, **new, "governance": tags_after(row["governance"], fixed)}
                updates.append((after["email_address"], after["marital_status"], after["date_of_birth"], after["governance"], row["cust_id"]))
                if len(sample) < 8:
                    sample.append({"cust_id": row["cust_id"], "name": f"{row['first_name']} {row['last_name']}", "fixed": sorted(fixed),
                                   "before": {k: _jsonable(row[k]) for k in SHOWN}, "after": {k: _jsonable(after[k]) for k in SHOWN}})
            if updates:
                conn.cursor().executemany(sql.SQL(
                    "UPDATE {t} SET email_address = %s, marital_status = %s, date_of_birth = %s, governance = %s, updated_at = now() WHERE cust_id = %s")
                    .format(t=sql.Identifier(s, "customers")), updates)
            left = _defect_counts(conn)
    except Exception as e:
        log.warning("repair_failed", error=_short(e))
        return {"ok": False, "available": True, "reason": f"Nothing was changed. {_short(e)}", "repaired": 0, "by_rule": {}, "sample": []}
    log.info("repair", rules=",".join(sorted(wanted)), limit=limit, repaired=len(updates), **{f"fixed_{k}": v for k, v in by_rule.items()})
    return {"ok": True, "available": True, "repaired": len(updates), "by_rule": by_rule, "sample": sample, "after": left, "at": time.time()}


@router.post("/api/repair")
async def api_repair(body: RepairIn):
    rules = body.rules if body.rules is not None else list(RULES)
    unknown = [r for r in rules if r not in RULES]
    if unknown or not rules:
        return JSONResponse({"detail": f"Unknown rule {', '.join(unknown) or '(none given)'}. Choose from {', '.join(RULES)}."}, status_code=422)
    return await run_in_threadpool(repair, rules, body.limit)
