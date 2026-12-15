"""Job handling and sink orchestration.

Job state lives in files (<OUTPUT_DIR>/<job_id>/meta.json plus customers/policies .jsonl and .csv), not in process memory.
The original kept jobs in a dict and named them job_<len+1>: with 2 replicas the other pod answered 404, a restart lost every
job, and after a cleanup a new job could reuse the id of a running one.
"""
import contextlib
import csv
import dataclasses
import fcntl
import json
import os
import random
import re
import shutil
import threading
import time
import uuid
import zipfile
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date
from pathlib import Path
from typing import Any, Optional

import structlog

from .age_rule import age_out_of_range
from .config import settings
from .generator import AgeRange, AgeRanges, GeneratorConfig, InsuranceDataGenerator, QualityRules
from .records import (CSV_HEADERS, CUSTOMER_FIELDS, POLICY_FIELDS, csv_row, customer_record, policy_record, read_jsonl,
                      write_jsonl)
from .sinks.base import WriteResult
from . import locales, runlog
from .redact import scrub
from .sinks.kafka import KafkaSink
from .sinks.oracle import OracleSink
from .sinks.postgres import PostgresSink

log = structlog.get_logger()


def get_sink(name: str, **kw):
    if name == "kafka":
        return KafkaSink(kw.get("message_format"), force=bool(kw.get("force")))
    if name == "oracle":
        return OracleSink()
    if name == "postgres":
        return PostgresSink()
    raise ValueError(f"unknown sink {name!r}")


def sink_status() -> dict[str, dict[str, Any]]:
    out = {}
    for n in ("postgres", "kafka", "oracle"):
        s = get_sink(n)
        out[n] = {"enabled": s.enabled}
        if s.enabled:
            ok, msg = s.test_connection()
            out[n].update({"ok": ok, "message": msg})
    return out


# ---- jobs ----------------------------------------------------------------------------------------------------------
def job_dir(job_id: str) -> Path:
    if not job_id or len(job_id) > 64 or not job_id.replace("-", "").isalnum():      # path traversal guard: ids are uuid hex
        raise ValueError("invalid job id")
    return settings.OUTPUT_DIR / job_id


def read_meta(job_id: str) -> Optional[dict[str, Any]]:
    try:
        return json.loads((job_dir(job_id) / "meta.json").read_text())
    except (OSError, ValueError):                       # no such job, a name the file system refuses, half a file
        return None


_META_LOCK = threading.Lock()


@contextlib.contextmanager
def _meta_guard(d: Path):
    """One read-modify-write of a meta.json at a time: a thread lock in this pod, a file lock on the shared volume for the other."""
    with _META_LOCK:
        try:
            fh = open(d / ".lock", "a")
        except OSError:                                  # no lock file possible: still atomic per write, only not serialized
            yield
            return
        try:
            fcntl.flock(fh, fcntl.LOCK_EX)
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(fh, fcntl.LOCK_UN)
            fh.close()


def update_meta(job_id: str, change, create: bool = False) -> dict[str, Any]:
    """Read, change (a function that edits the dict in place and may raise to refuse) and write meta.json under the guard.
    Without `create`, a job that is gone stays gone (FileNotFoundError) instead of coming back as an empty one."""
    d = job_dir(job_id)
    if create:
        d.mkdir(parents=True, exist_ok=True)
    elif not d.is_dir():
        raise FileNotFoundError("job not found")
    with _meta_guard(d):
        meta = read_meta(job_id)
        if meta is None:
            if not create:
                raise FileNotFoundError("job not found")
            meta = {"job_id": job_id, "created_at": time.time(), "status": "pending", "progress": 0.0}
        change(meta)
        tmp = d / f"meta.json.{uuid.uuid4().hex[:8]}.tmp"      # its own name: two writers (a send per pod) must not share one
        tmp.write_text(json.dumps(meta))
        tmp.replace(d / "meta.json")                        # atomic: a reader on the other pod never sees half a file
    return meta


def write_meta(job_id: str, **changes) -> dict[str, Any]:
    return update_meta(job_id, lambda m: m.update(changes), create=True)


def new_job() -> str:
    job_id = uuid.uuid4().hex[:16]
    write_meta(job_id, pod=settings.POD_NAME)
    return job_id


def drop_job(job_id: str) -> None:
    shutil.rmtree(job_dir(job_id), ignore_errors=True)


def list_jobs(limit: int = 20) -> list[dict[str, Any]]:
    """Jobs that are still on the volume, newest first. Each replica sees the same list (shared volume)."""
    out = []
    if not settings.OUTPUT_DIR.exists():
        return out
    for d in settings.OUTPUT_DIR.iterdir():
        if d.is_dir() and (d / "meta.json").exists():
            meta = read_meta(d.name)
            if meta:
                out.append({k: meta.get(k) for k in ("job_id", "created_at", "status", "locale", "record_count", "customers",
                                                     "policies", "governance", "flagged", "planted", "error", "sent")})
    out.sort(key=lambda m: m.get("created_at") or 0, reverse=True)
    return out[:limit]


def cleanup_old_jobs() -> int:
    removed, limit = 0, time.time() - settings.MAX_JOB_AGE_HOURS * 3600
    if not settings.OUTPUT_DIR.exists():
        return 0
    for d in settings.OUTPUT_DIR.iterdir():
        if d.is_dir() and (d / "meta.json").exists():
            meta = read_meta(d.name)
            if meta is None:                         # unreadable right now (the other pod is replacing it): never a reason to delete
                continue
            if meta.get("created_at", 0) < limit:
                shutil.rmtree(d, ignore_errors=True)
                removed += 1
    return removed


ID_LOW, ID_HIGH = 1_000_000, 2_000_000_000          # customer ids of a job or a round (Avro int is 32 bit)
_ID_LOCK = threading.Lock()


def next_id_start(count: int) -> int:
    """The first CustID of a job or a round: every call gets a fresh range, so a Kafka topic keyed by CustID never sees one id for
    two people. The next free id is kept in OUTPUT_DIR/.next_cust_id (under a file lock, so pods on a shared volume agree). The first
    call starts at a random place, and so does a call when the file cannot be used. PostgreSQL and Oracle give their own ids."""
    count = max(1, count)
    top = ID_HIGH - count - 1

    def fresh() -> int:
        return random.randint(ID_LOW, top)

    path = settings.OUTPUT_DIR / ".next_cust_id"
    with _ID_LOCK:
        try:
            settings.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
            with open(path, "a+") as fh:
                fcntl.flock(fh, fcntl.LOCK_EX)
                try:
                    fh.seek(0)
                    text = fh.read().strip()
                    start = int(text) if text.isdigit() else fresh()
                    if not ID_LOW <= start <= top:                # the end of the range is reached: start again somewhere else
                        start = fresh()
                    fh.seek(0)
                    fh.truncate()
                    fh.write(str(start + count))
                    fh.flush()
                    return start
                finally:
                    with contextlib.suppress(OSError):
                        fcntl.flock(fh, fcntl.LOCK_UN)
        except OSError:
            return fresh()


def build_config(locale: str, count: int, rules: dict, ages: Optional[dict] = None, seed=None, id_start: int = 1, realistic: Optional[bool] = None) -> GeneratorConfig:
    ages = ages or {}
    if realistic is None:
        from .config import settings
        realistic = settings.REALISTIC_DATA
    d = AgeRanges()
    return GeneratorConfig(
        locale=locale, record_count=count, seed=seed, id_start=id_start, realistic=realistic, quality_rules=QualityRules(**rules),
        age_ranges=AgeRanges(normal=AgeRange(**ages.get("normal", {"min": d.normal.min, "max": d.normal.max})),
                             senior=AgeRange(**ages.get("senior", {"min": d.senior.min, "max": d.senior.max})),
                             anomaly=AgeRange(**ages.get("anomaly", {"min": d.anomaly.min, "max": d.anomaly.max}))))


SAMPLE_RULES = (("missing_emails", "missingmail"), ("malformed_emails", "wrongmail"),
                ("missing_marital_status", "missingmarital"), ("out_of_range_ages", "outofrangeage"))


def sample_records(locale: str = "en_US", ages: Optional[dict] = None) -> dict[str, Any]:
    """Example data for the UI before a job runs: three clean customers plus one customer per quality rule (the rule forced to 100 %
    for that one record). Seeded, so the examples stay the same while the form is edited. Nothing is written anywhere."""
    off = dict(missing_emails=0, malformed_emails=0, missing_marital_status=0, out_of_range_ages=0)
    cust, pol = InsuranceDataGenerator(build_config(locale, 3, off, ages, seed=7, id_start=1)).generate_data()
    rows = [(customer_record(c), policy_record(p), "clean") for c, p in zip(cust, pol)]
    for i, (rule, flag) in enumerate(SAMPLE_RULES):
        c, p = InsuranceDataGenerator(build_config(locale, 1, {**off, rule: 100}, ages, seed=20 + i, id_start=4 + i)).generate_data()
        rows.append((customer_record(c[0]), policy_record(p[0]), flag))
    customers = [{**c, "_example": kind} for c, _, kind in rows]
    policies = [{**p, "_example": kind} for _, p, kind in rows]
    first_c, first_p = rows[0][0], rows[0][1]
    return {"locale": locale, "customers": customers, "policies": policies,
            "csv": {kind: {"header": CSV_HEADERS[kind][locale], "row": csv_row(rec, fields, locale)}
                    for kind, rec, fields in (("customers", first_c, CUSTOMER_FIELDS), ("policies", first_p, POLICY_FIELDS))},
            "kafka": {"customer_key": str(first_c["CustID"]), "customer_value": {**first_c, "Locale": locales.code(locale)},      # as the sink sends it
                      "policy_key": str(first_p["ContractID"]), "policy_value": {**first_p, "Locale": locales.code(locale)},
                      "customer_topic": settings.KAFKA_CUSTOMER_TOPIC, "policy_topic": settings.KAFKA_POLICY_TOPIC,
                      "format": settings.kafka_message_format}}


class Busy(Exception):
    """Too many large jobs are queued on this pod."""


class AlreadySending(Exception):
    """This dataset is being sent to this target right now."""


class JobQueue:
    """Large jobs (a generation, a send of a dataset) run one at a time per pod in their own thread: a 100,000 row generation and
    a send of it each hold several hundred MiB, two at once would cross the memory limit of the pod and take every running job with
    it. At most `waiting` wait behind the running one; one more is refused (Busy), so a burst of clicks cannot use up the threads
    that every other request of the pod needs. While jobs are queued or running, a heartbeat touches their meta.json: a job whose
    file stops moving belonged to a pod that was restarted (see `stale`)."""
    HEARTBEAT = 30

    def __init__(self, waiting: int = 3):
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="heavy")
        self.lock = threading.Lock()
        self.jobs: dict[object, str] = {}
        self.limit = waiting + 1
        self._beat: Optional[threading.Thread] = None

    def submit(self, job_id: str, fn, *args) -> Future:
        with self.lock:
            if len(self.jobs) >= self.limit:
                raise Busy(f"{len(self.jobs)} large jobs are already queued or running on this pod. Try again in a minute.")
            token = object()
            self.jobs[token] = job_id
            if self._beat is None:
                self._beat = threading.Thread(target=self._heartbeat, name="heavy-heartbeat", daemon=True)
                self._beat.start()

        def run():
            try:
                return fn(*args)
            finally:
                with self.lock:
                    self.jobs.pop(token, None)
        return self.pool.submit(run)

    def busy(self) -> int:
        with self.lock:
            return len(self.jobs)

    def _heartbeat(self) -> None:
        while True:
            time.sleep(self.HEARTBEAT)
            with self.lock:
                ids = set(self.jobs.values())
                if not ids:
                    self._beat = None
                    return
            for job_id in ids:
                with contextlib.suppress(OSError, ValueError):
                    os.utime(job_dir(job_id) / "meta.json")


JOBS = JobQueue()
STALE_SECONDS = 180          # six missed heartbeats


def _quiet_for(job_id: str) -> float:
    try:
        return time.time() - (job_dir(job_id) / "meta.json").stat().st_mtime
    except OSError:
        return 0.0


def stale(meta: dict[str, Any], job_id: str) -> bool:
    """A job that says "pending" or "running" but whose file has not moved for minutes: the pod that had it was restarted."""
    return meta.get("status") in ("pending", "running") and _quiet_for(job_id) > STALE_SECONDS


def run_generation(job_id: str, config: GeneratorConfig) -> None:
    _run_generation(job_id, config)


def _run_generation(job_id: str, config: GeneratorConfig) -> None:
    t0 = time.time()
    log.info("generation_started", job_id=job_id, records=config.record_count, locale=config.locale)
    try:
        write_meta(job_id, status="running", locale=config.locale, record_count=config.record_count)
        last = [0.0]

        def progress(p: float):
            if p - last[0] >= 2 or p >= 100:
                last[0] = p
                write_meta(job_id, progress=round(p, 1))

        customers, policies = InsuranceDataGenerator(config).generate_data(callback=progress)
        c_recs, p_recs = [customer_record(c) for c in customers], [policy_record(p) for p in policies]
        d = job_dir(job_id)
        write_jsonl(d / "customers.jsonl", c_recs)
        write_jsonl(d / "policies.jsonl", p_recs)
        for kind, recs, fields in (("customers", c_recs, CUSTOMER_FIELDS), ("policies", p_recs, POLICY_FIELDS)):
            with open(d / f"{kind}.csv", "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(CSV_HEADERS[kind][config.locale])
                w.writerows(csv_row(r, fields, config.locale) for r in recs)
        # The summary judges the real fields with the four rules, like Flink and the validation. With custom age ranges a planted
        # "anomaly" can be a valid age and a "normal" one can break the rule, so the Governance tags are kept only as "planted".
        q = round_quality(c_recs)
        planted: dict[str, int] = {}
        for r in c_recs:
            for tag in filter(None, (r["Governance"] or "").split(",")):
                planted[tag] = planted.get(tag, 0) + 1
        write_meta(job_id, status="completed", progress=100.0, customers=len(c_recs), policies=len(p_recs), governance=q["rules"],
                   flagged=q["defective"], planted=planted, download_url=f"/download/{job_id}")
        log.info("generation_finished", job_id=job_id, customers=len(c_recs), policies=len(p_recs),
                 defective=q["defective"], ms=int((time.time() - t0) * 1000))
    except Exception as e:
        log.exception("generation_failed", job_id=job_id, error=str(e))
        write_meta(job_id, status="failed", error=str(e))


def load_job_records(job_id: str) -> tuple[list[dict], list[dict], str]:
    meta = read_meta(job_id)
    if not meta:
        raise FileNotFoundError("job not found")
    if meta.get("status") != "completed":
        raise RuntimeError("job not completed")
    d = job_dir(job_id)
    return read_jsonl(d / "customers.jsonl"), read_jsonl(d / "policies.jsonl"), meta.get("locale", "en_US")


def make_zip(job_id: str) -> Path:
    d = job_dir(job_id)
    z = d / "insurance_data.zip"
    tmp = d / f"insurance_data.{uuid.uuid4().hex[:8]}.zip.tmp"       # never rewrite the file another download is reading
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as zf:
        for kind in ("customers", "policies"):
            if (d / f"{kind}.csv").exists():
                zf.write(d / f"{kind}.csv", f"{kind}.csv")
    tmp.replace(z)
    return z


SEND_RESULTS_KEPT = 10


def send_body(res: WriteResult, sink: str, fmt: Optional[str]) -> dict[str, Any]:
    """The answer of POST /send/{sink}/{job_id}, also kept in meta.json for a send that outlasts the request."""
    body = res.as_dict()
    body.update(success=res.ok, customers_sent=res.customers, policies_sent=res.policies,
                message_format=(fmt or settings.kafka_message_format).lower() if sink == "kafka" else None)
    return body


def send_job(job_id: str, sink_name: str, message_format: Optional[str] = None, force: bool = False) -> WriteResult:
    """Send now, in the calling thread (command line, tests). The API goes through start_send and the queue."""
    res = _send_job(job_id, sink_name, message_format, force)
    _record_send(job_id, None, sink_name, message_format, res)
    return res


def start_send(job_id: str, sink_name: str, message_format: Optional[str] = None, force: bool = False) -> tuple[str, Future]:
    """Queue a send of a dataset. Refused (AlreadySending) while the same dataset is queued or being sent to the same target,
    on either pod: a second click, or a retry after the router gave up waiting, must not write the rows twice."""
    send_id = uuid.uuid4().hex[:10]

    def claim(meta: dict) -> None:
        sending = dict(meta.get("sending") or {})
        if any(v.get("sink") == sink_name for v in sending.values()) and _quiet_for(job_id) <= STALE_SECONDS:
            raise AlreadySending(f"This dataset is being sent to {sink_name} right now. Wait for that send to finish.")
        sending = {k: v for k, v in sending.items() if v.get("sink") != sink_name}       # left over from a restarted pod
        sending[send_id] = {"sink": sink_name, "at": time.time(), "pod": settings.POD_NAME}
        meta["sending"] = sending

    update_meta(job_id, claim)
    try:
        fut = JOBS.submit(job_id, _queued_send, job_id, send_id, sink_name, message_format, force)
    except Busy:
        update_meta(job_id, lambda m: (m.get("sending") or {}).pop(send_id, None))
        raise
    return send_id, fut


def _queued_send(job_id: str, send_id: str, sink_name: str, message_format: Optional[str], force: bool) -> dict[str, Any]:
    try:
        res = _send_job(job_id, sink_name, message_format, force)
    except Exception as e:                             # e.g. the dataset was cleaned up while the send waited
        log.exception("send_failed", job_id=job_id, sink=sink_name, stage="queued", error=scrub(e))
        res = WriteResult(sink_name, False, message=f"The send stopped: {scrub(e)[:300]}")
    body = send_body(res, sink_name, message_format)
    _record_send(job_id, send_id, sink_name, message_format, res, body)
    return body


def send_state(job_id: str, send_id: str) -> Optional[dict[str, Any]]:
    """{state: queued|done|failed, result?} of a send started with start_send, from meta.json (both pods see it)."""
    meta = read_meta(job_id)
    if meta is None:
        return None
    if send_id in (meta.get("send_results") or {}):
        return {"state": "done", "result": meta["send_results"][send_id]}
    if send_id in (meta.get("sending") or {}):
        if _quiet_for(job_id) > STALE_SECONDS:
            return {"state": "failed", "result": {"ok": False, "success": False, "sink": meta["sending"][send_id].get("sink"),
                                                  "message": "The pod that was sending this dataset was restarted. Check the target, then send again."}}
        return {"state": "running"}
    return None


def _record_send(job_id: str, send_id: Optional[str], sink_name: str, message_format: Optional[str], res: WriteResult,
                 body: Optional[dict] = None) -> None:
    """Where a dataset went, for the history page, and the full answer of a queued send."""
    def change(meta: dict) -> None:
        sent = list(meta.get("sent") or [])
        sent.append({"sink": sink_name, "ok": res.ok, "at": time.time(), "customers": res.customers,
                     "format": (message_format or settings.kafka_message_format).lower() if sink_name == "kafka" else None})
        meta["sent"] = sent[-20:]
        if send_id:
            (meta.get("sending") or {}).pop(send_id, None)
            results = dict(meta.get("send_results") or {})
            results[send_id] = body
            meta["send_results"] = dict(list(results.items())[-SEND_RESULTS_KEPT:])
    try:
        update_meta(job_id, change)
    except Exception as e:                             # the history is a convenience, a send never fails because of it
        log.warning("send_history_failed", job_id=job_id, error=str(e))


def _send_job(job_id: str, sink_name: str, message_format: Optional[str] = None, force: bool = False) -> WriteResult:
    sink = get_sink(sink_name, message_format=message_format, force=force)
    if not sink.enabled:                               # checked before the rows are read: 100,000 rows cost about 270 MiB
        log.warning("send_refused", job_id=job_id, sink=sink_name, reason="not enabled")
        return WriteResult(sink_name, False, message=f"{sink_name} is switched off (see Connections)")
    t0 = time.time()
    ok, msg = sink.test_connection()
    if not ok:
        log.error("send_failed", job_id=job_id, sink=sink_name, stage="connect", error=msg)
        return WriteResult(sink_name, False, message=msg)
    if sink_name == "kafka" and hasattr(sink, "registry_compatible"):
        from .sinks.kafka import CUSTOMER_SCHEMA as _CS
        okc, why = sink.registry_compatible(settings.KAFKA_CUSTOMER_TOPIC, _CS)
        if not okc:
            log.error("send_failed", job_id=job_id, sink=sink_name, stage="compatibility", error=why)
            return WriteResult(sink_name, False, message=why, errors=[why])
    customers, policies, locale = load_job_records(job_id)
    log.debug("send_started", job_id=job_id, sink=sink_name, customers=len(customers), format=message_format)
    res = sink.write(customers, policies, locale)
    if sink_name == "kafka" and res.ok and hasattr(sink, "verify_sent"):
        from .sinks.kafka import CUSTOMER_SCHEMA as _CS, POLICY_SCHEMA as _PS
        try:
            vc = sink.verify_sent(settings.KAFKA_CUSTOMER_TOPIC, "customers", [{**c, "Locale": locales.code(locale)} for c in customers[-5:]], "CustID", _CS["fields"])   # what the sink wrote
            vp = sink.verify_sent(settings.KAFKA_POLICY_TOPIC, "policies", [{**p, "Locale": locales.code(locale)} for p in policies[-5:]], "ContractID", _PS["fields"])
        except Exception as e:                       # the check is an extra: a send that worked stays a success
            vc = vp = {"ok": False, "problems": [str(e)[:200]], "summary": f"read-back not possible: {str(e)[:120]}"}
        res.verify = {"customers": vc, "policies": vp, "ok": bool(vc.get("ok") and vp.get("ok"))}
        res.message += " | check: " + ("topic content verified" if res.verify["ok"] else "; ".join(
            x for x in (vc.get("summary"), vp.get("summary")) if x and not (vc.get("ok") and x == vc.get("summary"))))
        if not res.verify["ok"]:
            res.notes = [p for v in (vc, vp) for p in v.get("problems", [])][:4]      # the send itself worked: remarks, not errors
    (log.info if res.ok else log.error)("send_finished" if res.ok else "send_failed", job_id=job_id, sink=sink_name,
                                        customers=res.customers, policies=res.policies, ms=int((time.time() - t0) * 1000),
                                        message=res.message, errors=len(res.errors), first_error=(res.errors[0] if res.errors else None))
    return res


# ---- streaming round (CronJob / "run now" in the UI) -----------------------------------------------------------------
AVRO_WORDS = {"int": "a whole number", "double": "a number", "string": "text"}


MAIL_OK = re.compile(r"^[^@ ]+@[^@ ]+\.[^@ ]+$")


def rule_hits(record: dict[str, Any], today: Optional[date] = None) -> list[str]:
    """The rules a customer record breaks, judged on the real fields like flink-sql/21-violations (never on the Governance column)."""
    hits, mail = [], record.get("EmailAddress")
    if mail is None:
        hits.append("missingmail")
    elif not MAIL_OK.match(str(mail)):
        hits.append("wrongmail")
    if record.get("MaritalStatus") in (None, ""):
        hits.append("missingmarital")
    try:
        if age_out_of_range(date.fromisoformat(str(record.get("DateOfBirth"))[:10]), today):
            hits.append("outofrangeage")
    except ValueError:
        pass
    return hits


def round_quality(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Clean and defective customers of a round and the hits per rule, over all rows (the page only draws a sample of them)."""
    rules, defective = {"missingmail": 0, "wrongmail": 0, "missingmarital": 0, "outofrangeage": 0}, 0
    for r in records:
        hits = rule_hits(r)
        defective += 1 if hits else 0
        for h in hits:
            rules[h] += 1
    return {"clean": len(records) - defective, "defective": defective, "rules": rules}


def shape_test(record: dict[str, Any]) -> dict[str, Any]:
    """What the Avro schema of the customer topic does with a record of the wrong shape. A real row of the round is damaged in two
    ways (a required field is removed, a number is replaced by text) and checked against the schema the producer registers.
    Nothing is sent anywhere. A planted defect such as a missing e-mail address is a different thing: the schema allows null there,
    so such a row passes and is found later by the governance rules."""
    from fastavro import parse_schema
    from fastavro.validation import validate
    from .sinks.kafka import CUSTOMER_SCHEMA
    broken = {k: v for k, v in record.items() if k != "LastName"}
    broken["AnnualIncome"] = "about 50k"
    problems = []
    for f in CUSTOMER_SCHEMA["fields"]:
        name, typ = f["name"], f["type"]
        if name not in broken:
            if "default" not in f:
                problems.append({"field": name, "text": f"{name} is missing, the schema requires {AVRO_WORDS.get(typ, typ)}"})
        elif typ == "double" and not isinstance(broken[name], (int, float)):
            problems.append({"field": name, "text": f"{name} must be {AVRO_WORDS[typ]}, got the text {broken[name]!r}"})
    try:
        rejected = not validate(broken, parse_schema(CUSTOMER_SCHEMA), raise_errors=False)
    except Exception:
        rejected = True
    return {"record": broken, "rejected": rejected, "problems": problems, "schema": f"{CUSTOMER_SCHEMA['namespace']}.{CUSTOMER_SCHEMA['name']}",
            "format": settings.kafka_message_format.lower(), "registry": bool(settings.registry_url)}


def stream_defaults() -> dict[str, Any]:
    """Language and defect shares of the environment (STREAM_*): what the CronJob uses and what the Generate page starts with."""
    return {"locale": settings.STREAM_LOCALE, "schema_breakers": settings.STREAM_SCHEMA_BREAKERS,
            "quality_rules": dict(missing_emails=settings.STREAM_MISSING_EMAILS, malformed_emails=settings.STREAM_MALFORMED_EMAILS,
                                  missing_marital_status=settings.STREAM_MISSING_MARITAL, out_of_range_ages=settings.STREAM_OUT_OF_RANGE_AGES)}


def stream_round(trigger: str = "cron", sinks: Optional[list[str]] = None, customers: Optional[int] = None,
                 updates: Optional[int] = None, sample: int = 0, with_shape_test: bool = False,
                 locale: Optional[str] = None, rules: Optional[dict] = None, ages: Optional[dict] = None) -> dict[str, Any]:
    """One round: N new customers with one policy each into every sink, plus M updates in PostgreSQL (CDC update events).
    Several pods may run this at once: PostgreSQL ids come from sequences, Kafka/Oracle assign their own.

    `locale`, `rules` and `ages` are the data settings of the Generate page. The page sends them with a round it starts, so a round
    plants what the page shows. Without them (the CronJob) the STREAM_* values of the environment apply."""
    t0 = time.time()
    sinks = settings.stream_sink_list if sinks is None else sinks
    n, m = customers if customers is not None else settings.STREAM_CUSTOMERS, updates if updates is not None else settings.STREAM_UPDATES
    base = stream_defaults()
    cfg = build_config(locale or base["locale"], n, {**base["quality_rules"], **(rules or {})}, ages)
    # PostgreSQL and Oracle assign their own ids, Kafka uses the CustID of the record as it is. A fresh range keeps ids unique
    # across rounds, jobs and pods, otherwise every round would overwrite customers 1..N in a compacted/upsert view.
    cfg.id_start = next_id_start(n)
    cust, pol = InsuranceDataGenerator(cfg).generate_data()
    c_recs, p_recs = [customer_record(c) for c in cust], [policy_record(p) for p in pol]
    results, updated = [], 0
    for name in sinks:
        if name not in ("postgres", "kafka", "oracle"):          # a typo in STREAM_SINKS: that target fails, the others still write
            results.append(WriteResult(name, False, message=f"{name} is not a target (STREAM_SINKS takes postgres, kafka, oracle)").as_dict())
            continue
        sink = get_sink(name)
        if not sink.enabled:
            results.append(WriteResult(name, False, message=f"{name} is switched off (see Connections)").as_dict())
            continue
        sink.plant = True                               # streaming rounds carry the planted wrong-type rows, one-shot sends do not
        if n:                                           # a round of updates only writes no new rows: that is not a failure
            try:                                        # one failing target must not stop the others, and must show with its reason
                r = sink.write(c_recs, p_recs, cfg.locale)
            except Exception as e:
                r = WriteResult(name, False, message=f"{name} write failed: {scrub(e)[:300]}", errors=[scrub(e)[:300]])
                log.error("stream_sink_failed", sink=name, error=type(e).__name__, message=scrub(e)[:200])
            results.append(r.as_dict())
    pg = PostgresSink()
    if "postgres" in sinks and pg.enabled and m:
        try:
            updated = pg.apply_updates(m)
            if not n and not updated:
                results.append(WriteResult("postgres-updates", False, message="no rows to update yet").as_dict())
        except Exception as e:
            results.append(WriteResult("postgres-updates", False, message=str(e)).as_dict())
    trimmed = 0
    if "postgres" in sinks and pg.enabled and settings.STREAM_MAX_CUSTOMERS:
        try:
            trimmed = pg.trim(settings.STREAM_MAX_CUSTOMERS)
        except Exception as e:
            log.warning("trim_failed", error=str(e))
    ok = all(r["ok"] for r in results) and (bool(results) or updated > 0)
    ms = int((time.time() - t0) * 1000)
    err = "; ".join(r["message"] for r in results if not r["ok"]) or None
    wrote = max((r.get("customers", 0) for r in results), default=0)      # what really arrived, not what was asked for
    runlog.record(trigger, ",".join(sinks), wrote, max((r.get("policies", 0) for r in results), default=0), updated, ok, ms, err[:400] if err else None, ts=t0)
    out = {"ok": ok, "trigger": trigger, "customers": n, "policies": n, "updates": updated, "deleted": trimmed, "duration_ms": ms, "results": results,
           "pod": settings.POD_NAME,
           # what the rows of this round were made with, so the answer says whose settings applied
           "settings": {"locale": cfg.locale, "quality_rules": dataclasses.asdict(cfg.quality_rules),
                        "age_normal": {"min": cfg.age_ranges.normal.min, "max": cfg.age_ranges.normal.max},
                        "source": "request" if (locale or rules or ages) else "environment"}}
    if trigger != "cron":                              # the loop of the CronJob logs its rounds itself
        (log.info if ok else log.error)("stream_round", trigger=trigger, ok=ok, sinks=",".join(sinks), customers=n, updates=updated,
                                        removed=trimmed, ms=ms, error=None if ok else "; ".join(r["message"] for r in results if not r["ok"])[:400])
    if sample:                                         # the page draws these rows; the CronJob does not ask for them
        out["sample"] = [{"customer": c, "policy": p} for c, p in zip(c_recs[:sample], p_recs[:sample])]
        out["sample_of"] = n
        out["quality"] = round_quality(c_recs)         # over all rows of the round, so the counters of the picture are exact
    out["blocked"] = sum(r.get("blocked", 0) for r in results)
    out["blocked_reason"] = next((r["blocked_reason"] for r in results if r.get("blocked_reason")), "")
    rec = next((r["blocked_record"] for r in results if r.get("blocked_record")), None)
    if rec:                                            # a real refusal of this round: the picture shows it like the demonstration row
        out["shape_test"] = {"record": rec, "rejected": True, "problems": [{"field": "AnnualIncome", "text": out["blocked_reason"].split(": ")[0]}],
                             "schema": "insurance customer (Avro)", "format": "avro", "registry": True, "real": True}
    elif with_shape_test and c_recs:
        out["shape_test"] = shape_test(c_recs[0])
    return out


def stream_loop(interval: int, duration: int, trigger: str = "cron") -> dict[str, Any]:
    """Run stream_round every `interval` seconds for `duration` seconds (Kubernetes CronJobs cannot fire more than once a minute).
    One round that breaks (an unexpected error) is logged and counted as failed; the next round still runs."""
    start, rounds, failed, last = time.time(), 0, 0, {}
    while True:
        tick = time.time()
        try:
            last = stream_round(trigger)
        except Exception as e:
            log.exception("stream_round_crashed", trigger=trigger, n=rounds + 1, error=scrub(e))
            last = {"ok": False, "duration_ms": int((time.time() - tick) * 1000), "customers": 0, "updates": 0,
                    "results": [{"ok": False, "message": f"the round stopped: {scrub(e)[:300]}"}]}
        rounds += 1
        failed += 0 if last["ok"] else 1
        (log.info if last["ok"] else log.error)("stream_round", trigger=trigger, n=rounds, ok=last["ok"], ms=last["duration_ms"],
                                                customers=last["customers"], updates=last["updates"],
                                                error=None if last["ok"] else "; ".join(r["message"] for r in last["results"] if not r["ok"])[:400])
        nxt = tick + interval
        if nxt - start >= duration or duration <= 0:
            break
        time.sleep(max(0.0, nxt - time.time()))
    return {"ok": failed == 0, "rounds": rounds, "failed": failed, "last": last}
