"""End-to-end validation of the pipeline PostgreSQL -> Debezium (Connect) -> Kafka + Schema Registry -> Flink SQL (CMF) -> governance topics.

Every check returns {name, status: pass|warn|fail|skip, detail, ...}; the API and the CLI show them, the CLI exits non-zero on a fail.
Checks never raise: an unreachable component is a failed check, not a crashed validation.
"""
import json
import time
from typing import Any, Callable

import requests
import structlog

from . import tls
from .probe import FLINK_NOT_STARTED, flink_job_status, flink_jobs, flink_present, flink_statement, resolves
from .redact import mask_url
from .config import settings
from .sinks.kafka import KafkaSink, client_config
from .sinks.postgres import PostgresSink, connect as pg_connect

log = structlog.get_logger()
Check = dict[str, Any]


def _c(name: str, status: str, detail: str = "", **extra) -> Check:
    return {"name": name, "status": status, "detail": detail, **extra}


def guarded(name: str, fn: Callable[[], list[Check]]) -> list[Check]:
    try:
        return fn()
    except Exception as e:                           # the area broke off: one line that says so, never "not in use"
        log.warning("validation_area_failed", area=name, error=mask_url(f"{type(e).__name__}: {e}")[:400])
        return [_c(f"{name}.error", "fail", mask_url(f"{type(e).__name__}: {e}")[:600])]


def _http():
    """A session that trusts what the connection check trusts: system CAs, REQUESTS_CA_BUNDLE and the CA file of the Kafka settings."""
    import os
    ca = settings.KAFKA_SSL_CA_LOCATION
    return tls.session(ca if ca and os.path.exists(ca) else None)


# ---- what every check means (shown in the UI before and after a run, and returned by the API) ---------------------------
# (name or name prefix ending in ".", short title, what it proves and why it matters). The first match wins.
AREAS: list[dict[str, Any]] = [
    {"id": "postgres", "label": "PostgreSQL", "needs": "POSTGRES_ENABLED",
     "about": "Is the database ready to be the source of the change stream?"},
    {"id": "kafka", "label": "Kafka", "needs": "KAFKA_ENABLED",
     "about": "Are the brokers healthy, do the topics exist, and does a message really get through?"},
    {"id": "schema_registry", "label": "Schema Registry", "needs": "KAFKA_SCHEMA_REGISTRY_URL",
     "about": "Are the schemas of the topics registered and protected against breaking changes?"},
    {"id": "connect", "label": "Kafka Connect", "needs": "CONNECT_URL",
     "about": "Is the Debezium connector running that copies the changes from PostgreSQL into Kafka?"},
    {"id": "flink", "label": "Flink SQL", "needs": "CMF_URL or FLINK_REST_URL",
     "about": "Are the statements running that merge, check and aggregate the data?"},
    {"id": "reconcile", "label": "Numbers across the stages", "needs": "PostgreSQL and Kafka",
     "about": "Did every row arrive? Counts in the database are compared with the events in each topic."},
]
CATALOG: list[tuple[str, str, str, str]] = [
    ("postgres", "postgres.connect", "Login", "The generator can log in with the configured user."),
    ("postgres", "postgres.wal_level", "Logical decoding",
     "wal_level must be logical. Otherwise PostgreSQL does not write the row changes that Debezium reads."),
    ("postgres", "postgres.replica_identity", "Old row in updates",
     "REPLICA IDENTITY FULL puts the row as it was before the change into every update and delete event. "
     "Without it a consumer sees the new values but not what changed."),
    ("postgres", "postgres.publication", "Publication", "The publication lists the tables Debezium is allowed to read."),
    ("postgres", "postgres.slot", "Replication slot",
     "The slot remembers how far Debezium has read. An inactive slot makes PostgreSQL keep its log on disk until the disk is full."),
    ("postgres", "postgres.counts", "Rows", "How many customers and policies are in the tables right now. No customers is a warning: there is nothing to stream yet."),
    ("postgres", "postgres.integrity", "Every policy has a customer",
     "Passes when the database enforces it with a foreign key from policies to customers. Without that key the check counts the "
     "policies whose customer is missing: any such policy is a failure, because it would break every join."),
    ("postgres", "generator.last_run", "Last streaming round",
     "Reads the rounds this pod ran itself (kept in its memory, not in the database): a successful one less than two minutes ago "
     "passes, a failed one warns. The CronJob runs in its own pod, so its rounds are not visible here and nothing can be said about them."),
    ("kafka", "kafka.connect", "Login", "The producer can reach the brokers and log in."),
    ("kafka", "kafka.brokers", "Brokers", "There are enough brokers for the configured replication factor."),
    ("kafka", "topic.", "Topic health",
     "The topic exists, has at least min(3, brokers) replicas, and no partition is under-replicated. A topic that Debezium or Flink "
     "fills is not expected when this setup has no Connect or Flink address."),
    ("kafka", "kafka.canary", "Round-trip message",
     "Writes one small test message to the health-check topic and reads it back with a new consumer group. This proves "
     "producing, the listener address the brokers hand out, the access rules and fetching in one go. "
     "It is the only check that writes something; switch it off for a strictly read-only validation."),
    ("schema_registry", "schema_registry.reachable", "Reachable", "The registry answers and lists its subjects."),
    ("schema_registry", "schema_registry.compatibility", "Compatibility mode",
     "With NONE a producer could register any schema and break every reader. BACKWARD is the usual protection."),
    ("schema_registry", "schema.", "Registered schema", "The value schema of the topic, with its version and id."),
    ("connect", "connect.connector", "Debezium connector", "The connector and all of its tasks are RUNNING."),
    ("flink", "flink.", "Statement", "Table definitions must be COMPLETED, the continuous INSERT statements RUNNING."),
    ("reconcile", "reconcile.cdc.", "Database rows and change topic",
     "The change topic must hold at least one event for every row that was created or changed in the last 24 hours (older rows "
     "may have left the topic by retention). Fails when Debezium runs and fewer events than that arrived. Rows written less "
     "than two minutes ago only warn. Without a Debezium connector in this setup the check is skipped."),
    ("reconcile", "reconcile.curated.", "Database rows and silver topic",
     "The merged topic that Flink writes should hold about as many events as there are rows (at least 90 %). Fails when the "
     "change topic has events, the Flink statement runs and the silver topic is still empty. Skipped without Flink."),
    ("reconcile", "reconcile.governance", "Defective customers and violation events",
     "Customers with a defect are counted in PostgreSQL on the real fields: e-mail missing or malformed, marital status "
     "missing, age outside 18 to 90. The Governance column is not used. Flink writes one violation event per violated rule and "
     "change. Fails when defective customers were changed in the last 24 hours, the Flink statements run and there is no "
     "violation event at all."),
    ("reconcile", "reconcile.freshness", "Delay of the change stream",
     "Compares the newest row change in PostgreSQL with the newest event in the change topic. The topic being as new or newer "
     "(by up to 5 minutes: a delete, or clocks that differ a little) means it is up to date; newer by more than 5 minutes warns (clock skew). A PostgreSQL change that is "
     "more than 30 s newer than the topic warns; more than 5 minutes fails while Debezium is running."),
]


# A check named like its area is the one line an area reports when it is switched off or has no address.
NOT_IN_USE = ("Not in use", "Nothing is configured for this part, so this run did not look at it.")
# How a family of checks is written before a run, when the topic, subject or statement is not known yet.
FAMILY = {"topic.": "topic.<topic>", "schema.": "schema.<subject>", "flink.": "flink.<statement>",
          "reconcile.cdc.": "reconcile.cdc.<table>", "reconcile.curated.": "reconcile.curated.<table>"}


BROKE_OFF = ("Could not be checked", "The check of this part broke off with an error, so nothing is known about it. "
                                     "The detail has the reason; the log has the full error.")


def explain(name: str) -> tuple[str, str]:
    if any(name == a["id"] for a in AREAS):
        return NOT_IN_USE
    if name.endswith(".error") and any(name == a["id"] + ".error" for a in AREAS):
        return BROKE_OFF
    for _, key, title, why in CATALOG:
        if name == key or (key.endswith(".") and name.startswith(key)):
            return title, why
    return name, ""


def catalog() -> list[dict[str, Any]]:
    """The areas with their checks, for the page before a validation has run."""
    return [{**a, "checks": [{"name": FAMILY.get(key, key), "title": title, "why": why} for area, key, title, why in CATALOG if area == a["id"]]}
            for a in AREAS]


# ---- PostgreSQL ------------------------------------------------------------------------------------------------------
def check_postgres() -> list[Check]:
    pg = PostgresSink()
    if not pg.enabled:
        return [_c("postgres", "skip", "PostgreSQL is switched off (POSTGRES_ENABLED=false)")]
    ok, msg = pg.test_connection()
    out = [_c("postgres.connect", "pass" if ok else "fail", msg)]
    if not ok:
        return out
    s = settings.POSTGRES_SCHEMA
    with pg_connect() as conn:
        wal = conn.execute("SHOW wal_level").fetchone()[0]
        out.append(_c("postgres.wal_level", "pass" if wal == "logical" else "fail",
                      f"wal_level={wal}" + ("" if wal == "logical" else " (Debezium needs logical)")))
        ri = dict(conn.execute("""SELECT c.relname, c.relreplident FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                                  WHERE n.nspname=%s AND c.relname IN ('customers','policies')""", (s,)).fetchall())
        bad = [t for t, r in ri.items() if r != "f"]
        gone = [t for t in ("customers", "policies") if t not in ri]
        out.append(_c("postgres.replica_identity", "pass" if not bad and not gone else "warn",
                      f"table(s) {', '.join(gone)} do not exist" if gone else
                      "REPLICA IDENTITY FULL on customers and policies" if not bad else f"not FULL on {bad}: update/delete events lack the old row"))
        pub = conn.execute("SELECT puballtables FROM pg_publication WHERE pubname=%s", (settings.PUBLICATION_NAME,)).fetchone()
        tabs = [r[0] for r in conn.execute("SELECT tablename FROM pg_publication_tables WHERE pubname=%s AND schemaname=%s",
                                           (settings.PUBLICATION_NAME, s))]
        out.append(_c("postgres.publication", "pass" if pub and {"customers", "policies"} <= set(tabs) else "fail",
                      f"{settings.PUBLICATION_NAME} covers {tabs}" if pub else f"publication {settings.PUBLICATION_NAME} missing (run init-db)"))
        slot = conn.execute("SELECT active, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name=%s",
                            (settings.SLOT_NAME,)).fetchone()
        if slot is None and not settings.connect_url:
            out.append(_c("postgres.slot", "skip", f"slot {settings.SLOT_NAME}: {settings.why_off('connect')}, so no connector creates it"))
        elif slot is None:
            out.append(_c("postgres.slot", "warn", f"slot {settings.SLOT_NAME} does not exist yet (the connector creates it)"))
        else:
            lag_mb = round((slot[1] or 0) / 1048576, 2)
            out.append(_c("postgres.slot", "pass" if slot[0] and lag_mb < 100 else "warn",
                          f"slot active={slot[0]}, unconsumed WAL {lag_mb} MB" + ("" if slot[0] else " (inactive slot keeps WAL on disk!)")))
        cnt = conn.execute(f"SELECT (SELECT count(*) FROM {s}.customers), (SELECT count(*) FROM {s}.policies)").fetchone()
        out.append(_c("postgres.counts", "pass" if cnt[0] else "warn", f"customers={cnt[0]}, policies={cnt[1]}", customers=cnt[0], policies=cnt[1]))
        out.append(integrity_check(*_integrity_facts(conn, s)))
        out.append(last_round_check())
    return out


def last_round_check() -> Check:
    """The last streaming round this pod ran. The history is in the memory of the pod, so the CronJob (its own pod) is not in it."""
    from . import runlog
    rec = runlog.recent(1)
    if not rec:
        return _c("generator.last_run", "skip", "this pod has not run a round yet; the CronJob runs in its own pod, which this pod cannot see")
    last = rec[0]
    age = round(time.time() - last["ts"])
    text = (f"{age} s ago on {last['pod']}, ok={last['ok']}" + (f", error: {last['error']}" if last["error"] else "")
            + " (this pod's memory)")
    if not last["ok"]:
        return _c("generator.last_run", "warn", text)
    if age < 120:
        return _c("generator.last_run", "pass", text)
    return _c("generator.last_run", "skip", text + ". Older than two minutes: this pod cannot tell whether the CronJob runs.")


def _integrity_facts(conn, s: str) -> tuple[bool, int, int]:
    """(a foreign key from policies to customers exists, policies without a customer, customers without a policy)."""
    has_fk = conn.execute("""SELECT count(*) FROM pg_constraint k JOIN pg_class t ON t.oid = k.conrelid
                             JOIN pg_namespace n ON n.oid = t.relnamespace
                             WHERE k.contype = 'f' AND n.nspname = %s AND t.relname = 'policies' AND k.confrelid = to_regclass(%s)""",
                          (s, f"{s}.customers")).fetchone()[0] > 0
    orphans = conn.execute(f"SELECT count(*) FROM {s}.policies p LEFT JOIN {s}.customers c USING (cust_id) WHERE c.cust_id IS NULL").fetchone()[0]
    bare = conn.execute(f"SELECT count(*) FROM {s}.customers c WHERE NOT EXISTS (SELECT 1 FROM {s}.policies p WHERE p.cust_id = c.cust_id)").fetchone()[0]
    return has_fk, orphans, bare


def integrity_check(has_fk: bool, orphans: int, without_policy: int = 0) -> Check:
    """With the foreign key the database itself refuses a policy without a customer, so counting finds nothing: the key is the
    proof. Without it the count is the only evidence, and a policy without a customer is a failure."""
    note = f"; {without_policy} customers have no policy yet" if without_policy else ""
    if orphans:
        return _c("postgres.integrity", "fail", f"{orphans} policies have no customer" +
                  ("" if has_fk else " (there is no foreign key that would prevent it)"), orphans=orphans)
    if has_fk:
        return _c("postgres.integrity", "pass", "the foreign key from policies to customers is in place and no policy is without a customer" + note, orphans=0)
    return _c("postgres.integrity", "warn", "no policy is without a customer now, but there is no foreign key from policies to customers: "
              "nothing stops it from happening (re-run init-db)" + note, orphans=0)


# ---- Kafka and Schema Registry ---------------------------------------------------------------------------------------------
def check_kafka(kafka: KafkaSink | None = None, canary: bool = True) -> list[Check]:
    kafka = kafka or KafkaSink()
    if not kafka.enabled:
        return [_c("kafka", "skip", "Kafka is switched off (KAFKA_ENABLED=false)")]
    ok, msg = kafka.test_connection(registry=False)      # the registry has its own part below; a registry outage is not a broker outage
    out = [_c("kafka.connect", "pass" if ok else "fail", msg)]
    if not ok:
        return out
    nb = kafka.broker_count()
    out.append(_c("kafka.brokers", "pass" if nb >= settings.KAFKA_REPLICATION_FACTOR else "warn",
                  f"{nb} broker(s), configured replication factor {settings.KAFKA_REPLICATION_FACTOR}"))
    # Who fills a topic decides what a missing one means: without Debezium or Flink in this setup it is not expected to exist.
    by_debezium, by_flink = "filled by Debezium", "filled by Flink"
    topics = {settings.KAFKA_CUSTOMER_TOPIC: "", settings.KAFKA_POLICY_TOPIC: "",
              settings.CDC_CUSTOMER_TOPIC: by_debezium, settings.CDC_POLICY_TOPIC: by_debezium,
              settings.CURATED_CUSTOMER_TOPIC: by_flink, settings.CURATED_POLICY_TOPIC: by_flink,
              settings.GOVERNANCE_TOPIC: by_flink, settings.AGGREGATE_TOPIC: by_flink,
              settings.GOLD_SEGMENT_TOPIC: by_flink, settings.GOLD_MINUTE_TOPIC: by_flink}
    policies = {t: "compact" for t in (settings.CURATED_CUSTOMER_TOPIC, settings.CURATED_POLICY_TOPIC, settings.AGGREGATE_TOPIC,
                                       settings.GOLD_SEGMENT_TOPIC, settings.GOLD_MINUTE_TOPIC)}
    policies[settings.GOVERNANCE_TOPIC] = "delete"       # violations are events, not the latest state per key
    for t, d in kafka.describe_topics(list(topics)).items():
        if not d["exists"]:
            who = topics.get(t, "")
            absent = (who == by_debezium and not settings.connect_url) or (who == by_flink and not flink_present(settings))
            out.append(_c(f"topic.{t}", "skip" if absent else "warn",
                          f"does not exist: {who}, which this setup does not have" if absent
                          else "does not exist" + (f" ({who})" if who else " (created by the first send)")))
            continue
        healthy = d["under_replicated"] == 0
        rf_ok = d["replication_factor"] >= min(3, nb)
        want, have = policies.get(t), d.get("cleanup_policy")
        policy_ok = not want or not have or want in have.split(",")      # an unknown policy is not judged
        text = f"{d['partitions']} partitions, RF {d['replication_factor']}, min.isr {d['min_isr']}, under-replicated {d['under_replicated']}"
        if want and have:
            text += f", cleanup.policy {have}"
        if not policy_ok:
            text += f" (expected {want} for this topic)"
        out.append(_c(f"topic.{t}", "pass" if healthy and rf_ok and policy_ok else "warn", text))
    if canary:
        ok, msg, ms = kafka.canary_roundtrip()
        out.append(_c("kafka.canary", "pass" if ok else "fail", msg + (f" in {ms:.0f} ms" if ok else "")))
    else:
        out.append(_c("kafka.canary", "skip", "switched off for this run, nothing was written"))
    return out


def check_schema_registry() -> list[Check]:
    url = (settings.registry_url or "").rstrip("/")
    if not url:
        return [_c("schema_registry", "skip", settings.why_off("registry"))]
    auth = tuple(settings.schema_registry_auth.split(":", 1)) if settings.schema_registry_auth else None
    r = _http().get(f"{url}/subjects", timeout=8, auth=auth)
    r.raise_for_status()
    subjects = r.json()
    if not isinstance(subjects, list):
        return [_c("schema_registry.reachable", "fail", "the address answers, but not like a Schema Registry (/subjects did not return a list)")]
    out = [_c("schema_registry.reachable", "pass", f"{len(subjects)} subject(s)")]
    rc = _http().get(f"{url}/config", timeout=8, auth=auth)
    mode = rc.json().get("compatibilityLevel") if rc.status_code == 200 else None
    out.append(_c("schema_registry.compatibility", "warn" if mode in (None, "NONE") else "pass",
                  f"global compatibility {mode}" if mode else f"the compatibility setting cannot be read (HTTP {rc.status_code})"))
    for topic in (settings.CDC_CUSTOMER_TOPIC, settings.CDC_POLICY_TOPIC, settings.KAFKA_CUSTOMER_TOPIC, settings.KAFKA_POLICY_TOPIC):
        subj = f"{topic}-value"
        if subj in subjects:
            v = _http().get(f"{url}/subjects/{subj}/versions/latest", timeout=8, auth=auth).json()
            out.append(_c(f"schema.{subj}", "pass", f"version {v['version']}, id {v['id']}, {v.get('schemaType', 'AVRO')}"))
        else:
            out.append(_c(f"schema.{subj}", "skip", "not registered (topic unused or JSON)"))
    return out


# ---- Connect and Flink -----------------------------------------------------------------------------------------------------
def check_connect() -> list[Check]:
    if not settings.connect_url:
        return [_c("connect", "skip", settings.why_off("connect"))]
    r = _http().get(f"{settings.connect_url.rstrip('/')}/connectors/{settings.CONNECTOR_NAME}/status", timeout=10)
    if r.status_code == 404:
        return [_c("connect.connector", "fail", f"connector {settings.CONNECTOR_NAME} not found (OpenShift: oc apply -f openshift/connector.yaml, Docker: bin/demo connector)")]
    r.raise_for_status()
    st = r.json()
    tasks = [t["state"] for t in st.get("tasks", [])]
    ok = st["connector"]["state"] == "RUNNING" and tasks and all(t == "RUNNING" for t in tasks)
    detail = f"connector {st['connector']['state']}, tasks {tasks}"
    failed = [t.get("trace", "")[:200] for t in st.get("tasks", []) if t["state"] == "FAILED"]
    return [_c("connect.connector", "pass" if ok else "fail", detail + (f" - {failed[0]}" if failed else ""))]


def check_flink() -> list[Check]:
    if not settings.flink_in_use:
        return [_c("flink", "skip", settings.why_off("flink"))]
    if settings.flink_rest_url:
        return check_flink_oss()
    r = _http().get(f"{settings.cmf_url.rstrip('/')}/cmf/api/v1/environments/{settings.CMF_ENVIRONMENT}/statements", timeout=15)
    r.raise_for_status()
    items = [s for s in r.json().get("items", []) if s["metadata"]["name"].startswith(settings.FLINK_STATEMENT_PREFIX)]
    if not items:
        return [_c("flink.statements", "fail", f"no statements with prefix {settings.FLINK_STATEMENT_PREFIX!r} in {settings.CMF_ENVIRONMENT} (run scripts/flink-setup.sh)")]
    out = []
    for s in items:
        phase = s.get("status", {}).get("phase", "?")
        status, why = flink_statement(s.get("spec", {}).get("statement") or "", phase)      # the same rule as the connection check
        out.append(_c(f"flink.{s['metadata']['name']}", {"ok": "pass"}.get(status, status),
                      f"phase {phase}: {why}. {s.get('status', {}).get('detail') or ''}".strip(" ."),
                      created=s["metadata"].get("creationTimestamp")))
    return out


def check_flink_oss() -> list[Check]:
    """Open source Flink: one check per job (on Docker one statement set, insurance-pipeline, runs every INSERT)."""
    from .jdbc import host_port
    url = settings.flink_rest_url.rstrip("/")
    host = host_port(url, 8081)[0]
    if not resolves(host):
        return [_c("flink", "skip", FLINK_NOT_STARTED.format(host=host))]
    r = _http().get(f"{url}/jobs/overview", timeout=15)
    r.raise_for_status()
    jobs = flink_jobs(r.json(), settings.FLINK_STATEMENT_PREFIX)
    if not jobs:
        return [_c("flink.jobs", "fail", f"no Flink job with prefix {settings.FLINK_STATEMENT_PREFIX!r} (Docker: bin/demo flink)")]
    out = []
    for j in jobs:
        status, why = flink_job_status(j, STATEMENT_GRACE)            # a job must keep running with all its tasks, like a streaming statement
        out.append(_c(f"flink.{j['name']}", {"ok": "pass"}.get(status, status),
                      f"job {j['state']}: {why}, {j['running']} of {j['total']} tasks running", created=j["started"], job=True))
    return out


# ---- Reconciliation: do the numbers match across the stages? ---------------------------------------------------------------------
# What the numbers can and cannot prove:
#   * Topics are append-only change logs with a retention (4 days in openshift/flink-topics.yaml and connector.yaml). A row that has
#     not changed for longer than that has no event in the topic any more, so "events >= all rows" is only demanded for the rows that
#     were created or changed in the last RECENT_HOURS. Older rows are not held against the pipeline.
#   * A part that does not run is reported by its own check (Kafka Connect, Flink SQL). Here it turns a missing event into a warning,
#     not into a second failure. A failure needs the stage in front to be running, the stage behind to be silent and enough time.
#   * Anything that cannot be judged (no Debezium or Flink in this setup, an empty database, nothing to compare) is skipped.
RECENT_HOURS = 24
JUST_WRITTEN = 120          # s: the oldest recent change is younger than this, so Debezium may still be catching up
STATEMENT_GRACE = 180       # s: a Flink statement created less than this ago may still be starting
LAG_WARN, LAG_FAIL = 30, 300  # s: how far the change topic may be behind PostgreSQL
# Silver keeps only the customers that pass all four rules, so it holds fewer rows than the change topic has events. With the default
# generator settings (about 25 % without e-mail, 15 % without marital status ...) roughly 60 to 80 % pass; 0.3 only asks for "clearly filled".
CURATED_SHARE = 0.3
_LOOKUP = object()          # "ask for it yourself": a caller that has the result of the Connect or Flink check passes it in
# The rules of the Flink statements and of the generator, on the real columns. NULL (no date of birth) is not judged, as in Flink.
EMAIL_RE = r"^[^@ ]+@[^@ ]+\.[^@ ]+$"
DEFECT_SQL = ("(email_address IS NULL OR email_address !~ %(email_re)s OR marital_status IS NULL "
              "OR date_part('year', age(current_date, date_of_birth)) NOT BETWEEN 18 AND 90)")


def _topic_count(kafka: KafkaSink, topic: str) -> int | None:
    st = kafka.topic_stats(topic)
    return st.get("messages") if st.get("exists") else None


def _table_facts(conn, s: str, table: str, defects: bool) -> dict[str, Any]:
    """Rows, rows created or changed in the last RECENT_HOURS, how long ago the oldest of those changed, the newest change, and
    (customers) how many are defective on the real fields, in total and among the recent ones."""
    changed = "greatest(created_at, updated_at)"
    recent = f"{changed} >= now() - interval '{RECENT_HOURS} hours'"
    bad = f"count(*) FILTER (WHERE {DEFECT_SQL}), count(*) FILTER (WHERE {DEFECT_SQL} AND {recent})" if defects else "0, 0"
    r = conn.execute(f"""SELECT count(*), count(*) FILTER (WHERE {recent}),
                                extract(epoch from now() - min({changed}) FILTER (WHERE {recent})),
                                extract(epoch from max(updated_at)), {bad}
                         FROM {s}.{table}""", {"email_re": EMAIL_RE}).fetchone()
    return {"rows": r[0], "recent": r[1], "recent_age": None if r[2] is None else float(r[2]),
            "newest": None if r[3] is None else float(r[3]), "defective": r[4], "defective_recent": r[5]}


def _connector_state(checks: list[Check] | None) -> str | None:
    """"running", "stopped", or None when the connector check did not run or broke off (then nothing is known)."""
    for c in checks or []:
        if c["name"] == "connect.connector":
            return "running" if c["status"] == "pass" else "stopped"
    return None


def _created_age(created: Any, now: float) -> float | None:
    from datetime import datetime
    try:
        return max(0.0, now - datetime.fromisoformat(str(created).replace("Z", "+00:00")).timestamp())
    except (TypeError, ValueError):
        return None


def _statement(checks: list[Check] | None, name: str, now: float) -> tuple[str | None, float | None]:
    """("running" | "down" | None, seconds since the statement was created) for the Flink statement with this short name.
    None: the Flink check did not run, broke off, or has no statement of that name."""
    for c in checks or []:
        if c["name"] == f"flink.{settings.FLINK_STATEMENT_PREFIX}{name}":
            return ("running" if c["status"] == "pass" else "down"), _created_age(c.get("created"), now)
    # Open source Flink has no statement per name: the SQL client submits all INSERTs as one job (a statement set), and that
    # job stands for every statement. Several jobs: a running one counts.
    jobs = [c for c in checks or [] if c.get("job")]
    if jobs:
        running = [c for c in jobs if c["status"] == "pass"]
        c = (running or jobs)[0]
        return ("running" if running else "down"), _created_age(c.get("created"), now)
    return None, None


def _lookup(fn: Callable[[], list[Check]], enabled: bool) -> list[Check]:
    if not enabled:
        return []
    try:
        return fn()
    except Exception as e:
        log.warning("reconcile_lookup_failed", error=mask_url(f"{type(e).__name__}: {e}")[:300])
        return []


def _cdc_check(label: str, topic: str, db: dict[str, Any], st: dict[str, Any], connector: str | None) -> Check:
    name = f"reconcile.cdc.{label}"
    k = st.get("messages") if st.get("exists") else None
    if k is None and not settings.connect_url:
        # Without a connector there is no change stream to compare with: a setup without Debezium is not a broken one.
        return _c(name, "skip", f"topic {topic} does not exist and CONNECT_URL is not set (no Debezium in this setup)")
    n, have = db["rows"], k or 0
    if n == 0:
        return _c(name, "pass", f"PostgreSQL has no {label} yet; the change topic {topic} holds {have} events", db=0, topic=have)
    facts = {"db": n, "topic": have}
    if have >= n:
        return _c(name, "pass", f"PostgreSQL {n} rows, CDC topic {topic} holds {have} events", **facts)
    need = n if k is None else db["recent"]          # a topic that does not exist has none of the rows; an old one lost the old rows
    if have >= need:
        if have == 0:
            return _c(name, "skip", f"PostgreSQL has {n} rows, none of them changed in the last {RECENT_HOURS} hours, and the change topic "
                                    f"is empty. Its events may have expired (retention), so there is nothing to compare.", **facts)
        recent = (f"all {db['recent']} rows changed in the last {RECENT_HOURS} hours have one" if db["recent"]
                  else f"no row changed in the last {RECENT_HOURS} hours")
        return _c(name, "pass", f"PostgreSQL {n} rows, CDC topic {topic} holds {have} events. {n - have} older rows may no longer have an "
                                f"event in the topic (retention); {recent}", **facts)
    what = (f"topic {topic} does not exist" if k is None else
            f"topic {topic} holds {have} events, but {need} rows were created or changed in the last {RECENT_HOURS} hours")
    if connector == "running":
        if db["recent_age"] is not None and db["recent_age"] < JUST_WRITTEN:
            return _c(name, "warn", f"{what}. The rows were written less than {JUST_WRITTEN // 60} minutes ago, so Debezium may still be catching up. Run the validation again.", **facts)
        return _c(name, "fail", f"{what}, although the Debezium connector is running: " +
                  ("it has not delivered anything" if have == 0 else "it is behind or has lost data"), **facts)
    return _c(name, "warn", f"{what}. " + ("The Debezium connector is not running (see Kafka Connect)." if connector
                                           else "The state of the Debezium connector is not known."), **facts)


def _flink_stage_check(name: str, topic: str, k: int | None, feeding: int | None, threshold: float,
                       state: tuple[str | None, float | None], statement: str, ok: str, short: str, expect: str = "") -> Check:
    """Judgement of a topic that a Flink statement fills from the change topic (curated topics, violation events); something is
    expected in it. k: events in the topic (None: it does not exist); feeding: events in the change topic it is filled from;
    threshold: fewer events than this is a warning; state: (running | down | None, age) of the statement; ok and short: the details;
    expect: what makes events expected, for the failure text."""
    stmt, age = state
    full = f"{settings.FLINK_STATEMENT_PREFIX}{statement}"
    if k is None and not flink_present(settings):
        return _c(name, "skip", f"topic {topic} does not exist and Flink is not part of this setup ({settings.why_off('flink') or 'not started'})")
    if k:
        return _c(name, "warn" if k < threshold else "pass", short if k < threshold else ok, topic_events=k)
    if not feeding:
        return _c(name, "skip", "the change topic is empty, so Flink has nothing to process yet")
    what = f"topic {topic} does not exist" if k is None else f"topic {topic} is empty"
    if stmt == "running":
        if age is not None and age < STATEMENT_GRACE:
            return _c(name, "warn", f"{what}; the Flink statement {full} was created less than {STATEMENT_GRACE // 60} minutes ago and may "
                                    f"still be starting. Run the validation again.")
        return _c(name, "fail", f"{what}, although {expect}the change topic holds {feeding} events and the Flink statement {full} is running")
    if stmt == "down":
        return _c(name, "warn", f"{what}. The Flink statement {full} is not running (see Flink SQL).")
    unknown = f"{what}, and it is not known whether the Flink statement {full} runs"
    return _c(name, "skip" if k is None else "warn", unknown)


def judge(facts: dict[str, dict[str, Any]], topics: dict[str, dict[str, Any]], connector: str | None,
          flink: list[Check] | None, now: float | None = None) -> list[Check]:
    """The pure part of reconcile(): facts from PostgreSQL ({"customers": ..., "policies": ...}), stats of the topics by name,
    the state of the connector and the Flink checks go in, the checks come out."""
    now = time.time() if now is None else now
    cust, pol = facts["customers"], facts["policies"]
    cdc_c, cdc_p = settings.CDC_CUSTOMER_TOPIC, settings.CDC_POLICY_TOPIC

    def events(topic: str) -> int | None:
        st = topics[topic]
        return st.get("messages") if st.get("exists") else None

    out = [_cdc_check("customers", cdc_c, cust, topics[cdc_c], connector),
           _cdc_check("policies", cdc_p, pol, topics[cdc_p], connector)]
    for label, db, topic, source, statement in (("customers", cust, settings.CURATED_CUSTOMER_TOPIC, cdc_c, "customers-postgres"),
                                                ("policies", pol, settings.CURATED_POLICY_TOPIC, cdc_p, "policies")):
        n, k, name = db["rows"], events(topic), f"reconcile.curated.{label}"
        if n == 0:
            out.append(_c(name, "skip" if k is None else "pass", f"PostgreSQL has no {label} yet" + ("" if k is None else f"; the topic holds {k} events")))
            continue
        out.append(_flink_stage_check(name, topic, k, events(source), n * CURATED_SHARE, _statement(flink, statement, now), statement,
                                      ok=f"{k} events vs {n} rows in PostgreSQL",
                                      short=f"only {k} events vs {n} rows in PostgreSQL: the Flink merge is behind or lost data"))
    g, d, dr = events(settings.GOVERNANCE_TOPIC), cust["defective"], cust["defective_recent"]
    how = "judged on e-mail, marital status and age"
    if d == 0:
        out.append(_c("reconcile.governance", "skip" if g is None else "pass",
                      f"no customer has a defect ({how}), so no violation event is expected" + ("" if g is None else f"; the topic holds {g} events")))
    elif dr == 0:       # defects exist, but all of them are older than the topic keeps events
        out.append(_c("reconcile.governance", "pass" if g else "skip",
                      f"{d} customers have a defect ({how}), {g} violation events in Kafka" if g else
                      f"{d} customers have a defect, but none changed in the last {RECENT_HOURS} hours and the violation topic is empty. "
                      f"Its events may have expired (retention), so there is nothing to compare."))
    else:
        out.append(_flink_stage_check(
            "reconcile.governance", settings.GOVERNANCE_TOPIC, g, events(cdc_c), dr, _statement(flink, "violations-postgres", now), "violations-postgres",
            ok=f"{d} customers have a defect in PostgreSQL ({how}), {g} violation events in Kafka (one event per violated rule per change)",
            short=f"{d} customers have a defect in PostgreSQL, but only {g} violation events in Kafka: at least {dr} are expected, one for "
                  f"each customer with a defect that changed in the last {RECENT_HOURS} hours",
            expect=f"{dr} customers with a defect (judged {how}) changed in the last {RECENT_HOURS} hours, "))
    out.append(_freshness(cust["newest"], topics[cdc_c], connector))
    return out


def _freshness(newest: float | None, st: dict[str, Any], connector: str | None) -> Check:
    """Newest row change in PostgreSQL (updated_at) against the newest event in the change topic (record timestamp). lag > 0: the
    topic is behind. lag <= 0: the topic already holds an event that is newer than the newest row change. That is not a negative delay,
    it is up to date: deletes (the row limit of the streaming rounds) are events but leave no updated_at, and the clocks of the
    database and of the connector may differ by a few seconds."""
    name = "reconcile.freshness"
    if newest is None:
        return _c(name, "skip", "PostgreSQL has no customers, so there is no change to compare with")
    if not st.get("exists"):
        return _c(name, "skip", "there is no change topic to compare with")
    if not st.get("newest_ms"):
        return _c(name, "skip", "the change topic has no event to compare with")
    lag = round(newest - st["newest_ms"] / 1000, 1)
    if lag < -LAG_FAIL:
        return _c(name, "warn", f"The newest event in the change topic is {abs(lag)} s NEWER than the newest row change in PostgreSQL "
                                f"(more than {LAG_FAIL // 60} minutes). That is not a delay: the clocks of the database and Kafka differ, or the topic "
                                f"holds events that do not come from this database.", lag_seconds=lag)
    if lag <= 0:
        return _c(name, "pass", f"The change topic is up to date: its newest event is {abs(lag)} s newer than the newest row change in "
                                f"PostgreSQL (a delete or a few seconds of clock difference).", lag_seconds=lag)
    behind = f"The newest row change in PostgreSQL is {lag} s newer than the newest event in the change topic"
    if lag <= LAG_WARN:
        return _c(name, "pass", f"{behind}: the change stream is in step (delay up to {LAG_WARN} s is normal).", lag_seconds=lag)
    if lag <= LAG_FAIL or connector != "running":
        return _c(name, "warn", f"{behind}: the change stream is {lag} s behind" +
                  ("." if lag <= LAG_FAIL else f", and the Debezium connector is {'not running' if connector else 'in an unknown state'}."), lag_seconds=lag)
    return _c(name, "fail", f"{behind}: the change stream is more than {LAG_FAIL // 60} minutes behind ({lag} s) although the Debezium "
                            f"connector is running. Debezium is stuck, or the clocks of the database and Kafka differ.", lag_seconds=lag)


def reconcile(kafka: KafkaSink | None = None, connect: Any = _LOOKUP, flink: Any = _LOOKUP) -> list[Check]:
    """Postgres rows vs CDC topic vs curated topic; defective customers vs violation events; newest change vs newest event.
    `connect` and `flink` are the results of the Connect and Flink checks when the caller has them; otherwise they are fetched
    (only when an address is configured)."""
    kafka = kafka or KafkaSink()
    pg = PostgresSink()
    if not (kafka.enabled and pg.enabled):
        return [_c("reconcile", "skip", "Needs both PostgreSQL and Kafka switched on")]
    s = settings.POSTGRES_SCHEMA
    with pg_connect() as conn:
        facts = {"customers": _table_facts(conn, s, "customers", True), "policies": _table_facts(conn, s, "policies", False)}
    topics = {t: kafka.topic_stats(t) for t in (settings.CDC_CUSTOMER_TOPIC, settings.CDC_POLICY_TOPIC, settings.CURATED_CUSTOMER_TOPIC,
                                                settings.CURATED_POLICY_TOPIC, settings.GOVERNANCE_TOPIC)}
    if connect is _LOOKUP:
        connect = _lookup(check_connect, bool(settings.connect_url))
    if flink is _LOOKUP:
        flink = _lookup(check_flink, settings.flink_in_use)
    return judge(facts, topics, _connector_state(connect), flink)


def run_all(canary: bool = True, scope: set[str] | None = None) -> dict[str, Any]:
    kafka = KafkaSink()
    done: dict[str, list[Check]] = {}                 # what the Connect and Flink checks found, for the reconciliation behind them

    def keep(name: str, fn: Callable[[], list[Check]]) -> Callable[[], list[Check]]:
        def run() -> list[Check]:
            done[name] = out = guarded(name, fn)          # a broken part leaves its ".error" line, never an exception
            return out
        return run

    def reconciled() -> list[Check]:
        # A part that ran but broke off gave an ".error" line: nothing is known about it, which is what the check treats as unknown.
        return reconcile(kafka, done.get("connect", _LOOKUP), done.get("flink", _LOOKUP))

    steps = {"postgres": check_postgres, "kafka": lambda: check_kafka(kafka, canary), "schema_registry": check_schema_registry,
             "connect": keep("connect", check_connect), "flink": keep("flink", check_flink), "reconcile": reconciled}
    if scope is None:
        scope = set(steps)
    elif not scope or scope - steps.keys():
        raise ValueError(f"Unknown validation scope. Choose from {', '.join(steps)}.")
    checks: list[Check] = []
    t0 = time.time()
    for name, fn in steps.items():
        if name in scope:
            for c in guarded(name, fn):
                c["group"] = name
                c["title"], c["why"] = explain(c["name"])
                checks.append(c)
    counts = {k: sum(1 for c in checks if c["status"] == k) for k in ("pass", "warn", "fail", "skip")}
    # "ok" says nothing failed. It does not say everything was looked at: the parts without a single real check are named.
    not_checked = [a["label"] for a in AREAS if a["id"] in scope
                   and all(c["status"] == "skip" for c in checks if c["group"] == a["id"])]
    for c in checks:
        if c["status"] in ("fail", "warn"):
            (log.error if c["status"] == "fail" else log.warning)("validation_check", check=c["name"], status=c["status"],
                                                                 detail=mask_url(c["detail"])[:400])
    (log.info if counts["fail"] == 0 else log.error)("validation_finished", scope=",".join(sorted(scope)), canary=canary, **counts,
                                                     not_checked=",".join(not_checked) or "nothing", ms=int((time.time() - t0) * 1000))
    return {"ok": counts["pass"] > 0 and counts["fail"] == 0, "counts": counts, "checks": checks, "canary": canary,
            "not_checked": not_checked,
            "canary_topic": settings.KAFKA_CANARY_TOPIC,
            "duration_ms": int((time.time() - t0) * 1000), "pod": settings.POD_NAME}
