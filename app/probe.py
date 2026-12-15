"""Fast, staged connection check for every service the generator can talk to.

Each service goes through the same four stages and stops at the first one that fails:

  1 configured     are the variables there (environment or UI override)?
  2 reachable      does the name resolve and does the port accept a TCP connection?
  3 authenticated  does a real client log in (PostgreSQL session, Kafka metadata, HTTP 200, Oracle session)?
  4 ready          are the objects there that the generator needs (database, schema, tables, topics, connector, statements)?

A service that is switched off or has no URL is "disabled" / "not configured", never an error: not every target has to be used.
Nothing is written. The deep end-to-end check (CDC lag, reconciliation, canary message) stays in validation.py.
"""
import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import structlog

from . import jdbc, tls
from .redact import mask_url
from .config import Settings, server_host_port, settings

log = structlog.get_logger()

STAGES = (("config", "Configured"), ("network", "Reachable"), ("auth", "Authenticated"), ("ready", "Ready"))
TCP_TIMEOUT = 3.0


class Probe:
    """Collects the stages of one service."""

    def __init__(self, service: str, label: str, target: str = ""):
        self.service, self.label, self.target = service, label, mask_url(target)   # a password inside a URL is never shown
        self.stages: list[dict[str, Any]] = []
        self.facts: dict[str, Any] = {}
        self.actions: list[str] = []
        self._t0 = time.perf_counter()

    def add(self, stage: str, status: str, detail: str, ms: Optional[float] = None) -> bool:
        self.stages.append({"id": stage, "label": dict(STAGES)[stage], "status": status, "detail": detail,
                            "ms": None if ms is None else round(ms)})
        return status in ("ok", "warn")

    def timed(self, stage: str, fn: Callable[[], tuple[str, str]]) -> bool:
        t0 = time.perf_counter()
        try:
            status, detail = fn()
        except Exception as e:                      # a probe never raises: an unexpected error is a failed stage
            status, detail = "fail", f"{type(e).__name__}: {_first_line(e)}"
        return self.add(stage, status, detail, (time.perf_counter() - t0) * 1000)

    def result(self, state: Optional[str] = None) -> dict[str, Any]:
        done = {s["id"] for s in self.stages}
        for sid, label in STAGES:
            if sid not in done:
                self.stages.append({"id": sid, "label": label, "status": "skip", "detail": "", "ms": None})
        self.stages.sort(key=lambda s: [x[0] for x in STAGES].index(s["id"]))
        if state is None:
            failed = next((s for s in self.stages if s["status"] == "fail"), None)
            warned = any(s["status"] == "warn" for s in self.stages)
            state = ("attention" if failed["id"] == "ready" else "down") if failed else "attention" if warned else "ready"
        last = next((s for s in self.stages if s["status"] == "fail"), None) or \
            next((s for s in reversed(self.stages) if s["status"] in ("ok", "warn", "off")), self.stages[0])
        return {"service": self.service, "label": self.label, "state": state, "target": self.target, "headline": last["detail"],
                "stages": self.stages, "facts": self.facts, "actions": self.actions,
                "ms": round((time.perf_counter() - self._t0) * 1000)}


ITEM_LIMIT = 12          # rows a card or the detail view lists per service (subjects, connectors, statements)
# Confluent Cloud has no Connect REST URL and no CMF: both are managed services behind the Cloud API.
CLOUD_NOTE = {
    "connect": "Confluent Cloud runs connectors as a managed service. They are reached through the Cloud API "
               "(api.confluent.cloud, Cloud API key), not through a Connect REST URL, so this page cannot list them.",
    "flink": "Confluent Cloud runs Flink SQL in compute pools behind a regional Flink API and its own API key. CMF exists only "
             "on Confluent Platform, so this page cannot list Cloud statements.",
}


def _first_line(e: Any) -> str:
    text = mask_url(str(e).strip())
    return text.splitlines()[0][:300] if text else type(e).__name__


def flink_statement(sql: str, phase: str) -> tuple[str, str]:
    """How one Flink statement stands: ("ok" | "warn" | "fail", why). Used by the connection check and by the validation, so both
    say the same. A statement that keeps running (INSERT, SELECT) must be RUNNING; a definition (CREATE, ALTER, ...) is done once
    it is COMPLETED."""
    word = (sql or "").lstrip(" (\n\t").split(None, 1)[0].upper() if (sql or "").strip() else ""
    streaming = word in ("INSERT", "SELECT", "EXECUTE", "WITH")
    if phase in ("FAILED", "FAILING"):
        return "fail", "failed"
    if phase == "RUNNING":
        return "ok", "running"
    if phase == "COMPLETED":
        return ("fail", "ended, but a streaming statement has to keep running") if streaming else ("ok", "completed")
    if phase in ("STOPPED", "SUSPENDED", "CANCELLED", "CANCELED"):
        return ("fail" if streaming else "warn"), f"{phase.lower()}, it does not process data"
    return "warn", f"{phase.lower()}, not running yet"


# Open source Flink has no statements: the SQL client turns the INSERTs into jobs (on Docker one statement set, one job). A job
# that ends is never good for a streaming pipeline, so a job is judged like a streaming statement; its states are named like those.
OSS_PHASE = {"FINISHED": "COMPLETED", "CANCELLING": "CANCELED"}
FLINK_NOT_STARTED = ("Flink is not started: {host} does not resolve. On the Docker stack start it with bin/demo flink "
                     "(or bin/demo up --profile flink).")


def flink_jobs(overview: dict[str, Any], prefix: str) -> list[dict[str, Any]]:
    """The jobs of /jobs/overview whose name starts with the prefix, the newest per name only: a job that was cancelled and
    submitted again (bin/demo flink --force) stays in the list as CANCELED and must not count against the new one.
    Each: name, jid, state, phase (named like a CMF statement), started (ISO time or None), tasks running/total."""
    newest: dict[str, dict[str, Any]] = {}
    for j in overview.get("jobs") or []:
        name = j.get("name") or ""
        if name.startswith(prefix) and (name not in newest or (j.get("start-time") or 0) > (newest[name].get("start-time") or 0)):
            newest[name] = j
    out = []
    for name, j in sorted(newest.items()):
        start = j.get("start-time") or 0
        tasks = j.get("tasks") or {}
        out.append({"name": name, "jid": j.get("jid"), "state": j.get("state", "?"),
                    "phase": OSS_PHASE.get(j.get("state", "?"), j.get("state", "?")),
                    "started": datetime.fromtimestamp(start / 1000, timezone.utc).isoformat() if start > 0 else None,
                    "running": tasks.get("running", 0), "total": tasks.get("total", 0)})
    return out


JOB_GRACE = 180     # s: a job started less than this ago may still be scheduling its tasks


def flink_job_status(j: dict[str, Any], grace: float = JOB_GRACE, now: Optional[float] = None) -> tuple[str, str]:
    """Like flink_statement for one open source job, but a RUNNING job also needs its tasks: with too few slots or after a lost
    TaskManager the job stays RUNNING while its tasks are SCHEDULED and no data flows. Fewer running than total tasks is a warning,
    and a failure once the job is older than the grace time."""
    st, why = flink_statement("INSERT", j["phase"])
    total, running = j.get("total") or 0, j.get("running") or 0
    if st != "ok" or running >= total:
        return st, why
    why = f"the job runs, but only {running} of {total} tasks run (too few slots, or a TaskManager is gone)"
    try:
        age = (now if now is not None else time.time()) - datetime.fromisoformat(j["started"]).timestamp()
    except (KeyError, TypeError, ValueError):
        return "warn", why
    return ("warn" if age < grace else "fail"), why


def resolves(host: str) -> bool:
    try:
        socket.getaddrinfo(host, None)
        return True
    except (socket.gaierror, UnicodeError, ValueError):
        return False


def flink_present(cfg: Settings) -> bool:
    """Flink is part of the running setup: a CMF address, or an open source JobManager whose name resolves (on Docker the Flink
    containers are an optional profile; while they are not started, their topics are not expected either)."""
    if cfg.cmf_url:
        return True
    if not cfg.flink_rest_url:
        return False
    try:
        return resolves(jdbc.host_port(cfg.flink_rest_url, 8081)[0])
    except Exception:
        return True                      # an address that cannot be read is reported by the Flink check itself


def _address(p: "Probe", url: str, default_port: int) -> Optional[tuple[str, int]]:
    """Host and port of a URL, or None after reporting an address that cannot be read (a port that is not a number, ...)."""
    try:
        host, port = jdbc.host_port(url, default_port)
        if not host or not 0 < int(port) < 65536:
            raise ValueError("no host" if not host else f"port {port} is outside 1 to 65535")
        return host, int(port)
    except Exception as e:
        p.add("config", "fail", f"The address {mask_url(url)[:120]!r} cannot be read: {_first_line(e)}")
        return None


def tcp(host: str, port: int, timeout: float = TCP_TIMEOUT) -> tuple[bool, str]:
    """Resolve and connect. No bytes are sent."""
    if not host:
        return False, "no host"
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return False, f"{host} does not resolve (DNS)"
    except (UnicodeError, OverflowError, ValueError) as e:        # a label over 63 characters, a port outside the range
        return False, f"{host[:80]}:{port} is not a valid address ({_first_line(e)[:80]})"
    error = "no address"
    for family, kind, proto, _, addr in infos[:3]:
        try:
            with socket.socket(family, kind, proto) as sock:
                sock.settimeout(timeout)
                sock.connect(addr)
            return True, f"{host}:{port} accepts connections ({addr[0]})"
        except OSError as e:
            error = "timed out" if isinstance(e, (socket.timeout, TimeoutError)) else (e.strerror or str(e))
    return False, f"{host}:{port} not reachable: {error}"


def _tcp_stage(p: Probe, host: str, port: int) -> bool:
    return p.timed("network", lambda: (lambda ok, msg: ("ok" if ok else "fail", msg))(*tcp(host, port)))


def _off(p: Probe, why: str) -> dict[str, Any]:
    """Off because what it builds on is switched off."""
    p.add("config", "off", why)
    return p.result("disabled")


def _disabled(p: Probe, flag: str) -> dict[str, Any]:
    p.add("config", "off", f"Switched off ({flag}=false). Use the switch on this card to turn it on.")
    return p.result("disabled")


# ---- PostgreSQL --------------------------------------------------------------------------------------------------------------
def probe_postgres(cfg: Settings, force: bool = False) -> dict[str, Any]:
    import psycopg
    from .sinks import postgres as pgmod

    p = Probe("postgres", "PostgreSQL", f"{cfg.POSTGRES_HOST}:{cfg.POSTGRES_PORT}/{cfg.POSTGRES_DB}")
    p.facts.update(jdbc_url=jdbc.postgres_url(cfg.POSTGRES_HOST, cfg.POSTGRES_PORT, cfg.POSTGRES_DB, cfg.POSTGRES_SSLMODE,
                                              cfg.POSTGRES_SCHEMA), user=cfg.POSTGRES_USER, schema=cfg.POSTGRES_SCHEMA)
    if not cfg.POSTGRES_ENABLED and not force:
        return _disabled(p, "POSTGRES_ENABLED")
    note = "" if cfg.POSTGRES_ENABLED else " Not enabled yet: tested anyway."
    if not cfg.POSTGRES_PASSWORD:
        p.add("config", "warn", f"User {cfg.POSTGRES_USER}, no password set (POSTGRES_PASSWORD): only works with trust authentication.{note}")
    else:
        p.add("config", "ok", f"User {cfg.POSTGRES_USER}, schema {cfg.POSTGRES_SCHEMA}, sslmode {cfg.POSTGRES_SSLMODE}.{note}")
    if not _tcp_stage(p, cfg.POSTGRES_HOST, cfg.POSTGRES_PORT):
        return p.result()

    info = pgmod.conninfo(s=cfg)
    info["connect_timeout"] = min(info["connect_timeout"], 5)
    conn, missing_db = None, False
    t0 = time.perf_counter()
    try:
        conn = psycopg.connect(**info)
        p.add("auth", "ok", f"Logged in as {cfg.POSTGRES_USER}", (time.perf_counter() - t0) * 1000)
    except psycopg.OperationalError as e:
        msg = _first_line(e)
        if "does not exist" in msg and "database" in msg:
            missing_db = True
            try:                                    # is it only the database that is missing? the maintenance database tells
                with psycopg.connect(**{**info, "dbname": cfg.POSTGRES_ADMIN_DB}):
                    pass
                p.add("auth", "ok", f"Logged in as {cfg.POSTGRES_USER} (checked against database {cfg.POSTGRES_ADMIN_DB})",
                      (time.perf_counter() - t0) * 1000)
            except psycopg.OperationalError:
                p.add("auth", "warn", f"Server answers, login to database {cfg.POSTGRES_DB} is not possible because it does not exist",
                      (time.perf_counter() - t0) * 1000)
        else:
            msg = msg.removeprefix("connection failed: ")
            if "password authentication failed" in msg or ("role" in msg and "does not exist" in msg):
                # PostgreSQL gives the same answer for a wrong password and a user that does not exist. Only the second can be
                # repaired from here (an existing user keeps its password), so the offer says which case it covers.
                msg += f". If the user {cfg.POSTGRES_USER} does not exist yet, an administrator can create it together with the database."
                p.actions.append("provision")
            p.add("auth", "fail", msg, (time.perf_counter() - t0) * 1000)
            return p.result()
    if missing_db:
        p.add("ready", "fail", f"Database {cfg.POSTGRES_DB} does not exist on this server")
        p.actions.append("provision")
        return p.result()

    def ready() -> tuple[str, str]:
        s = cfg.POSTGRES_SCHEMA
        with conn:
            ver = conn.execute("SHOW server_version").fetchone()[0].split(" ")[0]
            p.facts.update(version=ver, wal_level=conn.execute("SHOW wal_level").fetchone()[0])
            tables = {t: conn.execute("SELECT to_regclass(%s) IS NOT NULL", (f"{s}.{t}",)).fetchone()[0]
                      for t in ("customers", "policies")}
            absent = [t for t, there in tables.items() if not there]
            if absent:
                p.actions.append("provision")
                has_schema = conn.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (s,)).fetchone()
                return "fail", (f"PostgreSQL {ver}: database exists, " +
                                (f"table(s) {', '.join(absent)} missing in schema {s}" if has_schema else f"schema {s} does not exist"))
            # The tables are there. Are they the tables this version writes? A table from an older version lacks columns.
            from .sinks.postgres import CUSTOMER_COLUMNS, POLICY_COLUMNS
            have: dict[str, set[str]] = {"customers": set(), "policies": set()}
            for t, c in conn.execute("SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = %s "
                                     "AND table_name IN ('customers', 'policies')", (s,)).fetchall():
                have[t].add(c)
            lacking = [f"{t}.{c}" for t, cols in (("customers", CUSTOMER_COLUMNS), ("policies", POLICY_COLUMNS)) for c in cols if c not in have[t]]
            if lacking:
                return "fail", (f"PostgreSQL {ver}: the tables exist but lack column(s) {', '.join(lacking[:8])}"
                                f"{' and more' if len(lacking) > 8 else ''}. They were not created by this version; "
                                f"use an empty schema or add the columns.")
            no_right = [t for t in ("customers", "policies") if not conn.execute(
                "SELECT has_table_privilege(current_user, %s, 'INSERT') AND has_table_privilege(current_user, %s, 'UPDATE')",
                (f"{s}.{t}", f"{s}.{t}")).fetchone()[0]]
            if no_right:
                p.actions.append("provision")
                return "fail", f"PostgreSQL {ver}: user {cfg.POSTGRES_USER} may not INSERT and UPDATE in {s}.{' and '.join(no_right)}"
            counts = conn.execute(f"SELECT (SELECT count(*) FROM {s}.customers), (SELECT count(*) FROM {s}.policies)").fetchone()
            p.facts.update(customers=counts[0], policies=counts[1],
                           publication=bool(conn.execute("SELECT 1 FROM pg_publication WHERE pubname = %s",
                                                         (cfg.PUBLICATION_NAME,)).fetchone()))
            slot = conn.execute("SELECT active FROM pg_replication_slots WHERE slot_name = %s", (cfg.SLOT_NAME,)).fetchone()
            p.facts.update(items_label="objects", items_total=4, items=[
                {"name": f"{s}.customers", "state": f"{counts[0]:,} rows", "status": "ok", "detail": "table, written by the generator", "mine": True},
                {"name": f"{s}.policies", "state": f"{counts[1]:,} rows", "status": "ok", "detail": "table, one policy per customer", "mine": True},
                {"name": cfg.PUBLICATION_NAME, "state": "exists" if p.facts["publication"] else "missing",
                 "status": "ok" if p.facts["publication"] else "warn", "detail": "publication Debezium reads from", "mine": False},
                {"name": cfg.SLOT_NAME, "state": "missing" if slot is None else "active" if slot[0] else "inactive",
                 "status": "skip" if slot is None else "ok" if slot[0] else "warn",
                 "detail": "replication slot, created by the connector", "mine": False}])
            cdc = "wal_level logical" if p.facts["wal_level"] == "logical" else f"wal_level {p.facts['wal_level']} (no CDC)"
            return "ok", f"PostgreSQL {ver}, {counts[0]:,} customers and {counts[1]:,} policies in {s}, {cdc}"

    p.timed("ready", ready)
    return p.result()


# ---- Kafka -------------------------------------------------------------------------------------------------------------------
FLAVOR_LABELS = {"kafka": "Apache Kafka", "confluent_platform": "Confluent Platform", "confluent_cloud": "Confluent Cloud"}


def _mask(value: Optional[str]) -> str:
    """API keys are identifiers, not secrets, but there is no reason to print them in full."""
    v = value or ""
    return v if len(v) <= 6 else f"{v[:4]}…{v[-2:]}"


def kafka_config_problems(cfg: Settings) -> tuple[Optional[str], list[str]]:
    """String checks before any network traffic: (blocking problem, hints). The three kinds of cluster differ in exactly these
    strings: bootstrap address, protocol, credentials, CA.

      Apache Kafka         host:9092, PLAINTEXT or SASL_*, any Confluent-compatible Schema Registry (optional)
      Confluent Platform   host:9071/9092, usually SASL_SSL + PLAIN, private CA file, Schema Registry over HTTPS
      Confluent Cloud      pkc-….confluent.cloud:9092, always SASL_SSL + PLAIN, cluster API key/secret, public CA (no CA file)
    """
    proto, flavor, hints = cfg.KAFKA_SECURITY_PROTOCOL.upper(), cfg.kafka_flavor, []
    servers = [s.strip() for s in cfg.KAFKA_BOOTSTRAP_SERVERS.split(",") if s.strip()]
    if not servers:
        return "KAFKA_BOOTSTRAP_SERVERS is empty", hints
    for srv in servers:
        if "://" in srv:
            return f"Bootstrap server {srv!r} must be host:port without a scheme (remove {srv.split('://')[0]}://)", hints
        try:                                         # the same rule as the settings: host or host:port (9092 without a port)
            if not server_host_port(srv)[0]:
                raise ValueError("no host")
        except ValueError as e:
            return f"Bootstrap server {srv!r} must look like host:port ({_first_line(e)})", hints
    if proto not in ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"):
        return f"KAFKA_SECURITY_PROTOCOL {proto!r} is not one of PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL", hints
    if "SASL" in proto and not (cfg.KAFKA_SASL_USERNAME and cfg.KAFKA_SASL_PASSWORD):
        what = "the cluster API key and secret" if flavor == "confluent_cloud" else "KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD (or KAFKA_SASL_CREDENTIALS_FILE)"
        return f"{proto} needs {what}", hints
    if cfg.KAFKA_SSL_CA_LOCATION and not os.path.exists(cfg.KAFKA_SSL_CA_LOCATION):
        return f"CA file {cfg.KAFKA_SSL_CA_LOCATION} does not exist in this container", hints
    # registry_url is None while Kafka is off, so a test before enabling (force) looks at the settings themselves
    if cfg.kafka_message_format == "avro" and not (cfg.KAFKA_SCHEMA_REGISTRY_URL and cfg.SCHEMA_REGISTRY_ENABLED):
        return "Message format avro needs a Schema Registry URL (KAFKA_SCHEMA_REGISTRY_URL)", hints

    if flavor == "confluent_cloud":
        if proto != "SASL_SSL":
            return f"Confluent Cloud only accepts SASL_SSL, KAFKA_SECURITY_PROTOCOL is {proto}", hints
        if (cfg.KAFKA_SASL_MECHANISM or "PLAIN").upper() != "PLAIN":
            return f"Confluent Cloud API keys use SASL mechanism PLAIN, not {cfg.KAFKA_SASL_MECHANISM}", hints
        if len(servers) != 1 or not server_host_port(servers[0])[0].lower().endswith(".confluent.cloud"):
            hints.append("Confluent Cloud has one bootstrap endpoint that ends in .confluent.cloud:9092.")
        elif not servers[0].endswith(":9092"):
            hints.append("The Confluent Cloud bootstrap port is 9092.")
        if cfg.KAFKA_SSL_CA_LOCATION:
            hints.append("A CA file is set: Confluent Cloud certificates come from a public CA, a private CA file makes the handshake fail.")
        if cfg.KAFKA_REPLICATION_FACTOR != 3:
            hints.append(f"Topics on Confluent Cloud need replication factor 3 (KAFKA_REPLICATION_FACTOR={cfg.KAFKA_REPLICATION_FACTOR}).")
    elif any(server_host_port(s)[0].lower().endswith(".confluent.cloud") for s in servers):
        hints.append(f"The address is a Confluent Cloud endpoint but the kind of cluster is set to {FLAVOR_LABELS[flavor]}.")
    elif flavor == "confluent_platform":
        if "SSL" in proto and not cfg.KAFKA_SSL_CA_LOCATION:
            hints.append("No CA file: this only works when the brokers' certificate is signed by a CA the container already trusts.")
        if proto == "PLAINTEXT" and any(s.endswith(":9071") for s in servers):
            hints.append("Port 9071 is the CFK internal listener, which normally runs with TLS (SSL or SASL_SSL).")
    return None, hints


def probe_kafka(cfg: Settings, force: bool = False) -> dict[str, Any]:
    from confluent_kafka.admin import AdminClient
    from .sinks.kafka import client_config

    p = Probe("kafka", "Kafka", cfg.KAFKA_BOOTSTRAP_SERVERS)
    p.facts.update(protocol=cfg.KAFKA_SECURITY_PROTOCOL, message_format=cfg.kafka_message_format,
                   customer_topic=cfg.KAFKA_CUSTOMER_TOPIC, policy_topic=cfg.KAFKA_POLICY_TOPIC)
    if not cfg.KAFKA_ENABLED and not force:
        return _disabled(p, "KAFKA_ENABLED")
    note = "" if cfg.KAFKA_ENABLED else " Not enabled yet: tested anyway."
    proto = cfg.KAFKA_SECURITY_PROTOCOL.upper()
    flavor = cfg.kafka_flavor
    p.facts.update(flavor=flavor, flavor_label=FLAVOR_LABELS[flavor])
    servers = [s.strip() for s in cfg.KAFKA_BOOTSTRAP_SERVERS.split(",") if s.strip()]
    problem, hints = kafka_config_problems(cfg)
    if problem:
        p.add("config", "fail", problem)
        return p.result()
    text = (f"{FLAVOR_LABELS[flavor]}: {len(servers)} bootstrap server(s), {proto}" +
            (f" as {_mask(cfg.KAFKA_SASL_USERNAME) if flavor == 'confluent_cloud' else cfg.KAFKA_SASL_USERNAME}" if "SASL" in proto else "") +
            f", messages as {cfg.kafka_message_format.upper()}.{note}")
    p.add("config", "warn" if hints else "ok", text + (" " + " ".join(hints) if hints else ""))

    def network() -> tuple[str, str]:
        with ThreadPoolExecutor(max_workers=min(4, len(servers))) as pool:
            res = list(pool.map(lambda s: tcp(*jdbc.host_port(s, 9092)), servers))
        good = [m for ok, m in res if ok]
        bad = [m for ok, m in res if not ok]
        if not good:
            return "fail", "; ".join(bad)
        return ("warn", f"{good[0]}; {'; '.join(bad)}") if bad else ("ok", good[0] if len(good) == 1 else f"{len(good)} bootstrap servers accept connections")

    if not p.timed("network", network):
        return p.result()

    errors: list[str] = []
    conf = client_config("datagen-probe", cfg)
    conf.update({"error_cb": lambda err: errors.append(err.str()), "socket.timeout.ms": 6000})
    t0 = time.perf_counter()
    admin = None
    try:
        admin = AdminClient(conf)
        md = admin.list_topics(timeout=6)
    except Exception as e:
        try:                                         # the error callback is only served by poll(): without it `errors` stays empty
            if admin is not None:
                admin.poll(0.5)
        except Exception:
            pass
        # librdkafka reports the real reason (SASL, TLS handshake, wrong listener) through the error callback, not the exception
        why = next((m for m in errors if any(k in m.lower() for k in ("sasl", "ssl", "authenticat", "handshake", "certificate"))),
                   errors[-1] if errors else _first_line(e))
        low = why.lower()
        if "certificate" in low and not cfg.KAFKA_SSL_CA_LOCATION:
            why += " | Set a CA file (KAFKA_SSL_CA_LOCATION): the broker certificate is not signed by a CA this container trusts."
        elif "authenticat" in low and flavor == "confluent_cloud":
            why += " | Check that key and secret belong to this cluster (a Schema Registry or Cloud API key does not work for the brokers)."
        elif "handshake" in low and proto in ("PLAINTEXT", "SASL_PLAINTEXT"):
            why += " | The listener probably expects TLS: try SSL or SASL_SSL."
        p.add("auth", "fail", why[:420], (time.perf_counter() - t0) * 1000)
        return p.result()
    p.facts.update(cluster_id=md.cluster_id, brokers=len(md.brokers), topics=len(md.topics))
    p.add("auth", "ok", f"Cluster {md.cluster_id}, {len(md.brokers)} broker(s), {len(md.topics)} topics visible",
          (time.perf_counter() - t0) * 1000)

    wanted = [cfg.KAFKA_CUSTOMER_TOPIC, cfg.KAFKA_POLICY_TOPIC]
    missing = [t for t in wanted if t not in md.topics]
    # The topics of the whole pipeline: the two the generator writes, and the ones Debezium and Flink fill (shown, never written).
    pipeline = [(cfg.KAFKA_CUSTOMER_TOPIC, "written by the generator"), (cfg.KAFKA_POLICY_TOPIC, "written by the generator"),
                (cfg.CDC_CUSTOMER_TOPIC, "filled by Debezium"), (cfg.CDC_POLICY_TOPIC, "filled by Debezium"),
                (cfg.CURATED_CUSTOMER_TOPIC, "filled by Flink"), (cfg.CURATED_POLICY_TOPIC, "filled by Flink"),
                (cfg.GOVERNANCE_TOPIC, "filled by Flink"), (cfg.AGGREGATE_TOPIC, "filled by Flink"),
                (cfg.GOLD_SEGMENT_TOPIC, "filled by Flink"), (cfg.GOLD_MINUTE_TOPIC, "filled by Flink")]
    items = []
    for name, who in pipeline:
        tm = md.topics.get(name)
        if tm is None:
            items.append({"name": name, "state": "not there", "status": "skip", "detail": who, "mine": name in wanted})
        else:
            rf_ = min((len(x.replicas) for x in tm.partitions.values()), default=0)
            items.append({"name": name, "state": f"{len(tm.partitions)} partitions", "status": "ok",
                          "detail": f"{who} · replication factor {rf_}", "mine": name in wanted})
    p.facts.update(items=items, items_total=len(items), items_label="topics")
    # Two different things are called "auto-create". This application creates its topics itself before the first send
    # (KAFKA_AUTO_CREATE_TOPICS, with the configured partitions and replication). The broker setting auto.create.topics.enable
    # creates a topic on the first write with the broker's defaults. The second one is read here only to be shown.
    broker_auto = _broker_auto_create(admin, md)
    p.facts.update(app_creates_topics=cfg.KAFKA_AUTO_CREATE_TOPICS, broker_auto_create=broker_auto)
    if not missing:
        parts = len(md.topics[wanted[0]].partitions)
        rf = min((len(x.replicas) for x in md.topics[wanted[0]].partitions.values()), default=0)
        p.add("ready", "ok", f"Topics {wanted[0]} and {wanted[1]} exist ({parts} partitions, replication factor {rf})")
    elif cfg.KAFKA_AUTO_CREATE_TOPICS:
        rf = max(1, min(cfg.KAFKA_REPLICATION_FACTOR, len(md.brokers)))
        refused = _trial_create(admin, missing, cfg.KAFKA_PARTITIONS, rf, max(1, min(cfg.KAFKA_MIN_ISR, rf)))
        if refused:
            p.add("ready", "fail", f"{', '.join(missing)} missing, and the brokers refuse to create them with this login: {refused}"[:420])
        else:
            p.add("ready", "ok", f"{', '.join(missing)} will be created on the first send ({cfg.KAFKA_PARTITIONS} partitions, "
                                 f"replication factor {rf}). The brokers accepted a trial run, nothing was created yet.")
    elif broker_auto:
        p.add("ready", "warn", f"{', '.join(missing)} missing and KAFKA_AUTO_CREATE_TOPICS=false. The broker creates them on the first "
                               f"write (auto.create.topics.enable=true), with its own defaults for partitions and replication.")
    else:
        p.add("ready", "fail", f"Topic(s) {', '.join(missing)} missing and KAFKA_AUTO_CREATE_TOPICS=false"
                               + ("" if broker_auto is None else "; the brokers do not create topics on their own either")
                               + ". Create them, or switch topic creation on.")
    return p.result()


def _broker_auto_create(admin, md) -> Optional[bool]:
    """auto.create.topics.enable of one broker: True, False, or None when it cannot be read (no permission, Confluent Cloud)."""
    try:
        from confluent_kafka.admin import ConfigResource
        broker = next(iter(md.brokers))
        res = ConfigResource(ConfigResource.Type.BROKER, str(broker))
        entry = admin.describe_configs([res], request_timeout=5)[res].result(timeout=6).get("auto.create.topics.enable")
        return None if entry is None else str(entry.value).lower() == "true"
    except Exception:
        return None


def _trial_create(admin, topics: list[str], partitions: int, rf: int, min_isr: int) -> str:
    """Ask the brokers whether these topics could be created (validate_only: permission, replication factor, name), without
    creating them. Returns the reason for a refusal, or "" when the request would be accepted."""
    from confluent_kafka.admin import NewTopic
    try:
        futures = admin.create_topics([NewTopic(t, partitions, rf, config={"min.insync.replicas": str(min_isr)}) for t in topics],
                                      validate_only=True, request_timeout=6)
        for t, f in futures.items():
            try:
                f.result(timeout=8)
            except Exception as e:
                if "TOPIC_ALREADY_EXISTS" not in str(e):
                    return f"{t}: {_first_line(e)}"
    except Exception as e:
        return _first_line(e)
    return ""


# ---- HTTP services: Schema Registry, Connect, CMF --------------------------------------------------------------------------------
def _http(cfg: Settings, url: str, auth: Optional[tuple] = None):
    # Certificates are always checked (system CAs, REQUESTS_CA_BUNDLE and the CA file of the Kafka settings).
    return tls.session(cfg.KAFKA_SSL_CA_LOCATION if cfg.KAFKA_SSL_CA_LOCATION and os.path.exists(cfg.KAFKA_SSL_CA_LOCATION) else None) \
        .get(url, timeout=6, auth=auth)


def _http_error(e: Exception) -> str:
    text = _first_line(e)
    low = text.lower()
    if "certificate" in low or "ssl" in low:
        return "TLS handshake failed: " + (text.split("SSLError(")[-1].split("CertificateError(")[-1][:200])
    return text[:240]


def probe_schema_registry(cfg: Settings, force: bool = False) -> dict[str, Any]:
    url = (cfg.KAFKA_SCHEMA_REGISTRY_URL or "").rstrip("/")
    p = Probe("schema_registry", "Schema Registry", url)
    if not force:
        if not cfg.SCHEMA_REGISTRY_ENABLED:
            return _disabled(p, "SCHEMA_REGISTRY_ENABLED")
        if not cfg.KAFKA_ENABLED:
            return _off(p, "Off because Kafka is switched off: the registry only holds the schemas of the Kafka topics.")
    if not url:
        need = " Kafka is set to Avro, which needs it." if cfg.KAFKA_ENABLED and cfg.kafka_message_format == "avro" else ""
        p.add("config", "off", f"KAFKA_SCHEMA_REGISTRY_URL is not set.{need}")
        return p.result("unconfigured")
    auth = tuple(cfg.schema_registry_auth.split(":", 1)) if cfg.schema_registry_auth else None
    flavor = cfg.kafka_flavor
    cloud = jdbc.host_port(url, 443)[0].lower().endswith(".confluent.cloud") if "://" in url else False
    p.facts.update(flavor=flavor, flavor_label=FLAVOR_LABELS[flavor], authenticated=bool(auth))
    if not url.lower().startswith(("http://", "https://")):
        p.add("config", "fail", f"Schema Registry URL must start with http:// or https:// (got {url[:60]!r})")
        return p.result()
    if cfg.schema_registry_auth and ":" not in cfg.schema_registry_auth:
        p.add("config", "fail", "KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO must be user:password (Confluent Cloud: key:secret)")
        return p.result()
    if bool(cfg.KAFKA_SCHEMA_REGISTRY_API_KEY) != bool(cfg.KAFKA_SCHEMA_REGISTRY_API_SECRET) and not cfg.KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO:
        p.add("config", "fail", "Schema Registry API key and secret must both be set")
        return p.result()
    hints = []
    if cloud or flavor == "confluent_cloud":
        if not auth and cloud:
            p.add("config", "fail", "Confluent Cloud Schema Registry needs its own API key and secret "
                                    "(KAFKA_SCHEMA_REGISTRY_API_KEY / _API_SECRET). The cluster API key is not valid here.")
            return p.result()
        if not url.lower().startswith("https://"):
            hints.append("Confluent Cloud Schema Registry is HTTPS only.")
        if not cloud:
            hints.append("The kind of cluster is Confluent Cloud but this URL is not a .confluent.cloud endpoint.")
        elif cfg.KAFKA_SASL_USERNAME and auth[0] == cfg.KAFKA_SASL_USERNAME:
            hints.append("The Schema Registry key equals the cluster API key: Confluent Cloud uses a separate key per resource.")
    elif flavor == "confluent_platform" and url.lower().startswith("https://") and not cfg.KAFKA_SSL_CA_LOCATION \
            and not os.environ.get("REQUESTS_CA_BUNDLE"):
        hints.append("HTTPS without a CA file only works when the certificate is signed by a CA the container already trusts.")
    p.add("config", "warn" if hints else "ok",
          "URL set" + (f", basic authentication as {_mask(auth[0]) if cloud else auth[0]}" if auth else ", no authentication") +
          ("." + " " + " ".join(hints) if hints else ""))
    where = _address(p, url, 443 if url.lower().startswith("https://") else 8081)
    if not where or not _tcp_stage(p, *where):
        return p.result()
    box: dict[str, Any] = {}

    def login() -> tuple[str, str]:
        try:
            r = _http(cfg, f"{url}/subjects", auth)
        except Exception as e:
            return "fail", _http_error(e)
        if r.status_code in (401, 403):
            return "fail", f"HTTP {r.status_code}: credentials rejected"
        if r.status_code != 200:
            return "fail", f"HTTP {r.status_code} from /subjects"
        box["subjects"] = r.json()
        if not isinstance(box["subjects"], list):
            return "fail", "The address answers, but not like a Schema Registry (/subjects did not return a list)"
        return "ok", f"{len(box['subjects'])} subject(s) registered"

    if not p.timed("auth", login):
        return p.result()

    def ready() -> tuple[str, str]:
        rc = _http(cfg, f"{url}/config", auth)
        if rc.status_code != 200:
            return "fail", f"HTTP {rc.status_code} from /config: the compatibility setting cannot be read"
        mode = rc.json().get("compatibilityLevel", "?")
        mine = [f"{t}-value" for t in (cfg.KAFKA_CUSTOMER_TOPIC, cfg.KAFKA_POLICY_TOPIC)]
        have = [s for s in mine if s in box["subjects"]]
        p.facts.update(compatibility=mode, subjects=len(box["subjects"]), registered=have)
        # What is registered: the generator's subjects first, then the rest. One request per subject, so the list is capped.
        order = have + sorted(s for s in box["subjects"] if s not in have)
        items = []
        for subj in order[:ITEM_LIMIT]:
            try:
                v = _http(cfg, f"{url}/subjects/{subj}/versions/latest", auth).json()
                items.append({"name": subj, "state": f"v{v.get('version', '?')}", "status": "ok",
                              "detail": f"{v.get('schemaType', 'AVRO')}, schema id {v.get('id', '?')}", "mine": subj in have})
            except Exception:
                items.append({"name": subj, "state": "?", "status": "skip", "detail": "", "mine": subj in have})
        p.facts.update(items=items, items_total=len(order), items_label="subjects")
        text = f"Compatibility {mode}. " + (f"{len(have)} of 2 generator subjects registered" if have else
                                            "Generator subjects are registered on the first Avro send")
        return ("warn" if mode == "NONE" else "ok"), text

    p.timed("ready", ready)
    return p.result()


def probe_connect(cfg: Settings, force: bool = False) -> dict[str, Any]:
    url = (cfg.CONNECT_URL or "").rstrip("/")
    p = Probe("connect", "Kafka Connect", url)
    if not force:
        if not cfg.CONNECT_ENABLED:
            return _disabled(p, "CONNECT_ENABLED")
        if not cfg.KAFKA_ENABLED:
            return _off(p, "Off because Kafka is switched off: Debezium writes its change events to Kafka.")
        if not cfg.POSTGRES_ENABLED:
            return _off(p, "Off because PostgreSQL is switched off: Debezium reads the change log of PostgreSQL.")
    if not url:
        p.add("config", "off", CLOUD_NOTE["connect"] if cfg.kafka_flavor == "confluent_cloud" else
              "CONNECT_URL is not set. Only needed to see and validate the Debezium connector.")
        return p.result("unconfigured")
    p.add("config", "ok", f"URL set, connector {cfg.CONNECTOR_NAME}")
    where = _address(p, url, 443 if url.lower().startswith("https://") else 8083)
    if not where or not _tcp_stage(p, *where):
        return p.result()

    def login() -> tuple[str, str]:
        try:
            r = _http(cfg, f"{url}/")
        except Exception as e:
            return "fail", _http_error(e)
        if r.status_code != 200:
            return "fail", f"HTTP {r.status_code} from the Connect REST API"
        p.facts["version"] = r.json().get("version")
        return "ok", f"Connect {p.facts['version']}"

    if not p.timed("auth", login):
        return p.result()

    def ready() -> tuple[str, str]:
        try:                                           # everything that runs on this Connect cluster, for the card
            allc = _http(cfg, f"{url}/connectors?expand=status&expand=info").json()
            items = []
            for name in sorted(allc):
                st, info = allc[name].get("status", {}), allc[name].get("info", {})
                tasks = [t.get("state", "?") for t in st.get("tasks", [])]
                state = st.get("connector", {}).get("state", "?")
                bad = state == "FAILED" or "FAILED" in tasks
                cls = (info.get("config", {}).get("connector.class") or "").rsplit(".", 1)[-1]
                items.append({"name": name, "state": state, "status": "fail" if bad else "ok" if state == "RUNNING" else "warn",
                              "detail": f"{st.get('type') or info.get('type') or 'connector'} · {cls} · " +
                                        (f"{tasks.count('RUNNING')} of {len(tasks)} task(s) running" if tasks else "no tasks"),
                              "mine": name == cfg.CONNECTOR_NAME})
            items.sort(key=lambda i: not i["mine"])
            p.facts.update(items=items[:ITEM_LIMIT], items_total=len(items), items_label="connectors")
        except Exception:
            pass
        r = _http(cfg, f"{url}/connectors/{cfg.CONNECTOR_NAME}/status")
        if r.status_code == 404:
            return "warn", f"Connector {cfg.CONNECTOR_NAME} is not deployed"
        st = r.json()
        tasks = [t["state"] for t in st.get("tasks", [])]
        p.facts.update(connector=st["connector"]["state"], tasks=tasks)
        good = st["connector"]["state"] == "RUNNING" and tasks and all(t == "RUNNING" for t in tasks)
        return ("ok" if good else "fail"), f"Connector {cfg.CONNECTOR_NAME} {st['connector']['state']}, tasks {', '.join(tasks) or 'none'}"

    p.timed("ready", ready)
    return p.result()


def probe_flink(cfg: Settings, force: bool = False) -> dict[str, Any]:
    url = (cfg.CMF_URL or "").rstrip("/")
    if not url and cfg.FLINK_REST_URL:
        return probe_flink_oss(cfg, force)
    p = Probe("flink", "Flink SQL (CMF)", url)
    if not force:
        if not cfg.FLINK_ENABLED:
            return _disabled(p, "FLINK_ENABLED")
        if not cfg.KAFKA_ENABLED:
            return _off(p, "Off because Kafka is switched off: the Flink statements read and write Kafka topics.")
    if not url:
        p.add("config", "off", CLOUD_NOTE["flink"] if cfg.kafka_flavor == "confluent_cloud" else
              "Neither CMF_URL (Confluent Manager for Flink) nor FLINK_REST_URL (open source Flink) is set. "
              "Only needed to see and validate the Flink SQL statements.")
        return p.result("unconfigured")
    p.add("config", "ok", f"URL set, environment {cfg.CMF_ENVIRONMENT}")
    where = _address(p, url, 443 if url.lower().startswith("https://") else 80)
    if not where or not _tcp_stage(p, *where):
        return p.result()
    box: dict[str, Any] = {}

    def login() -> tuple[str, str]:
        try:
            r = _http(cfg, f"{url}/cmf/api/v1/environments")
        except Exception as e:
            return "fail", _http_error(e)
        if r.status_code != 200:
            return "fail", f"HTTP {r.status_code} from the CMF API"
        box["envs"] = [e.get("name") for e in r.json().get("items", [])]
        return "ok", f"CMF answers, {len(box['envs'])} environment(s)"

    if not p.timed("auth", login):
        return p.result()

    def ready() -> tuple[str, str]:
        if cfg.CMF_ENVIRONMENT not in box["envs"]:
            return "warn", f"Environment {cfg.CMF_ENVIRONMENT} does not exist (found: {', '.join(box['envs']) or 'none'})"
        r = _http(cfg, f"{url}/cmf/api/v1/environments/{cfg.CMF_ENVIRONMENT}/statements")
        if r.status_code != 200:
            return "fail", f"HTTP {r.status_code} when reading the statements of {cfg.CMF_ENVIRONMENT}"
        items = [s for s in r.json().get("items", []) if s["metadata"]["name"].startswith(cfg.FLINK_STATEMENT_PREFIX)]
        phases: dict[str, int] = {}
        for s in items:
            ph = s.get("status", {}).get("phase", "?")
            phases[ph] = phases.get(ph, 0) + 1
        p.facts.update(statements=len(items), phases=phases)
        rows, worst = [], {"fail": 0, "warn": 0, "ok": 0}
        for s in sorted(items, key=lambda x: x["metadata"]["name"]):
            ph = s.get("status", {}).get("phase", "?")
            sql = " ".join((s.get("spec", {}).get("statement") or "").split())
            st = flink_statement(sql, ph)[0]
            worst[st] += 1
            rows.append({"name": s["metadata"]["name"], "state": ph, "mine": True, "status": st,
                         "detail": (sql[:110] + " …") if len(sql) > 110 else sql or (s.get("status", {}).get("detail") or "")})
        p.facts.update(items=rows[:ITEM_LIMIT], items_total=len(rows), items_label="statements")
        if not items:
            return "warn", f"No statements with prefix {cfg.FLINK_STATEMENT_PREFIX} in {cfg.CMF_ENVIRONMENT}"
        text = f"{len(items)} statement(s): " + ", ".join(f"{n} {ph.lower()}" for ph, n in sorted(phases.items()))
        if worst["fail"]:
            return "fail", text + f". {worst['fail']} of them do not process data."
        return ("warn" if worst["warn"] else "ok"), text

    p.timed("ready", ready)
    return p.result()


def probe_flink_oss(cfg: Settings, force: bool = False) -> dict[str, Any]:
    """Open source Flink (the Docker stack): the JobManager REST API, /overview for the cluster and /jobs/overview for the jobs."""
    url = (cfg.FLINK_REST_URL or "").rstrip("/")
    p = Probe("flink", "Flink SQL (Apache Flink)", url)
    if not force:
        if not cfg.FLINK_ENABLED:
            return _disabled(p, "FLINK_ENABLED")
        if not cfg.KAFKA_ENABLED:
            return _off(p, "Off because Kafka is switched off: the Flink jobs read and write Kafka topics.")
    if not url.lower().startswith(("http://", "https://")):
        p.add("config", "fail", f"FLINK_REST_URL must start with http:// or https:// (got {url[:60]!r})")
        return p.result()
    where = _address(p, url, 443 if url.lower().startswith("https://") else 8081)
    if not where:
        return p.result()
    if not resolves(where[0]):
        # The Flink containers are an optional part of the Docker stack: not started is "not in this setup", not a failure.
        p.add("config", "off", FLINK_NOT_STARTED.format(host=where[0]))
        return p.result("unconfigured")
    p.add("config", "ok", f"JobManager REST API, jobs with prefix {cfg.FLINK_STATEMENT_PREFIX}")
    if not _tcp_stage(p, *where):
        return p.result()
    box: dict[str, Any] = {}

    def login() -> tuple[str, str]:
        try:
            r = _http(cfg, f"{url}/overview")
        except Exception as e:
            return "fail", _http_error(e)
        if r.status_code != 200:
            return "fail", f"HTTP {r.status_code} from the Flink REST API"
        o = r.json()
        p.facts.update(version=o.get("flink-version"), taskmanagers=o.get("taskmanagers"), slots_total=o.get("slots-total"),
                       slots_free=o.get("slots-available"))
        if not o.get("taskmanagers"):
            return "warn", f"Flink {o.get('flink-version', '?')} answers, but no TaskManager is registered: jobs cannot run"
        return "ok", (f"Flink {o.get('flink-version', '?')} answers, {o.get('taskmanagers')} TaskManager(s), "
                      f"{o.get('slots-available', '?')} of {o.get('slots-total', '?')} slots free")

    if not p.timed("auth", login):
        return p.result()

    def ready() -> tuple[str, str]:
        r = _http(cfg, f"{url}/jobs/overview")
        if r.status_code != 200:
            return "fail", f"HTTP {r.status_code} when reading the jobs"
        jobs = flink_jobs(r.json(), cfg.FLINK_STATEMENT_PREFIX)
        phases: dict[str, int] = {}
        rows, worst = [], {"fail": 0, "warn": 0, "ok": 0}
        for j in jobs:
            phases[j["state"]] = phases.get(j["state"], 0) + 1
            st = flink_job_status(j)[0]
            worst[st] += 1
            rows.append({"name": j["name"], "state": j["state"], "mine": True, "status": st,
                         "detail": f"job {str(j['jid'])[:8]}, {j['running']} of {j['total']} tasks running"})
        p.facts.update(statements=len(jobs), phases=phases, items=rows[:ITEM_LIMIT], items_total=len(rows), items_label="jobs")
        if not jobs:
            return "warn", f"No job with prefix {cfg.FLINK_STATEMENT_PREFIX} runs. On the Docker stack submit it with bin/demo flink."
        text = f"{len(jobs)} job(s): " + ", ".join(f"{n} {ph.lower()}" for ph, n in sorted(phases.items()))
        if worst["fail"]:
            return "fail", text + f". {worst['fail']} of them do not process data."
        return ("warn" if worst["warn"] else "ok"), text

    p.timed("ready", ready)
    return p.result()


# ---- Oracle ------------------------------------------------------------------------------------------------------------------
def probe_oracle(cfg: Settings, force: bool = False) -> dict[str, Any]:
    import oracledb

    p = Probe("oracle", "Oracle", cfg.ORACLE_CONNECTION_STRING)
    p.facts.update(jdbc_url=jdbc.oracle_url(cfg.ORACLE_CONNECTION_STRING), user=cfg.ORACLE_USERNAME, schema=cfg.ORACLE_SCHEMA.upper())
    if not cfg.ORACLE_ENABLED and not force:
        return _disabled(p, "ORACLE_ENABLED")
    note = "" if cfg.ORACLE_ENABLED else " Not enabled yet: tested anyway."
    if "/" not in cfg.ORACLE_CONNECTION_STRING:
        p.add("config", "fail", "ORACLE_CONNECTION_STRING must look like host:port/service")
        return p.result()
    if not cfg.ORACLE_PASSWORD:
        p.add("config", "fail", "ORACLE_PASSWORD is not set")
        return p.result()
    p.add("config", "ok", f"User {cfg.ORACLE_USERNAME}, schema {cfg.ORACLE_SCHEMA.upper()}.{note}")
    # host:port/service, also written as tcps://host:port/service
    where = _address(p, cfg.ORACLE_CONNECTION_STRING.split("://", 1)[-1].split("/", 1)[0], 1521)
    if not where or not _tcp_stage(p, *where):
        return p.result()
    t0 = time.perf_counter()
    try:
        conn = oracledb.connect(user=cfg.ORACLE_USERNAME, password=cfg.ORACLE_PASSWORD, dsn=cfg.ORACLE_CONNECTION_STRING,
                                tcp_connect_timeout=5)
    except Exception as e:
        p.add("auth", "fail", _first_line(e), (time.perf_counter() - t0) * 1000)
        return p.result()
    p.facts["version"] = conn.version
    p.add("auth", "ok", f"Logged in as {cfg.ORACLE_USERNAME}, Oracle {conn.version}", (time.perf_counter() - t0) * 1000)

    def ready() -> tuple[str, str]:
        schema = cfg.ORACLE_SCHEMA.upper()
        names = [f"{base.upper()}_{lang}" for base in (cfg.ORACLE_CUSTOMERS_TABLE, cfg.ORACLE_POLICIES_TABLE) for lang in ("EN", "DE")]
        with conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM all_users WHERE username = :u", u=schema)
            user_there = cur.fetchone()[0] > 0
            cur.execute("SELECT table_name FROM all_tables WHERE owner = :o", o=schema)
            have = sorted({r[0] for r in cur.fetchall()} & set(names))
        p.facts.update(tables=have)
        if len(have) == len(names):
            return "ok", f"Schema {schema} with all {len(names)} tables"
        if not user_there and not cfg.ORACLE_SCHEMA_PASSWORD:
            return "warn", f"Schema {schema} does not exist. Set ORACLE_SCHEMA_PASSWORD so the first send can create it"
        return "ok", f"Schema {schema}: {len(have)} of {len(names)} tables exist, the rest is created on the first send"

    p.timed("ready", ready)
    return p.result()


PROBES: dict[str, Callable[..., dict[str, Any]]] = {
    "postgres": probe_postgres, "kafka": probe_kafka, "schema_registry": probe_schema_registry,
    "oracle": probe_oracle, "connect": probe_connect, "flink": probe_flink}


_last_state: dict[str, str] = {}


def run(cfg: Optional[Settings] = None, services: Optional[list[str]] = None, force: bool = False,
        timeout: float = 25.0) -> dict[str, Any]:
    """Probe the services in parallel: the page waits for the slowest one, not for the sum."""
    cfg = cfg or settings
    names = [n for n in PROBES if services is None or n in services]
    t0 = time.perf_counter()
    out: list[dict[str, Any]] = []
    pool = ThreadPoolExecutor(max_workers=max(1, len(names)))
    try:
        futures = {n: pool.submit(PROBES[n], cfg, force) for n in names}
        for n, fut in futures.items():
            try:
                out.append(fut.result(timeout=max(0.5, timeout - (time.perf_counter() - t0))))
            except Exception as e:
                p = Probe(n, n.replace("_", " ").title())
                p.add("config", "fail", "check timed out" if isinstance(e, TimeoutError) else f"{type(e).__name__}: {_first_line(e)}")
                out.append(p.result("down"))
    finally:
        pool.shutdown(wait=False, cancel_futures=True)
    counts: dict[str, int] = {}
    for r in out:
        counts[r["state"]] = counts.get(r["state"], 0) + 1
        # Polled every minute by the page: a line at INFO only when a service changes its state, everything else at DEBUG.
        before = _last_state.get(r["service"]) if cfg is settings else r["state"]
        if cfg is settings:
            _last_state[r["service"]] = r["state"]
        if before != r["state"]:
            (log.warning if r["state"] in ("down", "attention") else log.info)(
                "service_state", service=r["service"], state=r["state"], was=before or "unknown", target=r["target"], detail=r["headline"][:300])
        else:
            log.debug("service_checked", service=r["service"], state=r["state"], ms=r.get("ms"), detail=r["headline"][:200])
    return {"services": out, "counts": counts, "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "ms": round((time.perf_counter() - t0) * 1000), "pod": cfg.POD_NAME}
