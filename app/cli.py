"""Command line for Jobs and CronJobs.
  python -m app.cli init-db     create schema, tables, Debezium role and publication (idempotent); needs POSTGRES_ADMIN_*
  python -m app.cli stream      one streaming round (what the CronJob runs); exit 1 when a sink failed
  python -m app.cli validate    end-to-end validation, exit 1 on a failed check
  python -m app.cli serve       the web UI / API (default in the container)
  python -m app.cli schemas register        register the generator's Avro subjects in the Schema Registry when they are missing
  python -m app.cli schemas export [--dir schemas]   write customer.avsc and policy.avsc (the files in schemas/)
"""
import argparse
import json
import os
import sys
import time

import psycopg
import structlog
from psycopg import sql

from . import envcheck, logs, service, validation
from .config import settings
from .sinks import postgres as pgmod

log = structlog.get_logger()


def start_line(command: str, action: str | None = None) -> None:
    """One line before anything else: which command runs, as which release, against which targets."""
    s = settings
    pg = f"{s.POSTGRES_HOST}:{s.POSTGRES_PORT}/{s.POSTGRES_DB}" if s.POSTGRES_ENABLED or command == "init-db" else "off"
    kafka = s.KAFKA_BOOTSTRAP_SERVERS if s.KAFKA_ENABLED else "off"
    log.info("cli_started", command=f"{command} {action}" if action else command, release=os.environ.get("APP_RELEASE") or "not set",
             pod=s.POD_NAME, postgres=pg, kafka=kafka, schema_registry=s.registry_url or "not set",
             sinks=s.STREAM_SINKS if command == "stream" else None)


def init_db() -> int:
    s = settings
    if not s.POSTGRES_ADMIN_PASSWORD:
        print("POSTGRES_ADMIN_PASSWORD is required for init-db", file=sys.stderr)
        return 2
    deadline = time.time() + 120
    while True:                                             # the Job may start before PostgreSQL accepts connections
        try:
            admin = pgmod.connect(admin=True, dbname=s.POSTGRES_ADMIN_DB)   # the insurance database may not exist yet
            break
        except psycopg.OperationalError as e:
            if time.time() > deadline:
                print(f"PostgreSQL not reachable: {e}", file=sys.stderr)
                return 1
            time.sleep(3)
    with admin:
        # roles are cluster-wide; the database is created from the maintenance connection (CREATE DATABASE cannot run in a transaction)
        me = admin.execute("SELECT current_user").fetchone()[0]
        for role, pw, attrs in ((s.POSTGRES_USER, s.POSTGRES_PASSWORD, "LOGIN"), (s.DEBEZIUM_ROLE, s.DEBEZIUM_PASSWORD, "LOGIN REPLICATION")):
            pw = (pw or "").strip()          # secret files end with a newline; the shared debezium role must keep the password Connect reads from pg.properties
            if not pw:
                continue
            if role in (me, s.POSTGRES_ADMIN_USER):
                # POSTGRES_USER may be the administrator itself: this run is logged in with its password, which is not ours to change
                log.info("init_db_role_left_alone", role=role, reason="it is the administrator this run is logged in as")
                continue
            exists = admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
            admin.execute(sql.SQL("{} ROLE {} {} PASSWORD {}").format(
                sql.SQL("ALTER" if exists else "CREATE"), sql.Identifier(role), sql.SQL(attrs), sql.Literal(pw)))
        admin.commit()
        have = {r[0] for r in admin.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)",
                                            ([s.POSTGRES_USER, s.DEBEZIUM_ROLE],)).fetchall()}
    if s.POSTGRES_USER not in have:          # stop before the database and the schema exist, not at the GRANT after them
        print(f"Role {s.POSTGRES_USER} does not exist and POSTGRES_PASSWORD is not set, so init-db cannot create it: "
              "set POSTGRES_PASSWORD (or create the role) and run init-db again. Database and schema were not touched.", file=sys.stderr)
        return 2
    with pgmod.connect(admin=True, dbname=s.POSTGRES_ADMIN_DB, autocommit=True) as mnt:
        if not mnt.execute("SELECT 1 FROM pg_database WHERE datname = %s", (s.POSTGRES_DB,)).fetchone():
            mnt.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(s.POSTGRES_DB)))
    with pgmod.connect(admin=True) as admin:                 # now inside the insurance database
        pgmod.ensure_schema(admin)
        schema, app_user, dbz = pgmod.schema_ident(), sql.Identifier(s.POSTGRES_USER), sql.Identifier(s.DEBEZIUM_ROLE)
        admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {sc} TO {u}").format(sc=schema, u=app_user))
        admin.execute(sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {sc} TO {u}").format(sc=schema, u=app_user))
        admin.execute(sql.SQL("GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA {sc} TO {u}").format(sc=schema, u=app_user))
        if s.DEBEZIUM_ROLE in have:          # a GRANT to a role that is not there fails the whole transaction
            admin.execute(sql.SQL("GRANT USAGE ON SCHEMA {sc} TO {d}").format(sc=schema, d=dbz))
            admin.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {sc} TO {d}").format(sc=schema, d=dbz))
        else:
            print(f"Role {s.DEBEZIUM_ROLE} does not exist and DEBEZIUM_PASSWORD is not set: no privileges granted for change data "
                  "capture. Set DEBEZIUM_PASSWORD and run init-db again when Debezium is used.", file=sys.stderr)
        # Debezium (pgoutput) reads a publication; creating it here means the connector needs no table ownership.
        exists = admin.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (s.PUBLICATION_NAME,)).fetchone()
        if not exists:
            admin.execute(sql.SQL("CREATE PUBLICATION {p} FOR TABLE {sc}.customers, {sc}.policies").format(
                p=sql.Identifier(s.PUBLICATION_NAME), sc=schema))
        admin.commit()
    print(json.dumps({"init_db": "ok", "schema": s.POSTGRES_SCHEMA, "publication": s.PUBLICATION_NAME,
                      "granted_to": sorted(have)}))
    return 0


def stream(interval: int | None, duration: int | None) -> int:
    """One round; with --interval/--duration (defaults from STREAM_*_SECONDS when --loop) repeat inside one CronJob run."""
    if interval is None:
        res = service.stream_round("cron")
    else:
        res = service.stream_loop(interval, duration if duration is not None else settings.STREAM_DURATION_SECONDS)
    print(json.dumps(res))
    return 0 if res["ok"] else 1


def validate(canary: bool = True) -> int:
    res = validation.run_all(canary)
    for c in res["checks"]:
        print(f"{c['status'].upper():5} {c['name']:42} {c['detail']}")
    print(json.dumps(res["counts"]))
    return 0 if res["ok"] else 1


def schemas_register() -> int:
    from .features import schema_tools
    res = schema_tools.register_missing()
    for r in res["results"]:
        print(f"{r['status'].upper():10} {r['subject']:46} {r['message']}")
    print(res["message"], file=sys.stderr if not res["ok"] else sys.stdout)
    print(json.dumps({"ok": res["ok"], "outcome": res["outcome"],
                      "subjects": {r["subject"]: r["status"] for r in res["results"]}}))
    return 0 if res["ok"] else (2 if not res["configured"] else 1)


def schemas_export(directory: str) -> int:
    from .features import schema_tools
    for path in schema_tools.write_avsc_files(directory):
        print(f"wrote {path}")
    return 0


def serve() -> int:
    import os
    import uvicorn
    uvicorn.run("app.api:app", host="0.0.0.0", port=int(os.environ.get("PORT") or 8087), log_level="info", proxy_headers=True, forwarded_allow_ips="*")
    return 0


def check_env(path: str | None) -> int:
    """Unknown names (typos) and invalid values in an env file or in the environment. Exit 1 when there is one."""
    try:
        errors, notes = envcheck.check(path)
    except OSError as e:
        print(f"cannot read {path}: {e}", file=sys.stderr)
        return 2
    for line in errors:
        print(f"FAIL  {line}")
    for line in notes:
        print(f"OK    {line}")
    print("OK    no unknown settings, every value is valid" if not errors else f"{len(errors)} problem(s): see .env.example for every setting")
    return 1 if errors else 0


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["init-db", "stream", "validate", "serve", "schemas", "check-env"], nargs="?", default="serve")
    p.add_argument("action", choices=["register", "export"], nargs="?", help="schemas: register the missing subjects, or export the .avsc files")
    p.add_argument("--dir", default="schemas", help="schemas export: the directory for the .avsc files (default schemas)")
    p.add_argument("--loop", action="store_true", help="stream: repeat every STREAM_INTERVAL_SECONDS for STREAM_DURATION_SECONDS")
    p.add_argument("--interval", type=int, help="stream: seconds between rounds (implies --loop)")
    p.add_argument("--duration", type=int, help="stream: total seconds of one run")
    p.add_argument("--file", help="check-env: the env file to check (default: the environment of this process)")
    p.add_argument("--no-canary", action="store_true", help="validate: strictly read-only, do not write the round-trip message")
    a = p.parse_args()
    if a.command == "check-env":
        return check_env(a.file)
    logs.setup()                             # the same log lines as the web application
    envcheck.warn_unknown(log)               # a misspelled name would otherwise be ignored without a word
    if a.command != "serve":                 # serve writes its own start-up block
        start_line(a.command, a.action)
    if a.command == "stream":
        interval = a.interval if a.interval is not None else (settings.STREAM_INTERVAL_SECONDS if a.loop else None)
        if interval is not None and interval < 1:       # 0 or less would run the rounds back to back for the whole duration
            p.error(f"the interval between rounds must be at least 1 second, got {interval} (--interval or STREAM_INTERVAL_SECONDS)")
        return stream(interval, a.duration)
    if a.command == "validate":
        return validate(not a.no_canary)
    if a.command == "schemas":
        if not a.action:
            p.error("schemas needs an action: register or export")
        return schemas_register() if a.action == "register" else schemas_export(a.dir)
    return {"init-db": init_db, "serve": serve}[a.command]()


if __name__ == "__main__":
    sys.exit(main())
