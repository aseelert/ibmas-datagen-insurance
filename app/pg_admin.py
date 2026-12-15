"""Create the PostgreSQL database, schema and tables from the UI ("Create database and tables" on the Connections page).

This is the interactive sibling of `python -m app.cli init-db` (the OpenShift init Job), with two deliberate differences:
  * it NEVER changes the password of a role that already exists (the debezium role is shared with other connectors);
  * it works without administrator credentials when the configured user is allowed to create what is missing.
Every step is reported, a failed step stops the run. The administrator password is used for this call only and is not stored.
"""
from typing import Any, Optional

import psycopg
import structlog
from psycopg import sql

from .config import Settings
from .sinks import postgres as pgmod

log = structlog.get_logger()
TABLES = ("customers", "policies")


def _line(e: Exception) -> str:
    return (str(e).strip().splitlines() or [type(e).__name__])[0].removeprefix("connection failed: ")[:300]


def provision(cfg: Settings, admin_user: Optional[str] = None, admin_password: Optional[str] = None) -> dict[str, Any]:
    steps: list[dict[str, str]] = []

    def step(name: str, status: str, detail: str) -> bool:
        steps.append({"step": name, "status": status, "detail": detail})
        return status != "fail"

    def done() -> dict[str, Any]:
        return {"ok": all(s["status"] != "fail" for s in steps), "steps": steps,
                "target": f"{cfg.POSTGRES_HOST}:{cfg.POSTGRES_PORT}/{cfg.POSTGRES_DB}", "schema": cfg.POSTGRES_SCHEMA}

    as_admin = bool(admin_user)
    user, password = (admin_user, admin_password) if as_admin else (cfg.POSTGRES_USER, cfg.POSTGRES_PASSWORD)
    app_user, schema, db = cfg.POSTGRES_USER, cfg.POSTGRES_SCHEMA, cfg.POSTGRES_DB

    def connect(dbname: str, autocommit: bool = False) -> psycopg.Connection:
        info = pgmod.conninfo(dbname=dbname, s=cfg)
        info.update(user=user, password=password)
        return psycopg.connect(**info, autocommit=autocommit)

    # 1 login + role + database, from the maintenance database (CREATE DATABASE cannot run inside a transaction)
    try:
        mnt = connect(cfg.POSTGRES_ADMIN_DB, autocommit=True)
    except psycopg.OperationalError as e:
        step("login", "fail", f"Cannot log in as {user} to database {cfg.POSTGRES_ADMIN_DB}: {_line(e)}")
        return done()
    with mnt:
        step("login", "ok", f"Logged in as {user}" + (" (administrator)" if as_admin else ""))
        role_there = bool(mnt.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (app_user,)).fetchone())
        if as_admin and app_user != user:
            if role_there:
                step("role", "ok", f"Role {app_user} exists, password left unchanged")
            elif cfg.POSTGRES_PASSWORD:
                try:
                    mnt.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(app_user), sql.Literal(cfg.POSTGRES_PASSWORD)))
                    role_there = step("role", "ok", f"Role {app_user} created")
                except psycopg.Error as e:
                    step("role", "fail", f"Cannot create role {app_user}: {_line(e)}")
                    return done()
            else:
                # Not a warning: without the role the application cannot log in, and "ok" would say everything is ready.
                step("role", "fail", f"Role {app_user} does not exist and there is no password to create it with: enter the password "
                                     f"of {app_user} in the PostgreSQL connection (POSTGRES_PASSWORD), save, and run this again")
                log.warning("postgres_provision_stopped", step="role", role=app_user, reason="role missing and no password set")
                return done()
        if mnt.execute("SELECT 1 FROM pg_database WHERE datname = %s", (db,)).fetchone():
            step("database", "ok", f"Database {db} exists")
        else:
            try:
                mnt.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db)))
                step("database", "ok", f"Database {db} created")
            except psycopg.Error as e:
                step("database", "fail", f"Cannot create database {db} as {user}: {_line(e)}" +
                     ("" if as_admin else " (enter an administrator, for example postgres)"))
                return done()

    # 2 schema and tables inside the target database
    try:
        conn = connect(db)
    except psycopg.OperationalError as e:
        step("schema", "fail", f"Cannot connect to database {db} as {user}: {_line(e)}")
        return done()
    with conn:
        have = [t for t in TABLES if conn.execute("SELECT to_regclass(%s) IS NOT NULL", (f"{schema}.{t}",)).fetchone()[0]]
        if len(have) == len(TABLES):
            step("schema", "ok", f"Schema {schema} with customers and policies exists")
        else:
            try:
                pgmod.ensure_schema(conn, schema)
                step("schema", "ok", f"Schema {schema}: tables, sequences and REPLICA IDENTITY FULL created")
            except psycopg.Error as e:
                conn.rollback()
                step("schema", "fail", f"Cannot create the tables in {schema} as {user}: {_line(e)}" +
                     ("" if as_admin else " (enter an administrator, for example postgres)"))
                return done()

        # 3 privileges for the application user and for Debezium (only when someone else owns the objects)
        if as_admin and app_user != user and role_there:
            sc, u = sql.Identifier(schema), sql.Identifier(app_user)
            try:
                conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sc, u))
                conn.execute(sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {} TO {}").format(sc, u))
                conn.execute(sql.SQL("GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA {} TO {}").format(sc, u))
                conn.commit()
                step("grants", "ok", f"{app_user} may read and write the tables in {schema}")
            except psycopg.Error as e:
                conn.rollback()
                step("grants", "fail", f"Cannot grant privileges to {app_user}: {_line(e)}")
                return done()
        if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (cfg.DEBEZIUM_ROLE,)).fetchone():
            try:
                conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(schema), sql.Identifier(cfg.DEBEZIUM_ROLE)))
                conn.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(sql.Identifier(schema), sql.Identifier(cfg.DEBEZIUM_ROLE)))
                conn.commit()
                step("debezium", "ok", f"Role {cfg.DEBEZIUM_ROLE} may read the tables (its password is left unchanged)")
            except psycopg.Error as e:
                conn.rollback()
                step("debezium", "warn", f"Could not grant SELECT to {cfg.DEBEZIUM_ROLE}: {_line(e)}")

        # 4 publication for Debezium (pgoutput). Optional: without it the generator still works, only CDC does not.
        wal = conn.execute("SHOW wal_level").fetchone()[0]
        if conn.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (cfg.PUBLICATION_NAME,)).fetchone():
            step("publication", "ok", f"Publication {cfg.PUBLICATION_NAME} exists, wal_level {wal}")
        else:
            try:
                conn.execute(sql.SQL("CREATE PUBLICATION {} FOR TABLE {}.customers, {}.policies").format(
                    sql.Identifier(cfg.PUBLICATION_NAME), sql.Identifier(schema), sql.Identifier(schema)))
                conn.commit()
                step("publication", "ok" if wal == "logical" else "warn", f"Publication {cfg.PUBLICATION_NAME} created" +
                     ("" if wal == "logical" else f", but wal_level is {wal}: Debezium needs logical"))
            except psycopg.Error as e:
                conn.rollback()
                step("publication", "warn", f"Publication {cfg.PUBLICATION_NAME} not created (only needed for CDC): {_line(e)}")
    log.info("postgres_provisioned", target=done()["target"], schema=schema, by=user, ok=done()["ok"])
    return done()
