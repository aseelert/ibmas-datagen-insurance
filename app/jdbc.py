"""JDBC URL <-> the classic connection variables.

The sinks keep reading POSTGRES_HOST/PORT/DB and ORACLE_CONNECTION_STRING. A JDBC URL is only another way to type them, because
that is the form people copy out of DataStage, DBeaver or a connector config."""
from typing import Any, Optional
from urllib.parse import parse_qs, quote, unquote, urlsplit

SSLMODES = ("disable", "allow", "prefer", "require", "verify-ca", "verify-full")    # weakest first; the UI select uses this list too
PG_PARAMETERS = {"sslmode", "ssl", "currentSchema", "user", "password"}                # what parse_postgres understands


def parse_postgres(url: str) -> dict[str, Any]:
    """jdbc:postgresql://host[:port]/db[?sslmode=..&currentSchema=..&user=..&password=..] (postgresql:// and postgres:// too).
    Other parameters (sslrootcert, connectTimeout, ...) are not used. When there are any, their names are returned as "ignored",
    so the caller can say so instead of dropping them silently."""
    if not isinstance(url, str):
        raise ValueError("PostgreSQL JDBC URL must be text like jdbc:postgresql://host:5432/database")
    raw = url.strip()
    if raw.lower().startswith("jdbc:"):
        raw = raw[5:]
    parts = urlsplit(raw)
    if parts.scheme.lower() not in ("postgresql", "postgres"):
        raise ValueError("PostgreSQL JDBC URL must look like jdbc:postgresql://host:5432/database")
    if not parts.hostname:
        raise ValueError("PostgreSQL JDBC URL has no host")
    db = unquote(parts.path.lstrip("/"))
    if not db:
        raise ValueError("PostgreSQL JDBC URL has no database (jdbc:postgresql://host:5432/database)")
    try:
        port = parts.port
    except ValueError:
        raise ValueError("PostgreSQL JDBC URL has an invalid port (1 to 65535)") from None
    if port == 0:                            # must not quietly become 5432
        raise ValueError("PostgreSQL JDBC URL has an invalid port (1 to 65535)")
    port = port or 5432
    q = {k: v[-1] for k, v in parse_qs(parts.query).items()}
    sslmode = q.get("sslmode")
    if sslmode is None and q.get("ssl", "").lower() == "true":
        sslmode = "require"
    if sslmode is not None and sslmode not in SSLMODES:
        raise ValueError(f"sslmode must be one of {', '.join(SSLMODES)}")
    out = {"host": parts.hostname, "port": port, "db": db, "sslmode": sslmode,
           "schema": q.get("currentSchema") or None,
           "user": unquote(parts.username) if parts.username else q.get("user"),
           "password": unquote(parts.password) if parts.password else q.get("password")}
    ignored = sorted(k for k in parse_qs(parts.query, keep_blank_values=True) if k not in PG_PARAMETERS)
    if ignored:
        out["ignored"] = ignored
    return out


def postgres_url(host: str, port: int, db: str, sslmode: Optional[str] = None, schema: Optional[str] = None) -> str:
    """Never contains credentials: the URL is shown in the UI and in logs."""
    q = "&".join(f"{k}={quote(str(v))}" for k, v in (("sslmode", sslmode), ("currentSchema", schema)) if v)
    h = f"[{host}]" if ":" in host else host
    return f"jdbc:postgresql://{h}:{port}/{quote(db)}" + (f"?{q}" if q else "")


def parse_oracle(url: str) -> dict[str, Any]:
    """jdbc:oracle:thin:[user/password]@//host[:port]/service  (the // is optional). The old host:port:SID form is rejected:
    python-oracledb's easy connect string addresses a service name, a SID would silently mean something else."""
    if not isinstance(url, str):
        raise ValueError("Oracle JDBC URL must be text like jdbc:oracle:thin:@//host:1521/service")
    raw = url.strip()
    low = raw.lower()
    if not low.startswith("jdbc:oracle:thin:"):
        raise ValueError("Oracle JDBC URL must look like jdbc:oracle:thin:@//host:1521/service")
    rest = raw[len("jdbc:oracle:thin:"):]
    if "@" not in rest:
        raise ValueError("Oracle JDBC URL must look like jdbc:oracle:thin:@//host:1521/service")
    # host:port/service never contains an "@", a password may: the address starts after the last one
    cred, _, target = rest.rpartition("@")
    user = password = None
    if cred:
        user, _, password = cred.partition("/")
        if len(password) > 1 and password[0] == password[-1] == '"':       # Oracle's own way to write a password with special characters
            password = password[1:-1]
    target = target[2:] if target.startswith("//") else target
    if target.startswith("("):
        raise ValueError("Oracle descriptor URLs are not supported here, use jdbc:oracle:thin:@//host:1521/service")
    if "/" not in target:
        raise ValueError("Oracle JDBC URL needs a service name: jdbc:oracle:thin:@//host:1521/service (the host:port:SID form is not supported)")
    hostport, service = target.split("/", 1)
    if not hostport or not service:
        raise ValueError("Oracle JDBC URL needs host and service: jdbc:oracle:thin:@//host:1521/service")
    if ":" not in hostport:
        hostport += ":1521"
    return {"dsn": f"{hostport}/{service}", "user": user or None, "password": password or None}


def oracle_url(dsn: str) -> str:
    return f"jdbc:oracle:thin:@//{dsn}"


def host_port(endpoint: str, default_port: int) -> tuple[str, int]:
    """'host', 'host:port', '[::1]:port' or a URL -> (host, port)."""
    e = endpoint.strip()
    if "://" in e:
        p = urlsplit(e)
        return p.hostname or "", p.port or (443 if p.scheme == "https" else 80 if p.scheme == "http" else default_port)
    p = urlsplit("//" + e)
    return p.hostname or "", p.port or default_port
