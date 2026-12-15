"""Connection settings that can be changed in the UI, layered over the environment.

Precedence: UI override (file <OUTPUT_DIR>/connections.json) > environment / .env > built-in default.

* The environment stays the default and is never written to. Removing an override brings the environment value back.
* Overrides are copied onto the one `settings` object every sink already reads, so the Kafka, Oracle and PostgreSQL code paths
  are the same with and without overrides.
* The file lives next to the job files (the shared volume on OpenShift), so both web replicas use the same targets. Each request
  compares the file's mtime and re-applies when another replica changed it.
* Jobs and CronJobs (`python -m app.cli stream|init-db|validate`) never read the file: scheduled generation keeps the environment.
* Secrets are write-only: the API reports whether one is set and where it comes from, never the value.
* A stored secret stays where it is in use: a request that moves a service to another address, or weakens the protection of the
  way there, has to bring the secret along (see GUARDS). The API has no login, so this is what keeps a stored password from
  being sent to a host of the caller's choice.
"""
import contextlib
import json
import os
import tempfile
import threading
from typing import Any, Optional
from urllib.parse import urlsplit

import structlog
from pydantic import ValidationError

from . import jdbc
from .config import Settings, bootstrap_servers, server_host_port, settings
from .redact import mask_url

log = structlog.get_logger()

FILE_NAME = "connections.json"
SSLMODES = list(jdbc.SSLMODES)               # weakest first
URL_MAX, SECRET_MAX = 2048, 1024


def _f(key: str, label: str, kind: str = "text", help: str = "", options: Optional[list[str]] = None,
       secret: bool = False, placeholder: str = "", wide: bool = False, max: int = 255) -> dict[str, Any]:
    # `options` (kind select) and `max` (longest text) are checked on the server too, see _checked().
    return {"key": key, "label": label, "kind": kind, "help": help, "options": options, "secret": secret,
            "placeholder": placeholder, "wide": wide, "max": SECRET_MAX if secret and max == 255 else max}


# One description drives the API, the validation and the form in the UI.
SERVICES: list[dict[str, Any]] = [
    {"id": "postgres", "label": "PostgreSQL", "role": "System of record. Debezium reads its change log into Kafka.",
     "enabled_key": "POSTGRES_ENABLED", "jdbc_key": "POSTGRES_JDBC_URL",
     "fields": [
         _f("POSTGRES_ENABLED", "Use PostgreSQL", "bool"),
         _f("POSTGRES_JDBC_URL", "JDBC URL", "jdbc", "Paste a JDBC URL to fill host, port, database, SSL mode and schema in one go.",
            placeholder="jdbc:postgresql://host:5432/insurance?sslmode=require", wide=True, max=URL_MAX),
         _f("POSTGRES_HOST", "Host", placeholder="postgres.confluent.svc.cluster.local"),
         _f("POSTGRES_PORT", "Port", "int"),
         _f("POSTGRES_DB", "Database", help="Created by “Create database and tables” when it does not exist."),
         _f("POSTGRES_SCHEMA", "Schema", help="Holds customers and policies. Nothing else is created."),
         _f("POSTGRES_USER", "User"),
         _f("POSTGRES_PASSWORD", "Password", "secret", secret=True),
         _f("POSTGRES_SSLMODE", "SSL mode", "select", options=SSLMODES)]},
    {"id": "kafka", "label": "Kafka", "role": "Direct producer: customers and policies as JSON or Avro.",
     "enabled_key": "KAFKA_ENABLED",
     "fields": [
         _f("KAFKA_ENABLED", "Use Kafka", "bool"),
         _f("KAFKA_FLAVOR", "Kind of cluster", "flavor", options=["auto", "kafka", "confluent_platform", "confluent_cloud"],
            help="Selects the hints and the checks. The producer is the same for all three.", wide=True),
         _f("KAFKA_BOOTSTRAP_SERVERS", "Bootstrap servers", help="host:port, several separated by commas. No scheme in front.",
            placeholder="kafka.confluent.svc.cluster.local:9071", wide=True, max=URL_MAX),
         _f("KAFKA_SECURITY_PROTOCOL", "Security protocol", "select", options=["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]),
         # Only what works with a user name and a password: the producer passes nothing else (no Kerberos keytab for GSSAPI,
         # no token endpoint for OAUTHBEARER), so those would be accepted here and fail at the first send.
         _f("KAFKA_SASL_MECHANISM", "SASL mechanism", "select", options=["", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"],
            help="Empty means PLAIN when a user name is set."),
         _f("KAFKA_SASL_USERNAME", "SASL user"),
         _f("KAFKA_SASL_PASSWORD", "SASL password", "secret", secret=True),
         _f("KAFKA_SSL_CA_LOCATION", "CA certificate file", help="Path inside the container, for example a mounted secret. "
            "Leave empty for certificates signed by a public CA.", placeholder="/etc/datagen-ca/tls.crt", wide=True, max=URL_MAX),
         _f("KAFKA_MESSAGE_FORMAT", "Message format", "select", options=["json", "avro"],
            help="Avro needs the Schema Registry below."),
         _f("KAFKA_CUSTOMER_TOPIC", "Customer topic"),
         _f("KAFKA_POLICY_TOPIC", "Policy topic")]},
    {"id": "schema_registry", "label": "Schema Registry", "role": "Stores the Avro schemas of the Kafka topics.",
     "enabled_key": "SCHEMA_REGISTRY_ENABLED",
     "fields": [
         _f("SCHEMA_REGISTRY_ENABLED", "Use Schema Registry", "bool"),
         _f("KAFKA_SCHEMA_REGISTRY_URL", "URL", placeholder="https://schemaregistry.confluent.svc.cluster.local:8081", wide=True,
            max=URL_MAX),
         _f("KAFKA_SCHEMA_REGISTRY_API_KEY", "API key / user", help="Confluent Cloud: the Schema Registry API key, not the cluster key."),
         _f("KAFKA_SCHEMA_REGISTRY_API_SECRET", "API secret / password", "secret", secret=True),
         _f("KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", "Basic auth as user:password", "secret", secret=True, wide=True,
            help="Alternative to key and secret in one value. Wins when both are set.")]},
    {"id": "oracle", "label": "Oracle", "role": "Optional relational target with English and German table sets.",
     "enabled_key": "ORACLE_ENABLED", "jdbc_key": "ORACLE_JDBC_URL",
     "fields": [
         _f("ORACLE_ENABLED", "Use Oracle", "bool"),
         _f("ORACLE_JDBC_URL", "JDBC URL", "jdbc", "Paste a thin JDBC URL to fill the connection string.",
            placeholder="jdbc:oracle:thin:@//host:1521/FREEPDB1", wide=True, max=URL_MAX),
         _f("ORACLE_CONNECTION_STRING", "Connection string", help="host:port/service", placeholder="oracle:1521/FREEPDB1", wide=True,
            max=URL_MAX),
         _f("ORACLE_USERNAME", "User"),
         _f("ORACLE_PASSWORD", "Password", "secret", secret=True),
         _f("ORACLE_SCHEMA", "Schema", help="Owner of the tables."),
         _f("ORACLE_SCHEMA_PASSWORD", "Schema password", "secret", secret=True,
            help="Only used to create the schema user when it does not exist."),
         _f("ORACLE_CUSTOMERS_TABLE", "Customers table", help="Base name, _EN and _DE are appended."),
         _f("ORACLE_POLICIES_TABLE", "Policies table", help="Base name, _EN and _DE are appended.")]},
    {"id": "connect", "label": "Kafka Connect", "role": "Runs the Debezium connector. Only read for validation.",
     "enabled_key": "CONNECT_ENABLED",
     "fields": [
         _f("CONNECT_ENABLED", "Use Kafka Connect", "bool"),
         _f("CONNECT_URL", "REST URL", placeholder="https://connect.confluent.svc.cluster.local:8083", wide=True, max=URL_MAX),
         _f("CONNECTOR_NAME", "Connector name", wide=True)]},
    {"id": "flink", "label": "Flink SQL", "role": "Confluent Manager for Apache Flink (CMF) or open source Flink. Only read for validation.",
     "enabled_key": "FLINK_ENABLED",
     "fields": [
         _f("FLINK_ENABLED", "Use Flink SQL", "bool"),
         _f("CMF_URL", "CMF URL", help="Confluent Platform (CFK on OpenShift). Wins when both are set.",
            placeholder="http://cmf-service.confluent.svc.cluster.local:80", wide=True, max=URL_MAX),
         _f("FLINK_REST_URL", "Flink REST URL", help="Open source Flink, the JobManager (the Docker stack).",
            placeholder="http://flink-jobmanager:8081", wide=True, max=URL_MAX),
         _f("CMF_ENVIRONMENT", "Environment"),
         _f("FLINK_STATEMENT_PREFIX", "Statement prefix")]},
]

# What changes in the Kafka form per kind of cluster: wording, examples, and the values a preset click fills in.
FLAVORS: dict[str, dict[str, Any]] = {
    "kafka": {
        "label": "Apache Kafka", "blurb": "Open source brokers, for example the local Docker stack. Usually PLAINTEXT, Schema Registry optional.",
        "preset": {"KAFKA_SECURITY_PROTOCOL": "PLAINTEXT", "KAFKA_SASL_MECHANISM": "", "KAFKA_SSL_CA_LOCATION": ""},
        "fields": {"KAFKA_BOOTSTRAP_SERVERS": {"placeholder": "localhost:9092"},
                   "KAFKA_SCHEMA_REGISTRY_URL": {"placeholder": "http://localhost:8081"}}},
    "confluent_platform": {
        "label": "Confluent Platform", "blurb": "Self-managed, for example CFK on OpenShift: SASL_SSL with PLAIN users and the "
                 "platform's own CA, Schema Registry over HTTPS.",
        "preset": {"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN"},
        "fields": {"KAFKA_BOOTSTRAP_SERVERS": {"placeholder": "kafka.confluent.svc.cluster.local:9071"},
                   "KAFKA_SSL_CA_LOCATION": {"placeholder": "/etc/datagen-ca/tls.crt"},
                   "KAFKA_SCHEMA_REGISTRY_URL": {"placeholder": "https://schemaregistry.confluent.svc.cluster.local:8081"}}},
    "confluent_cloud": {
        "label": "Confluent Cloud", "blurb": "Managed: one public bootstrap endpoint, always SASL_SSL with PLAIN, the cluster API key "
                 "as user and the API secret as password. Schema Registry has its own endpoint and its own API key.",
        "preset": {"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN", "KAFKA_SSL_CA_LOCATION": ""},
        "fields": {"KAFKA_BOOTSTRAP_SERVERS": {"placeholder": "pkc-xxxxx.eu-central-1.aws.confluent.cloud:9092"},
                   "KAFKA_SASL_USERNAME": {"label": "Cluster API key"},
                   "KAFKA_SASL_PASSWORD": {"label": "Cluster API secret"},
                   "KAFKA_SSL_CA_LOCATION": {"hidden": True},
                   "KAFKA_SCHEMA_REGISTRY_URL": {"placeholder": "https://psrc-xxxxx.eu-central-1.aws.confluent.cloud"},
                   "KAFKA_SCHEMA_REGISTRY_API_KEY": {"label": "Schema Registry API key"},
                   "KAFKA_SCHEMA_REGISTRY_API_SECRET": {"label": "Schema Registry API secret"}}},
}

JDBC_KEYS = {"POSTGRES_JDBC_URL", "ORACLE_JDBC_URL"}
FIELDS: dict[str, dict[str, Any]] = {f["key"]: f for s in SERVICES for f in s["fields"]}
KEYS: list[str] = [k for k in FIELDS if k not in JDBC_KEYS]
SECRETS: set[str] = {k for k, f in FIELDS.items() if f["secret"]}
PG_PARTS = ("POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB", "POSTGRES_SSLMODE", "POSTGRES_SCHEMA")
URL_KEYS = ("KAFKA_SCHEMA_REGISTRY_URL", "CONNECT_URL", "CMF_URL", "FLINK_REST_URL")      # may carry credentials: https://user:password@host


# ---- where a stored secret may go --------------------------------------------------------------------------------------------
def _one(value: Any) -> set:
    v = str(value).strip().lower() if value is not None else ""
    return {v} if v else set()


def _servers(value: Any) -> set:
    out = set()
    for entry in bootstrap_servers(value):
        try:
            host, port = server_host_port(entry)
            out.add(f"{host}:{port or 9092}")
        except ValueError:
            out.add(entry.lower())
    return out


def _url(value: Any) -> set:
    v = str(value or "").strip()
    if not v:
        return set()
    try:
        parts = urlsplit(v)
        return {(parts.scheme.lower(), parts.netloc.lower(), parts.path.rstrip("/"))}      # https -> http is a new address
    except ValueError:
        return {v}


def _sslmode_rank(value: Any) -> int:
    return SSLMODES.index(value) if value in SSLMODES else 0


def _kafka_protocol_rank(value: Any) -> int:
    v = str(value or "").upper()
    return 2 if "SASL" not in v else 1 if "SSL" in v else 0      # no SASL: the password is not sent at all; then encrypted; then clear


# Per service: `address` says where it is (setting -> the set of places it names), `transport` how well the way there is
# protected (setting -> rank, higher is better), `secrets` what is sent there, `sent` whether it is sent at all (default: yes).
GUARDS: dict[str, dict[str, Any]] = {
    "postgres": {"address": {"POSTGRES_HOST": _one, "POSTGRES_PORT": _one}, "transport": {"POSTGRES_SSLMODE": _sslmode_rank},
                 "secrets": ("POSTGRES_PASSWORD",)},
    "kafka": {"address": {"KAFKA_BOOTSTRAP_SERVERS": _servers},
              "transport": {"KAFKA_SECURITY_PROTOCOL": _kafka_protocol_rank,
                            "KAFKA_SASL_MECHANISM": lambda v: int(str(v or "").upper().startswith("SCRAM"))},        # PLAIN shows the password
              "secrets": ("KAFKA_SASL_PASSWORD",), "sent": lambda s: _kafka_protocol_rank(s.KAFKA_SECURITY_PROTOCOL) < 2},
    "schema_registry": {"address": {"KAFKA_SCHEMA_REGISTRY_URL": _url}, "transport": {},
                        "secrets": ("KAFKA_SCHEMA_REGISTRY_API_SECRET", "KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO")},
    "oracle": {"address": {"ORACLE_CONNECTION_STRING": _one}, "transport": {}, "secrets": ("ORACLE_PASSWORD", "ORACLE_SCHEMA_PASSWORD")},
}

_lock = threading.Lock()
_applied: Optional[tuple] = None        # signature of the override file that is currently copied onto `settings`
_loaded: tuple = (None, {})             # (signature, the overrides of that file that passed validation)


class ConnectionError_(ValueError):
    """A value the user can fix (shown as it is in the UI)."""


def path():
    return settings.OUTPUT_DIR / FILE_NAME


def _signature() -> Optional[tuple]:
    try:
        st = path().stat()
        return (str(path()), st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def load() -> dict[str, Any]:
    """The overrides of the file that are valid. An entry that is not (edited by hand, written by an older version) is left out
    and named in the log, one by one: a single bad value must not block the other overrides, the next save or a reset, and
    what describe() reports has to be what is active. The file itself is only rewritten by the next save or reset."""
    global _loaded
    sig = _signature()
    if sig is None:
        return {}
    if _loaded[0] == sig:
        return dict(_loaded[1])
    try:
        data = json.loads(path().read_text(encoding="utf-8"))
        data = {k: v for k, v in data.items() if k in KEYS} if isinstance(data, dict) else {}
    except (OSError, ValueError) as e:
        log.warning("connection_overrides_unreadable", file=str(path()), error=type(e).__name__)
        data = {}
    try:
        build(data)
    except ConnectionError_:
        good: dict[str, Any] = {}
        for k, v in data.items():
            try:
                build({**good, k: v})
                good[k] = v
            except ConnectionError_ as e:
                log.warning("connection_override_dropped", key=k, reason="not valid" if k in SECRETS else str(e)[:300],
                            fix="save the connection again or reset it")
        data = good
    _loaded = (sig, data)
    return dict(data)


def _write(overrides: dict[str, Any]) -> None:
    p = path()
    with contextlib.suppress(OSError):       # left behind by an older version, may be readable by others
        p.with_suffix(".json.tmp").unlink(missing_ok=True)
    if not overrides:
        p.unlink(missing_ok=True)
        return
    p.parent.mkdir(parents=True, exist_ok=True)
    # Holds passwords: mkstemp creates the file for the owner only and under a name nobody else writes to. A fixed name
    # would keep the mode of a file that is already there, and two replicas saving at once would write into the same file.
    fd, tmp = tempfile.mkstemp(dir=p.parent, prefix=f".{FILE_NAME}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(overrides, fh, indent=1)
        os.replace(tmp, p)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _readable(error: ValidationError) -> str:
    out = []
    for e in error.errors():
        loc = ".".join(str(x) for x in e["loc"]) or "settings"
        out.append(f"{loc}: {e['msg'].removeprefix('Value error, ')}" if e["loc"] else e["msg"].removeprefix("Value error, "))
    return "; ".join(out)


def _checked(key: str, value: Any) -> Any:
    """One override against the description of its field: a select only takes its options (written back the way the option is
    spelled), a text has a longest length. Numbers and names are checked by Settings."""
    f = FIELDS[key]
    if value is None:
        return None
    if f["kind"] == "select":
        match = next((o for o in f["options"] if isinstance(value, str) and o.lower() == value.strip().lower()), None)
        if match is None:
            raise ConnectionError_(f"{key} must be one of: {', '.join(o or '(empty)' for o in f['options'])}")
        return match
    if isinstance(value, str) and len(value) > f["max"]:
        raise ConnectionError_(f"{key} is too long: {len(value)} characters, at most {f['max']} are allowed")
    return value


def build(overrides: dict[str, Any]) -> Settings:
    """Environment plus overrides, validated with the same rules as a start from the environment."""
    base = Settings()
    values = {k: getattr(base, k) for k in KEYS}
    try:
        values.update({k: _checked(k, v) for k, v in overrides.items()})
        # The JDBC URLs of the environment are already split into `base`; passing None stops them from overwriting an override.
        values.update(POSTGRES_JDBC_URL=None, ORACLE_JDBC_URL=None)
        return Settings(**values)
    except ValidationError as e:
        raise ConnectionError_(_readable(e)) from None


def _masked(url: str) -> bool:
    """True when the credentials in a URL are the *** that describe() shows in place of the real ones."""
    try:
        parts = urlsplit(url)
        userinfo = parts.netloc.rpartition("@")[0]
        user, colon, password = userinfo.partition(":")
        return password == "***" or (not colon and user == "***")
    except ValueError:
        return False


def expand(values: dict[str, Any]) -> dict[str, Any]:
    """Split JDBC URLs into the classic variables and drop what is not a change (an empty secret means 'keep')."""
    out: dict[str, Any] = {}
    for key, value in values.items():
        if key in JDBC_KEYS:
            if isinstance(value, str) and len(value) > FIELDS[key]["max"]:
                raise ConnectionError_(f"{key} is too long: {len(value)} characters, at most {FIELDS[key]['max']} are allowed")
            continue
        if key not in KEYS:
            raise ConnectionError_(f"{key} cannot be changed here")
        if key in SECRETS:
            if value == "":                  # only the empty value means 'keep': spaces may be part of a password
                continue
        elif isinstance(value, str):
            value = value.strip()
            field = Settings.model_fields[key]
            if value == "" and field.default is not None and field.annotation is str:
                raise ConnectionError_(f"{key} must not be empty")
            if key in URL_KEYS and _masked(value):
                active = getattr(settings, key) or ""
                if value == mask_url(active):
                    continue                 # the form sent back what describe() showed: not a change, and *** is not the password
                raise ConnectionError_(f"{key} changed and still has *** in place of the password: type the password into the URL "
                                       "again. A stored password is never sent to a new address.")
        out[key] = _checked(key, value)
    try:
        if values.get("POSTGRES_JDBC_URL"):
            p = jdbc.parse_postgres(values["POSTGRES_JDBC_URL"])
            out.update(POSTGRES_HOST=p["host"], POSTGRES_PORT=p["port"], POSTGRES_DB=p["db"])
            for src, dst in (("sslmode", "POSTGRES_SSLMODE"), ("schema", "POSTGRES_SCHEMA"), ("user", "POSTGRES_USER"),
                             ("password", "POSTGRES_PASSWORD")):
                if p.get(src):
                    out[dst] = p[src]
            if p.get("ignored"):
                log.info("jdbc_parameters_ignored", url="POSTGRES_JDBC_URL", parameters=p["ignored"])
        if values.get("ORACLE_JDBC_URL"):
            o = jdbc.parse_oracle(values["ORACLE_JDBC_URL"])
            out["ORACLE_CONNECTION_STRING"] = o["dsn"]
            if o.get("user"):
                out["ORACLE_USERNAME"] = o["user"]
            if o.get("password"):
                out["ORACLE_PASSWORD"] = o["password"]
    except ValueError as e:
        raise ConnectionError_(str(e)) from None
    return out


def jdbc_ignored(values: Optional[dict[str, Any]]) -> list[str]:
    """Names of the parameters of a PostgreSQL JDBC URL in `values` that are not used (sslrootcert, connectTimeout, ...), for a
    note next to the result. Empty when there is no URL or it cannot be read."""
    try:
        return list(jdbc.parse_postgres((values or {}).get("POSTGRES_JDBC_URL") or "").get("ignored", []))
    except ValueError:
        return []


def _moved(guard: dict[str, Any], home: Settings, env: Settings, new: Settings) -> Optional[tuple[str, str, str]]:
    """Would `new` send a secret that is in use at `home` somewhere else, or over a less protected way? -> (kind, setting, detail).
    Taking a host or port back to what the environment says is not a move: that address comes from whoever deployed the
    application, not from the caller. The protection of the way there may never get worse."""
    for key, places in guard["address"].items():
        if not places(getattr(new, key)) <= places(getattr(home, key)) | places(getattr(env, key)):
            return "address", key, ""
    for key, rank in guard["transport"].items():
        old, now = getattr(home, key), getattr(new, key)
        if rank(now) < rank(old):
            return "transport", key, f"{old or 'PLAIN'} -> {now or 'PLAIN'}"
    return None


def _guard(new: Settings, supplied: set[str]) -> None:
    """Refuse a change that would send a stored secret to an address it is not used for. `supplied`: the secrets that came with
    the request. A secret that is carried over is either the active one or the one of the environment, and may only go where
    that one already goes."""
    env = Settings()
    for spec in SERVICES:
        guard = GUARDS.get(spec["id"])
        if not guard or not guard.get("sent", lambda s: True)(new):
            continue
        for key in guard["secrets"]:
            secret = getattr(new, key)
            if not secret or key in supplied or secret == Settings.model_fields[key].default:     # a built-in default is no secret
                continue
            moves = [_moved(guard, home, env, new) for home in (settings, env) if getattr(home, key) == secret]
            if moves and not all(moves):
                continue
            kind, setting, detail = next(filter(None, moves), ("address", next(iter(guard["address"])), ""))
            if secret != getattr(settings, key):         # the secret was taken back to the environment, the address was not
                raise ConnectionError_(f"{key} of the environment is only used with the {spec['label']} settings of the environment: "
                                       f"reset {setting} too, or enter a password. A stored password is never sent to a new address.")
            if kind == "address":
                raise ConnectionError_(f"The address of {spec['label']} changed ({setting}): enter the password again ({key}). "
                                       "A stored password is never sent to a new address.")
            raise ConnectionError_(f"The connection to {spec['label']} would be less protected ({setting}: {detail}): enter the "
                                   f"password again ({key}). A stored password is never sent over a weaker connection.")


def _merge(values: Optional[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any], Settings]:
    """`values` on top of the saved overrides -> (the changes, all overrides, the settings they give). Validated, nothing stored."""
    apply()                                  # the comparison in _guard needs `settings` to be what the file says
    try:
        changes = expand(values or {})
        merged = load() if settings.ALLOW_UI_CONNECTIONS else {}
        for k, v in changes.items():
            if v is None:
                merged.pop(k, None)
            else:
                merged[k] = v
        env = Settings()
        for spec in SERVICES:                    # a switch back to what the environment says is no change: nothing stays stored
            k = spec["enabled_key"]
            if k and k in merged and merged[k] == getattr(env, k):
                merged.pop(k)
        new = build(merged)
        _guard(new, {k for k, v in changes.items() if k in SECRETS and v})
    except ConnectionError_ as e:            # setting names and the reason, never a value of a secret
        log.warning("connection_change_rejected", keys=sorted(str(k) for k in (values or {})), reason=str(e)[:300])
        raise
    return changes, merged, new


def candidate(values: Optional[dict[str, Any]] = None) -> Settings:
    """What the settings would be with `values` on top of the saved overrides. Nothing is stored (used by 'Test connection')."""
    return _merge(values)[2]


def _copy(new: Settings) -> None:
    for k in KEYS:
        setattr(settings, k, getattr(new, k))


def apply(force: bool = False) -> None:
    """Bring `settings` in line with the override file. Cheap when nothing changed (one stat call)."""
    global _applied
    sig = _signature() if settings.ALLOW_UI_CONNECTIONS else None
    if sig == _applied and not force:
        return
    with _lock:
        try:
            overrides = load() if sig else {}
            _copy(build(overrides))
            log.info("connection_overrides_applied", keys=sorted(overrides), pod=settings.POD_NAME)
        except Exception as e:               # a broken file must not take the application down: keep what is active
            log.warning("connection_overrides_ignored", error=str(e))
        _applied = sig


def restore_environment() -> None:
    """Forget what was applied and go back to the environment (tests, and DELETE without a file)."""
    global _applied
    with _lock:
        _copy(build({}))
        _applied = None


def update(values: dict[str, Any]) -> None:
    if not settings.ALLOW_UI_CONNECTIONS:
        raise PermissionError("Connection settings are read-only in this deployment (ALLOW_UI_CONNECTIONS=false)")
    servers = values.get("KAFKA_BOOTSTRAP_SERVERS")      # only a save refuses it; the probe reports a bad address itself
    if isinstance(servers, str) and ("://" in servers or any(len(e.split()) > 1 for e in servers.split(","))):
        raise ConnectionError_("KAFKA_BOOTSTRAP_SERVERS: host:port[,host:port] only, without a scheme and without spaces")
    changes, overrides, _ = _merge(values)   # validated before anything is written
    _write(overrides)
    log.info("connection_overrides_saved", keys=sorted(k for k, v in changes.items() if v is not None),
             back_to_environment=sorted(k for k, v in changes.items() if v is None))
    apply(force=True)


def reset(service: Optional[str] = None) -> None:
    if not settings.ALLOW_UI_CONNECTIONS:
        raise PermissionError("Connection settings are read-only in this deployment (ALLOW_UI_CONNECTIONS=false)")
    overrides = load()
    before = set(overrides)
    if service is None:
        overrides = {}
    else:
        spec = next((s for s in SERVICES if s["id"] == service), None)
        if spec is None:
            raise ConnectionError_(f"unknown service {service!r}")
        for f in spec["fields"]:
            overrides.pop(f["key"], None)
    _write(overrides)
    log.info("connection_overrides_reset", service=service or "all", keys=sorted(before - set(overrides)))
    apply(force=True)


NEEDS = {"schema_registry": ("kafka",), "connect": ("kafka", "postgres"), "flink": ("kafka",)}       # see Settings.registry_url and friends
LABELS = {s["id"]: s["label"] for s in SERVICES}
ENABLED = {s["id"]: s["enabled_key"] for s in SERVICES}


def describe() -> dict[str, Any]:
    """Effective settings for the UI: value, where it comes from, and what the environment says. Secrets are never returned,
    and a password inside a URL (https://user:password@host) is shown as ***."""
    overrides = load() if settings.ALLOW_UI_CONNECTIONS else {}
    base = Settings()
    from_env = base.model_fields_set

    def source(key: str) -> str:
        return "ui" if key in overrides else "env" if key in from_env else "default"

    def shown(key: str, value: Any) -> Any:
        return mask_url(value) if key in URL_KEYS and value else value

    services = []
    for spec in SERVICES:
        fields = []
        for f in spec["fields"]:
            key, item = f["key"], dict(f)
            if key == "POSTGRES_JDBC_URL":
                item["value"] = jdbc.postgres_url(settings.POSTGRES_HOST, settings.POSTGRES_PORT, settings.POSTGRES_DB,
                                                  settings.POSTGRES_SSLMODE, settings.POSTGRES_SCHEMA)
                item["env_value"] = jdbc.postgres_url(base.POSTGRES_HOST, base.POSTGRES_PORT, base.POSTGRES_DB,
                                                      base.POSTGRES_SSLMODE, base.POSTGRES_SCHEMA)
                item["source"] = "ui" if any(k in overrides for k in PG_PARTS) else \
                    "env" if any(k in from_env for k in PG_PARTS) else "default"
            elif key == "ORACLE_JDBC_URL":
                item["value"] = jdbc.oracle_url(settings.ORACLE_CONNECTION_STRING)
                item["env_value"] = jdbc.oracle_url(base.ORACLE_CONNECTION_STRING)
                item["source"] = source("ORACLE_CONNECTION_STRING")
            elif f["secret"]:
                item.update(value=None, is_set=bool(getattr(settings, key)), env_set=bool(getattr(base, key)), source=source(key))
            else:
                item.update(value=shown(key, getattr(settings, key)), env_value=shown(key, getattr(base, key)), source=source(key))
            fields.append(item)
        keys = [f["key"] for f in spec["fields"]]
        services.append({"id": spec["id"], "label": spec["label"], "role": spec["role"], "enabled_key": spec["enabled_key"],
                         "enabled": getattr(settings, spec["enabled_key"]) if spec["enabled_key"] else None,
                         # what has to be on for this one to work, and which of those are switched off right now
                         "needs": [LABELS[d] for d in NEEDS.get(spec["id"], ())],
                         "blocked_by": [LABELS[d] for d in NEEDS.get(spec["id"], ()) if not getattr(settings, ENABLED[d])],
                         "overridden": sorted(k for k in keys if k in overrides), "fields": fields})
    return {"editable": settings.ALLOW_UI_CONNECTIONS, "overrides": len(overrides), "services": services,
            "flavors": FLAVORS, "kafka_flavor": settings.kafka_flavor, "pod": settings.POD_NAME}
