"""Settings from environment variables (and an optional .env file). Names of the KAFKA_* and ORACLE_* variables are unchanged
from the original generator; POSTGRES_*, validation and streaming settings are new."""
import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from . import jdbc, locales

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,29}$")
ORACLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]{0,127}$")     # Oracle allows $ and # (common users: C##CDCDEMO)
PG_USER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.@$-]{0,62}$")          # only ever passed as a parameter or a quoted identifier
TOPIC_RE = re.compile(r"^[A-Za-z0-9._-]{1,249}$")


def bootstrap_servers(value: str) -> list[str]:
    return [x.strip() for x in str(value or "").split(",") if x.strip()]


def server_host_port(entry: str) -> tuple[str, Optional[int]]:
    """One bootstrap server -> (host, port). The port is None when there is none (the client then uses 9092), and raises
    ValueError when it is not a port. A scheme in front is read over here: the connection check reports it with its own text."""
    parts = urlsplit(entry if "://" in entry else "//" + entry)
    port = parts.port                        # ValueError for text and for numbers above 65535
    if port == 0:
        raise ValueError("port 0")
    return (parts.hostname or "").lower().rstrip("."), port


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", case_sensitive=True, extra="ignore")

    # --- general ---
    DEBUG: bool = False
    LOG_LEVEL: str = "INFO"                  # DEBUG, INFO, WARNING or ERROR. DEBUG=true is the same as LOG_LEVEL=DEBUG
    LOG_BUFFER_LINES: int = 600              # the newest log lines are kept in memory for the Logs view (GET /api/logs)
    OUTPUT_DIR: Path = Path("output")
    MAX_JOB_AGE_HOURS: int = 24
    POD_NAME: str = Field(default="local", validation_alias="HOSTNAME")
    OPENSHIFT_CONSOLE_URL: Optional[str] = None   # e.g. https://console-openshift-console.apps.example.org: makes the pod name a link
    ALLOWED_HOSTS: str = ""                  # extra Host names a browser may use for writing requests and MCP (comma separated)
    ALLOW_UI_CONNECTIONS: bool = True        # false: the Connections page is read-only, targets come from the environment only

    # --- Kafka (direct producer) ---
    KAFKA_ENABLED: bool = False
    KAFKA_FLAVOR: str = "auto"               # auto | kafka | confluent_platform | confluent_cloud: only drives checks and hints
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_CUSTOMER_TOPIC: str = "insurance.bronze.customers_direct"
    KAFKA_POLICY_TOPIC: str = "insurance.bronze.policies_direct"
    KAFKA_SECURITY_PROTOCOL: str = "PLAINTEXT"
    KAFKA_SASL_MECHANISM: Optional[str] = None
    KAFKA_SASL_USERNAME: Optional[str] = None
    KAFKA_SASL_PASSWORD: Optional[str] = None
    KAFKA_SSL_CA_LOCATION: Optional[str] = None
    KAFKA_SASL_CREDENTIALS_FILE: Optional[str] = None   # CFK style file with username=... / password=... lines (secret key plain.txt)
    KAFKA_MESSAGE_FORMAT: str = "auto"      # auto = avro when KAFKA_SCHEMA_REGISTRY_URL is set, otherwise json
    KAFKA_SCHEMA_REGISTRY_URL: Optional[str] = None
    SCHEMA_REGISTRY_ENABLED: bool = True    # off: the registry is not used although its URL is set (also off while Kafka is off)
    KAFKA_SCHEMA_REGISTRY_API_KEY: Optional[str] = None
    KAFKA_SCHEMA_REGISTRY_API_SECRET: Optional[str] = None
    KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO: Optional[str] = None
    KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_CREDENTIALS_SOURCE: str = "USER_INFO"
    KAFKA_AUTO_CREATE_TOPICS: bool = True
    KAFKA_PARTITIONS: int = 3
    KAFKA_REPLICATION_FACTOR: int = 3        # capped to the number of brokers when topics are created
    KAFKA_MIN_ISR: int = 2                   # capped to the replication factor
    KAFKA_CANARY_TOPIC: str = "insurance.ops.healthcheck"

    # --- PostgreSQL ---
    POSTGRES_ENABLED: bool = False
    POSTGRES_JDBC_URL: Optional[str] = None  # optional: jdbc:postgresql://host:5432/db?sslmode=..; wins over HOST/PORT/DB/SSLMODE
    POSTGRES_HOST: str = "localhost"
    POSTGRES_PORT: int = 5432
    POSTGRES_DB: str = "insurance"
    POSTGRES_USER: str = "datagen"
    POSTGRES_PASSWORD: Optional[str] = None
    POSTGRES_SCHEMA: str = "insurance"
    POSTGRES_SSLMODE: str = "prefer"
    POSTGRES_CONNECT_TIMEOUT: int = 5
    POSTGRES_ADMIN_DB: str = "postgres"      # init-db connects here first to CREATE DATABASE POSTGRES_DB
    POSTGRES_ADMIN_USER: str = "postgres"    # only used by `python -m app.cli init-db`
    POSTGRES_ADMIN_PASSWORD: Optional[str] = None
    POSTGRES_SOURCE_SYSTEM: str = "postgres"
    DEBEZIUM_ROLE: str = "debezium"
    DEBEZIUM_PASSWORD: Optional[str] = None
    PUBLICATION_NAME: str = "dbz_insurance"
    SLOT_NAME: str = "debezium_insurance"

    # --- Oracle ---
    ORACLE_ENABLED: bool = False
    ORACLE_JDBC_URL: Optional[str] = None    # optional: jdbc:oracle:thin:@//host:1521/service; wins over ORACLE_CONNECTION_STRING
    ORACLE_CONNECTION_STRING: str = "localhost:1521/FREEPDB1"     # Oracle Database Free, as in the Docker demo and the replication demo
    ORACLE_USERNAME: str = "SYSTEM"
    ORACLE_PASSWORD: str = ""          # no built-in password: set the one of your database (the demos use their stack password)
    ORACLE_SCHEMA: str = "CDCDEMO"
    ORACLE_SCHEMA_PASSWORD: Optional[str] = None
    ORACLE_CUSTOMERS_TABLE: str = "ibmas_customers"
    ORACLE_POLICIES_TABLE: str = "ibmas_policies"

    # --- end-to-end validation (Connect, Flink, topics written by Debezium and Flink) ---
    # The solution guide "Confluent Platform on OpenShift". Empty: a copy built into the image (scripts/build.sh --explainer) is
    # served at /explainer, otherwise the pages link to the hosted copy of the ibmas-confluent-openshift site.
    EXPLAINER_URL: Optional[str] = None
    CONNECT_URL: Optional[str] = None
    CONNECT_ENABLED: bool = True            # off: Debezium is not looked at (also off while Kafka or PostgreSQL is off)
    CONNECTOR_NAME: str = "cfk-connect-insurance-postgres"
    CMF_URL: Optional[str] = None           # Flink through Confluent Manager for Apache Flink (CFK on OpenShift)
    FLINK_REST_URL: Optional[str] = None    # or open source Flink: the JobManager REST API (Docker: http://flink-jobmanager:8081)
    FLINK_ENABLED: bool = True              # off: Flink is not looked at (also off while Kafka is off)
    CMF_ENVIRONMENT: str = "insurance-demo"
    FLINK_STATEMENT_PREFIX: str = "insurance-"
    CDC_CUSTOMER_TOPIC: str = "insurance.bronze.customers"
    CDC_POLICY_TOPIC: str = "insurance.bronze.policies"
    CURATED_CUSTOMER_TOPIC: str = "insurance.silver.customers"
    CURATED_POLICY_TOPIC: str = "insurance.silver.policies_enriched"
    GOVERNANCE_TOPIC: str = "insurance.silver.violations"
    AGGREGATE_TOPIC: str = "insurance.gold.customer_kpis"          # gold, one row per source system
    GOLD_SEGMENT_TOPIC: str = "insurance.gold.income_by_segment"    # gold, average income per marital status and age group
    GOLD_MINUTE_TOPIC: str = "insurance.gold.customers_per_minute"  # gold, one row per source and minute

    # --- streaming (CronJob) ---
    STREAM_SINKS: str = "postgres"           # comma separated: postgres,kafka,oracle
    STREAM_CUSTOMERS: int = 5
    STREAM_UPDATES: int = 3
    STREAM_LOCALE: str = "en_US"
    STREAM_SCHEMA_BREAKERS: float = 0.5      # percent of customers sent to Kafka with a text income ("about 50k"); the Avro schema refuses them (0 = none)
    MCP_WRITE: bool = True                   # the MCP tool run_round writes data; false = read only tools
    REALISTIC_DATA: bool = True              # age, marital status, income, premium and claims follow Census based distributions (false = flat random values)
    STREAM_INTERVAL_SECONDS: int = 10        # a CronJob fires at most once a minute: one run loops with this interval
    STREAM_DURATION_SECONDS: int = 55        # how long one CronJob run keeps looping (must be below the 60 s schedule)
    STREAM_MAX_CUSTOMERS: int = 20000        # PostgreSQL keeps at most this many customers, the oldest are deleted (0 = no limit)
    STREAM_MISSING_EMAILS: float = 5
    STREAM_MALFORMED_EMAILS: float = 2
    STREAM_MISSING_MARITAL: float = 3
    STREAM_OUT_OF_RANGE_AGES: float = 1

    @field_validator("*", mode="before")
    @classmethod
    def _empty_to_none(cls, v, info):
        # ".env" files and Kubernetes manifests often carry KEY= with no value; treat as unset for Optional fields.
        if v == "" and cls.model_fields[info.field_name].default is None:
            return None
        return v

    @field_validator("KAFKA_MESSAGE_FORMAT")
    @classmethod
    def _fmt(cls, v):
        v = v.lower()
        if v not in {"auto", "json", "avro"}:
            raise ValueError("KAFKA_MESSAGE_FORMAT must be 'auto', 'json' or 'avro'")
        return v

    @field_validator("STREAM_LOCALE")
    @classmethod
    def _locale(cls, v):
        return locales.canonical(v)                # en, en_US, de and de_DE are all accepted

    @field_validator("KAFKA_FLAVOR")
    @classmethod
    def _flavor(cls, v):
        v = v.lower().replace("-", "_")
        if v not in {"auto", "kafka", "confluent_platform", "confluent_cloud"}:
            raise ValueError("KAFKA_FLAVOR must be auto, kafka, confluent_platform or confluent_cloud")
        return v

    @field_validator("KAFKA_CUSTOMER_TOPIC", "KAFKA_POLICY_TOPIC", "KAFKA_CANARY_TOPIC", "CDC_CUSTOMER_TOPIC", "CDC_POLICY_TOPIC",
                     "CURATED_CUSTOMER_TOPIC", "CURATED_POLICY_TOPIC", "GOVERNANCE_TOPIC", "AGGREGATE_TOPIC", "GOLD_SEGMENT_TOPIC", "GOLD_MINUTE_TOPIC")
    @classmethod
    def _topic(cls, v):
        # The original check rejected dots and hyphens, which are valid Kafka topic characters (and used by this platform).
        if not TOPIC_RE.match(v):
            raise ValueError(f"invalid Kafka topic name {v!r} (letters, digits, '.', '_' and '-' only)")
        return v

    @field_validator("POSTGRES_SCHEMA", "DEBEZIUM_ROLE", "PUBLICATION_NAME", "SLOT_NAME")
    @classmethod
    def _ident(cls, v):
        if not IDENT_RE.match(v):
            raise ValueError(f"{v!r} is not a safe SQL identifier (letters, digits, '_', max 30)")
        return v.lower()                 # PostgreSQL folds an unquoted name to lower case: one spelling everywhere

    @field_validator("ORACLE_SCHEMA", "ORACLE_CUSTOMERS_TABLE", "ORACLE_POLICIES_TABLE")
    @classmethod
    def _oracle_ident(cls, v):
        # Checked on its own: a PostgreSQL rule must never reject a valid Oracle name (C##CDCDEMO, APP$DATA).
        if not ORACLE_IDENT_RE.match(v):
            raise ValueError(f"{v!r} is not a safe Oracle identifier (letters, digits, '_', '$', '#')")
        return v

    @field_validator("POSTGRES_PORT", mode="before")
    @classmethod
    def _port(cls, v):
        # Without this `true` is read as port 1, and 0 or 99999999 only fail at the first connect.
        if isinstance(v, bool) or not str(v).strip().isdigit() or not 1 <= int(v) <= 65535:
            raise ValueError("must be a whole number from 1 to 65535")
        return int(v)

    @field_validator("POSTGRES_CONNECT_TIMEOUT")
    @classmethod
    def _timeout(cls, v):
        if v < 1:                            # libpq reads 0 as "wait for ever": a dead host would hang the request
            raise ValueError("must be at least 1 second (0 means no timeout at all)")
        return v

    @field_validator("POSTGRES_USER")
    @classmethod
    def _pg_user(cls, v):
        if not PG_USER_RE.match(v):
            raise ValueError(f"{v!r} is not a valid PostgreSQL user name")
        return v

    @model_validator(mode="after")
    def _jdbc_urls(self):
        # Runs before _cross. The JDBC form is a convenience: it is split into the classic variables, which every sink reads.
        if self.POSTGRES_JDBC_URL:
            p = jdbc.parse_postgres(self.POSTGRES_JDBC_URL)
            self.POSTGRES_HOST, self.POSTGRES_PORT, self.POSTGRES_DB = p["host"], p["port"], p["db"]
            for key, attr in (("sslmode", "POSTGRES_SSLMODE"), ("user", "POSTGRES_USER"), ("password", "POSTGRES_PASSWORD")):
                if p.get(key):
                    setattr(self, attr, p[key])
            if p.get("schema"):
                if not IDENT_RE.match(p["schema"]):
                    raise ValueError(f"currentSchema {p['schema']!r} is not a safe SQL identifier")
                self.POSTGRES_SCHEMA = p["schema"]
        if self.ORACLE_JDBC_URL:
            o = jdbc.parse_oracle(self.ORACLE_JDBC_URL)
            self.ORACLE_CONNECTION_STRING = o["dsn"]
            if o.get("user"):
                self.ORACLE_USERNAME = o["user"]
            if o.get("password"):
                self.ORACLE_PASSWORD = o["password"]
        return self

    @model_validator(mode="after")
    def _sasl_file(self):
        f = self.KAFKA_SASL_CREDENTIALS_FILE
        if f and os.path.exists(f) and not (self.KAFKA_SASL_USERNAME and self.KAFKA_SASL_PASSWORD):
            try:
                with open(f, encoding="utf-8") as fh:
                    kv = {k.strip(): v.lstrip().rstrip("\r\n") for k, v in (line.split("=", 1) for line in fh if "=" in line)}
            except (OSError, UnicodeDecodeError) as e:
                raise ValueError(f"KAFKA_SASL_CREDENTIALS_FILE {f} cannot be read: {e}") from None
            # The file only fills what is missing: a user name or password that was set explicitly wins.
            self.KAFKA_SASL_USERNAME = self.KAFKA_SASL_USERNAME or kv.get("username") or None
            self.KAFKA_SASL_PASSWORD = self.KAFKA_SASL_PASSWORD or kv.get("password") or None
        return self

    @model_validator(mode="after")
    def _cross(self):
        if self.KAFKA_ENABLED:
            servers = bootstrap_servers(self.KAFKA_BOOTSTRAP_SERVERS)
            if not servers:
                raise ValueError("KAFKA_BOOTSTRAP_SERVERS must look like host:port[,host:port]")
            for entry in servers:            # the port is optional (the client uses 9092), a wrong one is not accepted
                try:
                    server_host_port(entry)
                except ValueError:
                    raise ValueError(f"KAFKA_BOOTSTRAP_SERVERS: {entry!r} has an invalid port (1 to 65535)") from None
            if self.KAFKA_MESSAGE_FORMAT == "avro" and not self.KAFKA_SCHEMA_REGISTRY_URL:
                raise ValueError("KAFKA_SCHEMA_REGISTRY_URL is required when KAFKA_MESSAGE_FORMAT=avro")
            if self.KAFKA_MESSAGE_FORMAT == "avro" and not self.SCHEMA_REGISTRY_ENABLED:
                raise ValueError("Schema Registry cannot be switched off while Kafka sends Avro (KAFKA_MESSAGE_FORMAT=avro). "
                                 "Set the message format of Kafka to json or auto first.")
        if self.ORACLE_ENABLED and ("/" not in self.ORACLE_CONNECTION_STRING):
            raise ValueError("ORACLE_CONNECTION_STRING must look like host:port/service")
        return self

    @property
    def kafka_message_format(self) -> str:
        """The format a send really uses: an explicit json or avro, or for auto: avro when a Schema Registry is set, else json."""
        f = (self.KAFKA_MESSAGE_FORMAT or "auto").lower()
        # Kafka being switched off does not change the answer: the pages still say what a send would use once it is on.
        return f if f in ("json", "avro") else ("avro" if (self.KAFKA_SCHEMA_REGISTRY_URL and self.SCHEMA_REGISTRY_ENABLED) else "json")

    def why_off(self, what: str) -> str:
        """Why Schema Registry ("registry"), Kafka Connect ("connect") or Flink ("flink") is not in use, in one sentence for the
        pages and the checks. '' when it is in use."""
        name, url, key, flag, on = {"registry": ("Schema Registry", self.KAFKA_SCHEMA_REGISTRY_URL, "KAFKA_SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_ENABLED", self.SCHEMA_REGISTRY_ENABLED),
                                    "connect": ("Kafka Connect", self.CONNECT_URL, "CONNECT_URL", "CONNECT_ENABLED", self.CONNECT_ENABLED),
                                    "flink": ("Flink", self.CMF_URL or self.FLINK_REST_URL, "CMF_URL or FLINK_REST_URL", "FLINK_ENABLED",
                                              self.FLINK_ENABLED)}[what]
        if not url:
            return f"No {name} address is set ({key})"
        if not on:
            return f"{name} is switched off ({flag}=false)"
        if not self.KAFKA_ENABLED:
            return f"{name} is off because Kafka is switched off"
        if what == "connect" and not self.POSTGRES_ENABLED:
            return f"{name} is off because PostgreSQL is switched off"
        return ""

    # The addresses the app really uses. A service that is switched off, or whose base is switched off, has none:
    # Schema Registry and Flink need Kafka, Debezium (Kafka Connect) needs Kafka and PostgreSQL.
    @property
    def registry_url(self) -> Optional[str]:
        return self.KAFKA_SCHEMA_REGISTRY_URL if (self.KAFKA_ENABLED and self.SCHEMA_REGISTRY_ENABLED) else None

    @property
    def connect_url(self) -> Optional[str]:
        return self.CONNECT_URL if (self.KAFKA_ENABLED and self.POSTGRES_ENABLED and self.CONNECT_ENABLED) else None

    @property
    def cmf_url(self) -> Optional[str]:
        return self.CMF_URL if (self.KAFKA_ENABLED and self.FLINK_ENABLED) else None

    @property
    def flink_rest_url(self) -> Optional[str]:
        """The open source Flink JobManager, only when no CMF address is set (CMF wins: it is the API of Confluent Platform)."""
        return self.FLINK_REST_URL if (self.KAFKA_ENABLED and self.FLINK_ENABLED and not self.CMF_URL) else None

    @property
    def flink_in_use(self) -> bool:
        """Flink is part of this setup: through CMF (Confluent Platform) or open source Flink (its JobManager REST API)."""
        return bool(self.cmf_url or self.flink_rest_url)

    @property
    def stream_sink_list(self) -> list[str]:
        return [s.strip().lower() for s in self.STREAM_SINKS.split(",") if s.strip()]

    @property
    def kafka_flavor(self) -> str:
        """The kind of Kafka behind the bootstrap servers. 'auto' reads it from the addresses: *.confluent.cloud is Confluent Cloud,
        a Schema Registry, Connect or CMF URL means Confluent Platform, everything else is plain Apache Kafka. The producer code is
        the same for all three; the flavour only selects which mistakes the connection check looks for."""
        if self.KAFKA_FLAVOR != "auto":
            return self.KAFKA_FLAVOR
        for entry in bootstrap_servers(self.KAFKA_BOOTSTRAP_SERVERS):
            try:                             # the end of the host name decides: kafka.confluent.cloud.internal.example is not it
                if server_host_port(entry)[0].endswith(".confluent.cloud"):
                    return "confluent_cloud"
            except ValueError:
                continue
        if self.KAFKA_SCHEMA_REGISTRY_URL or self.CONNECT_URL or self.CMF_URL:
            return "confluent_platform"
        return "kafka"

    @property
    def schema_registry_auth(self) -> Optional[str]:
        if self.KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO:
            return self.KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO
        if self.KAFKA_SCHEMA_REGISTRY_API_KEY and self.KAFKA_SCHEMA_REGISTRY_API_SECRET:
            return f"{self.KAFKA_SCHEMA_REGISTRY_API_KEY}:{self.KAFKA_SCHEMA_REGISTRY_API_SECRET}"
        return None


@lru_cache
def get_settings() -> Settings:
    s = Settings()
    s.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    return s


settings = get_settings()
