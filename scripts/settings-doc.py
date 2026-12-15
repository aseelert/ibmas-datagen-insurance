"""Write docs/snippets/settings.md: every setting of the generator as tables, one per section of .env.example.

    python scripts/settings-doc.py            # write the file
    python scripts/settings-doc.py --check    # exit 1 when the file is out of date (tests/test_settings_doc.py runs this)

Sources: the default comes from the program (app.config.Settings, or the code for the few names read directly from the
environment), the example and the explanation from .env.example. A test makes sure .env.example lists every setting, so this
table does too."""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.config import Settings  # noqa: E402

OUT = ROOT / "docs" / "snippets" / "settings.md"
# read directly from the environment, not through Settings (their default as in the code)
DIRECT = {"PORT": "8087", "LOG_FORMAT": "text", "STATE_WATCH_SECONDS": "300", "PUBLIC_URL": None, "REQUESTS_CA_BUNDLE": None,
          "SCHEMA_DEMO_SUBJECT": "insurance.demo.evolution-value"}
# settings that have no comment of their own in .env.example
TEXT = {
    "DEBUG": "`true` is the same as `LOG_LEVEL=DEBUG`",
    "POSTGRES_ENABLED": "send to PostgreSQL",
    "POSTGRES_PORT": "port of PostgreSQL",
    "POSTGRES_DB": "database",
    "POSTGRES_USER": "user the generator writes with",
    "POSTGRES_PASSWORD": "its password",
    "POSTGRES_SCHEMA": "schema of the tables `customers` and `policies`",
    "POSTGRES_CONNECT_TIMEOUT": "seconds to wait for a connection",
    "POSTGRES_ADMIN_USER": "`init-db` only: admin user",
    "POSTGRES_ADMIN_PASSWORD": "`init-db` only: its password",
    "DEBEZIUM_PASSWORD": "`init-db` only: password of a new Debezium role",
    "PUBLICATION_NAME": "`init-db` only: the publication Debezium reads",
    "SLOT_NAME": "`init-db` only: the replication slot",
    "KAFKA_ENABLED": "send to Kafka",
    "KAFKA_SASL_USERNAME": "SASL user (Confluent Cloud: the cluster API key)",
    "KAFKA_SASL_PASSWORD": "its password (Confluent Cloud: the API secret)",
    "KAFKA_CUSTOMER_TOPIC": "topic of the customers the generator sends directly",
    "KAFKA_POLICY_TOPIC": "topic of their policies",
    "KAFKA_PARTITIONS": "partitions of a topic the generator creates",
    "KAFKA_SCHEMA_REGISTRY_API_SECRET": "Confluent Cloud: the Schema Registry API secret",
    "KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_CREDENTIALS_SOURCE": "where the registry login comes from",
    "ORACLE_PASSWORD": "password of `ORACLE_USERNAME`",
    "ORACLE_SCHEMA": "schema (user) of the tables",
    "ORACLE_POLICIES_TABLE": "policies table; the generator adds `_EN` or `_DE`",
    "CMF_ENVIRONMENT": "CMF environment of the Flink statements",
    "CDC_POLICY_TOPIC": "bronze policies written by Debezium",
    "CURATED_CUSTOMER_TOPIC": "silver: customers that passed all rules",
    "CURATED_POLICY_TOPIC": "silver: each policy with its customer",
    "GOVERNANCE_TOPIC": "silver: one event per broken rule",
    "AGGREGATE_TOPIC": "gold: counts per source",
    "GOLD_SEGMENT_TOPIC": "gold: average income per segment",
    "GOLD_MINUTE_TOPIC": "gold: new customers per minute",
    "STREAM_CUSTOMERS": "new customers per round",
    "STREAM_UPDATES": "changed customers per round",
    "STREAM_INTERVAL_SECONDS": "seconds between two rounds of `stream --loop`",
    "STREAM_MALFORMED_EMAILS": "percent with an e-mail address without top-level domain",
    "STREAM_MISSING_MARITAL": "percent without marital status",
    "STREAM_OUT_OF_RANGE_AGES": "percent with an age outside 18 to 90",
}
SECRET = re.compile(r"PASSWORD|SECRET|USER_INFO")


def fmt(v) -> str:
    if v is None or v == "":
        return "*(not set)*"
    if isinstance(v, bool):
        v = str(v).lower()
    return f"`{v}`"


def clean(comment: list[str]) -> str:
    text = " ".join(c.lstrip("#").strip() for c in comment)
    text = re.sub(r"\[(local|docker|ocp)\]", lambda m: f"**{m.group(1)}**", text)   # the per-setup examples
    return text.replace("|", "\\|").replace("<", "&lt;").replace(">", "&gt;")


def build() -> str:
    fields = Settings.model_fields
    out = ["<!-- written by scripts/settings-doc.py from app/config.py and .env.example: do not edit by hand -->", ""]
    comment: list[str] = []
    section = None
    for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        head = re.match(r"^# --- (.+?) -+$", line)
        key = re.match(r"^(#?)([A-Z][A-Z0-9_]+)=(.*)$", line)
        if head:
            section = head.group(1)
            if section.startswith("Set by the platform"):
                break
            out += ["", f"### {section}", "", "| Setting | Default | What it does |", "|---|---|---|"]
            comment = []
        elif key and section:
            off, name, example = key.groups()
            f = fields.get(name)
            default = DIRECT.get(name) if f is None else f.default
            if SECRET.search(name):
                example = ""                                   # never an example password, also not a placeholder
            same = fmt(default) == fmt(example) or (example == "" and not off)
            text = clean(comment) if comment else TEXT.get(name, "")
            if not same:                                       # the example goes with the text: no narrow column of long values
                text = (text.rstrip(". ") + ". " if text else "") + f"Example: {fmt(example)}"
            out.append(f"| `{name}` | {fmt(default)} | {text} |")
            comment = []
        elif line.startswith("#") and section:
            comment.append(line)
        else:
            comment = []
    out += ["", "Set by the platform, not by you: `HOSTNAME` (pod or container name), `APP_RELEASE` and `APP_BUILT` (the image build),",
            "and on OpenShift `KUBE_API_URL`, `KUBE_NAMESPACE`, `KUBE_NAMESPACE_FILE`, `KUBE_TOKEN_FILE`, `KUBE_CA_FILE`, `CRON_NAME` and",
            "`CRON_CONFIGMAP` (the CronJob switch).", ""]
    return "\n".join(out).replace("\n\n\n", "\n\n")


if __name__ == "__main__":
    text = build()
    if "--check" in sys.argv:
        if OUT.read_text(encoding="utf-8") != text:
            print(f"{OUT.relative_to(ROOT)} is out of date: python scripts/settings-doc.py")
            sys.exit(1)
        print("up to date")
    else:
        OUT.write_text(text, encoding="utf-8")
        print(f"wrote {OUT.relative_to(ROOT)}: {text.count(chr(10) + '| `')} settings")
