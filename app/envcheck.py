"""Which environment variables the generator knows, and a check for an env file or the running environment.

The settings ignore names they do not know (pydantic `extra="ignore"`), so a typo such as KAFKA_BOOTSTRAP_SERVER is silently
dropped and the default is used. `python -m app.cli check-env [--file datagen.env]` lists such names, suggests the right one and
checks every value, before the generator or a deployment starts. At start-up the same check writes one warning per unknown name.
"""
from __future__ import annotations

import difflib
import os
import re
from pathlib import Path
from typing import Iterable

from pydantic import ValidationError

from .config import Settings

# Read with os.environ outside of Settings (name: what it does). Settings fields come from Settings.model_fields.
EXTRA = {
    "PORT": "port of the web application (default 8087)",
    "PUBLIC_URL": "the address users open, shown in the first log lines",
    "LOG_FORMAT": "text or json",
    "STATE_WATCH_SECONDS": "how often the state of every service is checked for the log (0 = only when asked)",
    "SCHEMA_DEMO_SUBJECT": "subject of the schema evolution demo, must contain 'demo'",
    "REQUESTS_CA_BUNDLE": "CA file for HTTPS calls (Connect, CMF, Flink, Schema Registry)",
    "APP_RELEASE": "set by the image build",
    "APP_BUILT": "set by the image build",
    "HOSTNAME": "pod or container name (POD_NAME)",
    "KUBE_API_URL": "OpenShift: Kubernetes API, for the CronJob switch",
    "KUBE_NAMESPACE": "OpenShift: namespace of the CronJob",
    "KUBE_NAMESPACE_FILE": "OpenShift: service account namespace file",
    "KUBE_TOKEN_FILE": "OpenShift: service account token file",
    "KUBE_CA_FILE": "OpenShift: service account CA file",
    "CRON_NAME": "OpenShift: name of the stream CronJob",
    "CRON_CONFIGMAP": "OpenShift: ConfigMap the CronJob reads",
}
# Prefixes of the generator's own names: an unknown name that starts with one of them is most likely a typo.
PREFIXES = ("KAFKA_", "POSTGRES_", "ORACLE_", "STREAM_", "FLINK_", "CMF_", "CONNECT", "SCHEMA_REGISTRY", "DEBEZIUM_",
            "CURATED_", "GOLD_", "GOVERNANCE_", "AGGREGATE_", "LOG_", "MCP_", "OPENSHIFT_", "ALLOW_UI", "REALISTIC_", "MAX_JOB",
            "PUBLICATION_", "SLOT_", "EXPLAINER_", "OUTPUT_DIR", "DATAGEN_")
# Kubernetes adds <SERVICE>_SERVICE_HOST, <SERVICE>_PORT_5432_TCP ... for every service in the namespace: not settings.
_K8S_LINK = re.compile(r"^[A-Z0-9_]+_(SERVICE_HOST|SERVICE_PORT(_[A-Z0-9_]+)?|PORT_\d+_(TCP|UDP|SCTP)(_PROTO|_PORT|_ADDR)?)$")
_LINE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$")


def known() -> dict[str, str]:
    """Every name the generator reads, with a short note."""
    names: dict[str, str] = {}
    for name, field in Settings.model_fields.items():
        env = field.validation_alias if isinstance(field.validation_alias, str) else name
        names[env] = field.description or ""
    names.update(EXTRA)
    return names


def suggest(name: str, names: Iterable[str]) -> str | None:
    hit = difflib.get_close_matches(name.upper(), list(names), n=1, cutoff=0.75)
    return hit[0] if hit else None


def read_env_file(path: str | Path) -> tuple[dict[str, str], list[str]]:
    """KEY=value lines as Docker --env-file and pydantic read them. Returns (values, problems)."""
    values: dict[str, str] = {}
    problems: list[str] = []
    for no, raw in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = _LINE.match(line)
        if not m:
            problems.append(f"line {no}: not KEY=value: {line[:60]}")
            continue
        key, value = m.group(1), m.group(2).strip()
        if key in values:
            problems.append(f"line {no}: {key} is set twice, the last value wins")
        if re.search(r"\s#", value) and not value[:1] in "\"'":
            problems.append(f"line {no}: {key} has a comment after the value; Docker keeps it as part of the value")
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key] = value
    return values, problems


def unknown(names: Iterable[str], strict: bool) -> list[tuple[str, str | None]]:
    """Names the generator does not know. strict (an env file): every one. Otherwise (the process environment, which also
    holds PATH, HOME, ...): only names that look like a generator setting."""
    allowed = known()
    out = []
    for name in sorted(set(names)):
        if name in allowed or _K8S_LINK.match(name):
            continue
        hint = suggest(name, allowed)
        # in the environment only a very close name counts as a typo (STACK_PASSWORD is not a misspelled ORACLE_PASSWORD)
        close = hint and difflib.SequenceMatcher(None, name.upper(), hint).ratio() >= 0.88
        if strict or name.startswith(PREFIXES) or close:
            out.append((name, hint))
    return out


def invalid(values: dict[str, str]) -> list[str]:
    """Values that the settings refuse (a word where a number belongs, ...)."""
    allowed = known()
    data = {k: v for k, v in values.items() if k in allowed and k not in EXTRA and v != ""}
    try:
        Settings(_env_file=None, **data)
    except ValidationError as e:
        return [f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors()]
    return []


def check(path: str | None = None) -> tuple[list[str], list[str]]:
    """(errors, notes) for an env file, or for the running environment when path is None."""
    errors: list[str] = []
    notes: list[str] = []
    if path:
        values, problems = read_env_file(path)
        errors += problems
        strict = True
    else:
        values, strict = dict(os.environ), False
    for name, hint in unknown(values, strict):
        errors.append(f"unknown setting {name}" + (f", did you mean {hint}?" if hint else " (the generator ignores it)"))
    errors += [f"invalid value {e}" for e in invalid(values)]
    used = sorted(k for k in values if k in known())
    notes.append(f"{len(used)} known settings set" + (f" in {path}" if path else " in the environment"))
    if path:
        notes.append("these are start values: what is saved on the Connections page (<OUTPUT_DIR>/connections.json) wins over "
                     "them, unless ALLOW_UI_CONNECTIONS=false")
    else:
        e, n = ui_overrides(values)
        errors += e
        notes += n
    return errors, notes


def ui_overrides(env: dict[str, str]) -> tuple[list[str], list[str]]:
    """The running generator: which settings the Connections page overrides (they win over the environment), and stored
    values that are not valid (the generator ignores them and keeps the environment value)."""
    import json
    from . import connections
    from .config import settings
    if not settings.ALLOW_UI_CONNECTIONS:
        return [], ["ALLOW_UI_CONNECTIONS=false: the environment is the only source, the Connections page is read-only"]
    f = connections.path()
    if not f.exists():
        return [], [f"no setting was changed on the Connections page ({f} does not exist): the environment is what runs"]
    try:
        raw = json.loads(f.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        return [f"{f} cannot be read ({type(e).__name__}): the generator ignores it"], []
    raw = raw if isinstance(raw, dict) else {}
    good = connections.load()
    errors = [f"value of {k} saved on the Connections page is not valid and is ignored; save it again or reset it"
              for k in sorted(raw) if k in connections.KEYS and k not in good]
    errors += [f"{f} holds {k}, which is not a connection setting" for k in sorted(raw) if k not in connections.KEYS]
    notes = []
    if good:
        replaced = sorted(k for k in good if env.get(k) not in (None, ""))
        notes.append(f"saved on the Connections page, wins over the environment: {', '.join(sorted(good))}")
        if replaced:
            notes.append(f"so these environment values are not in use: {', '.join(replaced)} (Reset on the page goes back to them)")
    return errors, notes


def warn_unknown(log) -> None:
    """At start-up: one warning per unknown generator-like name in the environment."""
    for name, hint in unknown(os.environ, strict=False):
        log.warning("unknown_setting", name=name, did_you_mean=hint, note="the generator ignores it; see .env.example")
