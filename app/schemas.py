"""What the Schema Registry holds: every subject of the pipeline with its versions, and what changed from one to the next."""
from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional

from . import tls
from .config import Settings, settings
from .redact import mask_url

SUBJECT_LIMIT = 12          # subjects read per call (the generator's and the pipeline's first)
VERSION_LIMIT = 8           # newest versions read per subject


def avro_type(t: Any) -> str:
    """An Avro type as one short text: "string", "null | string", "date (int)", "array<string>"."""
    if isinstance(t, str):
        return t
    if isinstance(t, list):
        return " | ".join(avro_type(x) for x in t)
    if isinstance(t, dict):
        if t.get("logicalType"):
            return f"{t['logicalType']} ({t.get('type')})"
        if t.get("type") == "array":
            return f"array<{avro_type(t.get('items'))}>"
        if t.get("type") == "map":
            return f"map<{avro_type(t.get('values'))}>"
        if t.get("type") in ("record", "enum", "fixed"):
            return f"{t['type']} {t.get('name', '')}".strip()
        return avro_type(t.get("type"))
    return str(t)


def fields_of(schema: Any) -> list[dict[str, Any]]:
    """The fields of an Avro record schema (given as dict or JSON text). Other schema kinds give an empty list."""
    try:
        doc = json.loads(schema) if isinstance(schema, str) else schema
    except ValueError:
        return []
    if not isinstance(doc, dict) or doc.get("type") != "record":
        return []
    return [{"name": f.get("name"), "type": avro_type(f.get("type")),
             "nullable": isinstance(f.get("type"), list) and "null" in f["type"], "has_default": "default" in f}
            for f in doc.get("fields", []) if isinstance(f, dict)]


def diff(old: list[dict[str, Any]], new: list[dict[str, Any]]) -> dict[str, list]:
    """What a version changed against the one before it."""
    a, b = {f["name"]: f for f in old}, {f["name"]: f for f in new}
    return {"added": [n for n in b if n not in a], "removed": [n for n in a if n not in b],
            "changed": [{"name": n, "from": a[n]["type"], "to": b[n]["type"]} for n in b if n in a and a[n]["type"] != b[n]["type"]]}


def local_schemas(cfg: Optional[Settings] = None) -> list[dict[str, Any]]:
    """The two schemas this application registers on its first Avro send."""
    from .sinks.kafka import CUSTOMER_SCHEMA, POLICY_SCHEMA
    cfg = cfg or settings
    return [{"subject": f"{topic}-value", "topic": topic, "name": f"{s['namespace']}.{s['name']}", "fields": fields_of(s)}
            for topic, s in ((cfg.KAFKA_CUSTOMER_TOPIC, CUSTOMER_SCHEMA), (cfg.KAFKA_POLICY_TOPIC, POLICY_SCHEMA))]


def versions(cfg: Optional[Settings] = None) -> dict[str, Any]:
    cfg = cfg or settings
    url = (cfg.registry_url or "").rstrip("/")
    out: dict[str, Any] = {"configured": bool(url), "url": mask_url(url), "format": cfg.kafka_message_format, "local": local_schemas(cfg),
                           "subjects": [], "total": 0, "compatibility": None, "error": None}
    if not url:
        out["why"] = cfg.why_off("registry")
        return out
    auth = tuple(cfg.schema_registry_auth.split(":", 1)) if cfg.schema_registry_auth and ":" in cfg.schema_registry_auth else None
    ca = cfg.KAFKA_SSL_CA_LOCATION
    http = tls.session(ca if ca and os.path.exists(ca) else None)

    def get(path: str):
        return http.get(url + path, timeout=6, auth=auth)

    try:
        r = get("/subjects")
        if r.status_code != 200 or not isinstance(r.json(), list):
            out["error"] = f"HTTP {r.status_code} from /subjects" if r.status_code != 200 else "The address does not answer like a Schema Registry"
            return out
        names: list[str] = r.json()
        rc = get("/config")
        out["compatibility"] = rc.json().get("compatibilityLevel") if rc.status_code == 200 else None
    except Exception as e:
        out["error"] = mask_url(f"{type(e).__name__}: {e}")[:300]
        return out

    mine = [f"{t}-value" for t in (cfg.KAFKA_CUSTOMER_TOPIC, cfg.KAFKA_POLICY_TOPIC)]
    pipeline = [f"{t}-value" for t in (cfg.CDC_CUSTOMER_TOPIC, cfg.CDC_POLICY_TOPIC, cfg.CURATED_CUSTOMER_TOPIC, cfg.CURATED_POLICY_TOPIC,
                                       cfg.GOVERNANCE_TOPIC, cfg.AGGREGATE_TOPIC, cfg.GOLD_SEGMENT_TOPIC, cfg.GOLD_MINUTE_TOPIC)]
    rank = {n: i for i, n in enumerate(mine + pipeline)}
    order = sorted(names, key=lambda n: (rank.get(n, 99), n))
    out["total"] = len(order)

    def one(subject: str) -> dict[str, Any]:
        item: dict[str, Any] = {"subject": subject, "mine": subject in mine, "pipeline": subject in pipeline, "versions": [],
                                "version_count": 0, "compatibility": None, "error": None}
        try:
            nums = get(f"/subjects/{subject}/versions").json()
            item["version_count"] = len(nums)
            c = get(f"/config/{subject}")
            item["compatibility"] = c.json().get("compatibilityLevel") if c.status_code == 200 else None     # 404: the global one applies
            prev: Optional[list] = None
            for n in nums[-VERSION_LIMIT:]:
                v = get(f"/subjects/{subject}/versions/{n}").json()
                kind = v.get("schemaType", "AVRO")
                fields = fields_of(v.get("schema", "")) if kind == "AVRO" else []
                item["versions"].append({"version": v.get("version", n), "id": v.get("id"), "type": kind, "field_count": len(fields),
                                         "fields": fields, "changes": diff(prev, fields) if prev is not None else None})
                prev = fields
        except Exception as e:
            item["error"] = mask_url(f"{type(e).__name__}: {e}")[:200]
        return item

    with ThreadPoolExecutor(max_workers=6) as pool:
        out["subjects"] = list(pool.map(one, order[:SUBJECT_LIMIT]))
    return out
