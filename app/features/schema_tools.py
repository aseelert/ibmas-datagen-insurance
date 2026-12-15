"""Schema export, registration and the schema evolution demo.

  GET  /api/schemas/export    both value schemas of the generator, ready to import into another Schema Registry
  POST /api/schemas/register  register the generator's subjects when they do not exist yet (idempotent)
  GET  /api/schemas/demo      state of the evolution demo (a separate demo subject, never a real one)
  POST /api/schemas/demo      {"step": "start" | "compatible" | "incompatible" | "reset"}

The registry is spoken to over its REST API (the same on Confluent Schema Registry, Confluent Cloud, Karapace and Apicurio's
/apis/ccompat/v7), with the address and the login of the configured Kafka / Schema Registry settings.
"""
import json
import os
import re
from pathlib import Path
from typing import Any, Literal, Optional

import requests
import structlog
from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict
from starlette.concurrency import run_in_threadpool

from .. import schemas as schema_lib
from .. import tls
from ..config import Settings, settings
from ..redact import mask_url, scrub

log = structlog.get_logger()
router = APIRouter()

CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"
DEFAULT_DEMO_SUBJECT = "insurance.demo.evolution-value"
NEW_OPTIONAL_FIELD = {"name": "LoyaltyTier", "type": ["null", "string"], "default": None}
NEW_REQUIRED_FIELD = {"name": "Segment", "type": "string"}
FILES = {"customers": "customer.avsc", "policies": "policy.avsc"}


# ---- what the generator writes ------------------------------------------------------------------------------------------------
def generator_schemas(cfg: Optional[Settings] = None) -> list[dict[str, Any]]:
    """The two value schemas of the generator, straight from the constants the Avro serializer uses."""
    from ..sinks.kafka import CUSTOMER_SCHEMA, POLICY_SCHEMA
    cfg = cfg or settings
    return [{"kind": kind, "topic": topic, "subject": f"{topic}-value", "name": f"{s['namespace']}.{s['name']}", "schema": s,
             "file": FILES[kind]}
            for kind, topic, s in (("customers", cfg.KAFKA_CUSTOMER_TOPIC, CUSTOMER_SCHEMA),
                                   ("policies", cfg.KAFKA_POLICY_TOPIC, POLICY_SCHEMA))]


def avsc_text(schema: dict[str, Any]) -> str:
    """The .avsc file content: pretty JSON, one trailing newline. The files in schemas/ are exactly this."""
    return json.dumps(schema, indent=2, ensure_ascii=False) + "\n"


def schema_text(schema: dict[str, Any]) -> str:
    """The schema as the Avro serializer sends it to the registry."""
    return json.dumps(schema)


def request_body(schema: dict[str, Any]) -> dict[str, str]:
    return {"schemaType": "AVRO", "schema": schema_text(schema)}


def registry_address(cfg: Settings) -> str:
    url = (cfg.registry_url or "").strip().rstrip("/")
    return mask_url(url) if url else "http://localhost:8081"


def curl_command(subject: str, schema: dict[str, Any], cfg: Optional[Settings] = None) -> str:
    """A curl command that registers the schema under the subject. Credentials are placeholders, never the configured ones."""
    cfg = cfg or settings
    body = json.dumps(request_body(schema)).replace("'", "'\\''")
    login = ' \\\n  -u "<API_KEY>:<API_SECRET>"' if cfg.schema_registry_auth else ""
    return (f'curl -X POST "{registry_address(cfg)}/subjects/{subject}/versions"{login} \\\n'
            f'  -H "Content-Type: {CONTENT_TYPE}" \\\n  -d \'{body}\'')


def export(cfg: Optional[Settings] = None) -> dict[str, Any]:
    cfg = cfg or settings
    items = []
    for g in generator_schemas(cfg):
        items.append({"subject": g["subject"], "topic": g["topic"], "name": g["name"], "file": g["file"], "schema": g["schema"],
                      "fields": schema_lib.fields_of(g["schema"]), "avsc": avsc_text(g["schema"]), "body": request_body(g["schema"]),
                      "curl": curl_command(g["subject"], g["schema"], cfg)})
    return {"registry": registry_address(cfg), "configured": bool(cfg.registry_url), "schemas": items}


def write_avsc_files(directory: str | Path, cfg: Optional[Settings] = None) -> list[Path]:
    out = Path(directory)
    out.mkdir(parents=True, exist_ok=True)
    paths = []
    for g in generator_schemas(cfg):
        p = out / g["file"]
        p.write_text(avsc_text(g["schema"]), encoding="utf-8")
        paths.append(p)
    return paths


# ---- the registry over REST ---------------------------------------------------------------------------------------------------
class RegistryError(Exception):
    """The registry answered with an error. `message` is its own text."""

    def __init__(self, status: int, code: Optional[int], message: str):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


class Registry:
    def __init__(self, cfg: Optional[Settings] = None):
        cfg = cfg or settings
        self.url = (cfg.registry_url or "").strip().rstrip("/")
        auth = cfg.schema_registry_auth
        self.auth = tuple(auth.split(":", 1)) if auth and ":" in auth else None
        ca = cfg.KAFKA_SSL_CA_LOCATION
        self.http = tls.session(ca if ca and os.path.exists(ca) else None)

    def call(self, method: str, path: str, body: Any = None, params: Optional[dict] = None, ok: tuple = (200,)) -> Any:
        r = self.http.request(method, self.url + path, json=body, params=params, auth=self.auth, timeout=8,
                              headers={"Content-Type": CONTENT_TYPE, "Accept": CONTENT_TYPE})
        try:
            data = r.json()
        except ValueError:
            data = None
        if r.status_code not in ok:
            msg = data.get("message") if isinstance(data, dict) else None
            code = data.get("error_code") if isinstance(data, dict) else None
            raise RegistryError(r.status_code, code, scrub(msg or r.text[:300] or f"HTTP {r.status_code}"))
        return data

    # reads
    def subjects(self) -> list[str]:
        return self.call("GET", "/subjects")

    def version_numbers(self, subject: str) -> list[int]:
        """The versions of a subject; an empty list when the subject does not exist."""
        try:
            return self.call("GET", f"/subjects/{subject}/versions")
        except RegistryError as e:
            if e.status == 404:
                return []
            raise

    def version(self, subject: str, version: Any = "latest") -> dict[str, Any]:
        return self.call("GET", f"/subjects/{subject}/versions/{version}")

    def lookup(self, subject: str, schema: str) -> Optional[dict[str, Any]]:
        """The version of the subject that holds exactly this schema, or None."""
        try:
            return self.call("POST", f"/subjects/{subject}", {"schemaType": "AVRO", "schema": schema})
        except RegistryError as e:
            if e.status == 404:
                return None
            raise

    def compatibility(self, subject: Optional[str] = None) -> Optional[str]:
        try:
            return self.call("GET", f"/config/{subject}" if subject else "/config").get("compatibilityLevel")
        except RegistryError as e:
            if e.status == 404:
                return None
            raise

    def mode(self) -> Optional[str]:
        try:
            return self.call("GET", "/mode").get("mode")
        except RegistryError:
            return None

    # writes
    def register(self, subject: str, schema: str) -> dict[str, Any]:
        return self.call("POST", f"/subjects/{subject}/versions", {"schemaType": "AVRO", "schema": schema})

    def test_compatibility(self, subject: str, schema: str) -> dict[str, Any]:
        """Is the schema compatible with the latest version? Nothing is stored. verbose=true gives the reasons."""
        return self.call("POST", f"/compatibility/subjects/{subject}/versions/latest", {"schemaType": "AVRO", "schema": schema},
                         params={"verbose": "true"})

    def set_compatibility(self, subject: str, level: str) -> None:
        self.call("PUT", f"/config/{subject}", {"compatibility": level})

    def delete_config(self, subject: str) -> None:
        self.call("DELETE", f"/config/{subject}", ok=(200, 404))

    def delete_subject(self, subject: str, permanent: bool = False) -> None:
        self.call("DELETE", f"/subjects/{subject}", params={"permanent": "true"} if permanent else None)


def make_registry(cfg: Optional[Settings] = None) -> Registry:
    return Registry(cfg)


def _unavailable(cfg: Settings) -> Optional[dict[str, Any]]:
    if not (cfg.registry_url or "").strip():
        return {"configured": False, "ok": False, "outcome": "unconfigured",
                "message": cfg.why_off("registry") + ". Change it on the page Connections (card Schema Registry) or in the environment."}
    return None


def _trouble(e: Exception, cfg: Settings) -> dict[str, Any]:
    """An answer for a registry that cannot be reached or that answers with an error nobody expected."""
    url = mask_url(cfg.registry_url or "")
    if isinstance(e, RegistryError):
        text = f"The Schema Registry at {url} answered HTTP {e.status}: {e.message}"
    else:
        why = getattr(e.args[0], "reason", e) if e.args else e              # requests wraps the cause in "Max retries exceeded ..."
        text = f"The Schema Registry at {url} is not reachable: {scrub(why)[:300]}"
    log.warning("schema_registry_trouble", url=url, error=type(e).__name__)
    return {"configured": True, "ok": False, "outcome": "unreachable", "message": text}


# ---- register what is missing -------------------------------------------------------------------------------------------------
def register_missing(cfg: Optional[Settings] = None, reg: Optional[Registry] = None) -> dict[str, Any]:
    """Register the generator's subjects that the registry does not have. A subject that exists is never changed, even when its
    latest schema differs (it is reported). Running it twice changes nothing the second time."""
    cfg = cfg or settings
    blocked = _unavailable(cfg)
    if blocked:
        return {**blocked, "registry": None, "results": []}
    results: list[dict[str, Any]] = []
    try:
        reg = reg or make_registry(cfg)
        reg.subjects()                                  # one look first: an unreachable registry is one answer, not one per subject
        for g in generator_schemas(cfg):
            text = schema_text(g["schema"])
            r: dict[str, Any] = {"subject": g["subject"], "topic": g["topic"], "status": "failed", "id": None, "version": None,
                                 "matches": None, "message": ""}
            try:
                if reg.version_numbers(g["subject"]):
                    hit = reg.lookup(g["subject"], text)
                    if hit:
                        r.update(status="existed", id=hit.get("id"), version=hit.get("version"), matches=True,
                                 message="Exists with this schema. Nothing changed.")
                    else:
                        latest = reg.version(g["subject"])
                        r.update(status="existed", id=latest.get("id"), version=latest.get("version"), matches=False,
                                 message="Exists, but the latest version is not this schema. Nothing changed.")
                else:
                    done = reg.register(g["subject"], text)
                    v = reg.lookup(g["subject"], text) or {}
                    r.update(status="registered", id=done.get("id"), version=v.get("version", 1), matches=True,
                             message=f"Registered as version {v.get('version', 1)} with schema id {done.get('id')}.")
            except RegistryError as e:
                r["message"] = f"The registry refused: {e.message}"
            except requests.RequestException as e:
                r["message"] = _trouble(e, cfg)["message"]
            results.append(r)
            log.info("schema_register", subject=r["subject"], status=r["status"], id=r["id"], version=r["version"])
    except (RegistryError, requests.RequestException) as e:
        return {**_trouble(e, cfg), "registry": mask_url(cfg.registry_url or ""), "results": []}
    n = sum(1 for r in results if r["status"] == "registered")
    bad = [r for r in results if r["status"] == "failed"]
    if bad:
        msg = f"{len(bad)} of {len(results)} subjects could not be registered: {bad[0]['message']}"
    elif n:
        msg = f"Registered {n} of {len(results)} subjects. The others existed."
    else:
        msg = "Both subjects exist already. Nothing was registered."
    return {"configured": True, "ok": not bad, "outcome": "failed" if bad else ("registered" if n else "existed"), "message": msg,
            "registry": mask_url(cfg.registry_url or ""), "results": results}


# ---- the schema evolution demo ------------------------------------------------------------------------------------------------
def demo_subject(cfg: Optional[Settings] = None) -> str:
    return (os.environ.get("SCHEMA_DEMO_SUBJECT") or DEFAULT_DEMO_SUBJECT).strip()


def real_subjects(cfg: Settings) -> set[str]:
    topics = (cfg.KAFKA_CUSTOMER_TOPIC, cfg.KAFKA_POLICY_TOPIC, cfg.CDC_CUSTOMER_TOPIC, cfg.CDC_POLICY_TOPIC, cfg.CURATED_CUSTOMER_TOPIC,
              cfg.CURATED_POLICY_TOPIC, cfg.GOVERNANCE_TOPIC, cfg.AGGREGATE_TOPIC, cfg.GOLD_SEGMENT_TOPIC, cfg.GOLD_MINUTE_TOPIC)
    return {f"{t}-value" for t in topics if t}


def demo_blocked(subject: str, cfg: Settings) -> Optional[str]:
    """Why this subject must not be used by the demo, or None. The demo deletes its subject: it only runs on a name that says demo."""
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,200}", subject):
        return f"The demo subject name {subject!r} is not a plain subject name (letters, digits, . _ -)."
    if subject in real_subjects(cfg):
        return f"{subject} is a subject of the pipeline. The demo never touches it. Set SCHEMA_DEMO_SUBJECT to another name."
    if "demo" not in subject.lower():
        return f"The demo deletes its subject on reset, so the name must contain \"demo\". {subject} does not. Set SCHEMA_DEMO_SUBJECT."
    return None


def _fields(schema_json: str) -> list[dict[str, Any]]:
    return schema_lib.fields_of(schema_json)


def _reason(text: str) -> str:
    """One reason of the registry in one line. Newer registries answer `{errorType:'X', description:'...', additionalInfo:'...'}`,
    older ones `Incompatibility{type:X, location:..., message:..., reader:{...}, writer:{...}}`; the full schemas they append are cut."""
    m = re.match(r"\{errorType:'(?P<t>[^']*)', description:'(?P<d>.*)', additionalInfo:'(?P<i>.*)'\}$", text, flags=re.S)
    if m:
        return f"{m['t']}: {m['d']}" + (f" ({m['i']})" if m["i"] else "")
    return re.sub(r",?\s*(reader|writer):\{.*", "", text, flags=re.S).strip().rstrip(",}") or text


def _reasons(check: dict[str, Any]) -> list[str]:
    """The registry's own reasons for a refusal. The bookkeeping entries it adds (old schema, version) are not reasons."""
    keep = [m for m in check.get("messages") or [] if isinstance(m, str) and not re.match(r"\{(oldSchema|oldSchemaVersion|validateFields)\b", m)]
    return [_reason(m) for m in keep]


def demo_state(cfg: Optional[Settings] = None, reg: Optional[Registry] = None) -> dict[str, Any]:
    cfg = cfg or settings
    subject = demo_subject(cfg)
    out: dict[str, Any] = {"subject": subject, "configured": True, "reachable": True, "error": None, "blocked": demo_blocked(subject, cfg),
                           "exists": False, "versions": [], "compatibility": None, "compatibility_source": None, "mode": None,
                           "next": None, "steps": {}, "registry": mask_url(cfg.registry_url or "")}
    unconfigured = _unavailable(cfg)
    if unconfigured:
        out.update(configured=False, error=unconfigured["message"])
    elif not out["blocked"]:
        try:
            reg = reg or make_registry(cfg)
            nums = reg.version_numbers(subject)
            prev: Optional[list] = None
            for n in nums[-8:]:
                v = reg.version(subject, n)
                fields = _fields(v.get("schema", ""))
                out["versions"].append({"version": v.get("version", n), "id": v.get("id"), "field_count": len(fields), "fields": fields,
                                        "changes": schema_lib.diff(prev, fields) if prev is not None else None})
                prev = fields
            out["exists"] = bool(nums)
            own = reg.compatibility(subject) if nums else None
            out["compatibility"], out["compatibility_source"] = (own, "subject") if own else (reg.compatibility(), "registry")
            out["mode"] = reg.mode()
        except (RegistryError, requests.RequestException) as e:
            out.update(reachable=False, error=_trouble(e, cfg)["message"])
    names = {f["name"] for f in (out["versions"][-1]["fields"] if out["versions"] else [])}
    has_v1, has_tier = bool(out["versions"]), NEW_OPTIONAL_FIELD["name"] in names
    ready = out["configured"] and out["reachable"] and not out["blocked"]
    out["steps"] = {"start": ready and not has_v1, "compatible": ready and has_v1 and not has_tier, "incompatible": ready and has_v1,
                    "reset": ready and has_v1}
    out["next"] = None if not ready else "start" if not has_v1 else "compatible" if not has_tier else "incompatible"
    return out


def _with_field(schema: dict[str, Any], field: dict[str, Any]) -> dict[str, Any]:
    return {**schema, "fields": [*schema["fields"], field]}


def _retyped(schema: dict[str, Any], name: str, new_type: Any) -> dict[str, Any]:
    return {**schema, "fields": [{**f, "type": new_type} if f["name"] == name else f for f in schema["fields"]]}


def _answer(step: str, state: dict[str, Any], ok: bool, outcome: str, message: str, **more: Any) -> dict[str, Any]:
    return {"step": step, "ok": ok, "outcome": outcome, "message": message, "subject": state["subject"], "state": state, **more}


def demo_step(step: str, cfg: Optional[Settings] = None, reg: Optional[Registry] = None) -> dict[str, Any]:
    """One step of the demo. Only the demo subject is read or written. The answer carries the new state of the demo."""
    cfg = cfg or settings
    subject = demo_subject(cfg)
    state = demo_state(cfg, reg)
    if not state["configured"]:
        return _answer(step, state, False, "unconfigured", state["error"])
    if state["blocked"]:
        return _answer(step, state, False, "blocked", state["blocked"])
    if not state["reachable"]:
        return _answer(step, state, False, "unreachable", state["error"])
    reg = reg or make_registry(cfg)
    try:
        res = {"start": _demo_start, "compatible": _demo_compatible, "incompatible": _demo_incompatible, "reset": _demo_reset}[step](
            subject, state, reg, cfg)
    except RegistryError as e:
        res = _answer(step, state, False, "refused", f"The registry refused: {e.message}")
    except requests.RequestException as e:
        res = _answer(step, state, False, "unreachable", _trouble(e, cfg)["message"])
    try:
        res["state"] = demo_state(cfg, reg)             # what the demo subject looks like now
    except Exception:                                   # the answer of the step itself is still true
        pass
    log.info("schema_demo_step", step=step, subject=subject, outcome=res["outcome"], ok=res["ok"])
    return res


def _demo_start(subject: str, state: dict[str, Any], reg: Registry, cfg: Settings) -> dict[str, Any]:
    from ..sinks.kafka import CUSTOMER_SCHEMA
    if state["exists"]:
        v = state["versions"][-1]
        return _answer("start", state, True, "already", f"The demo subject already has version {v['version']}. Reset it to start again.")
    note = ""
    try:                                                # a rule on the demo subject only, so the demo does not depend on the global one
        reg.set_compatibility(subject, "BACKWARD")
    except RegistryError as e:
        note = f" The compatibility rule BACKWARD could not be set on the demo subject ({e.message}); the registry's own setting applies."
    done = reg.register(subject, schema_text(CUSTOMER_SCHEMA))
    v = reg.version(subject)
    return _answer("start", state, True, "registered", f"Registered the customer schema as version {v.get('version', 1)} "
                   f"(schema id {done.get('id')}) under {subject}.{note}", id=done.get("id"), version=v.get("version", 1))


def _demo_compatible(subject: str, state: dict[str, Any], reg: Registry, cfg: Settings) -> dict[str, Any]:
    if not state["exists"]:
        return _answer("compatible", state, False, "needs_start", "Start first: there is no version 1 to change.")
    latest = reg.version(subject)
    schema = json.loads(latest["schema"])
    old = _fields(latest["schema"])
    if NEW_OPTIONAL_FIELD["name"] in {f["name"] for f in old}:
        return _answer("compatible", state, True, "already", f"Version {latest.get('version')} already has {NEW_OPTIONAL_FIELD['name']}.")
    new = _with_field(schema, NEW_OPTIONAL_FIELD)
    check = reg.test_compatibility(subject, schema_text(new))
    if not check.get("is_compatible"):
        why = "; ".join(_reasons(check))
        return _answer("compatible", state, False, "refused", f"The registry does not accept it: {why or 'no reason given'}")
    done = reg.register(subject, schema_text(new))
    v = reg.version(subject)
    return _answer("compatible", state, True, "registered", f"Accepted and registered as version {v.get('version')} (schema id {done.get('id')}). "
                   f"{NEW_OPTIONAL_FIELD['name']} is optional and has the default null.", id=done.get("id"), version=v.get("version"),
                   diff=schema_lib.diff(old, _fields(schema_text(new))), fields=_fields(schema_text(new)))


def _demo_incompatible(subject: str, state: dict[str, Any], reg: Registry, cfg: Settings) -> dict[str, Any]:
    if not state["exists"]:
        return _answer("incompatible", state, False, "needs_start", "Start first: there is no version to compare with.")
    latest = reg.version(subject)
    schema = json.loads(latest["schema"])
    old = _fields(latest["schema"])
    tries = [("The type of CustID changes from int to string", _retyped(schema, "CustID", "string")),
             (f"A new required field {NEW_REQUIRED_FIELD['name']} without a default", _with_field(schema, NEW_REQUIRED_FIELD))]
    attempts = []
    for title, candidate in tries:
        text = schema_text(candidate)
        check = reg.test_compatibility(subject, text)
        fields = _fields(text)
        attempts.append({"change": title, "compatible": bool(check.get("is_compatible")),
                         "messages": _reasons(check), "diff": schema_lib.diff(old, fields),
                         "fields": fields})
    refused = [a for a in attempts if not a["compatible"]]
    level = state.get("compatibility") or "not readable"
    if len(refused) == len(attempts):
        msg = (f"The registry refused both changes (compatibility {level}). Nothing was stored: the demo only asked the registry to "
               "check them, it did not register them.")
        return _answer("incompatible", state, True, "refused", msg, attempts=attempts, version=latest.get("version"))
    msg = (f"The registry would accept a change that breaks readers, because the compatibility of this subject is {level}. "
           "Nothing was stored: the demo only asked the registry to check. Set BACKWARD on the subject to see the refusal.")
    return _answer("incompatible", state, True, "not_refused", msg, attempts=attempts, version=latest.get("version"))


def _demo_reset(subject: str, state: dict[str, Any], reg: Registry, cfg: Settings) -> dict[str, Any]:
    if not state["exists"]:
        return _answer("reset", state, True, "nothing", "Nothing to reset: the demo subject does not exist.")
    n = len(state["versions"])
    try:
        reg.delete_config(subject)                      # its own compatibility rule goes with it
    except RegistryError:
        pass
    reg.delete_subject(subject)                         # soft delete: the versions are hidden
    reg.delete_subject(subject, permanent=True)         # permanent delete: they are gone, the name can start at version 1 again
    return _answer("reset", state, True, "removed", f"Deleted the demo subject {subject} with its {n} version{'s' if n != 1 else ''} "
                   "(first soft, then permanent). Nothing else was touched.")


# ---- endpoints ----------------------------------------------------------------------------------------------------------------
class DemoStep(BaseModel):
    model_config = ConfigDict(extra="forbid")

    step: Literal["start", "compatible", "incompatible", "reset"]


@router.get("/api/schemas/export")
async def get_export():
    """Both value schemas of the generator for another Schema Registry: the schema, the .avsc text, the request body and a curl command."""
    return export()


@router.post("/api/schemas/register")
async def post_register():
    """Register the generator's subjects that the Schema Registry does not hold yet. Idempotent. Answers 200 also when the registry
    is not set or not reachable: `ok` and `message` say what is true."""
    return await run_in_threadpool(register_missing)


@router.get("/api/schemas/demo")
async def get_demo():
    return await run_in_threadpool(demo_state)


@router.post("/api/schemas/demo")
async def post_demo(body: DemoStep):
    return await run_in_threadpool(demo_step, body.step)
