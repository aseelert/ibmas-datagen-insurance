"""A minimal Kubernetes API client for the one thing the page may control: the scheduled stream (CronJob and ConfigMap).

It works only inside a cluster, with the token of the pod's service account, and only for the objects named by the caller.
Every function returns `(value, reason)`: the value, or None plus a plain sentence saying what is missing. Nothing raises to the
caller for an expected situation (no cluster, no right, no object, API down). The token is read on every call because the cluster
rotates it, and it is never logged.

For tests every path and the address can be set by environment: KUBE_API_URL (complete address, replaces host and port),
KUBE_TOKEN_FILE, KUBE_CA_FILE, KUBE_NAMESPACE_FILE, KUBE_NAMESPACE.
"""
import math
import os
import re
from datetime import datetime
from typing import Any, Optional

import requests
import structlog

from . import locales

log = structlog.get_logger()

SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
TIMEOUT = 5                       # seconds, for connecting and for reading
MANIFEST = "openshift/datagen.yaml"
SINK_IDS = ("postgres", "kafka", "oracle")
# What the page may change in the ConfigMap, with the range the application accepts for each value.
SETTING_KEYS = ("STREAM_CUSTOMERS", "STREAM_UPDATES", "STREAM_INTERVAL_SECONDS", "STREAM_LOCALE", "STREAM_MISSING_EMAILS",
                "STREAM_MALFORMED_EMAILS", "STREAM_MISSING_MARITAL", "STREAM_OUT_OF_RANGE_AGES", "STREAM_SINKS")
_INT_RANGE = {"STREAM_CUSTOMERS": (0, 5000), "STREAM_UPDATES": (0, 5000), "STREAM_INTERVAL_SECONDS": (1, 3600)}
_PERCENT = ("STREAM_MISSING_EMAILS", "STREAM_MALFORMED_EMAILS", "STREAM_MISSING_MARITAL", "STREAM_OUT_OF_RANGE_AGES")
LABELS = {"STREAM_CUSTOMERS": "New customers", "STREAM_UPDATES": "Updates", "STREAM_INTERVAL_SECONDS": "Seconds between rounds",
          "STREAM_LOCALE": "Language", "STREAM_MISSING_EMAILS": "Missing e-mail", "STREAM_MALFORMED_EMAILS": "Malformed e-mail",
          "STREAM_MISSING_MARITAL": "Missing marital status", "STREAM_OUT_OF_RANGE_AGES": "Age out of range", "STREAM_SINKS": "Write to"}


class _Fail(Exception):
    """Internal: carries the sentence for the caller. Never leaves this module."""
    def __init__(self, reason: str, status: int = 0):
        super().__init__(reason)
        self.reason, self.status = reason, status


# ---- where and how we talk to the cluster ------------------------------------------------------------------------------------
def _token_file() -> str:
    return os.environ.get("KUBE_TOKEN_FILE") or f"{SA_DIR}/token"


def _ca_file() -> str:
    return os.environ.get("KUBE_CA_FILE") or f"{SA_DIR}/ca.crt"


def _base_url() -> Optional[str]:
    url = os.environ.get("KUBE_API_URL")
    if url:
        return url.rstrip("/")
    host, port = os.environ.get("KUBERNETES_SERVICE_HOST"), os.environ.get("KUBERNETES_SERVICE_PORT") or "443"
    if not host:
        return None
    return f"https://[{host}]:{port}" if ":" in host else f"https://{host}:{port}"


def namespace() -> str:
    path = os.environ.get("KUBE_NAMESPACE_FILE") or f"{SA_DIR}/namespace"
    try:
        with open(path, encoding="utf-8") as fh:
            ns = fh.read().strip()
        if ns:
            return ns
    except OSError:
        pass
    return os.environ.get("KUBE_NAMESPACE") or "default"


def pod_url(pod: str | None) -> Optional[str]:
    """Address of the pod's page in the OpenShift console, or None when OPENSHIFT_CONSOLE_URL is not set (the name is then plain text)."""
    from .config import settings
    base = (settings.OPENSHIFT_CONSOLE_URL or "").strip().rstrip("/")
    if not pod or not re.match(r"^https?://[^\s/]+(/[^\s]*)?$", base):
        return None
    return f"{base}/k8s/ns/{namespace()}/pods/{pod}"


def available() -> tuple[bool, str]:
    """Is this process inside a cluster with a service account token? (Whether the rights suffice is found out on use.)"""
    if not _base_url():
        return False, "This page is not running in Kubernetes, so the scheduled stream cannot be controlled from here."
    if not os.path.isfile(_token_file()):
        return False, "This pod has no service account token (automountServiceAccountToken is off), so it cannot talk to the cluster."
    return True, ""


def _token() -> str:
    with open(_token_file(), encoding="utf-8") as fh:
        return fh.read().strip()


def _call(method: str, path: str, body: Optional[dict] = None, what: str = "the object", verb: str = "") -> Any:
    """One request; returns the decoded JSON or raises _Fail with a sentence. `what` and `verb` name the right in the sentence."""
    ok, why = available()
    if not ok:
        raise _Fail(why)
    try:
        headers = {"Authorization": "Bearer " + _token(), "Accept": "application/json"}
    except OSError:
        raise _Fail("The service account token of this pod cannot be read.")
    if method == "PATCH":
        headers["Content-Type"] = "application/merge-patch+json"
    base = _base_url()
    verify: Any = _ca_file() if base.startswith("https") and os.path.isfile(_ca_file()) else True
    try:
        r = requests.request(method, base + path, headers=headers, json=body, timeout=TIMEOUT, verify=verify)
    except requests.exceptions.SSLError:
        raise _Fail("The certificate of the Kubernetes API is not trusted by this pod.")
    except requests.exceptions.Timeout:
        raise _Fail(f"The Kubernetes API did not answer within {TIMEOUT} seconds.")
    except requests.exceptions.RequestException as err:
        raise _Fail(f"The Kubernetes API cannot be reached ({type(err).__name__}).")
    if r.status_code < 300:
        try:
            return r.json()
        except ValueError:
            raise _Fail("The Kubernetes API answered with something that is not JSON.", r.status_code)
    try:
        status = r.json()
    except ValueError:
        status = {}
    message = str(status.get("message") or "") if isinstance(status, dict) else ""
    raise _Fail(_explain(r.status_code, verb, what, message), r.status_code)


def _explain(code: int, verb: str, what: str, message: str) -> str:
    who = re.search(r'User "([^"]+)"', message)
    if code == 401:
        return "The cluster did not accept the service account token of this pod (401)."
    if code == 403:
        right = f"Missing right: {verb} {what}" if verb else f"No right for {what}"
        return f"{right}{' for ' + who.group(1) if who else ''}. The optional Role block in {MANIFEST} grants it."
    if code == 404:
        return f"{what[0].upper() + what[1:]} does not exist in namespace {namespace()}."
    if code in (409, 422):
        return f"The cluster refused the change ({code}): {message[:200] or 'no details'}"
    return f"The Kubernetes API answered {code}{': ' + message[:160] if message else ''}."


def _guard(fn):
    """Turn the internal failure into (None, reason)."""
    def run(*a, **kw):
        try:
            return fn(*a, **kw), None
        except _Fail as f:
            return None, f.reason
        except Exception as err:                                # a bug here must not become a 500 on the page
            log.warning("kube_unexpected", error=type(err).__name__)
            return None, f"Unexpected problem while talking to the cluster ({type(err).__name__})."
    run.__name__, run.__doc__ = fn.__name__, fn.__doc__
    return run


# ---- CronJob ------------------------------------------------------------------------------------------------------------------
def _cj_path(name: str) -> str:
    return f"/apis/batch/v1/namespaces/{namespace()}/cronjobs/{name}"


def _summary(cj: dict) -> dict:
    spec, st = cj.get("spec") or {}, cj.get("status") or {}
    return {"name": (cj.get("metadata") or {}).get("name"), "schedule": spec.get("schedule"), "suspended": bool(spec.get("suspend")),
            "last_schedule": st.get("lastScheduleTime"), "last_success": st.get("lastSuccessfulTime"), "active": len(st.get("active") or [])}


@_guard
def read_cronjob(name: str) -> dict:
    return _summary(_call("GET", _cj_path(name), what=f"the CronJob {name}", verb="get"))


@_guard
def patch_suspend(name: str, suspended: bool) -> dict:
    return _summary(_call("PATCH", _cj_path(name), {"spec": {"suspend": bool(suspended)}}, what=f"the CronJob {name}", verb="patch"))


# ---- ConfigMap ----------------------------------------------------------------------------------------------------------------
def _cm_path(name: str) -> str:
    return f"/api/v1/namespaces/{namespace()}/configmaps/{name}"


def _only_allowed(data: dict) -> dict:
    return {k: str(data[k]) for k in SETTING_KEYS if k in (data or {})}


@_guard
def read_settings(name: str) -> dict:
    cm = _call("GET", _cm_path(name), what=f"the ConfigMap {name}", verb="get")
    return _only_allowed(cm.get("data") or {})


@_guard
def patch_settings(name: str, values: dict) -> dict:
    """`values` must come from validate_settings(). Only these keys are sent, as a merge patch: other keys stay untouched."""
    clean = {k: v for k, v in values.items() if k in SETTING_KEYS}
    cm = _call("PATCH", _cm_path(name), {"data": clean}, what=f"the ConfigMap {name}", verb="patch")
    return _only_allowed(cm.get("data") or {})


def _whole(key: str, v: Any) -> int:
    lo, hi = _INT_RANGE[key]
    if isinstance(v, bool):
        raise ValueError(f"{LABELS[key]} must be a whole number from {lo} to {hi}.")
    try:
        f = float(v.strip() if isinstance(v, str) else v)
    except (TypeError, ValueError):
        raise ValueError(f"{LABELS[key]} must be a whole number from {lo} to {hi}.")
    if not math.isfinite(f) or f != int(f) or not lo <= f <= hi:
        raise ValueError(f"{LABELS[key]} must be a whole number from {lo} to {hi}.")
    return int(f)


def validate_settings(raw: Any) -> dict[str, str]:
    """The values for the ConfigMap, as strings, or ValueError with a sentence. Keys outside the allowlist are refused."""
    if not isinstance(raw, dict) or not raw:
        raise ValueError("Send an object with at least one setting.")
    unknown = sorted(str(k) for k in raw if k not in SETTING_KEYS)
    if unknown:
        raise ValueError("These settings cannot be changed from here: " + ", ".join(unknown) + ". Allowed: " + ", ".join(SETTING_KEYS) + ".")
    out: dict[str, str] = {}
    for key, v in raw.items():
        if key in _INT_RANGE:
            out[key] = str(_whole(key, v))
        elif key in _PERCENT:
            if isinstance(v, bool):
                raise ValueError(f"{LABELS[key]} must be a number from 0 to 100.")
            try:
                f = float(v.strip() if isinstance(v, str) else v)
            except (TypeError, ValueError):
                raise ValueError(f"{LABELS[key]} must be a number from 0 to 100.")
            if not math.isfinite(f) or not 0 <= f <= 100:
                raise ValueError(f"{LABELS[key]} must be a number from 0 to 100.")
            out[key] = f"{f:g}"
        elif key == "STREAM_LOCALE":
            out[key] = locales.canonical(v)                     # en, en_US, de and de_DE are all accepted
        else:                                                   # STREAM_SINKS
            items = [s.strip().lower() for s in v.split(",")] if isinstance(v, str) else v
            if not isinstance(items, list) or not all(isinstance(s, str) for s in items):
                raise ValueError("Write to must be a list of postgres, kafka, oracle.")
            items = [s for s in dict.fromkeys(s.strip().lower() for s in items) if s]
            bad = [s for s in items if s not in SINK_IDS]
            if bad or not items:
                raise ValueError("Write to needs at least one of postgres, kafka, oracle" + (f" (not {', '.join(bad)})." if bad else "."))
            out[key] = ",".join(items)
    return out


# ---- Jobs ---------------------------------------------------------------------------------------------------------------------
def _time(s: Optional[str]) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None
    except ValueError:
        return None


def _job(j: dict) -> dict:
    st = j.get("status") or {}
    conds = {c.get("type"): c.get("status") for c in st.get("conditions") or []}
    state = "succeeded" if conds.get("Complete") == "True" or st.get("succeeded") else \
        "failed" if conds.get("Failed") == "True" else "running" if st.get("active") else "pending"
    start, end = _time(st.get("startTime")), _time(st.get("completionTime"))
    if end is None and state == "failed":
        end = max((t for t in (_time(c.get("lastTransitionTime")) for c in st.get("conditions") or []) if t), default=None)
    reason = next((c.get("reason") for c in st.get("conditions") or [] if c.get("type") == "Failed"), None)
    return {"name": (j.get("metadata") or {}).get("name"), "state": state, "start": st.get("startTime"),
            "duration_s": round((end - start).total_seconds()) if start and end else None, "reason": reason}


@_guard
def list_jobs(cronjob: str, limit: int = 5) -> list:
    """The newest Jobs the CronJob started. Jobs are told apart by their owner, so other Jobs of the namespace never show up."""
    data = _call("GET", f"/apis/batch/v1/namespaces/{namespace()}/jobs", what="the Jobs of the namespace", verb="list")
    mine = [j for j in data.get("items") or []
            if any(o.get("kind") == "CronJob" and o.get("name") == cronjob for o in (j.get("metadata") or {}).get("ownerReferences") or [])]
    mine.sort(key=lambda j: (j.get("metadata") or {}).get("creationTimestamp") or "", reverse=True)
    return [_job(j) for j in mine[:limit]]


# ---- may this pod change things? ------------------------------------------------------------------------------------------------
def may(verb: str, group: str, resource: str, name: str) -> Optional[bool]:
    """Ask the cluster whether this service account may do it (SelfSubjectAccessReview). None when the answer is not known."""
    body = {"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview",
            "spec": {"resourceAttributes": {"namespace": namespace(), "verb": verb, "group": group, "resource": resource, "name": name}}}
    try:
        res = _call("POST", "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", body, what="access reviews", verb="create")
        return bool((res.get("status") or {}).get("allowed"))
    except Exception:
        return None
