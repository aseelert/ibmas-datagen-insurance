"""State and control of the scheduled stream on OpenShift.

The page may pause the CronJob and change the STREAM_* values of the ConfigMap, but only where the pod's service account has the
rights (the optional Role block in openshift/datagen.yaml). Everywhere else GET /api/cron answers `available: false` with the reason
and the page shows the plain information card.
"""
import os
from typing import Any

import structlog
from fastapi import APIRouter, Body, HTTPException
from pydantic import BaseModel, ConfigDict, StrictBool
from starlette.concurrency import run_in_threadpool

from .. import kube, locales
from ..config import Settings

router = APIRouter()
log = structlog.get_logger()

# Names of the objects, as in openshift/datagen.yaml. Read on every call, so a test (or an unusual install) can change them.
def _cron_name() -> str:
    return os.environ.get("CRON_NAME") or "insurance-datagen-stream"


def _cm_name() -> str:
    return os.environ.get("CRON_CONFIGMAP") or "datagen-config"


WHEN = ("The change is in the ConfigMap now. The scheduled stream uses it from its next run, which starts within a minute. "
        "The web pods keep the values they started with until they restart, so the Generate page and 'Run one round now' still show the old ones.")
RANGES = {"STREAM_CUSTOMERS": [0, 5000], "STREAM_UPDATES": [0, 5000], "STREAM_INTERVAL_SECONDS": [1, 3600],
          "STREAM_MISSING_EMAILS": [0, 100], "STREAM_MALFORMED_EMAILS": [0, 100], "STREAM_MISSING_MARITAL": [0, 100],
          "STREAM_OUT_OF_RANGE_AGES": [0, 100]}


def _default(key: str) -> str:
    v = Settings.model_fields[key].default
    return f"{v:g}" if isinstance(v, float) else str(v)


def _canonical(s: dict[str, Any]) -> dict[str, Any]:
    """The ConfigMap as the form writes it: de_DE or en read as de and en_US, the targets in lower case and in the order of the
    form. Otherwise the page sees a change that is none, and saving another field would quietly turn a German stream English."""
    s = dict(s)
    try:
        s["STREAM_LOCALE"] = locales.canonical(str(s.get("STREAM_LOCALE") or ""))
    except ValueError:
        pass                                     # an unknown value stays visible as it is
    have = {x.strip().lower() for x in str(s.get("STREAM_SINKS") or "").split(",") if x.strip()}
    s["STREAM_SINKS"] = ",".join([x for x in ("postgres", "kafka", "oracle") if x in have] + sorted(have - {"postgres", "kafka", "oracle"}))
    return s


def _state() -> dict[str, Any]:
    ns, cron, cm = kube.namespace(), _cron_name(), _cm_name()
    out: dict[str, Any] = {"available": False, "reason": "", "namespace": ns, "cronjob": None, "settings": None, "defaulted": [],
                           "jobs": [], "can": {"suspend": False, "settings": False}, "settings_reason": "", "jobs_reason": "",
                           "names": {"cronjob": cron, "configmap": cm}, "ranges": RANGES, "keys": list(kube.SETTING_KEYS), "note": WHEN}
    ok, why = kube.available()
    if not ok:
        out["reason"] = why
        return out
    job, why = kube.read_cronjob(cron)
    if job is None:
        out["reason"] = why
        return out
    out["available"], out["cronjob"] = True, job
    live, out["settings_reason"] = kube.read_settings(cm)
    if live is not None:
        out["defaulted"] = [k for k in kube.SETTING_KEYS if k not in live]
        out["settings"] = _canonical({k: live.get(k, _default(k)) for k in kube.SETTING_KEYS})
    jobs, out["jobs_reason"] = kube.list_jobs(cron)
    out["jobs"] = jobs or []
    # Whether the changes will be allowed. An unknown answer counts as allowed: the change itself then reports what is missing.
    out["can"] = {"suspend": kube.may("patch", "batch", "cronjobs", cron) is not False,
                  "settings": live is not None and kube.may("patch", "", "configmaps", cm) is not False}
    return out


@router.get("/api/cron")
async def cron_state():
    return await run_in_threadpool(_state)


class SuspendRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    suspended: StrictBool


def _refused(reason: str) -> HTTPException:
    # An expected situation, not an error of the application: 409 with the sentence the page shows.
    return HTTPException(409, reason)


@router.post("/api/cron/suspend")
async def cron_suspend(req: SuspendRequest):
    def go():
        return kube.patch_suspend(_cron_name(), req.suspended)
    job, why = await run_in_threadpool(go)
    log.info("cron_suspend", suspended=req.suspended, ok=job is not None, cronjob=_cron_name(), error=why)
    if job is None:
        raise _refused(why)
    return {"ok": True, "cronjob": job,
            "note": ("The CronJob is paused: no new run starts. A run that is going finishes by itself." if job["suspended"]
                     else "The CronJob runs again: the next run starts at the next full minute.")}


@router.put("/api/cron/settings")
async def cron_settings(body: Any = Body(...)):
    try:
        values = kube.validate_settings(body)
        # The CronJob reads the environment, not the switches of the page: a target that is off there would fail every round.
        env = Settings()
        off = [s for s in values.get("STREAM_SINKS", "").split(",") if s and not getattr(env, f"{s.upper()}_ENABLED", False)]
        if off:
            raise ValueError(f"{', '.join(off)} is switched off in the environment ({', '.join(s.upper() + '_ENABLED' for s in off)}=false), "
                             "so the scheduled stream cannot write to it. Leave it out, or switch it on in the ConfigMap.")
    except ValueError as err:
        raise HTTPException(422, str(err))
    live, why = await run_in_threadpool(lambda: kube.patch_settings(_cm_name(), values))
    log.info("cron_settings", keys=sorted(values), ok=live is not None, configmap=_cm_name(), error=why)
    if live is None:
        raise _refused(why)
    return {"ok": True, "settings": {k: live.get(k, _default(k)) for k in kube.SETTING_KEYS}, "changed": sorted(values), "note": WHEN}
