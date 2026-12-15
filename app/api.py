import asyncio
import os
import platform
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Literal, Optional

import structlog
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exception_handlers import http_exception_handler, request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException
from structlog.contextvars import bind_contextvars, clear_contextvars

from .age_rule import out_of_range_sql
from . import connections, kube, locales, logs, pg_admin, probe, schemas, service, validation
from .config import settings
from .hosts import host_allowed
from .redact import mask_url, scrub
from .features import analytics as f_analytics, cron as f_cron, history as f_history, pipeline as f_pipeline, schema_tools as f_schema_tools, mcp as f_mcp
from .sinks.postgres import CUSTOMER_COLUMNS as CUSTOMER_COLS, POLICY_COLUMNS as POLICY_COLS, PostgresSink, connect as pg_connect

logs.setup()
log = structlog.get_logger()
BASE = Path(__file__).parent
app = FastAPI(title="Insurance Bublex API", version="2.0.2",
              description="Generates insurance customers and policies with controlled quality issues for PostgreSQL, Kafka and Oracle, "
                          "and validates the pipeline PostgreSQL -> Debezium -> Kafka -> Flink SQL.",
              docs_url="/swagger", redoc_url=None)
templates = Jinja2Templates(directory=str(BASE / "templates"))


# The hosted solution guide (site of ibmas-confluent-openshift), used when neither EXPLAINER_URL nor a bundled copy exists.
DEFAULT_EXPLAINER_URL = "https://aseelert.github.io/ibmas-confluent-openshift/explainer.html"


def explainer_file() -> Optional[Path]:
    """The solution guide as one HTML file, when a copy was put into app/static/ before the image build (scripts/build.sh
    --explainer FILE)."""
    for p in (BASE / "static" / "explainer.html",):
        if p.is_file():
            return p
    return None


def explainer_link() -> str:
    """Where the pages link to for "how Kafka, Debezium, Schema Registry and Flink work": '' when there is no guide to link to."""
    return (settings.EXPLAINER_URL or "").strip() or ("/explainer" if explainer_file() else DEFAULT_EXPLAINER_URL)


templates.env.globals["explainer"] = explainer_link
# A new image must not be served with the script and stylesheet a browser cached from the old one: the URL carries their change time.
templates.env.globals["asset_v"] = int(max(f.stat().st_mtime for f in (BASE / "static").iterdir() if f.is_file()))
app.mount("/static", StaticFiles(directory=str(BASE / "static")), name="static")
for _feature in (f_schema_tools, f_pipeline, f_history, f_cron, f_analytics, f_mcp):
    app.include_router(_feature.router)


@app.middleware("http")
async def use_current_connections(request: Request, call_next):
    # Connection overrides are stored in a file on the shared volume. One stat call per request keeps every replica on the
    # targets that were saved last, whichever replica saved them.
    if not request.url.path.startswith("/static"):
        connections.apply()
    return await call_next(request)


QUIET_PATHS = ("/static", "/healthz", "/readyz", "/api/logs", "/favicon")
WRITING = ("POST", "PUT", "PATCH", "DELETE")


@app.middleware("http")
async def same_site_writes_only(request: Request, call_next):
    """The app has no login, so a page of another site open in the same browser must not be able to start a round, create a
    database or change a setting. A browser names the page a request comes from (Origin): when that is not this host, a
    writing request is refused. The Host name must also be a known one (hosts.py), because after DNS rebinding Origin
    and Host are both the attacker's name. curl, scripts and the CLI send no Origin and are not affected. /mcp has its own guard."""
    origin = request.headers.get("origin")
    if request.method in WRITING and origin and not request.url.path.startswith("/mcp"):
        asked = origin.split("://", 1)[-1].split("/")[0].lower()
        mine = {h.strip().lower() for h in (request.headers.get("host", ""), request.headers.get("x-forwarded-host", "")) if h.strip()}
        # A proxy may rewrite Host; the browser's own word that the request comes from this very page counts too (a page
        # cannot set Sec-Fetch-Site).
        if not host_allowed(request.headers.get("host", "")):
            # DNS rebinding: Origin and Host are the same attacker name, so the name itself must be one we know.
            request.state.refusal = f"writing request for an unknown host name ({request.headers.get('host', '')[:80]})"
            log.warning("request_refused_unknown_host", method=request.method, path=request.url.path, host=request.headers.get("host", "")[:120])
            return JSONResponse({"detail": "This host name is not allowed. Add it to ALLOWED_HOSTS."}, status_code=403)
        if asked not in mine and request.headers.get("sec-fetch-site", "").lower() != "same-origin":
            request.state.refusal = f"writing request from another site ({origin[:80]})"
            log.warning("request_refused_other_site", method=request.method, path=request.url.path, origin=origin[:120])
            return JSONResponse({"detail": "This request comes from another site and was refused."}, status_code=403)
    return await call_next(request)


@app.middleware("http")
async def request_log(request: Request, call_next):
    """One line per request, with an id that every other line of that request carries and that the answer returns
    (header X-Request-ID). An error the code did not expect is logged with its traceback and answered with that id."""
    rid = (request.headers.get("x-request-id") or uuid.uuid4().hex[:8])[:32]
    clear_contextvars()
    bind_contextvars(rid=rid)
    path, t0 = request.url.path, time.perf_counter()
    try:
        response = await call_next(request)
    except Exception as e:
        log.exception("request_crashed", method=request.method, path=path, ms=round((time.perf_counter() - t0) * 1000),
                      error=f"{type(e).__name__}: {e}"[:300])
        return JSONResponse({"detail": f"Internal error ({type(e).__name__}). The log has the details under request {rid}.",
                             "request_id": rid}, status_code=500, headers={"X-Request-ID": rid})
    ms = round((time.perf_counter() - t0) * 1000)
    quiet = path.startswith(QUIET_PATHS)
    # A request that worked is not news: the action behind it has its own line (generation, send, round, validation, saved
    # settings). At INFO the console therefore shows refusals and errors only; LOG_LEVEL=DEBUG shows every request.
    say = log.error if response.status_code >= 500 else log.warning if response.status_code >= 400 and not quiet else log.debug
    if not (quiet and response.status_code < 400):       # the page's own polling must not fill the log, at any level
        say("request", method=request.method, path=path, status=response.status_code, ms=ms,
            **({"detail": request.state.refusal} if hasattr(request.state, "refusal") else {}))
    response.headers["X-Request-ID"] = rid
    return response


@app.exception_handler(StarletteHTTPException)
async def log_http_error(request: Request, exc: StarletteHTTPException):
    # The reason for a refusal belongs in the log, not only in the browser of whoever got it.
    request.state.refusal = str(exc.detail)[:500]          # picked up by the request line
    return await http_exception_handler(request, exc)


@app.exception_handler(RequestValidationError)
async def log_invalid_request(request: Request, exc: RequestValidationError):
    request.state.refusal = "; ".join(f"{'.'.join(str(x) for x in e.get('loc', ())[1:])}: {e.get('msg')}" for e in exc.errors())[:500]
    return await request_validation_exception_handler(request, exc)


STARTED_AT = time.time()
STATE_WATCH_SECONDS = max(0, int(os.environ.get("STATE_WATCH_SECONDS", "300") or 0))     # 0: check the services only when asked


def release() -> str:
    """Which build this is. APP_RELEASE is set when the image is built (scripts/build.sh). Without it the time of the newest
    application file says how old the code is."""
    given = os.environ.get("APP_RELEASE", "").strip()
    if given and given != "dev":
        return given + (f", built {os.environ['APP_BUILT']}" if os.environ.get("APP_BUILT") else "")
    newest = max(f.stat().st_mtime for f in BASE.rglob("*") if f.is_file() and "__pycache__" not in f.parts)
    return "not set, code of " + datetime.fromtimestamp(newest, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def _startup_block(listen: Optional[str]) -> None:
    connections.apply()                                   # settings saved on the page count, as for every request
    s = settings
    public = os.environ.get("PUBLIC_URL", "").strip().rstrip("/")
    local = (listen or "").replace("://0.0.0.0:", "://localhost:")
    namespace = ""
    try:
        namespace = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace").read_text().strip()
    except OSError:
        pass
    on_off = lambda on, text: text if on else "off"
    # an address that is set but not used: the service or what it builds on (Kafka, for Connect also PostgreSQL) is switched off
    reads = lambda set_, used: mask_url(used) if used else "off, switched off or its base is off" if set_ else "not set"
    writes = [("PostgreSQL", on_off(s.POSTGRES_ENABLED, f"{s.POSTGRES_HOST}:{s.POSTGRES_PORT}/{s.POSTGRES_DB}, schema {s.POSTGRES_SCHEMA}")),
              ("Kafka", on_off(s.KAFKA_ENABLED, f"{s.KAFKA_BOOTSTRAP_SERVERS}, messages as {s.kafka_message_format}")),
              ("Oracle", on_off(s.ORACLE_ENABLED, "on"))]
    rows = [("Release", f"{app.version} ({release()})"),
            # Inside a pod "localhost" is no address a person can open: without PUBLIC_URL say how to get one.
            ("Open", public or ("through the Route or Service of this deployment (set PUBLIC_URL to show the address here)" if namespace
                                else local or "address not known (set PUBLIC_URL)")),
            ("Listens on", listen if (public or namespace or (listen and listen != local)) else ""),
            ("API", f"{public or local}/api-docs  and  {public or local}/swagger" if (public or (local and not namespace)) else "/api-docs  and  /swagger"),
            ("Runs as", f"pod {s.POD_NAME}" + (f" in namespace {namespace}" if namespace else "") + f", Python {platform.python_version()}, pid {os.getpid()}"),
            ("Started", datetime.fromtimestamp(STARTED_AT, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")),
            *[(name, text) for name, text in writes],
            ("Schema Registry", reads(s.KAFKA_SCHEMA_REGISTRY_URL, s.registry_url)),
            ("Kafka Connect", reads(s.CONNECT_URL, s.connect_url)),
            ("Flink", reads(s.CMF_URL or s.FLINK_REST_URL, s.cmf_url or s.flink_rest_url)),
            ("Files", str(s.OUTPUT_DIR.resolve())),
            ("Settings", "can be changed on the page" if s.ALLOW_UI_CONNECTIONS else "from the environment only"),
            ("Logging", f"level {logs.level()}, LOG_LEVEL=DEBUG adds every request, LOG_FORMAT=json for a log collector"),
            ("Next", "the state of every service follows, then every change of it" + (f" (checked every {STATE_WATCH_SECONDS} s)" if STATE_WATCH_SECONDS else ""))]
    logs.banner("Insurance Bublex, the insurance data generator", rows, "started", pod=s.POD_NAME, version=app.version, release=release(),
                url=public or local or None, listen=listen, log_level=logs.level(), kafka_format=s.kafka_message_format,
                sinks=",".join(n for n, on in (("postgres", s.POSTGRES_ENABLED), ("kafka", s.KAFKA_ENABLED), ("oracle", s.ORACLE_ENABLED)) if on) or "none",
                ui_connections=s.ALLOW_UI_CONNECTIONS)


def _check_services(reason: str) -> None:
    """One connection check of every service. probe.run logs each state the first time and every change after that."""
    try:
        t0 = time.time()
        connections.apply()                               # the targets as they were saved last, not only the environment
        r = probe.run()
        if reason == "start":
            log.info("services_checked", **{k: v for k, v in r["counts"].items() if v}, ms=int((time.time() - t0) * 1000))
    except Exception as e:                                # a check that breaks must not take the application down
        log.warning("services_check_failed", error=f"{type(e).__name__}: {e}"[:300])


@app.on_event("startup")
async def say_hello():
    loop, said = asyncio.get_running_loop(), {"done": False}

    def begin(listen: Optional[str]) -> None:
        if said["done"]:
            return
        said["done"] = True
        _startup_block(listen)
        loop.create_task(_watch_services())

    # The web server knows the address only after this function returned; its own line about it is caught and replaced.
    logs.quiet_server(on_listen=lambda url: loop.call_soon_threadsafe(begin, url))
    loop.call_later(3.0, begin, None)                     # another server, or no such line: start without the address


async def _watch_services():
    await run_in_threadpool(_check_services, "start")
    while STATE_WATCH_SECONDS:
        await asyncio.sleep(STATE_WATCH_SECONDS)
        await run_in_threadpool(_check_services, "watch")


@app.on_event("shutdown")
async def say_goodbye():
    log.info("stopped", pod=settings.POD_NAME, uptime_s=int(time.time() - STARTED_AT))


class StrictModel(BaseModel):
    """Request models refuse fields they do not know: a misspelled name (num_customers for record_count) answers 422 with the
    field name instead of quietly running with the default."""
    model_config = ConfigDict(extra="forbid")


class AgeRangeModel(StrictModel):
    min: int = Field(ge=0, le=120)
    max: int = Field(ge=0, le=120)

    @model_validator(mode="after")
    def _ordered(self):
        # Without this the job starts and dies in random.randint with "empty range for randrange()".
        if self.min > self.max:
            raise ValueError(f"the lowest age ({self.min}) must not be above the highest ({self.max})")
        return self


class QualityRulesModel(StrictModel):
    missing_emails: float = Field(ge=0, le=100, default=0)
    malformed_emails: float = Field(ge=0, le=100, default=0)
    missing_marital_status: float = Field(ge=0, le=100, default=0)
    out_of_range_ages: float = Field(ge=0, le=100, default=0)


class AgeRangesModel(StrictModel):
    normal: AgeRangeModel = AgeRangeModel(min=18, max=90)
    senior: AgeRangeModel = AgeRangeModel(min=65, max=90)
    anomaly: AgeRangeModel = AgeRangeModel(min=0, max=120)


# en, en_US, de and de_DE are all accepted; the request then carries the generator's own name (en_US or de)
Language = Annotated[str, BeforeValidator(locales.canonical)]


class GeneratorConfigModel(StrictModel):
    locale: Language = "en_US"
    record_count: int = Field(ge=10, le=100000, default=100)
    quality_rules: QualityRulesModel = QualityRulesModel()
    age_ranges: AgeRangesModel = AgeRangesModel()


class GenerationStatus(BaseModel):
    job_id: str
    progress: float = 0.0
    status: str = "pending"
    download_url: Optional[str] = None
    customers: Optional[int] = None
    policies: Optional[int] = None
    governance: Optional[dict[str, int]] = None
    flagged: Optional[int] = None            # customers that break at least one of the four rules (real fields)
    planted: Optional[dict[str, int]] = None  # the Governance tags the generator planted, for information only
    error: Optional[str] = None
    locale: Optional[str] = None             # the language the job was generated in (the page must not guess it)
    record_count: Optional[int] = None
    created_at: Optional[float] = None
    sent: Optional[list[dict]] = None


class SendRequest(StrictModel):
    message_format: Optional[str] = Field(default=None, pattern="^(json|avro|JSON|AVRO)$")
    force: bool = False                 # send even when the topic already holds the other format


class ConnectionValues(StrictModel):
    """Setting name -> value. null removes the override (back to the environment); an empty secret leaves the secret unchanged."""
    values: dict[str, Optional[str | int | bool]] = Field(default_factory=dict)


class ProbeRequest(StrictModel):
    services: Optional[list[Literal["postgres", "kafka", "schema_registry", "oracle", "connect", "flink"]]] = None
    values: dict[str, Optional[str | int | bool]] = Field(default_factory=dict)
    force: bool = False              # also test a service that is switched off (the editor tests before enabling)


class ProvisionRequest(StrictModel):
    admin_user: Optional[str] = Field(default=None, max_length=63)
    admin_password: Optional[str] = Field(default=None, max_length=256)


class SampleRequest(StrictModel):
    locale: Language = "en_US"
    age_ranges: AgeRangesModel = AgeRangesModel()


class StreamRequest(StrictModel):
    sinks: Optional[list[Literal["postgres", "kafka", "oracle"]]] = Field(default=None, min_length=1)
    customers: Optional[int] = Field(default=None, ge=0, le=5000)
    updates: Optional[int] = Field(default=None, ge=0, le=5000)
    sample: int = Field(default=0, ge=0, le=40)        # return the first rows of the round (the page draws them)
    shape_test: bool = False                           # also check one damaged row against the Avro schema; nothing is sent
    # The data settings of the Generate page. Left out, the STREAM_* values of the environment apply (as for the CronJob).
    locale: Optional[Language] = None
    quality_rules: Optional[QualityRulesModel] = None
    age_ranges: Optional[AgeRangesModel] = None


def status_of(job_id: str) -> dict:
    meta = service.read_meta(job_id)
    if meta is None:
        raise HTTPException(404, "Job not found (it may have been cleaned up)")
    if service.stale(meta, job_id):                      # the page would otherwise wait for it without end
        meta = {**meta, "status": "failed", "error": "The pod that generated this dataset was restarted before it finished. Generate it again."}
    return meta


def completed(job_id: str) -> dict:
    meta = status_of(job_id)
    if meta["status"] != "completed":
        raise HTTPException(400, "Job not completed")
    return meta


# ---- UI and health ---------------------------------------------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
async def root(request: Request):
    stream = {"interval": settings.STREAM_INTERVAL_SECONDS, "duration": settings.STREAM_DURATION_SECONDS,
              "customers": settings.STREAM_CUSTOMERS, "updates": settings.STREAM_UPDATES, "sinks": settings.stream_sink_list,
              "max_customers": settings.STREAM_MAX_CUSTOMERS, "canary_topic": settings.KAFKA_CANARY_TOPIC,
              **service.stream_defaults()}
    return templates.TemplateResponse(request, "index.html", {"kafka_default_format": settings.kafka_message_format, "stream": stream,
                                                              "pod": settings.POD_NAME, "pod_url": kube.pod_url(settings.POD_NAME), "standalone": False})


@app.get("/healthz")
async def healthz():
    return {"status": "ok", "pod": settings.POD_NAME, "version": app.version, "release": release(), "uptime_s": int(time.time() - STARTED_AT)}


@app.get("/readyz")
async def readyz():
    # Ready as soon as the app can write its output; sinks are reported by /api/targets, not here, so a Kafka outage does not take the UI away.
    try:
        probe = settings.OUTPUT_DIR / ".ready"
        probe.touch()
        return {"status": "ready", "pod": settings.POD_NAME}
    except OSError as e:
        raise HTTPException(503, f"output directory not writable: {e}")


@app.get("/api/targets")
async def targets():
    return {"pod": settings.POD_NAME, "targets": await run_in_threadpool(service.sink_status),
            "kafka_default_format": settings.kafka_message_format, "stream_sinks": settings.stream_sink_list}


# ---- connections: environment defaults, UI overrides, staged check ------------------------------------------------------------
def _editable():
    if not settings.ALLOW_UI_CONNECTIONS:
        raise HTTPException(403, "Connection settings are read-only in this deployment (ALLOW_UI_CONNECTIONS=false)")


@app.get("/api/connections")
async def get_connections():
    """Effective connection settings per service with their source (ui, env, default). Secrets are never returned."""
    return connections.describe()


@app.put("/api/connections")
async def put_connections(body: ConnectionValues):
    """Store overrides. They are used by this UI and API on every replica; Jobs and CronJobs keep the environment."""
    _editable()
    try:
        connections.update(body.values)
    except connections.ConnectionError_ as e:
        raise HTTPException(422, str(e)) from None
    return connections.describe()


@app.delete("/api/connections")
async def delete_connections(service: Optional[str] = None):
    """Remove the overrides of one service (or all): the environment values apply again."""
    _editable()
    try:
        connections.reset(service)
    except connections.ConnectionError_ as e:
        raise HTTPException(422, str(e)) from None
    return connections.describe()


@app.get("/api/probe")
async def get_probe(service: Optional[str] = None):
    """Staged check of the active settings: configured -> reachable -> authenticated -> ready. Writes nothing."""
    names = [n.strip() for n in service.split(",")] if service else None
    if names and set(names) - probe.PROBES.keys():
        raise HTTPException(422, f"Unknown service. Choose from {', '.join(probe.PROBES)}.")
    return await run_in_threadpool(lambda: probe.run(services=names))


@app.post("/api/probe")
async def post_probe(body: ProbeRequest):
    """The same check for values that are not saved yet ("Test connection" in the editor)."""
    if body.values:
        _editable()
    try:
        cfg = connections.candidate(body.values)
    except connections.ConnectionError_ as e:
        raise HTTPException(422, str(e)) from None
    return await run_in_threadpool(lambda: probe.run(cfg, body.services, body.force))


@app.post("/api/postgres/provision")
async def postgres_provision(body: ProvisionRequest = ProvisionRequest()):
    """Create what is missing in PostgreSQL: database, schema, tables, grants, publication. Existing roles keep their password.
    Without administrator credentials the configured user is used."""
    _editable()
    return await run_in_threadpool(lambda: pg_admin.provision(settings, body.admin_user or None, body.admin_password))


@app.post("/api/sample")
async def sample(body: SampleRequest = SampleRequest()):
    """Example records before anything is generated: three clean customers and one per quality rule, so every defect is visible."""
    return service.sample_records(body.locale, body.age_ranges.model_dump())


# ---- generation (same routes as before) -------------------------------------------------------------------------------------
@app.post("/generate", response_model=GenerationStatus)
async def generate(config: GeneratorConfigModel):
    await run_in_threadpool(service.cleanup_old_jobs)
    job_id = await run_in_threadpool(service.new_job)
    cfg = service.build_config(config.locale, config.record_count, config.quality_rules.model_dump(), config.age_ranges.model_dump(),
                               id_start=await run_in_threadpool(service.next_id_start, config.record_count))
    try:
        service.JOBS.submit(job_id, service.run_generation, job_id, cfg)      # its own thread, one large job at a time per pod
    except service.Busy as e:
        service.drop_job(job_id)
        raise HTTPException(429, str(e))
    return GenerationStatus(job_id=job_id)


@app.get("/status/{job_id}", response_model=GenerationStatus)
async def get_status(job_id: str):
    return status_of(job_id)


@app.get("/preview/{job_id}")
async def preview(job_id: str, limit: int = 10):
    completed(job_id)
    d = service.job_dir(job_id)
    from .records import read_jsonl
    limit = max(1, min(limit, 100))
    return {"customers": read_jsonl(d / "customers.jsonl", limit), "policies": read_jsonl(d / "policies.jsonl", limit),
            "locale": status_of(job_id).get("locale", "en_US")}


def _csv(job_id: str, kind: str):
    completed(job_id)
    p = service.job_dir(job_id) / f"{kind}.csv"
    if not p.exists():
        raise HTTPException(404, "File not found")
    return FileResponse(p, media_type="text/csv", filename=f"{kind}.csv")


@app.get("/download/{job_id}/customers")
async def download_customers(job_id: str):
    return _csv(job_id, "customers")


@app.get("/download/{job_id}/policies")
async def download_policies(job_id: str):
    return _csv(job_id, "policies")


@app.get("/download/{job_id}")
async def download_all(job_id: str):
    completed(job_id)
    return FileResponse(service.make_zip(job_id), media_type="application/zip", filename="insurance_data.zip")


# ---- sinks ----------------------------------------------------------------------------------------------------------------------
SEND_WAIT_SECONDS = 60          # well below the 120 s of the Route: a longer send answers 202 and goes on in the background


async def _send(job_id: str, sink: str, fmt: Optional[str] = None, force: bool = False):
    """The send runs in the job queue. A short one answers with its result as before; one that takes longer than a minute
    answers 202 with a `status_url`, and the page asks there until it is done. Nothing is sent twice: a second send of the same
    dataset to the same target while the first one runs is refused with 409."""
    completed(job_id)
    try:
        send_id, fut = await run_in_threadpool(service.start_send, job_id, sink, fmt, force)
    except service.AlreadySending as e:
        raise HTTPException(409, str(e))
    except service.Busy as e:
        raise HTTPException(429, str(e))
    except FileNotFoundError:
        raise HTTPException(404, "Job not found (it may have been cleaned up)")
    try:
        return await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(fut)), SEND_WAIT_SECONDS)
    except asyncio.TimeoutError:
        return JSONResponse(status_code=202, content={
            "state": "running", "sink": sink, "send_id": send_id, "status_url": f"/send-status/{job_id}/{send_id}",
            "message": f"Still sending to {sink}. The result appears when it is done; nothing needs to be pressed again."})


@app.get("/send-status/{job_id}/{send_id}")
async def send_status(job_id: str, send_id: str):
    """The state of a send that answered 202: {state: running|done|failed, result?}. Both pods can answer it."""
    if not send_id.isalnum() or len(send_id) > 32:
        raise HTTPException(404, "Send not found")
    try:
        st = await run_in_threadpool(service.send_state, job_id, send_id)
    except ValueError:
        st = None
    if st is None:
        raise HTTPException(404, "Send not found")
    return st


@app.post("/send/{sink}/{job_id}")
async def send(sink: str, job_id: str, payload: Optional[SendRequest] = None):
    if sink not in ("postgres", "kafka", "oracle"):
        raise HTTPException(404, "unknown sink")
    return await _send(job_id, sink, payload.message_format.lower() if payload and payload.message_format else None, bool(payload and payload.force))


@app.post("/send-to-kafka/{job_id}")
async def send_to_kafka(job_id: str, payload: Optional[SendRequest] = None):
    return await _send(job_id, "kafka", payload.message_format.lower() if payload and payload.message_format else None, bool(payload and payload.force))


@app.post("/send-to-oracle/{job_id}")
async def send_to_oracle(job_id: str):
    return await _send(job_id, "oracle")


@app.post("/send-to-postgres/{job_id}")
async def send_to_postgres(job_id: str):
    return await _send(job_id, "postgres")


# ---- streaming, validation, run history ----------------------------------------------------------------------------------------
@app.post("/api/stream/run")
async def stream_run(req: StreamRequest = StreamRequest()):
    """One streaming round, the same code the CronJob runs (`python -m app.cli stream`)."""
    n = settings.STREAM_CUSTOMERS if req.customers is None else req.customers
    m = settings.STREAM_UPDATES if req.updates is None else req.updates
    sinks = settings.stream_sink_list if req.sinks is None else req.sinks
    if n == 0 and m == 0:
        raise HTTPException(422, "Nothing to do: set new customers or updates above 0.")
    if n == 0 and "postgres" not in sinks:
        raise HTTPException(422, "Updates are only made in PostgreSQL. Select PostgreSQL as a target or set new customers above 0.")
    rules = req.quality_rules.model_dump(exclude_unset=True) if req.quality_rules else None
    ages = req.age_ranges.model_dump(exclude_unset=True) if req.age_ranges else None
    return await run_in_threadpool(lambda: service.stream_round("ui", sinks, n, m, req.sample, req.shape_test, req.locale, rules, ages))


@app.get("/api/validate")
async def validate(canary: bool = True, scope: Optional[str] = None):
    sc = {name.strip() for name in scope.split(",")} if scope is not None else None
    try:
        return await run_in_threadpool(lambda: validation.run_all(canary, sc))
    except ValueError as error:
        raise HTTPException(422, str(error)) from error


@app.get("/api/validate/catalog")
async def validate_catalog():
    """What the validation checks and why, without running it."""
    return {"areas": validation.catalog(), "canary_topic": settings.KAFKA_CANARY_TOPIC}


@app.get("/api/runs")
async def runs(limit: int = 20):
    """The newest streaming rounds of THIS pod, from its memory (nothing is stored in the database). The totals of customers and
    policies are counted in the user's own tables when PostgreSQL is on."""
    from . import runlog
    rows = runlog.recent(max(1, min(limit, 200)))
    n_hour, n_failed = runlog.last_hour_stats()
    stats: dict[str, Any] = {"customers": None, "policies": None, "runs_last_hour": n_hour, "failed_last_hour": n_failed}
    err = None
    pg = PostgresSink()
    if pg.enabled:
        s = settings.POSTGRES_SCHEMA

        def q():
            with pg_connect() as conn:
                return conn.execute(f"SELECT (SELECT count(*) FROM {s}.customers), (SELECT count(*) FROM {s}.policies)").fetchone()
        try:
            stats["customers"], stats["policies"] = await run_in_threadpool(q)
        except Exception as e:
            err = scrub(e)[:300]
    return JSONResponse({"runs": rows, "stats": stats, "source": runlog.SOURCE, "ring_size": runlog.RING_SIZE,
                         **({"error": err} if err else {})})


@app.get("/api/jobs")
async def jobs(limit: int = 20):
    """The datasets generated on the Generate page that are still on the volume, newest first."""
    return {"jobs": service.list_jobs(max(1, min(limit, 100))), "keep_hours": settings.MAX_JOB_AGE_HOURS}


@app.get("/api/rows")
async def rows(limit: int = 25, flagged: bool = False, changed: bool = False):
    """Read-only look at what is in PostgreSQL right now: the newest customers with their policy, for a review by eye.
    `flagged` keeps the customers the generator planted a defect in, `changed` the ones an update touched after the insert."""
    pg = PostgresSink()
    if not pg.enabled:
        return {"rows": [], "error": None, "enabled": False}
    s, n = settings.POSTGRES_SCHEMA, max(1, min(limit, 200))
    # "With a defect" asks the real fields with the four rules, never the governance note of the generator.
    broken = ("(c.email_address IS NULL OR c.email_address !~ %(email_re)s OR c.marital_status IS NULL OR " + out_of_range_sql("c.date_of_birth") + ")")
    where = [w for w, on in ((broken, flagged), ("c.updated_at > c.created_at + interval '1 second'", changed)) if on]

    def q():
        with pg_connect() as conn:
            cur = conn.execute(
                f"""SELECT {', '.join('c.' + c for c in CUSTOMER_COLS)}, {', '.join('p.' + c + ' AS p_' + c for c in POLICY_COLS)}
                    FROM {s}.customers c LEFT JOIN LATERAL (SELECT * FROM {s}.policies p WHERE p.cust_id = c.cust_id
                                                            ORDER BY p.contract_id LIMIT 1) p ON true
                    {'WHERE ' + ' AND '.join(where) if where else ''} ORDER BY c.updated_at DESC, c.cust_id DESC LIMIT %(n)s""", {"n": n, "email_re": validation.EMAIL_RE})
            out = []
            for r in cur.fetchall():
                vals = [v.isoformat() if hasattr(v, "isoformat") else float(v) if isinstance(v, Decimal) else v for v in r]
                out.append({"customer": dict(zip(CUSTOMER_COLS, vals[:len(CUSTOMER_COLS)])),
                            "policy": dict(zip(POLICY_COLS, vals[len(CUSTOMER_COLS):])) if vals[len(CUSTOMER_COLS)] is not None else None})
            return out

    try:
        return JSONResponse({"rows": await run_in_threadpool(q), "enabled": True, "error": None,
                             "table": f"{s}.customers"})
    except Exception as e:
        return JSONResponse({"rows": [], "enabled": True, "error": str(e).splitlines()[0]})


@app.get("/api/cdc")
async def cdc():
    """The objects PostgreSQL keeps for change data capture (Debezium): the publication, its tables and the replication slots with the WAL they hold back.
    Read only. These are internal, they are not business data: Debezium needs them to read the change log without losing a change."""
    pg = PostgresSink()
    if not pg.enabled:
        return {"enabled": False, "error": None}

    def q():
        out: dict[str, Any] = {"enabled": True, "error": None, "publication_name": settings.PUBLICATION_NAME, "slot_name": settings.SLOT_NAME}
        with pg_connect() as conn:
            out["wal_level"] = conn.execute("SHOW wal_level").fetchone()[0]
            out["publications"] = [dict(zip(("name", "all_tables", "inserts", "updates", "deletes"), r)) for r in conn.execute(
                "SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete FROM pg_publication ORDER BY pubname").fetchall()]
            out["publication_tables"] = [dict(zip(("publication", "schema", "table"), r)) for r in conn.execute(
                "SELECT pubname, schemaname, tablename FROM pg_publication_tables ORDER BY pubname, schemaname, tablename").fetchall()]
            try:
                out["slots"] = [dict(zip(("slot", "plugin", "type", "database", "active", "wal_held_back_bytes"), (r[0], r[1], r[2], r[3], r[4], int(r[5]) if r[5] is not None else None)))
                                for r in conn.execute("SELECT slot_name, plugin, slot_type, database, active, "
                                                      "pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) FROM pg_replication_slots ORDER BY slot_name").fetchall()]
            except Exception as e:                       # the view or the WAL position may not be readable for this role
                out["slots"], out["slots_error"] = [], str(e).splitlines()[0]
        return out

    try:
        return JSONResponse(await run_in_threadpool(q))
    except Exception as e:
        return JSONResponse({"enabled": True, "error": str(e).splitlines()[0]})


# ---- documentation pages (kept) ------------------------------------------------------------------------------------------------
class LogLevel(StrictModel):
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"]


@app.get("/api/logs")
async def get_logs(level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "DEBUG", q: str = "", after: int = Query(0, ge=0), limit: int = Query(300, ge=1, le=2000), rid: str = ""):
    """The newest log lines of the pod that answers, oldest first. Secrets are replaced before a line is kept."""
    return logs.lines(level, q, after, limit, rid)


@app.put("/api/logs/level")
async def put_log_level(body: LogLevel):
    """What this pod logs from now on, until it restarts. The lasting setting is LOG_LEVEL in the environment."""
    before = logs.level()
    log.info("log_level_changed", before=before, now=body.level)     # first, so the line is there whatever the new level is
    logs.set_level(body.level)
    return {"level": logs.level(), "pod": settings.POD_NAME}


@app.get("/api/schemas")
async def get_schemas():
    """The subjects of the Schema Registry with their versions and what each version changed, plus the two schemas this
    application registers on its first Avro send. Read only."""
    return await run_in_threadpool(schemas.versions)


@app.get("/explainer", include_in_schema=False)
async def explainer():
    """The solution guide: how the platform behind this generator works (Kafka, Connect, Schema Registry, Flink)."""
    p = explainer_file()
    if p is None:
        raise HTTPException(404, "The solution guide is not part of this build. Build with scripts/build.sh --explainer FILE, or set EXPLAINER_URL.")
    return FileResponse(p, media_type="text/html")


@app.get("/docs", response_class=HTMLResponse)
@app.get("/app-docs", response_class=HTMLResponse)
async def docs(request: Request):
    return templates.TemplateResponse(request, "docs.html", {"pod": settings.POD_NAME, "pod_url": kube.pod_url(settings.POD_NAME), "standalone": True})


@app.get("/api-docs", response_class=HTMLResponse)
async def api_docs(request: Request):
    return templates.TemplateResponse(request, "api-docs.html", {"pod": settings.POD_NAME, "pod_url": kube.pod_url(settings.POD_NAME), "standalone": True})
