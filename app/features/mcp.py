"""MCP server of the app: Model Context Protocol over HTTP (JSON-RPC 2.0, POST /mcp), so an AI client such as Claude can read the demo
and run it: pipeline state, live topic values, a stream round, the validation, the Flink statements and the data model.

Every tool calls the matching REST route of this app in process (ASGI), so a tool answers exactly like the page and the API do and
there is one code path. Read tools are open to every client; the one tool that writes (`run_round`) is
only offered when MCP_WRITE=true (default true in the demo, set false for a shared environment). Nothing here returns a secret:
the routes already scrub them.

Connect Claude Code:   claude mcp add --transport http insurance https://<route>/mcp
"""
import json
from typing import Any

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

from ..config import settings
from ..hosts import host_allowed

router = APIRouter()
PROTOCOL = "2025-03-26"
SERVER = {"name": "insurance-bublex", "version": "2.0.2"}

FLINK = [
    {"statement": "insurance-customers-postgres", "reads": "insurance.bronze.customers", "writes": "insurance.silver.customers",
     "logic": "four rules (e-mail present, e-mail valid, marital status present, age 18..90) computed from the real columns; only rows with no violation pass"},
    {"statement": "insurance-violations-postgres", "reads": "insurance.bronze.customers", "writes": "insurance.silver.violations",
     "logic": "the same four rules; one row per broken rule with the reason (append only)"},
    {"statement": "insurance-policies", "reads": "insurance.bronze.policies + insurance.silver.customers", "writes": "insurance.silver.policies_enriched",
     "logic": "left join; customer_clean is false when the customer is not in silver (rejected or not seen yet)"},
    {"statement": "insurance-gold-kpis", "reads": "insurance.silver.customers", "writes": "insurance.gold.customer_kpis",
     "logic": "GROUP BY source_system: customers, avg_age, avg_income, total_income"},
    {"statement": "insurance-gold-segments", "reads": "insurance.silver.customers", "writes": "insurance.gold.income_by_segment",
     "logic": "customers and avg_income per marital status and per age group"},
    {"statement": "insurance-gold-minute", "reads": "insurance.silver.customers", "writes": "insurance.gold.customers_per_minute",
     "logic": "grouped by the minute of the change: new_customers, avg_age, avg_income, total_income"},
]

TOPIC_KEYS = ["bronze_customers", "bronze_policies", "direct_customers", "direct_policies", "silver_customers", "silver_policies",
              "silver_violations", "gold_kpis", "gold_segments", "gold_minute"]


def _tools() -> list[dict[str, Any]]:
    obj = lambda props=None, req=None: {"type": "object", "properties": props or {}, **({"required": req} if req else {})}
    tools = [
        ("pipeline_overview", "Live counts and rates of every topic of the pipeline (bronze, silver, violations, gold) for the last N minutes.",
         obj({"minutes": {"type": "integer", "default": 15}})),
        ("analytics_values", "Distributions of the correct customers in silver (age, income, marital status, e-mail providers) and of the failed ones.",
         obj({"minutes": {"type": "integer", "default": 15}})),
        ("topic_records", "The newest records of one topic. key is one of: " + ", ".join(TOPIC_KEYS) + ".",
         obj({"key": {"type": "string", "enum": TOPIC_KEYS}, "limit": {"type": "integer", "default": 10}}, ["key"])),
        ("validate_setup", "Run the end to end validation (PostgreSQL, Kafka, Schema Registry, Connect, Flink, canary) and return every check.",
         obj({"canary": {"type": "boolean", "default": True}})),
        ("list_runs", "The newest streaming rounds started on the page or the API, as the pod that answers remembers them (trigger, sinks, rows, ok, duration, error). Rounds of the CronJob run in their own pods and are not listed.", obj({"limit": {"type": "integer", "default": 10}})),
        ("data_settings", "How the data is generated: realistic distribution on or off, the four defect shares, the share of rows the Avro schema refuses.", obj()),
        ("flink_statements", "The Flink SQL statements: what each reads, writes and which rules it applies.", obj()),
        ("data_model", "The layers and topics: bronze, silver (correct rows), violations (rejected rows with reason), gold (aggregates from silver).", obj()),
    ]
    if settings.MCP_WRITE:
        tools += [
            ("run_round", "Run one streaming round now: new customers (and updates) into the chosen sinks. Writes data.",
             obj({"customers": {"type": "integer", "default": 5}, "updates": {"type": "integer", "default": 0}, "sinks": {"type": "array", "items": {"type": "string", "enum": ["postgres", "kafka", "oracle"]}}})),
        ]
    return [{"name": n, "description": d, "inputSchema": s} for n, d, s in tools]


async def _call(request: Request, method: str, path: str, **kw) -> Any:
    transport = httpx.ASGITransport(app=request.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://app", timeout=120) as c:
        r = await c.request(method, path, **kw)
    try:
        body = r.json()
    except ValueError:
        body = r.text
    if r.status_code >= 400:
        raise ValueError(f"{path} answered {r.status_code}: {str(body)[:300]}")
    return body


def _bool(a: dict, key: str, default: bool) -> bool:
    """A real true or false. The text \"false\" would otherwise count as true."""
    v = a.get(key, default)
    if not isinstance(v, bool):
        raise ValueError(f"{key} must be true or false")
    return v


def _int(a: dict[str, Any], key: str, default: int, low: int, high: int) -> int:
    v = a.get(key, default)
    if isinstance(v, bool) or not isinstance(v, (int, float)) or v != v or abs(v) == float("inf"):
        raise ValueError(f"{key} must be a number")
    return max(low, min(int(v), high))


async def _run_tool(request: Request, name: str, a: dict[str, Any]) -> Any:
    if name == "pipeline_overview":
        return await _call(request, "GET", "/api/analytics/overview", params={"minutes": _int(a, "minutes", 15, 1, 1440)})
    if name == "analytics_values":
        return await _call(request, "GET", "/api/analytics/values", params={"minutes": _int(a, "minutes", 15, 1, 1440)})
    if name == "topic_records":
        if a.get("key") not in TOPIC_KEYS:
            raise ValueError("key must be one of: " + ", ".join(TOPIC_KEYS))
        return await _call(request, "GET", f"/api/analytics/topic/{a['key']}", params={"limit": _int(a, "limit", 10, 1, 50)})
    if name == "validate_setup":
        return await _call(request, "GET", "/api/validate", params={"canary": str(_bool(a, "canary", True)).lower()})
    if name == "list_runs":
        return await _call(request, "GET", "/api/runs", params={"limit": _int(a, "limit", 10, 1, 50)})
    if name == "data_settings":
        return {"realistic_data": settings.REALISTIC_DATA, "stream_sinks": settings.stream_sink_list,
                "defect_shares_percent": {"missing_email": settings.STREAM_MISSING_EMAILS, "malformed_email": settings.STREAM_MALFORMED_EMAILS,
                                          "missing_marital_status": settings.STREAM_MISSING_MARITAL, "age_out_of_range": settings.STREAM_OUT_OF_RANGE_AGES},
                "schema_breakers_percent": settings.STREAM_SCHEMA_BREAKERS, "locale": settings.STREAM_LOCALE,
                "note": "Defects are valid Avro values and are found by Flink; schema breakers (text income) are refused by the Avro schema on the direct Kafka path only."}
    if name == "flink_statements":
        return FLINK
    if name == "data_model":
        return {"bronze": ["insurance.bronze.customers", "insurance.bronze.policies (Debezium)", "insurance.bronze.customers_direct, policies_direct (generator Kafka sink)"],
                "silver": {"insurance.silver.customers": "only customers that pass the four rules",
                           "insurance.silver.violations": "the rejected rows, one per broken rule, with the reason",
                           "insurance.silver.policies_enriched": "policies joined with the clean customer"},
                "gold": {"insurance.gold.customer_kpis": "per source system", "insurance.gold.income_by_segment": "per marital status and age group",
                         "insurance.gold.customers_per_minute": "per source and minute"},
                "rule": "gold is computed from silver only; the generator's governance column is informational and never used"}
    if name == "run_round" and settings.MCP_WRITE:
        body = {"customers": _int(a, "customers", 5, 0, 5000), "updates": _int(a, "updates", 0, 0, 5000), "sample": 0}
        if a.get("sinks"):
            if not isinstance(a["sinks"], list) or not all(x in ("postgres", "kafka", "oracle") for x in a["sinks"]):
                raise ValueError("sinks must be a list of postgres, kafka, oracle")
            body["sinks"] = a["sinks"]
        return await _call(request, "POST", "/api/stream/run", json=body)
    raise ValueError(f"unknown tool {name}")


def _ok(id_: Any, result: Any) -> dict:
    return {"jsonrpc": "2.0", "id": id_, "result": result}


def _err(id_: Any, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": id_, "error": {"code": code, "message": message}}


async def _handle(request: Request, msg: Any) -> dict | None:
    if not isinstance(msg, dict):
        return _err(None, -32600, "invalid request: a JSON-RPC message is an object")
    method, id_, params = msg.get("method"), msg.get("id"), msg.get("params") or {}
    if not isinstance(params, dict) or isinstance(id_, (list, dict, bool)) or not isinstance(method, str):
        return _err(id_ if isinstance(id_, (int, str)) and not isinstance(id_, bool) else None, -32600, "invalid request")
    if id_ is None:                                     # a notification (initialized, cancelled): no answer
        return None
    if method == "initialize":
        return _ok(id_, {"protocolVersion": PROTOCOL, "capabilities": {"tools": {"listChanged": False}}, "serverInfo": SERVER,
                         "instructions": "Insurance demo: PostgreSQL -> Debezium -> Kafka -> Flink SQL (silver = correct rows, violations = rejected rows, gold = aggregates). Start with pipeline_overview."})
    if method == "ping":
        return _ok(id_, {})
    if method == "tools/list":
        return _ok(id_, {"tools": _tools()})
    if method == "tools/call":
        try:
            args = params.get("arguments") or {}
            if not isinstance(args, dict):
                return _err(id_, -32602, "arguments must be an object")
            out = await _run_tool(request, str(params.get("name", "")), args)
            return _ok(id_, {"content": [{"type": "text", "text": json.dumps(out, ensure_ascii=False, default=str)[:60000]}], "isError": False})
        except ValueError as e:                         # a bad argument or a refused route: an answer the model can read
            return _ok(id_, {"content": [{"type": "text", "text": str(e)}], "isError": True})
        except Exception as e:
            return _ok(id_, {"content": [{"type": "text", "text": f"the tool failed ({type(e).__name__})"}], "isError": True})
    return _err(id_, -32601, f"method not found: {method}")


def _refuse(request: Request) -> Response | None:
    """A browser page of another site must not be able to start `run_round`: JSON only (this forces a CORS preflight, which the app never
    answers) and, when the browser names an origin, it must be this host and the Host name must be a known one
    (ALLOWED_HOSTS and friends, see hosts.py): that is what stops DNS rebinding, where Origin and Host are the same attacker name."""
    if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
        return JSONResponse(_err(None, -32600, "Content-Type must be application/json"), status_code=415)
    origin = request.headers.get("origin")
    if origin:
        host = origin.split("://", 1)[-1].split("/")[0]
        if host != request.headers.get("host", "") or not host_allowed(host):
            return JSONResponse(_err(None, -32600, "origin not allowed"), status_code=403)
    return None


@router.post("/mcp")
async def mcp(request: Request):
    bad = _refuse(request)
    if bad:
        return bad
    try:
        msg = await request.json()
    except ValueError:
        return JSONResponse(_err(None, -32700, "parse error"), status_code=400)
    if isinstance(msg, list):
        outs = [o for o in [await _handle(request, m) for m in msg] if o is not None]
        return JSONResponse(outs) if outs else Response(status_code=202)
    out = await _handle(request, msg)
    return JSONResponse(out) if out is not None else Response(status_code=202)


@router.get("/mcp")
async def mcp_info():
    return {"server": SERVER, "protocol": PROTOCOL, "transport": "streamable HTTP, POST JSON-RPC to /mcp",
            "tools": [t["name"] for t in _tools()], "write_tools": settings.MCP_WRITE,
            "connect": "claude mcp add --transport http --scope user insurance <address of this app>/mcp"}
