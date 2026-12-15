"""MCP endpoint: JSON-RPC handshake, tool list, a real tool call through the app, errors as answers."""
import json
from fastapi.testclient import TestClient

from app.api import app
from app.config import settings

client = TestClient(app)


def rpc(method, params=None, id_=1):
    r = client.post("/mcp", json={"jsonrpc": "2.0", "id": id_, "method": method, "params": params or {}})
    assert r.status_code == 200
    return r.json()


def test_initialize_and_tools():
    init = rpc("initialize")["result"]
    assert init["serverInfo"]["name"] == "insurance-bublex" and "tools" in init["capabilities"]
    names = {t["name"] for t in rpc("tools/list")["result"]["tools"]}
    assert {"pipeline_overview", "topic_records", "validate_setup", "flink_statements", "data_model", "data_settings"} <= names
    assert ("run_round" in names) == settings.MCP_WRITE


def test_notification_gets_no_answer():
    assert client.post("/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"}).status_code == 202


def test_static_tools_answer():
    out = rpc("tools/call", {"name": "flink_statements", "arguments": {}})["result"]
    assert out["isError"] is False and "insurance-gold-kpis" in out["content"][0]["text"]
    out = rpc("tools/call", {"name": "data_settings", "arguments": {}})["result"]
    assert "realistic_data" in out["content"][0]["text"]


def test_bad_tool_and_bad_key_are_answers_not_crashes():
    assert rpc("tools/call", {"name": "nope", "arguments": {}})["result"]["isError"] is True
    assert rpc("tools/call", {"name": "topic_records", "arguments": {"key": "x"}})["result"]["isError"] is True
    assert rpc("nothing")["error"]["code"] == -32601


def test_run_round_calls_the_api(monkeypatch):
    monkeypatch.setattr(settings, "MCP_WRITE", True)
    out = rpc("tools/call", {"name": "run_round", "arguments": {"customers": 0, "updates": 0, "sinks": ["kafka"]}})["result"]
    assert out["isError"] is True and "422" in out["content"][0]["text"]       # the route refuses an empty round: the tool reports it


def test_non_object_bodies_and_bad_arguments_are_clean_errors():
    for body in ("abc", 5, [1]):
        r = client.post("/mcp", json=body)
        assert r.status_code == 200 and (r.json()["error"]["code"] == -32600 if isinstance(r.json(), dict) else r.json()[0]["error"]["code"] == -32600)
    assert rpc("tools/call", {"name": "list_runs", "arguments": "x"})["error"]["code"] == -32602
    out = rpc("tools/call", {"name": "list_runs", "arguments": {"limit": "abc"}})["result"]
    assert out["isError"] and "must be a number" in out["content"][0]["text"] and "Error" not in out["content"][0]["text"]
    assert rpc("tools/call", {"name": "list_runs", "arguments": {"limit": 10 ** 9}})["result"]["isError"] is False   # clamped to 50


def test_cross_site_post_is_refused():
    msg = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
    assert client.post("/mcp", content=json.dumps(msg), headers={"content-type": "text/plain"}).status_code == 415
    assert client.post("/mcp", json=msg, headers={"origin": "http://evil.example"}).status_code == 403
    assert client.post("/mcp", json=msg, headers={"origin": "http://testserver"}).status_code == 200
