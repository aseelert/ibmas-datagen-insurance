"""Credentials in URLs are hidden completely, and a browser page cannot reach the write endpoints under a foreign name."""
import json

from fastapi.testclient import TestClient

from app.api import app
from app.config import settings
from app.connections import _masked
from app.hosts import host_allowed
from app.redact import mask_url, scrub

client = TestClient(app)


def test_password_with_at_sign_or_space_is_hidden_completely():
    assert mask_url("https://svc:Pa@ss-word9@connect.example.com:8083") == "https://svc:***@connect.example.com:8083"
    assert mask_url("http://u:pa ss w@h:1/x?a=b@c") == "http://u:***@h:1/x?a=b@c"
    assert mask_url("http://token@h/p") == "http://***@h/p"
    assert mask_url("http://h:8081") == "http://h:8081"
    assert "ss-word9" not in scrub("calling https://svc:Pa@ss-word9@connect.example.com now")
    assert mask_url("see https://a:b@h/x and me@x.com ok") == "see https://a:***@h/x and me@x.com ok"


def test_masked_url_is_recognised_again():
    for url in ("https://svc:Pa@ss-word9@connect.example.com:8083", "http://u:pa ss@h:1", "http://tok@h"):
        assert _masked(mask_url(url))
    assert not _masked("http://user:real@h") and not _masked("http://h:8081")


def test_host_names(monkeypatch):
    monkeypatch.setattr(settings, "ALLOWED_HOSTS", "datagen.example.com, Other.Example")
    monkeypatch.setenv("PUBLIC_URL", "https://route.apps.example.com/")
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    for ok in ("localhost:8087", "127.0.0.1:8087", "[::1]:8087", "192.168.1.5", "datagen.example.com", "other.example:80",
               "route.apps.example.com", "insurance-datagen.confluent.svc:8087", "insurance-datagen"):
        assert host_allowed(ok), ok
    for bad in ("evil.example.com", "evil.example.com:8087", ""):
        assert not host_allowed(bad), bad


def test_pod_without_known_route_host_leaves_it_to_the_router(monkeypatch):
    monkeypatch.setattr(settings, "ALLOWED_HOSTS", "")
    monkeypatch.delenv("PUBLIC_URL", raising=False)
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
    assert host_allowed("insurance-datagen-confluent.apps.cluster.example")
    monkeypatch.setenv("PUBLIC_URL", "https://insurance-datagen-confluent.apps.cluster.example")
    assert not host_allowed("evil.example.com")


def test_dns_rebinding_is_refused_for_writes_and_mcp(monkeypatch):
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    evil = {"Host": "evil.example.com", "Origin": "http://evil.example.com"}
    r = client.put("/api/logs/level", json={"level": "INFO"}, headers=evil)
    assert r.status_code == 403 and "ALLOWED_HOSTS" in r.json()["detail"]
    msg = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
    assert client.post("/mcp", json=msg, headers=evil).status_code == 403
    good = {"Host": "localhost:8087", "Origin": "http://localhost:8087"}
    assert client.post("/mcp", json=msg, headers=good).status_code == 200
    assert client.put("/api/logs/level", json={"level": "INFO"}, headers=good).status_code != 403
    assert client.put("/api/logs/level", json={"level": "INFO"}, headers={"Host": "evil.example.com"}).status_code != 403  # curl: no Origin
