"""Which Host names this app answers to when a browser asks. A page of an attacker can make its own name point to this
machine (DNS rebinding). Then Origin and Host are both the attacker's name and look the same, so the names must be known."""
from __future__ import annotations

import ipaddress
import os
from urllib.parse import urlsplit

from .config import settings

ALWAYS = {"localhost", "127.0.0.1", "::1", "insurance-datagen"}
INTERNAL_SUFFIXES = (".svc", ".svc.cluster.local", ".localhost")


def hostname_of(value: str) -> str:
    """The name in a Host header or an Origin ('host:port', 'http://host:port/', '[::1]:8087'), lower case, without port."""
    value = value.strip().lower()
    if "://" in value:
        value = value.split("://", 1)[1]
    value = value.split("/", 1)[0].rsplit("@", 1)[-1]
    if value.startswith("["):
        return value[1:].split("]", 1)[0]
    return value.rsplit(":", 1)[0] if value.count(":") == 1 else value


def _is_ip(name: str) -> bool:
    try:
        ipaddress.ip_address(name)
        return True
    except ValueError:
        return False


def configured() -> set[str]:
    """The names an operator told us (or that the platform gives us)."""
    names = set(ALWAYS)
    for raw in (settings.POD_NAME, os.environ.get("HOSTNAME", "")):
        if raw and raw != "local":
            names.add(hostname_of(raw))
    public = os.environ.get("PUBLIC_URL", "").strip()
    if public:
        names.add(urlsplit(public if "://" in public else f"//{public}").hostname or "")
    names.update(hostname_of(h) for h in settings.ALLOWED_HOSTS.split(",") if h.strip())
    names.discard("")
    return names


def open_by_platform() -> bool:
    """In a pod behind a Route nobody told us the Route host (it is made by the cluster). The router only passes its own
    host to the pod, so the check is left to it until PUBLIC_URL or ALLOWED_HOSTS is set."""
    in_pod = bool(os.environ.get("KUBERNETES_SERVICE_HOST"))
    return in_pod and not os.environ.get("PUBLIC_URL", "").strip() and not settings.ALLOWED_HOSTS.strip()


def host_allowed(host_header: str) -> bool:
    """True when a request with this Host header may come from a browser page. An IP address cannot be rebound."""
    name = hostname_of(host_header)
    if not name:
        return False
    if _is_ip(name) or name in configured() or name.endswith(INTERNAL_SUFFIXES):
        return True
    return open_by_platform()
