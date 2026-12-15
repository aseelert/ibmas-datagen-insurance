"""Logging: one line per event on stdout (for `oc logs`), and the newest lines in memory for the Logs view.

Every line has a time, a level, the event name, the id of the HTTP request it belongs to (`rid`) and key=value details.
Secrets never reach a line: passwords in URLs and in key=value pairs are replaced before anything is written.

    LOG_LEVEL   DEBUG | INFO | WARNING | ERROR (default INFO; DEBUG=true is the same as LOG_LEVEL=DEBUG)
    LOG_FORMAT  text | json (default text; json is one JSON object per line for a log collector)

What the console shows at INFO: a block at start (what runs, which release, where to open it, what it writes to), the state of
every service and every change of it, and every action (generation, send, streaming round, validation, changed settings).
What it does not show at INFO: a line per HTTP request that worked, and the web server's own chatter. A request that was refused
is a WARNING with its reason, an unexpected error an ERROR with its traceback. LOG_LEVEL=DEBUG adds every request.
"""
from __future__ import annotations

import collections
import itertools
import json
import logging
import os
import sys
import threading
from datetime import datetime, timezone
from typing import Any, Optional

import structlog
from structlog.contextvars import get_contextvars, merge_contextvars

from .config import settings
from .redact import scrub

LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40}
SECRET_KEYS = ("password", "passwd", "secret", "token", "api_key", "apikey", "user_info", "authorization")

_lock = threading.Lock()
_buffer: collections.deque = collections.deque(maxlen=max(50, settings.LOG_BUFFER_LINES))
_seq = itertools.count(1)
_state = {"level": "INFO", "format": "text", "ready": False}


def level() -> str:
    return _state["level"]


def set_level(name: str) -> str:
    """Change what is logged, on this pod, until it restarts."""
    name = str(name).upper()
    if name not in LEVELS:
        raise ValueError(f"Log level must be one of {', '.join(LEVELS)}")
    _state["level"] = name
    logging.getLogger().setLevel(LEVELS[name])
    _quiet_clients()
    return name


def _quiet_clients() -> None:
    """The HTTP client library writes a line for every call that worked (one per Schema Registry request): only at DEBUG."""
    lvl = logging.DEBUG if _state["level"] == "DEBUG" else logging.WARNING
    for name in ("httpx", "httpx2", "httpcore"):
        logging.getLogger(name).setLevel(lvl)


def _clean(key: str, value: Any) -> Any:
    if any(k in key.lower() for k in SECRET_KEYS):
        return "***" if value not in (None, "") else value
    if isinstance(value, str):
        return scrub(value)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return scrub(str(value))[:1500]


def _text(entry: dict[str, Any]) -> str:
    fields = " ".join(f"{k}={json.dumps(v) if isinstance(v, str) and (' ' in v or '=' in v or not v) else v}"
                      for k, v in entry["fields"].items())
    head = f"{entry['ts']} {entry['level']:<7} {entry['event']}" + (f" rid={entry['rid']}" if entry["rid"] else "")
    return head + (" " + fields if fields else "") + ("\n" + entry["exception"] if entry.get("exception") else "")


def _record(lvl: str, logger: str, event: str, fields: dict[str, Any], exception: Optional[str] = None) -> None:
    """One log event: into the memory buffer and onto stdout."""
    rid = fields.pop("rid", None) or get_contextvars().get("rid")
    entry = {"ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"), "level": lvl,
             "logger": logger, "event": scrub(event)[:600], "rid": rid,
             "fields": {k: _clean(k, v) for k, v in fields.items()}, "exception": scrub(exception)[:8000] if exception else None}
    with _lock:
        entry["seq"] = next(_seq)
        _buffer.append(entry)
    line = json.dumps({k: v for k, v in entry.items() if v not in (None, {})}, default=str) if _state["format"] == "json" else _text(entry)
    try:
        sys.stdout.write(line + "\n")
        sys.stdout.flush()
    except Exception:                                 # a closed stdout must never break the request that logged
        pass


def _structlog_sink(logger: Any, method: str, event: dict[str, Any]) -> dict[str, Any]:
    lvl = {"warn": "WARNING", "exception": "ERROR", "critical": "ERROR", "fatal": "ERROR"}.get(method, method.upper())
    if LEVELS.get(lvl, 20) >= LEVELS[_state["level"]]:
        exc = event.pop("exception", None)
        _record(lvl, event.pop("logger", None) or "bublex", str(event.pop("event", "")), event, exc)
    raise structlog.DropEvent                         # written above, nothing is left for structlog to print


class _StdlibHandler(logging.Handler):
    """Lines of `logging` users (uvicorn, libraries, modules that use logging.getLogger) get the same form and the same buffer."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if record.name == "uvicorn.access":       # every request is logged once, by the request line of this application
                return
            lvl = "ERROR" if record.levelno >= 40 else "WARNING" if record.levelno >= 30 else "INFO" if record.levelno >= 20 else "DEBUG"
            exc = logging.Formatter().formatException(record.exc_info) if record.exc_info else None
            extra = {k: v for k, v in record.__dict__.items() if k not in _STD_ATTRS and not k.startswith("_")}
            _record(lvl, record.name, record.getMessage(), extra, exc)
        except Exception:
            self.handleError(record)


_STD_ATTRS = set(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {"message", "asctime", "color_message", "taskName"}


def setup() -> None:
    """Called once at start (API and CLI). Safe to call again."""
    if _state["ready"]:
        return
    _state["format"] = "json" if os.environ.get("LOG_FORMAT", "text").lower() == "json" else "text"
    wanted = "DEBUG" if settings.DEBUG else str(settings.LOG_LEVEL).upper()
    _state["level"] = wanted if wanted in LEVELS else "INFO"
    structlog.configure(processors=[merge_contextvars, structlog.processors.format_exc_info, _structlog_sink],
                        wrapper_class=structlog.BoundLogger, cache_logger_on_first_use=False)
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    root.addHandler(_StdlibHandler())
    root.setLevel(LEVELS[_state["level"]])
    quiet_server()                                    # uvicorn brings its own handlers and chatter: see there
    for noisy in ("urllib3", "faker", "asyncio", "multipart"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    _quiet_clients()
    _state["ready"] = True


class _ServerNoise(logging.Filter):
    """The web server announces its start and stop in five lines of its own. One of them carries the address it listens on:
    that one is handed to `on_listen`, all of them are dropped (warnings and errors pass)."""

    def __init__(self, on_listen=None):
        super().__init__()
        self.on_listen = on_listen

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.WARNING:
            return True
        msg = str(record.msg)
        if msg.startswith("Uvicorn running on") and self.on_listen:
            try:
                a = record.args if isinstance(record.args, tuple) else ()
                self.on_listen(f"{a[0]}://{a[1]}:{a[2]}" if len(a) >= 3 else None)
            except Exception:
                pass
        return False


def quiet_server(on_listen=None) -> None:
    """Called when the application starts: by then the web server has installed its own log handlers, which print every
    request ("GET /healthz 200 OK") and its start-up chatter in another format. Its lines go through ours instead, and only
    warnings and errors remain."""
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        lg = logging.getLogger(name)
        lg.handlers, lg.propagate = [], True
        lg.filters = [f for f in lg.filters if not isinstance(f, _ServerNoise)]
    logging.getLogger("uvicorn.access").disabled = True     # every request is logged once, by the request line of this application
    logging.getLogger("uvicorn.error").addFilter(_ServerNoise(on_listen))


def banner(title: str, rows: list[tuple[str, str]], event: str = "started", **fields: Any) -> None:
    """The block at the start of the console output. In text form a few aligned lines that a person reads first; as JSON one
    line. The same facts go into the log buffer as one event, so the Logs view shows them too."""
    if _state["format"] == "text":
        width = max([len(k) for k, _ in rows] + [8])
        rule = "-" * 78
        block = [rule, "  " + title, rule] + [f"  {k:<{width}}  {scrub(str(v))}" for k, v in rows if v not in (None, "")] + [rule]
        try:
            sys.stdout.write("\n".join(block) + "\n")
            sys.stdout.flush()
        except Exception:
            pass
        with _lock:                                       # into the buffer only: the block above already said it on the console
            _buffer.append({"ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"), "level": "INFO",
                            "logger": "bublex", "event": event, "rid": None, "fields": {k: _clean(k, v) for k, v in fields.items()},
                            "exception": None, "seq": next(_seq)})
    else:
        _record("INFO", "bublex", event, dict(fields))


def lines(min_level: str = "DEBUG", q: str = "", after: int = 0, limit: int = 300, rid: str = "") -> dict[str, Any]:
    """The newest lines of this pod, oldest first."""
    floor = LEVELS.get(str(min_level).upper(), 10)
    needle = q.lower().strip()
    with _lock:
        kept = list(_buffer)
    out = [e for e in kept if LEVELS[e["level"]] >= floor and e["seq"] > after and (not rid or e["rid"] == rid)
           and (not needle or needle in _text(e).lower())]
    counts = {k: sum(1 for e in kept if e["level"] == k) for k in LEVELS}
    return {"level": _state["level"], "format": _state["format"], "pod": settings.POD_NAME, "kept": len(kept),
            "capacity": _buffer.maxlen, "counts": counts, "last": kept[-1]["seq"] if kept else 0,
            "lines": out[-max(1, min(int(limit), 1000)):]}
