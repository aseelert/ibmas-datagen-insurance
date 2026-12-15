"""Keep credentials out of everything that is shown, returned or logged."""
from __future__ import annotations

import re

# scheme://user:password@host  or  scheme://token@host
_URL_CRED = re.compile(r"(?P<scheme>[a-zA-Z][a-zA-Z0-9+.\-]*://)(?P<user>[^/@:\s]+)(?::(?P<pw>[^/@\s]*))?@")
_KEY_VALUE = re.compile(r"(?i)\b(password|passwd|secret|token|api[_-]?key|sasl\.password|basic\.auth\.user\.info)\b(\s*[=:]\s*)(\"[^\"]*\"|'[^']*'|[^\s,;&]+)")


def mask_url(text: object) -> str:
    """A URL, or a text that contains URLs, with the password (or a bare token) in the address replaced by ***."""
    return _URL_CRED.sub(lambda m: f"{m['scheme']}{m['user']}:***@" if m["pw"] is not None else f"{m['scheme']}***@", str(text))


def scrub(text: object) -> str:
    """For log lines and error texts: credentials in URLs and in key=value pairs are replaced by ***."""
    return _KEY_VALUE.sub(lambda m: f"{m[1]}{m[2]}***", mask_url(text))
