"""Keep credentials out of everything that is shown, returned or logged."""
from __future__ import annotations

import re

# scheme://user:password@host  or  scheme://token@host. The password may hold a raw @ (the host starts after the LAST @ of the
# address part, as urllib and requests read it), so the address part is taken up to the first / ? or #.
_SCHEME = re.compile(r"[a-zA-Z][a-zA-Z0-9+.\-]*://")
_URL_IN_TEXT = re.compile(r"(?P<scheme>[a-zA-Z][a-zA-Z0-9+.\-]*://)(?P<auth>[^/?#\s]*@[^/?#\s]*)")
_KEY_VALUE = re.compile(r"(?i)\b(password|passwd|secret|token|api[_-]?key|sasl\.password|basic\.auth\.user\.info)\b(\s*[=:]\s*)(\"[^\"]*\"|'[^']*'|[^\s,;&]+)")


def _mask_authority(auth: str) -> str:
    userinfo, sep, host = auth.rpartition("@")
    if not sep:
        return auth
    user, colon, _ = userinfo.partition(":")
    return f"{user}:***@{host}" if colon else f"***@{host}"


def mask_url(text: object) -> str:
    """A URL, or a text that contains URLs, with the password (or a bare token) in the address replaced by ***.
    A text that is one URL is read as a whole, so a password with a space or a raw @ is hidden completely."""
    value = str(text)
    head = _SCHEME.match(value.lstrip())
    if head and not value.lstrip().startswith(("<", "(")):
        lead = value[:len(value) - len(value.lstrip())]
        rest = value.lstrip()[head.end():]
        auth, tail = rest, ""
        for i, ch in enumerate(rest):
            if ch in "/?#":
                auth, tail = rest[:i], rest[i:]
                break
        user = auth.rpartition("@")[0].partition(":")[0]
        if "@" in auth and not re.search(r"\s", user):          # a space before the first colon is a sentence, not a URL
            return f"{lead}{head.group(0)}{_mask_authority(auth)}{tail}"
        return value
    return _URL_IN_TEXT.sub(lambda m: f"{m['scheme']}{_mask_authority(m['auth'])}", value)


def scrub(text: object) -> str:
    """For log lines and error texts: credentials in URLs and in key=value pairs are replaced by ***."""
    return _KEY_VALUE.sub(lambda m: f"{m[1]}{m[2]}***", mask_url(text))
