"""Language names. A person may write en, en_US, de or de_DE (any case, "-" or "_"): all four are accepted wherever a language is
set. Inside, the generator knows two: "en_US" and "de". Messages to Kafka and the silver topic carry the short code, "en" or "de"."""

ALIASES = {"en": "en_US", "en_us": "en_US", "de": "de", "de_de": "de"}


def canonical(value) -> str:
    """The generator's own name for a language: "en_US" or "de"."""
    key = value.strip().lower().replace("-", "_") if isinstance(value, str) else None
    if key not in ALIASES:
        raise ValueError("Language must be en or de (en_US and de_DE mean the same).")
    return ALIASES[key]


def code(value) -> str:
    """The short code of a language, as written to Kafka: "en" or "de"."""
    return canonical(value).split("_")[0].lower()
