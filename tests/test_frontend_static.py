"""The web UI is plain JavaScript without a test runner: these checks keep the fixes of the UI bugs in place."""
from pathlib import Path

STATIC = Path(__file__).resolve().parent.parent / "app" / "static"
TEMPLATES = Path(__file__).resolve().parent.parent / "app" / "templates"


def read(base: Path, name: str) -> str:
    return (base / name).read_text(encoding="utf-8")


def test_mode_change_is_announced_and_the_repair_card_listens():
    assert "emit('mode'" in read(STATIC, "app.js")
    assert "bublex:mode" in read(STATIC, "repair.js")


def test_newest_records_use_the_value_formatter():
    js = read(STATIC, "analytics.js")
    assert "${fv(c, r.row[c])}" in js and "const cell = v =>" not in js
    assert "864e5" in js                       # Debezium DATE: days since 1970


def test_demo_subtitles_use_a_block_for_the_ellipsis():
    assert ".dm-sub" in read(STATIC, "demo.css") and 'class="dm-sub"' in read(STATIC, "demo.js")


def test_small_text_fixes():
    app = read(STATIC, "app.js")
    assert "!r.counts.warn ? 'Nothing checked'" in app
    assert "plural(runs.length, 'round')" in app
    assert "Records in silver.customers" in read(STATIC, "analytics.js")
    assert 'id="flowReplay" disabled' in read(TEMPLATES, "index.html")
    assert "dmFormatWarn" in read(TEMPLATES, "_demo.html") and "dmFormatWarn" in read(STATIC, "demo.js")
