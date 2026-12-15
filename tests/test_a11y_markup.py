"""The keyboard and screen reader rules of the UI, checked on the served files (the browser run is a manual check)."""
from fastapi.testclient import TestClient

from app.api import app


def test_dialogs_trap_focus_and_rows_are_keyboard_reachable():
    c = TestClient(app)
    js = c.get("/static/app.js").text
    assert "function syncModal" in js and ".inert" in js and "e.key === 'Tab'" in js
    for hook in ('tabindex="0" data-row=', 'tabindex="0" data-log=', 'tabindex="0" data-run=', 'role="button" tabindex="0" class="fn fn-'):
        assert hook in js, hook
    assert "e.key === ' '" in js
    # the service card is no longer a button around other controls; its title is the button
    assert 'data-svc="${svc.id}" tabindex' not in js and 'class="svc-open"' in js


def test_flink_texts_match_the_open_source_support():
    c = TestClient(app)
    html = c.get("/").text
    assert "no statements API" not in html and "JobManager REST" in html
    assert "no statements API" not in html.replace("\n", " ")
