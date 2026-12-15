import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_settings_table_is_up_to_date():
    """docs/snippets/settings.md is written from app/config.py and .env.example; a new setting needs a new run of the script."""
    r = subprocess.run([sys.executable, "scripts/settings-doc.py", "--check"], cwd=ROOT, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
