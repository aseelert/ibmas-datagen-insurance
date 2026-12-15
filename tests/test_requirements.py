"""Every third party module the app imports must be in requirements.txt: the test venv has more packages than the image."""
import ast
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TRANSITIVE = {"fastavro", "starlette"}          # installed by confluent-kafka[avro] and fastapi
ALIAS = {"confluent_kafka": "confluent-kafka", "psycopg": "psycopg", "pydantic_settings": "pydantic-settings", "jinja2": "jinja2"}


def test_runtime_imports_are_in_requirements():
    wanted = {re.split(r"[\[<>=]", l.strip())[0].lower().replace("_", "-") for l in (ROOT / "requirements.txt").read_text().splitlines() if l.strip() and not l.startswith("#")}
    missing = set()
    for f in (ROOT / "app").rglob("*.py"):
        for node in ast.walk(ast.parse(f.read_text())):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module] if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module else []
            for n in names:
                top = n.split(".")[0]
                if top in sys.stdlib_module_names or top == "app" or top in TRANSITIVE:
                    continue
                if ALIAS.get(top, top).lower().replace("_", "-") not in wanted:
                    missing.add(top)
    assert not missing, f"imported but not in requirements.txt: {sorted(missing)}"
