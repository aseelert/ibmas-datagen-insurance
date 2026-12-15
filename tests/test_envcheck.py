"""check-env: every setting is in .env.example, and unknown names (typos) and bad values are found."""
import re
from pathlib import Path

from app import envcheck
from app.cli import check_env

ROOT = Path(__file__).resolve().parent.parent


def example_names():
    return set(re.findall(r"^#?([A-Z][A-Z0-9_]+)=", (ROOT / ".env.example").read_text(), re.M))


def test_example_lists_every_setting():
    platform = {"HOSTNAME", "APP_RELEASE", "APP_BUILT", "KUBE_API_URL", "KUBE_NAMESPACE", "KUBE_NAMESPACE_FILE",
                "KUBE_TOKEN_FILE", "KUBE_CA_FILE", "CRON_NAME", "CRON_CONFIGMAP"}
    missing = set(envcheck.known()) - example_names() - platform
    assert not missing, f".env.example lacks {sorted(missing)}"


def test_example_has_no_unknown_name():
    assert not envcheck.unknown(example_names(), strict=True)


def test_example_file_passes(capsys):
    assert check_env(str(ROOT / ".env.example")) == 0
    assert "no unknown settings" in capsys.readouterr().out


def test_typo_and_bad_value_fail(tmp_path, capsys):
    f = tmp_path / "datagen.env"
    f.write_text("KAFKA_ENABLED=true\nKAFKA_BOOTSTRAP_SERVER=broker:29092\nSTREAM_CUSTOMERS=five\n"
                 "CONNECT_URL=http://connect:8083 # comment\nPOSTGRES_HOST=a\nPOSTGRES_HOST=b\nFOO_BAR=1\n")
    assert check_env(str(f)) == 1
    out = capsys.readouterr().out
    assert "KAFKA_BOOTSTRAP_SERVER, did you mean KAFKA_BOOTSTRAP_SERVERS?" in out
    assert "STREAM_CUSTOMERS" in out and "invalid value" in out
    assert "comment after the value" in out
    assert "POSTGRES_HOST is set twice" in out
    assert "unknown setting FOO_BAR" in out          # an env file is checked strictly


def test_environment_ignores_system_and_kubernetes_names(monkeypatch):
    for k, v in {"PATH": "/bin", "HOME": "/root", "PYTHON_VERSION": "3.15", "KAFKA_SERVICE_HOST": "10.0.0.1",
                 "POSTGRES_PORT_5432_TCP_ADDR": "10.0.0.2", "CONNECT_SERVICE_PORT_HTTPS": "8083"}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setenv("ORACLE_USER", "SYSTEM")                     # a typo with a generator prefix
    names = [n for n, _ in envcheck.unknown(__import__("os").environ, strict=False)]
    assert "ORACLE_USER" in names
    assert not {"PATH", "HOME", "PYTHON_VERSION", "KAFKA_SERVICE_HOST", "POSTGRES_PORT_5432_TCP_ADDR",
                "CONNECT_SERVICE_PORT_HTTPS"} & set(names)


def test_ui_overrides_are_named(tmp_path, monkeypatch, capsys):
    from app import connections
    from app.config import settings
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    monkeypatch.setattr(settings, "ALLOW_UI_CONNECTIONS", True)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:29092")
    assert check_env(None) == 0
    assert "no setting was changed on the Connections page" in capsys.readouterr().out
    (tmp_path / connections.FILE_NAME).write_text('{"KAFKA_BOOTSTRAP_SERVERS": "other:9092", "KAFKA_PARTITIONS": "x"}')
    assert check_env(None) == 1
    out = capsys.readouterr().out
    assert "wins over the environment: KAFKA_BOOTSTRAP_SERVERS" in out
    assert "not in use: KAFKA_BOOTSTRAP_SERVERS" in out
    assert "KAFKA_PARTITIONS" in out


def test_file_check_says_the_ui_wins(capsys):
    check_env(str(ROOT / ".env.example"))
    assert "wins over them" in capsys.readouterr().out
