"""Measured counts for the bubble view and the repair of defects (app/features/pipeline.py).

The unit tests need no database and no broker. The test against a real PostgreSQL runs only when the environment configures one
(POSTGRES_ENABLED and the connection); it works in a schema of its own, which it removes again."""
import re
import uuid
from datetime import date, timedelta
from types import SimpleNamespace

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql

from app.api import app
from app.config import settings
from app.features import pipeline
from app.generator import TEXT
from app.sinks.postgres import connect, ensure_schema


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "OUTPUT_DIR", tmp_path)
    return TestClient(app)


# ---- the counts for the bubble view ---------------------------------------------------------------------------------------------
class FakeAdmin:
    """A broker with topics {name: {partition: (low, high)}}."""

    def __init__(self, topics, fail=None):
        self.topics, self.fail = topics, fail

    def list_topics(self, timeout=None):
        if self.fail:
            raise RuntimeError(self.fail)
        return SimpleNamespace(topics={t: SimpleNamespace(error=None, partitions={p: None for p in parts}) for t, parts in self.topics.items()})

    def list_offsets(self, spec, request_timeout=None):
        out = {}
        for tp, s in spec.items():
            lo, hi = self.topics[tp.topic][tp.partition]
            fut = SimpleNamespace(result=lambda timeout=None, v=(lo if type(s).__name__ == "EarliestSpec" else hi): SimpleNamespace(offset=v))
            out[tp] = fut
        return out


def fake_kafka(monkeypatch, topics=None, enabled=True, fail=None):
    k = SimpleNamespace(enabled=enabled, error=None, admin=FakeAdmin(topics or {}, fail))
    monkeypatch.setattr(pipeline, "KafkaSink", lambda: k)


def stations(client):
    r = client.get("/api/flow/counts")
    assert r.status_code == 200
    body = r.json()
    assert body["at"] > 0
    return {s["id"]: s for s in body["stations"]}


def test_counts_without_anything_switched_on_are_all_unmeasured_with_a_reason(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    monkeypatch.setattr(settings, "KAFKA_ENABLED", False)
    st = stations(client)
    assert list(st) == ["pg", "direct", "cdc", "curated", "violations", "gold"]
    assert all(not s["measured"] and s["value"] is None and s["reason"] for s in st.values())
    assert "switched off" in st["pg"]["reason"] and "switched off" in st["direct"]["reason"]


def test_counts_are_the_messages_of_every_partition_and_a_missing_topic_says_why(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    monkeypatch.setattr(settings, "CONNECT_URL", None)
    monkeypatch.setattr(settings, "CMF_URL", None)
    fake_kafka(monkeypatch, {settings.KAFKA_CUSTOMER_TOPIC: {0: (0, 10), 1: (5, 8)}, settings.CDC_CUSTOMER_TOPIC: {0: (0, 0)}})
    st = stations(client)
    assert st["direct"]["measured"] and st["direct"]["value"] == 13
    assert st["cdc"]["measured"] and st["cdc"]["value"] == 0
    assert not st["curated"]["measured"] and "Flink is not part of this setup" in st["curated"]["reason"]
    assert not st["violations"]["measured"] and "Flink is not part of this setup" in st["violations"]["reason"]


def test_a_missing_topic_of_a_part_that_is_set_up_is_not_called_absent(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    monkeypatch.setattr(settings, "CONNECT_URL", "http://connect:8083")
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True); monkeypatch.setattr(settings, "POSTGRES_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    monkeypatch.setattr(settings, "CMF_URL", "http://cmf")
    fake_kafka(monkeypatch, {settings.KAFKA_CUSTOMER_TOPIC: {0: (0, 4)}})
    st = stations(client)
    assert "does not exist yet" in st["cdc"]["reason"] and "does not exist yet" in st["curated"]["reason"]
    assert st["direct"]["measured"] and st["direct"]["value"] == 4


def test_a_broker_that_does_not_answer_never_raises(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    fake_kafka(monkeypatch, fail="Local: Broker transport failure http://user:s3cret@broker:9092")
    st = stations(client)
    assert all(not s["measured"] for s in st.values())
    assert "does not answer" in st["direct"]["reason"] and "s3cret" not in st["direct"]["reason"]


def test_a_failure_of_the_whole_read_is_still_an_answer(client, monkeypatch):
    def boom():
        raise RuntimeError("something unexpected")
    monkeypatch.setattr(pipeline, "flow_counts", boom)
    r = client.get("/api/flow/counts")
    assert r.status_code == 200 and all(not s["measured"] and s["reason"] for s in r.json()["stations"])


# ---- defects and repair without a database ---------------------------------------------------------------------------------------
def test_defects_and_repair_without_postgres_are_a_state_not_an_error(client, monkeypatch):
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", False)
    d = client.get("/api/defects")
    assert d.status_code == 200 and d.json()["available"] is False and d.json()["reason"]
    r = client.post("/api/repair", json={"limit": 5})
    assert r.status_code == 200 and r.json()["ok"] is False and r.json()["available"] is False and r.json()["repaired"] == 0


def test_repair_refuses_what_it_does_not_know(client):
    assert client.post("/api/repair", json={"rules": ["nope"], "limit": 5}).status_code == 422
    assert client.post("/api/repair", json={"rules": [], "limit": 5}).status_code == 422
    assert client.post("/api/repair", json={"limit": 0}).status_code == 422
    assert client.post("/api/repair", json={"limit": 5001}).status_code == 422


def row(**kw):
    base = dict(cust_id=77, first_name="Marie-Thérèse", last_name="Löffler", email_address="a.b@example.com", marital_status="Single",
                date_of_birth=date(1980, 5, 5), governance="", locale="en_US", health_status="Good", preferred_contact="Email", occupation="Teacher")
    return {**base, **kw}


ALL = set(pipeline.RULES)


def test_a_clean_row_needs_nothing():
    assert pipeline.repair_row(row(), ALL, ["example.com"], "en_US", date.today()) == {}


def test_a_missing_email_is_built_from_the_name_and_matches_the_rule():
    new = pipeline.repair_row(row(email_address=None), ALL, ["mail.test"], "en_US", date.today())
    assert new == {"email_address": "marie-therese.loeffler@mail.test"} and re.match(pipeline.EMAIL_RE, new["email_address"])


def test_a_malformed_email_that_only_lacks_the_ending_keeps_its_name_part():
    assert pipeline.repair_row(row(email_address="anna.k@firma"), ALL, ["x.test"], "en_US", date.today()) == {"email_address": "anna.k@firma.com"}
    junk = pipeline.repair_row(row(email_address="not an address"), ALL, ["x.test"], "en_US", date.today())
    assert re.match(pipeline.EMAIL_RE, junk["email_address"])
    assert "email_address" not in pipeline.repair_row(row(email_address="not an address"), {"missingmail"}, ["x.test"], "en_US", date.today())


def test_marital_status_follows_the_language_of_the_row():
    de = pipeline.repair_row(row(marital_status=None, locale="de"), ALL, ["x"], "en_US", date.today())["marital_status"]
    en = pipeline.repair_row(row(marital_status=None, locale="en_US"), ALL, ["x"], "de", date.today())["marital_status"]
    assert de in TEXT["de"]["marital"] and en in TEXT["en_US"]["marital"]
    by_words = pipeline.repair_row(row(marital_status=None, locale="", health_status="Gut"), ALL, ["x"], "en_US", date.today())["marital_status"]
    assert by_words in TEXT["de"]["marital"]
    by_table = pipeline.repair_row(row(marital_status=None, locale="", health_status="Good"), ALL, ["x"], "de", date.today())["marital_status"]
    assert by_table in TEXT["de"]["marital"]
    assert pipeline.repair_row(row(marital_status=None, locale="", health_status="Good"), ALL, ["x"], "en_US", date.today())["marital_status"] in TEXT["en_US"]["marital"]


def age_on(d: date, today: date) -> int:
    return today.year - d.year - ((today.month, today.day) < (d.month, d.day))


def years_ago(n: int, days: int = 0) -> date:
    """The date n whole years ago (the 28th at the latest, so no leap day), moved by `days`."""
    t = date.today()
    return date(t.year - n, t.month, min(t.day, 28)) + timedelta(days=days)


@pytest.mark.parametrize("dob", [years_ago(5), date(1900, 1, 1), years_ago(91, -1)])
def test_a_date_of_birth_out_of_range_lands_inside_it(dob):
    for cid in range(60):
        today = date.today()
        new = pipeline.repair_row(row(cust_id=cid, date_of_birth=dob), ALL, ["x"], "en_US", today)
        assert 18 <= age_on(new["date_of_birth"], today) <= 90


def test_a_date_of_birth_on_the_border_is_left_alone_and_a_missing_one_is_not_a_defect():
    today = date.today()
    for edge in (18, 90):
        assert pipeline.repair_row(row(date_of_birth=years_ago(edge)), ALL, ["x"], "en_US", today) == {}
    assert pipeline.repair_row(row(date_of_birth=None), ALL, ["x"], "en_US", today) == {}


def test_only_the_selected_rules_are_repaired():
    r = row(email_address=None, marital_status=None, date_of_birth=date(1900, 1, 1))
    assert set(pipeline.repair_row(r, {"missingmarital"}, ["x"], "en_US", date.today())) == {"marital_status"}
    assert set(pipeline.repair_row(r, ALL, ["x"], "en_US", date.today())) == {"email_address", "marital_status", "date_of_birth"}


def test_a_row_is_repaired_the_same_way_twice():
    r = row(email_address=None, marital_status=None, date_of_birth=date(1900, 1, 1))
    assert pipeline.repair_row(r, ALL, ["a", "b", "c"], "en_US", date.today()) == pipeline.repair_row(r, ALL, ["a", "b", "c"], "en_US", date.today())


def test_the_information_column_loses_only_the_repaired_tags():
    assert pipeline.tags_after("missingmail,outofrangeage", {"missingmail"}) == "outofrangeage"
    assert pipeline.tags_after("missingmail", {"missingmail"}) == "" and pipeline.tags_after(None, {"x"}) == ""


# ---- against a real PostgreSQL ------------------------------------------------------------------------------------------------------
@pytest.fixture
def pgschema(monkeypatch):
    """A schema of its own in the configured PostgreSQL; skipped when none is configured or reachable.
    Set POSTGRES_ADMIN_USER and POSTGRES_ADMIN_PASSWORD when the generator's user may not create schemas."""
    if not settings.POSTGRES_ENABLED:
        pytest.skip("no PostgreSQL configured in the environment")
    if settings.POSTGRES_ADMIN_PASSWORD:             # creating a schema needs more than the generator's own user
        monkeypatch.setattr(settings, "POSTGRES_USER", settings.POSTGRES_ADMIN_USER)
        monkeypatch.setattr(settings, "POSTGRES_PASSWORD", settings.POSTGRES_ADMIN_PASSWORD)
    name = "bx_test_" + uuid.uuid4().hex[:8]
    try:
        with connect() as conn:
            ensure_schema(conn, name)
    except psycopg.Error as e:
        pytest.skip(f"PostgreSQL not usable: {str(e).splitlines()[0]}")
    monkeypatch.setattr(settings, "POSTGRES_SCHEMA", name)
    yield name
    with connect(autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA {s} CASCADE").format(s=sql.Identifier(name)))


def add(conn, schema, first, last, email, marital, dob, gov="", locale="en_US"):
    return conn.execute(sql.SQL("""INSERT INTO {t} (first_name, last_name, email_address, marital_status, date_of_birth, governance, locale)
        VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING cust_id""").format(t=sql.Identifier(schema, "customers")),
        (first, last, email, marital, dob, gov, locale)).fetchone()[0]


def test_defects_are_counted_on_the_real_columns_and_not_on_the_governance_column(client, pgschema):
    ok_dob = years_ago(40)
    with connect() as conn:
        add(conn, pgschema, "Clean", "Row", "c@r.com", "Single", ok_dob, gov="missingmail,wrongmail")        # the tags lie: the row is clean
        add(conn, pgschema, "No", "Mail", None, "Single", ok_dob)
        add(conn, pgschema, "Bad", "Mail", "bad@host", "Single", ok_dob)
        add(conn, pgschema, "Empty", "Mail", "", "Single", ok_dob)                                      # not null, not an address
        add(conn, pgschema, "No", "Marital", "n@m.com", None, ok_dob)
        add(conn, pgschema, "Young", "One", "y@o.com", "Single", years_ago(17))
        add(conn, pgschema, "Old", "One", "o@o.com", "Single", date(1900, 1, 1))
        add(conn, pgschema, "No", "Birth", "n@b.com", "Single", None)                                  # no date of birth: Flink does not count it
        conn.commit()
    d = client.get("/api/defects").json()
    assert d["available"] and d["total"] == 8
    by = {r["id"]: r["count"] for r in d["rules"]}
    assert by == {"missingmail": 1, "wrongmail": 2, "missingmarital": 1, "outofrangeage": 2} and d["defective"] == 6


def test_a_repair_fixes_the_rows_in_one_transaction_and_every_row_is_an_update(client, pgschema):
    dob = years_ago(40)
    with connect() as conn:
        a = add(conn, pgschema, "Heinz", "Müller", None, None, date(1900, 1, 1), gov="missingmail,missingmarital,outofrangeage", locale="de")
        b = add(conn, pgschema, "Ann", "Lee", "ann@host", "Single", dob, gov="wrongmail")
        c = add(conn, pgschema, "Fine", "One", "f@o.com", "Single", dob)
        conn.commit()
        before = conn.execute(sql.SQL("SELECT cust_id, updated_at FROM {t}").format(t=sql.Identifier(pgschema, "customers"))).fetchall()
    r = client.post("/api/repair", json={"limit": 50}).json()
    assert r["ok"] and r["repaired"] == 2
    assert r["by_rule"] == {"missingmail": 1, "wrongmail": 1, "missingmarital": 1, "outofrangeage": 1}
    assert r["after"]["defective"] == 0 and {s["cust_id"] for s in r["sample"]} == {a, b}
    first = next(s for s in r["sample"] if s["cust_id"] == a)
    assert first["before"]["email_address"] is None and first["after"]["governance"] == "" and first["after"]["marital_status"] in TEXT["de"]["marital"]
    assert client.get("/api/defects").json()["defective"] == 0
    with connect() as conn:
        rows = {x[0]: x for x in conn.execute(sql.SQL("SELECT cust_id, email_address, updated_at, governance FROM {t}").format(t=sql.Identifier(pgschema, "customers")))}
    old = dict(before)
    assert rows[a][2] > old[a] and rows[b][2] > old[b] and rows[c][2] == old[c]       # updated_at moved for the repaired rows only
    assert rows[b][1] == "ann@host.com" and rows[b][3] == ""


def test_the_limit_and_the_rule_choice_decide_what_is_repaired(client, pgschema):
    dob = years_ago(40)
    with connect() as conn:
        ids = [add(conn, pgschema, f"N{i}", "Mail", None, None, dob) for i in range(5)]
        conn.commit()
    r = client.post("/api/repair", json={"rules": ["missingmail"], "limit": 2}).json()
    assert r["repaired"] == 2 and r["by_rule"]["missingmail"] == 2 and r["by_rule"]["missingmarital"] == 0
    left = {x["id"]: x["count"] for x in client.get("/api/defects").json()["rules"]}
    assert left["missingmail"] == 3 and left["missingmarital"] == 5            # the other rule was not touched
    assert {s["cust_id"] for s in r["sample"]} == set(ids[-2:])                # the newest first
    assert client.post("/api/repair", json={"rules": ["wrongmail"], "limit": 10}).json()["repaired"] == 0


def test_a_failing_repair_changes_nothing(client, pgschema, monkeypatch):
    dob = years_ago(40)
    with connect() as conn:
        add(conn, pgschema, "A", "B", None, None, dob)
        conn.commit()
    with monkeypatch.context() as m:
        m.setattr(pipeline, "repair_row", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
        r = client.post("/api/repair", json={"limit": 5}).json()
    assert r["ok"] is False and "Nothing was changed" in r["reason"] and r["repaired"] == 0
    assert client.get("/api/defects").json()["defective"] == 1


def test_the_flow_counts_read_the_customers_of_the_table(client, pgschema, monkeypatch):
    fake_kafka(monkeypatch, enabled=False)
    with connect() as conn:
        for i in range(3):
            add(conn, pgschema, "A", str(i), "a@b.co", "Single", date(1980, 1, 1))
        conn.commit()
    pg = stations(client)["pg"]
    assert pg["measured"] and pg["value"] == 3 and pg["unit"] == "customers"
