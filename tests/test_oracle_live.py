"""Live tests against a real Oracle database (Oracle Database Free 23ai, set up as in the IBM Data Replication demo).

Skipped unless TEST_ORACLE_DSN is set, for example:

    docker run -d --name oracle-free -p 1521:1521 -e ORACLE_PWD=<password> -e ORACLE_CHARACTERSET=AL32UTF8 \
        -e ENABLE_ARCHIVELOG=true -e ENABLE_FORCE_LOGGING=true container-registry.oracle.com/database/free:23.26.3.0
    TEST_ORACLE_DSN=localhost:1521/FREEPDB1 TEST_ORACLE_PASSWORD=<password> python -m pytest tests/test_oracle_live.py

The tests log in as TEST_ORACLE_USER (default SYSTEM), like the generator in that stack, and work in a schema of their own
(DGTEST_xxxx) that the generator creates with ORACLE_SCHEMA_PASSWORD and the tests drop at the end.
"""
import os
import secrets

import pytest

oracledb = pytest.importorskip("oracledb")

from app import probe, service  # noqa: E402
from app.config import settings  # noqa: E402
from app.generator import InsuranceDataGenerator  # noqa: E402
from app.records import customer_record, policy_record  # noqa: E402
from app.sinks.oracle import OracleSink  # noqa: E402

DSN = os.environ.get("TEST_ORACLE_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="set TEST_ORACLE_DSN=localhost:1521/FREEPDB1 (and TEST_ORACLE_PASSWORD) to run against Oracle")
USER = os.environ.get("TEST_ORACLE_USER", "SYSTEM")
PASSWORD = os.environ.get("TEST_ORACLE_PASSWORD", "")
SCHEMA = f"DGTEST_{secrets.token_hex(2).upper()}"
RULES = {"missing_emails": 5, "malformed_emails": 2, "missing_marital_status": 3, "out_of_range_ages": 1}


def admin():
    return oracledb.connect(user=USER, password=PASSWORD, dsn=DSN)


def q(sql, **binds):
    with admin() as c, c.cursor() as cur:
        cur.execute(sql, binds)
        return cur.fetchall()


@pytest.fixture(scope="module", autouse=True)
def schema():
    yield SCHEMA
    with admin() as c, c.cursor() as cur:            # only the schema these tests created
        cur.execute("SELECT COUNT(*) FROM all_users WHERE username = :u", u=SCHEMA)
        if cur.fetchone()[0]:
            cur.execute(f"DROP USER {SCHEMA} CASCADE")


@pytest.fixture(autouse=True)
def oracle_settings(monkeypatch):
    for key, value in {"ORACLE_ENABLED": True, "ORACLE_CONNECTION_STRING": DSN, "ORACLE_USERNAME": USER, "ORACLE_PASSWORD": PASSWORD,
                       "ORACLE_SCHEMA": SCHEMA.lower(), "ORACLE_SCHEMA_PASSWORD": "Dg_" + secrets.token_hex(8),
                       "ORACLE_CUSTOMERS_TABLE": "ibmas_customers", "ORACLE_POLICIES_TABLE": "ibmas_policies",
                       "KAFKA_ENABLED": False, "POSTGRES_ENABLED": False}.items():
        monkeypatch.setattr(settings, key, value)


def batch(locale, n, seed=None, id_start=1):
    cust, pol = InsuranceDataGenerator(service.build_config(locale, n, RULES, seed=seed, id_start=id_start)).generate_data()
    return [customer_record(c) for c in cust], [policy_record(p) for p in pol]


def count(table):
    return q(f"SELECT COUNT(*) FROM {SCHEMA}.{table}")[0][0]


def test_01_probe_before_the_first_send_says_the_schema_is_created_then():
    r = probe.probe_oracle(settings)
    assert r["state"] == "ready", r
    assert "created on the first send" in r["headline"] or "does not exist" in r["headline"]


def test_02_english_batch_creates_schema_tables_and_keeps_every_policy_with_its_customer():
    c, p = batch("en_US", 500, seed=11)
    res = OracleSink().write(c, p, "en_US")
    assert res.ok and (res.customers, res.policies) == (500, 500), res.message
    assert [r[0] for r in q("SELECT table_name FROM all_tables WHERE owner = :o ORDER BY 1", o=SCHEMA)] == \
        ["IBMAS_CUSTOMERS_DE", "IBMAS_CUSTOMERS_EN", "IBMAS_POLICIES_DE", "IBMAS_POLICIES_EN"]
    assert (count("IBMAS_CUSTOMERS_EN"), count("IBMAS_POLICIES_EN")) == (500, 500)
    # every policy points to an existing customer, one policy per customer (the old version attached them to wrong ids)
    assert q(f"""SELECT COUNT(*) FROM {SCHEMA}.IBMAS_POLICIES_EN p
                 LEFT JOIN {SCHEMA}.IBMAS_CUSTOMERS_EN c ON c.cust_id = p.cust_id WHERE c.cust_id IS NULL""")[0][0] == 0
    assert q(f"SELECT COUNT(DISTINCT cust_id) FROM {SCHEMA}.IBMAS_POLICIES_EN")[0][0] == 500
    # the generated values arrive unchanged: same names in the same order, policy type of the customer's own policy
    rows = q(f"""SELECT c.first_name, c.last_name, p.policy_type FROM {SCHEMA}.IBMAS_CUSTOMERS_EN c
                 JOIN {SCHEMA}.IBMAS_POLICIES_EN p ON p.cust_id = c.cust_id ORDER BY c.cust_id""")
    assert rows == [(x["FirstName"], x["LastName"], y["PolicyType"]) for x, y in zip(c, p)]


def test_03_defects_arrive_as_planted_null_email_and_marital_status_are_null():
    rows = q(f"SELECT email_address, marital_status, governance FROM {SCHEMA}.IBMAS_CUSTOMERS_EN")
    assert any(e is None for e, _, _ in rows) and any(m is None for _, m, _ in rows)
    for email, marital, gov in rows:
        if "missingmail" in (gov or ""):
            assert email is None
        if "missingmarital" in (gov or ""):
            assert marital is None


def test_04_german_batch_with_umlauts_fits_the_byte_length_of_the_columns():
    """AL32UTF8 and VARCHAR2(n) count BYTES: a German value with umlauts is longer in bytes than in characters (ORA-12899)."""
    c, p = batch("de", 3000, seed=12)
    res = OracleSink().write(c, p, "de")
    assert res.ok, res.message
    assert (count("IBMAS_CUSTOMERS_DE"), count("IBMAS_POLICIES_DE")) == (3000, 3000)
    assert q(f"SELECT COUNT(*) FROM {SCHEMA}.IBMAS_CUSTOMERS_DE WHERE REGEXP_LIKE(nachname || strasse || stadt, '[äöüÄÖÜß]')")[0][0] > 0
    stored = q(f"SELECT vorname, nachname, stadt FROM {SCHEMA}.IBMAS_CUSTOMERS_DE ORDER BY kunden_id")
    assert stored == [(x["FirstName"], x["LastName"], x["City"]) for x in c]          # umlauts survive the round trip


def test_05_the_next_batches_continue_the_ids_and_add_up():
    before = q(f"SELECT MAX(cust_id) FROM {SCHEMA}.IBMAS_CUSTOMERS_EN")[0][0]
    for seed in (21, 22):
        c, p = batch("en_US", 200, seed=seed)                    # the same ids 1..200 in both batches, as /generate makes them
        assert OracleSink().write(c, p, "en_US").ok
    assert count("IBMAS_CUSTOMERS_EN") == 900 and count("IBMAS_POLICIES_EN") == 900
    # new ids, never the old ones again. Not necessarily before + 1: Oracle sequences may leave gaps (23ai resizes the cache).
    assert q(f"SELECT COUNT(*) FROM {SCHEMA}.IBMAS_CUSTOMERS_EN WHERE cust_id > :b", b=before)[0][0] == 400
    assert q(f"SELECT COUNT(*) FROM {SCHEMA}.IBMAS_POLICIES_EN p JOIN {SCHEMA}.IBMAS_CUSTOMERS_EN c ON c.cust_id = p.cust_id")[0][0] == 900


def test_06_a_stream_round_writes_oracle_only():
    out = service.stream_round("test", sinks=["oracle"], customers=7, updates=0)
    assert out["ok"], out
    assert [r["sink"] for r in out["results"]] == ["oracle"] and out["results"][0]["customers"] == 7
    assert count("IBMAS_CUSTOMERS_EN") == 907


def test_07_probe_after_the_sends_lists_all_four_tables():
    r = probe.probe_oracle(settings)
    assert r["state"] == "ready" and "all 4 tables" in r["headline"], r
    assert sorted(r["facts"]["tables"]) == ["IBMAS_CUSTOMERS_DE", "IBMAS_CUSTOMERS_EN", "IBMAS_POLICIES_DE", "IBMAS_POLICIES_EN"]


def test_08_a_wrong_password_fails_at_login_with_a_clear_message(monkeypatch):
    monkeypatch.setattr(settings, "ORACLE_PASSWORD", "wrong-" + secrets.token_hex(4))
    r = probe.probe_oracle(settings)
    auth = [s for s in r["stages"] if s["id"] == "auth"][0]
    assert auth["status"] == "fail" and "ORA-01017" in auth["detail"]
    res = OracleSink().write(*batch("en_US", 3, seed=1), "en_US")
    assert not res.ok and "ORA-01017" in res.message and count("IBMAS_CUSTOMERS_EN") == 907


def test_09_a_schema_prepared_by_a_dba_is_used_without_the_schema_password(monkeypatch):
    monkeypatch.setattr(settings, "ORACLE_SCHEMA_PASSWORD", None)          # the schema exists: nothing to create
    c, p = batch("de", 50, seed=31)
    assert OracleSink().write(c, p, "de").ok and count("IBMAS_CUSTOMERS_DE") == 3050
