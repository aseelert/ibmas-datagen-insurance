"""The reconcile checks (fail conditions, both signs of the freshness), the integrity check, and German data that is German."""
import re
import time

import pytest

from app import records, service, validation
from app.config import settings
from app.generator import (FEMALE_OCCUPATIONS_DE, TEXT, GeneratorConfig, InsuranceDataGenerator, QualityRules)

CDC_C, CDC_P = "insurance.bronze.customers", "insurance.bronze.policies"
CUR_C, CUR_P = "insurance.silver.customers", "insurance.silver.policies_enriched"
GOV = "insurance.silver.violations"
NOW = 1_800_000_000.0


@pytest.fixture(autouse=True)
def stack(monkeypatch):
    """Connect and Flink configured, the default topic names."""
    monkeypatch.setattr(settings, "CONNECT_URL", "http://connect:8083")
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True); monkeypatch.setattr(settings, "POSTGRES_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    monkeypatch.setattr(settings, "CMF_URL", "http://cmf:8080")
    monkeypatch.setattr(settings, "FLINK_STATEMENT_PREFIX", "insurance-")


def db(rows, recent=None, recent_age=3600.0, newest=NOW, defective=0, defective_recent=None):
    recent = rows if recent is None else recent
    return {"rows": rows, "recent": recent, "recent_age": recent_age if recent else None, "newest": newest,
            "defective": defective, "defective_recent": defective if defective_recent is None else defective_recent}


def topic(n=None, newest_ms=None):
    return {"exists": False} if n is None else {"exists": True, "messages": n, "newest_ms": newest_ms}


def statements(**states):
    """flink check lines: running / down, and optionally how long ago the statement was created."""
    out = []
    for name, state in states.items():
        age = None
        if isinstance(state, tuple):
            state, age = state
        out.append({"name": f"flink.insurance-{name.replace('_', '-')}", "status": "pass" if state == "running" else "fail",
                    "detail": "", "created": None if age is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(NOW - age))})
    return out


RUNNING = statements(customers_postgres="running", violations_postgres="running", policies="running")


def run(cust, pol, topics, connector="running", flink=RUNNING):
    t = {CDC_C: topic(), CDC_P: topic(), CUR_C: topic(), CUR_P: topic(), GOV: topic()}
    t.update(topics)
    return {c["name"]: c for c in validation.judge({"customers": cust, "policies": pol}, t, connector, flink, now=NOW)}


# ---- the healthy reference cluster must keep passing -------------------------------------------------------------------------
def test_the_healthy_reference_numbers_pass():
    out = run(db(1450, defective=129), db(1450),
              {CDC_C: topic(1722, (NOW + 40) * 1000), CDC_P: topic(1722), CUR_C: topic(2149), CUR_P: topic(2000), GOV: topic(213)})
    assert {k: v["status"] for k, v in out.items()} == {
        "reconcile.cdc.customers": "pass", "reconcile.cdc.policies": "pass", "reconcile.curated.customers": "pass",
        "reconcile.curated.policies": "pass", "reconcile.governance": "pass", "reconcile.freshness": "pass"}
    assert "129 customers have a defect" in out["reconcile.governance"]["detail"]
    assert out["reconcile.freshness"]["lag_seconds"] == -40.0


# ---- freshness: both signs ----------------------------------------------------------------------------------------------------
def fresh(lag, connector="running", newest=NOW):
    return run(db(10, newest=newest), db(10), {CDC_C: topic(20, (newest - lag) * 1000)}, connector)["reconcile.freshness"]


def test_freshness_negative_value_is_up_to_date_not_a_negative_delay():
    c = fresh(-30.3)
    assert c["status"] == "pass" and c["lag_seconds"] == -30.3
    assert "up to date" in c["detail"] and "30.3 s newer than the newest row change" in c["detail"]
    assert "ahead" not in c["detail"] and "-30.3" not in c["detail"]


def test_freshness_positive_values_and_thresholds():
    ok = fresh(4.5)
    assert ok["status"] == "pass" and "4.5 s newer than the newest event" in ok["detail"]
    assert fresh(30)["status"] == "pass"
    slow = fresh(31)
    assert slow["status"] == "warn" and "31.0 s behind" in slow["detail"]
    assert fresh(300)["status"] == "warn"
    stuck = fresh(301)
    assert stuck["status"] == "fail" and "more than 5 minutes" in stuck["detail"] and stuck["lag_seconds"] == 301.0


def test_a_late_stream_fails_only_while_the_connector_is_known_to_run():
    stopped, unknown = fresh(900, connector="stopped"), fresh(900, connector=None)
    assert stopped["status"] == unknown["status"] == "warn"
    assert "not running" in stopped["detail"] and "unknown" in unknown["detail"]


def test_freshness_is_skipped_when_there_is_nothing_to_compare():
    assert run(db(0, newest=None), db(0), {CDC_C: topic(0)})["reconcile.freshness"]["status"] == "skip"
    assert run(db(5), db(5), {})["reconcile.freshness"]["status"] == "skip"                 # no change topic
    assert run(db(5), db(5), {CDC_C: topic(0)})["reconcile.freshness"]["status"] == "skip"  # empty topic


# ---- change topic -----------------------------------------------------------------------------------------------------------
def test_rows_but_no_events_while_the_connector_runs_fails():
    c = run(db(1450), db(0), {CDC_C: topic(0)})["reconcile.cdc.customers"]
    assert c["status"] == "fail" and "connector is running" in c["detail"] and c["db"] == 1450 and c["topic"] == 0


def test_a_change_topic_that_does_not_exist_fails_when_the_connector_runs():
    assert run(db(10), db(0), {})["reconcile.cdc.customers"]["status"] == "fail"


def test_rows_written_a_moment_ago_only_warn():
    c = run(db(50, recent_age=30.0), db(0), {CDC_C: topic(0)})["reconcile.cdc.customers"]
    assert c["status"] == "warn" and "catching up" in c["detail"]


def test_a_stopped_or_unknown_connector_is_reported_by_its_own_check_here_it_warns():
    stopped = run(db(50), db(0), {CDC_C: topic(0)}, connector="stopped")["reconcile.cdc.customers"]
    unknown = run(db(50), db(0), {CDC_C: topic(0)}, connector=None)["reconcile.cdc.customers"]
    assert stopped["status"] == unknown["status"] == "warn"
    assert "not running" in stopped["detail"] and "not known" in unknown["detail"]


def test_fewer_events_than_recent_rows_fails_but_old_rows_without_events_do_not():
    assert run(db(100, recent=100), db(0), {CDC_C: topic(60)})["reconcile.cdc.customers"]["status"] == "fail"
    old = run(db(1000, recent=40), db(0), {CDC_C: topic(60)})["reconcile.cdc.customers"]     # 940 rows are older than the retention
    assert old["status"] == "pass" and "retention" in old["detail"]
    idle = run(db(1000, recent=0), db(0), {CDC_C: topic(0)})["reconcile.cdc.customers"]      # nothing changed, topic expired
    assert idle["status"] == "skip"


def test_no_connector_in_this_setup_is_skipped_not_failed(monkeypatch):
    monkeypatch.setattr(settings, "CONNECT_URL", None)
    monkeypatch.setattr(settings, "CMF_URL", None)
    out = run(db(50, defective=5), db(50), {}, connector=None, flink=[])
    assert {k: v["status"] for k, v in out.items()} == {k: "skip" for k in out}


def test_an_empty_database_passes_and_is_not_a_failure():
    assert run(db(0), db(0), {CDC_C: topic(0), CDC_P: topic(0)})["reconcile.cdc.customers"]["status"] == "pass"


# ---- curated topic -------------------------------------------------------------------------------------------------------------
def test_curated_topic_empty_while_the_change_topic_has_events_and_flink_runs_fails():
    out = run(db(100), db(100), {CDC_C: topic(120), CDC_P: topic(120), CUR_C: topic(0), CUR_P: topic(0)})
    assert out["reconcile.curated.customers"]["status"] == "fail"
    assert "insurance-customers-postgres is running" in out["reconcile.curated.customers"]["detail"]
    assert out["reconcile.curated.policies"]["status"] == "fail"


def test_curated_topic_that_does_not_exist_fails_when_the_statement_runs():
    out = run(db(100), db(0), {CDC_C: topic(120)})
    assert out["reconcile.curated.customers"]["status"] == "fail" and "does not exist" in out["reconcile.curated.customers"]["detail"]


def test_curated_empty_but_the_statement_is_new_down_or_unknown():
    new = statements(customers_postgres=("running", 60))
    down = statements(customers_postgres="down")
    assert run(db(9), db(0), {CDC_C: topic(9), CUR_C: topic(0)}, flink=new)["reconcile.curated.customers"]["status"] == "warn"
    d = run(db(9), db(0), {CDC_C: topic(9), CUR_C: topic(0)}, flink=down)["reconcile.curated.customers"]
    assert d["status"] == "warn" and "not running" in d["detail"]
    assert run(db(9), db(0), {CDC_C: topic(9), CUR_C: topic(0)}, flink=[])["reconcile.curated.customers"]["status"] == "warn"
    assert run(db(9), db(0), {CDC_C: topic(9)}, flink=[])["reconcile.curated.customers"]["status"] == "skip"


def test_curated_nothing_to_merge_when_the_change_topic_is_empty_and_partial_is_a_warning():
    assert run(db(9), db(0), {CDC_C: topic(0), CUR_C: topic(0)})["reconcile.curated.customers"]["status"] == "skip"
    assert run(db(100), db(0), {CDC_C: topic(150), CUR_C: topic(10)})["reconcile.curated.customers"]["status"] == "warn"
    assert run(db(100), db(0), {CDC_C: topic(150), CUR_C: topic(60)})["reconcile.curated.customers"]["status"] == "pass"


# ---- violation events ----------------------------------------------------------------------------------------------------------
def test_defective_customers_and_no_violation_event_while_flink_runs_fails():
    c = run(db(1450, defective=129), db(0), {CDC_C: topic(1722), GOV: topic(0)})["reconcile.governance"]
    assert c["status"] == "fail" and "insurance-violations-postgres is running" in c["detail"]
    c = run(db(1450, defective=129), db(0), {CDC_C: topic(1722)})["reconcile.governance"]       # the topic does not exist
    assert c["status"] == "fail"


def test_violations_warn_when_fewer_than_the_recent_defective_customers_and_skip_when_unjudgeable():
    few = run(db(100, defective=20), db(0), {CDC_C: topic(100), GOV: topic(5)})["reconcile.governance"]
    assert few["status"] == "warn" and "only 5 violation events" in few["detail"]
    enough = run(db(100, defective=20), db(0), {CDC_C: topic(100), GOV: topic(20)})["reconcile.governance"]
    assert enough["status"] == "pass"
    clean = run(db(100, defective=0), db(0), {CDC_C: topic(100), GOV: topic(0)})["reconcile.governance"]
    assert clean["status"] == "pass" and "no customer has a defect" in clean["detail"]
    old = run(db(100, recent=0, defective=20, defective_recent=0), db(0), {CDC_C: topic(0), GOV: topic(0)})["reconcile.governance"]
    assert old["status"] == "skip"
    assert run(db(100, defective=20), db(0), {CDC_C: topic(0), GOV: topic(0)})["reconcile.governance"]["status"] == "skip"   # nothing to check yet


def test_violations_with_flink_down_warn():
    down = statements(violations_postgres="down")
    assert run(db(100, defective=20), db(0), {CDC_C: topic(100), GOV: topic(0)}, flink=down)["reconcile.governance"]["status"] == "warn"


# ---- integrity ---------------------------------------------------------------------------------------------------------------------
def test_integrity_can_fail_and_the_foreign_key_is_the_proof():
    assert validation.integrity_check(True, 0)["status"] == "pass"
    lone = validation.integrity_check(False, 3)
    assert lone["status"] == "fail" and "3 policies have no customer" in lone["detail"] and "no foreign key" in lone["detail"]
    assert validation.integrity_check(True, 2)["status"] == "fail"
    nokey = validation.integrity_check(False, 0)
    assert nokey["status"] == "warn" and "no foreign key" in nokey["detail"]
    assert "4 customers have no policy yet" in validation.integrity_check(True, 0, 4)["detail"]


# ---- reconcile() with a fake PostgreSQL and a fake Kafka -----------------------------------------------------------------------------
class FakeKafka:
    enabled = True

    def __init__(self, stats):
        self.stats = stats
        self.asked = []

    def topic_stats(self, t):
        self.asked.append(t)
        return self.stats.get(t, {"exists": False})


class FakeConn:
    def __init__(self, rows, log):
        self.rows, self.log = rows, log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, query, params=None):
        self.log.append((query, params))
        table = "customers" if ".customers" in query else "policies"
        rows = self.rows[table]

        class Cur:
            def fetchone(self_):
                return rows
        return Cur()


def test_reconcile_reads_defects_from_the_real_fields_and_never_from_the_governance_column(monkeypatch):
    log = []
    rows = {"customers": (1450, 1450, 120.0, NOW, 129, 129), "policies": (1450, 1450, 120.0, NOW, 0, 0)}
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", True)
    monkeypatch.setattr(validation, "pg_connect", lambda: FakeConn(rows, log))
    kafka = FakeKafka({CDC_C: topic(1722, (NOW - 5) * 1000), CDC_P: topic(1722), CUR_C: topic(2149), CUR_P: topic(2000), GOV: topic(213)})
    connect = [{"name": "connect.connector", "status": "pass", "detail": ""}]
    out = {c["name"]: c for c in validation.reconcile(kafka, connect, RUNNING)}
    assert all(c["status"] == "pass" for c in out.values()) and len(out) == 6
    sql = " ".join(q for q, _ in log).lower()
    assert "governance" not in sql
    assert "email_address is null" in sql and "marital_status is null" in sql and "between 18 and 90" in sql
    assert log[0][1]["email_re"] == r"^[^@ ]+@[^@ ]+\.[^@ ]+$"
    assert sorted(kafka.asked) == sorted({CDC_C, CDC_P, CUR_C, CUR_P, GOV})      # every topic is asked once


def test_reconcile_asks_for_connect_and_flink_only_when_the_caller_has_no_answer(monkeypatch):
    rows = {"customers": (10, 10, 3600.0, NOW, 0, 0), "policies": (10, 10, 3600.0, NOW, 0, 0)}
    monkeypatch.setattr(settings, "POSTGRES_ENABLED", True)
    monkeypatch.setattr(validation, "pg_connect", lambda: FakeConn(rows, []))
    called = []
    monkeypatch.setattr(validation, "check_connect", lambda: called.append("connect") or [{"name": "connect.connector", "status": "pass", "detail": ""}])
    monkeypatch.setattr(validation, "check_flink", lambda: called.append("flink") or RUNNING)
    kafka = FakeKafka({CDC_C: topic(0)})
    out = {c["name"]: c for c in validation.reconcile(kafka)}
    assert called == ["connect", "flink"] and out["reconcile.cdc.customers"]["status"] == "fail"
    called.clear()
    validation.reconcile(kafka, [], [])
    assert called == []


def test_run_all_hands_the_connect_and_flink_results_to_reconcile_and_keeps_its_shape(monkeypatch):
    seen = {}
    ok = lambda name: lambda *a, **k: [{"name": name, "status": "pass", "detail": "x"}]
    monkeypatch.setattr(validation, "check_connect", ok("connect.connector"))
    monkeypatch.setattr(validation, "check_flink", lambda: RUNNING)
    monkeypatch.setattr(validation, "reconcile", lambda kafka, connect, flink: seen.update(connect=connect, flink=flink) or
                        [{"name": "reconcile.freshness", "status": "pass", "detail": "x"}])
    monkeypatch.setattr(validation, "KafkaSink", lambda: object())
    r = validation.run_all(scope={"connect", "flink", "reconcile"})
    assert seen["connect"][0]["name"] == "connect.connector" and seen["flink"] == RUNNING
    assert set(r) >= {"ok", "counts", "not_checked", "duration_ms", "checks"}
    assert all({"name", "title", "status", "detail", "group"} <= set(c) for c in r["checks"])
    only = validation.run_all(scope={"reconcile"})                          # alone: reconcile looks the two up itself
    assert seen["connect"] is validation._LOOKUP and seen["flink"] is validation._LOOKUP and only["counts"]["pass"] == 1


def test_a_broken_connect_check_is_not_asked_twice(monkeypatch):
    seen = {}

    def boom():
        raise RuntimeError("connect is down")
    monkeypatch.setattr(validation, "check_connect", boom)
    monkeypatch.setattr(validation, "reconcile", lambda kafka, connect, flink: seen.update(connect=connect) or [])
    monkeypatch.setattr(validation, "KafkaSink", lambda: object())
    validation.run_all(scope={"connect", "reconcile"})
    assert seen["connect"][0]["name"] == "connect.error" and validation._connector_state(seen["connect"]) is None


def test_the_catalog_describes_what_the_code_does():
    texts = {n: validation.explain(n)[1] for n in ("reconcile.governance", "reconcile.freshness", "postgres.integrity", "reconcile.cdc.customers")}
    assert "Governance column is not used" in texts["reconcile.governance"]
    assert "up to date" in texts["reconcile.freshness"] and "5 minutes" in texts["reconcile.freshness"]
    assert "foreign key" in texts["postgres.integrity"]
    assert "24 hours" in texts["reconcile.cdc.customers"]
    assert "answer key" not in " ".join(texts.values())


# ---- German data -----------------------------------------------------------------------------------------------------------------
def gen(locale, n=400, **rules):
    cfg = GeneratorConfig(locale=locale, record_count=n, seed=11, quality_rules=QualityRules(**rules))
    return InsuranceDataGenerator(cfg).generate_data()


def test_german_data_is_german():
    customers, policies = gen("de")
    assert {c.gender for c in customers} == {"Männlich", "Weiblich"}
    allowed = set(TEXT["de"]["occupations"]) | set(FEMALE_OCCUPATIONS_DE.values())
    assert {c.occupation for c in customers} <= allowed
    english = set(TEXT["en_US"]["occupations"]) | {"Male", "Female"}
    assert not {c.occupation for c in customers} & english and not {c.gender for c in customers} & english
    assert set(FEMALE_OCCUPATIONS_DE) == set(TEXT["de"]["occupations"])
    women = [c for c in customers if c.gender == "Weiblich"]
    assert women and all(c.occupation in FEMALE_OCCUPATIONS_DE.values() for c in women)
    assert all(c.occupation in TEXT["de"]["occupations"] for c in customers if c.gender == "Männlich")


def test_english_data_is_unchanged_by_the_german_change():
    customers, _ = gen("en_US", 200)
    assert {c.gender for c in customers} == {"Male", "Female"}
    assert {c.occupation for c in customers} <= set(TEXT["en_US"]["occupations"])


def test_the_text_tables_have_the_same_keys_in_both_languages():
    assert set(TEXT["de"]) == set(TEXT["en_US"])
    assert all(len(TEXT["de"][k]) == len(TEXT["en_US"][k]) for k in TEXT["de"] if k not in ("benefits",))


def real_defects(rec):
    """The four rules on the real fields, the way the Flink statements and the page evaluate them."""
    tags = []
    if rec["EmailAddress"] is None:
        tags.append("missingmail")
    elif not re.match(r"^[^@ ]+@[^@ ]+\.[^@ ]+$", rec["EmailAddress"]):
        tags.append("wrongmail")
    if rec["MaritalStatus"] is None:
        tags.append("missingmarital")
    return tags


def test_the_four_rules_do_not_depend_on_the_language():
    for locale in ("en_US", "de"):
        customers, _ = gen(locale, 600, missing_emails=10, malformed_emails=10, missing_marital_status=10)
        for c in customers:
            rec = records.customer_record(c)
            assert real_defects(rec) == [t for t in rec["Governance"].split(",") if t and t != "outofrangeage"]
        # German names with umlauts and the German domains still make valid addresses
        assert all(re.match(r"^[a-z0-9.-]+@[a-z0-9.-]+\.[a-z]+$", c.email) for c in customers if c.email and "wrongmail" not in c.bias)


def test_german_csv_has_german_headers_dates_and_the_new_values():
    customers, policies = gen("de", 20)
    rec = records.customer_record(customers[0])
    row = records.csv_row(rec, records.CUSTOMER_FIELDS, "de")
    head = records.CSV_HEADERS["customers"]["de"]
    assert head[3] == "Geschlecht" and row[3] in ("Männlich", "Weiblich")
    assert re.match(r"^\d\d\.\d\d\.\d{4}$", row[4]) and re.match(r"^\d\d\.\d\d\.\d{4}$", row[11])
    assert rec["DateOfBirth"].count("-") == 2                     # the canonical record keeps ISO dates for every sink
    jid = service.new_job()
    service.run_generation(jid, service.build_config("de", 5, dict(missing_emails=0, malformed_emails=0, missing_marital_status=0, out_of_range_ages=0), seed=2))
    text = (service.job_dir(jid) / "customers.csv").read_text(encoding="utf-8")
    assert "Geschlecht" in text and ("Männlich" in text or "Weiblich" in text)


def test_german_values_fit_the_column_sizes_of_the_sinks():
    customers, policies = gen("de", 500)
    assert max(len(c.gender.encode()) for c in customers) <= 10                    # Oracle geschlecht VARCHAR2(10), counted in bytes
    assert max(len(c.marital_status.encode()) for c in customers if c.marital_status) <= 20
    assert max(len(c.occupation.encode()) for c in customers) <= 100
    assert max(len(p.status.encode()) for p in policies) <= 20                     # Oracle vertragsstatus VARCHAR2(20)


def test_freshness_far_in_the_future_is_not_a_pass():
    c = fresh(-600)
    assert c["status"] == "warn" and "NEWER" in c["detail"] and c["lag_seconds"] == -600.0
    assert fresh(-30)["status"] == "pass" and fresh(-300)["status"] == "pass" and fresh(-301)["status"] == "warn"


# ---- generator consistency ---------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("locale", ["en_US", "de"])
def test_generated_dates_and_statuses_are_consistent(locale):
    from datetime import date
    customers, policies = gen(locale, 400)
    expired = TEXT[locale]["statuses"][2]
    for c, p in zip(customers, policies):
        assert c.date_joined >= c.birth_date and p.start_date >= c.date_joined
        assert p.end_date > p.start_date
        assert p.status != expired or p.end_date <= date.today()
        assert not (c.occupation in ("Retired", "Rentner", "Rentnerin") and (date.today() - c.birth_date).days < 59 * 365)


def test_german_addresses_phones_and_domains():
    customers, _ = gen("de", 400, malformed_emails=0)
    for c in customers:
        assert re.fullmatch(r"\+49-1\d\d-\d{7}", c.phone_number)
        assert re.search(r" \d{1,3}$", c.street_address)
        assert c.email.endswith(".de") and c.email.isascii()


# ---- last round: the history is in this pod's memory --------------------------------------------------------------------------------
@pytest.mark.parametrize("rec, status", [(None, "skip"), ({"ok": True, "age": 30}, "pass"), ({"ok": True, "age": 900}, "skip"),
                                         ({"ok": False, "age": 30}, "warn")])
def test_last_round_only_claims_what_this_pod_knows(monkeypatch, rec, status):
    from app import runlog
    monkeypatch.setattr(runlog, "recent", lambda n: [] if rec is None else [{"ts": time.time() - rec["age"], "ok": rec["ok"], "pod": "p1", "error": None}])
    assert validation.last_round_check()["status"] == status
