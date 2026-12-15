import re
from datetime import date

from app.generator import AgeRange, AgeRanges, GeneratorConfig, InsuranceDataGenerator, QualityRules, ascii_slug
from app.records import customer_record, policy_record

EMAIL_OK = re.compile(r"^[^@ ]+@[^@ ]+\.[^@ ]+$")


def gen(**kw):
    rules = kw.pop("rules", QualityRules())
    cfg = GeneratorConfig(locale=kw.pop("locale", "en_US"), record_count=kw.pop("n", 400), quality_rules=rules, seed=kw.pop("seed", 1), **kw)
    return InsuranceDataGenerator(cfg).generate_data()


def age(birth: date, today=None) -> int:
    t = today or date.today()
    return t.year - birth.year - ((t.month, t.day) < (birth.month, birth.day))


def test_seed_is_reproducible():
    a, _ = gen(seed=5)
    b, _ = gen(seed=5)
    assert [c.email for c in a] == [c.email for c in b]


def test_ids_and_one_policy_per_customer():
    c, p = gen(n=50, id_start=1000)
    assert [x.id for x in c] == list(range(1000, 1050))
    assert [x.customer_id for x in p] == [x.id for x in c]


def test_clean_data_has_no_governance_flags_and_valid_ages():
    c, _ = gen()
    assert all(x.bias == "" for x in c)
    assert all(18 <= age(x.birth_date) <= 90 for x in c)
    assert all(EMAIL_OK.match(x.email) for x in c)


def test_quality_rules_flags_match_the_data():
    c, _ = gen(n=1500, rules=QualityRules(missing_emails=10, malformed_emails=10, missing_marital_status=10, out_of_range_ages=10))
    for x in c:
        flags = set(filter(None, x.bias.split(",")))
        assert ("missingmail" in flags) == (x.email is None)
        assert ("wrongmail" in flags) == (x.email is not None and not EMAIL_OK.match(x.email))
        assert ("missingmarital" in flags) == (x.marital_status is None)
        assert ("outofrangeage" in flags) == (not 18 <= age(x.birth_date) <= 90)   # exact age: the flag is checkable downstream
    rate = sum(1 for x in c if "missingmail" in x.bias) / len(c)
    assert 0.06 < rate < 0.14


def test_age_ranges_are_honoured():
    c, _ = gen(n=300, age_ranges=AgeRanges(normal=AgeRange(30, 40), senior=AgeRange(65, 90), anomaly=AgeRange(0, 120)))
    assert all(30 <= age(x.birth_date) <= 40 for x in c)


def test_german_locale_and_ascii_email():
    c, p = gen(locale="de", n=200)
    assert all(x.email.isascii() for x in c)
    assert {x.type for x in p} <= {"Krankenversicherung", "Schwere Krankheiten", "Senioren Gesundheit"}
    assert ascii_slug("Müller-Lüdenscheidt") == "mueller-luedenscheidt"


def test_records_are_canonical_and_json_safe():
    c, p = gen(n=5)
    cr, pr = customer_record(c[0]), policy_record(p[0])
    assert cr["DateOfBirth"] == c[0].birth_date.isoformat() and isinstance(cr["AnnualIncome"], float)
    assert pr["CustID"] == cr["CustID"] and pr["PolicyEndDate"] > pr["PolicyStartDate"]


def test_schema_breakers_are_refused_by_avro_and_counted(monkeypatch):
    """A planted text income is refused by the Avro serializer: it counts as blocked, not as an error, and nothing is sent for it."""
    from app.config import settings
    from app.sinks.kafka import KafkaSink, CUSTOMER_SCHEMA

    sent = []

    class FakeProducer:
        def produce(self, topic, value=None, key=None, on_delivery=None):
            sent.append(key)
            on_delivery(None, type("M", (), {"topic": lambda s: topic, "partition": lambda s: 0})())
        def poll(self, t): pass
        def flush(self, t): return 0

    def serialize(record, ctx):
        if not isinstance(record["AnnualIncome"], (int, float)):
            raise ValueError("AnnualIncome is text, schema requires double")
        return b"x"

    sink = KafkaSink.__new__(KafkaSink)
    sink.message_format, sink._stopped, sink._ser = "avro", None, {}
    monkeypatch.setattr(sink, "_get_producer", lambda: FakeProducer())
    monkeypatch.setattr(sink, "_serializer", lambda kind: serialize)
    monkeypatch.setattr(settings, "STREAM_SCHEMA_BREAKERS", 100.0)
    recs = [{"CustID": i, "AnnualIncome": 50000.0} for i in range(5)]
    ok, errors = sink._send("t", "customers", recs, "CustID", CUSTOMER_SCHEMA["fields"])
    assert (ok, errors, sink._blocked, len(sent)) == (5, [], 0, 5)          # a one-shot send (Generate page) delivers every row
    sent.clear(); sink.plant = True; sink._reset_blocked()                  # a streaming round plants them
    ok, errors = sink._send("t", "customers", recs, "CustID", CUSTOMER_SCHEMA["fields"])
    assert (ok, errors, sink._blocked, len(sent)) == (0, [], 5, 0)
    monkeypatch.setattr(settings, "STREAM_SCHEMA_BREAKERS", 0.0); sink._reset_blocked()
    ok, errors = sink._send("t", "customers", recs, "CustID", CUSTOMER_SCHEMA["fields"])
    assert (ok, errors, sink._blocked) == (5, [], 0)


def test_a_round_with_refused_rows_stays_a_success_and_their_policies_are_not_sent(monkeypatch):
    """The refused customers are counted over the whole write (the policies are a second send and must not forget them), the round
    is ok, and a refused customer's policy stays out of the topic."""
    from app.config import settings
    from app.sinks.kafka import KafkaSink

    sent = []

    class FakeProducer:
        def produce(self, topic, value=None, key=None, on_delivery=None):
            sent.append((topic, key))
            on_delivery(None, type("M", (), {"topic": lambda s: topic, "partition": lambda s: 0})())
        def poll(self, t): pass
        def flush(self, t): return 0

    sink = KafkaSink.__new__(KafkaSink)
    sink.name, sink.enabled, sink.error, sink.force, sink.message_format, sink._stopped, sink.plant = "kafka", True, None, False, "avro", None, True
    monkeypatch.setattr(sink, "_get_producer", lambda: FakeProducer())
    monkeypatch.setattr(sink, "_serializer", lambda kind: (lambda record, ctx: b"x"))
    monkeypatch.setattr(sink, "ensure_topics", lambda topics: (True, ""))
    monkeypatch.setattr(sink, "format_conflict", lambda topics: "")
    monkeypatch.setattr(settings, "STREAM_SCHEMA_BREAKERS", 100.0)
    customers = [{"CustID": i, "AnnualIncome": 50000.0} for i in range(4)]
    policies = [{"ContractID": 100 + i, "CustID": i, "PremiumAmount": 1, "CoverageAmount": 1, "Deductible": 1, "ClaimCount": 0} for i in range(4)]
    r = sink.write(customers, policies, "de_DE")
    assert (r.ok, r.customers, r.policies, r.blocked, r.errors, sent) == (True, 0, 0, 4, [], [])
    assert "refused on purpose" in r.message and r.blocked_record["AnnualIncome"].startswith("about")

    sink.plant = False                                   # a one-shot send: every row is delivered
    r = sink.write(customers, policies, "en")
    assert (r.ok, r.customers, r.policies, r.blocked) == (True, 4, 4, 0) and r.message == "4 customers and 4 policies delivered as AVRO"


def test_the_configured_format_is_never_locked_out_of_its_topic(monkeypatch):
    from app.config import settings
    from app.sinks.kafka import KafkaSink

    sink = KafkaSink.__new__(KafkaSink)
    sink.force = False
    monkeypatch.setattr(sink, "topic_format", lambda t: "json")             # someone forced a JSON send before
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True); monkeypatch.setattr(settings, "KAFKA_MESSAGE_FORMAT", "avro")
    sink.message_format = "avro"
    assert sink.format_conflict(["t"]) == ""
    monkeypatch.setattr(settings, "KAFKA_MESSAGE_FORMAT", "json")
    assert "already holds JSON" in sink.format_conflict(["t"])               # the other format still needs "Send anyway"
