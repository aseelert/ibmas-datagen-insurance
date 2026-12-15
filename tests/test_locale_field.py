"""The field Locale on the direct Kafka messages: optional, last, the language of the round as a short code ("en" or "de")."""
import io
import json

import pytest

from app.config import settings
from app.generator import GeneratorConfig, InsuranceDataGenerator
from app.records import customer_record, policy_record
from app.sinks import kafka as kafkamod
from app.sinks.kafka import CUSTOMER_SCHEMA, POLICY_SCHEMA, avro_record
from app import locales

FIELD = {"name": "Locale", "type": ["null", "string"], "default": None}


class Producer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, value=None, key=None, on_delivery=None):
        self.sent.append((topic, value))
        if on_delivery:
            on_delivery(None, type("M", (), {"topic": lambda s: topic, "partition": lambda s: 0})())

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0


def sink_for(fmt, monkeypatch):
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)
    monkeypatch.setattr(settings, "KAFKA_SCHEMA_REGISTRY_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(settings, "KAFKA_ENABLED", True)       # the registry, Debezium and Flink count as off while Kafka is off
    sink = kafkamod.KafkaSink(fmt)
    sink._producer = Producer()
    sink._ser = {"customers": lambda r, c: json.dumps(r).encode(), "policies": lambda r, c: json.dumps(r).encode()}   # records as they reach Avro
    monkeypatch.setattr(sink, "ensure_topics", lambda topics: (True, "ok"))
    monkeypatch.setattr(sink, "format_conflict", lambda topics: "")
    return sink


def round_of(locale, n=4):
    c, p = InsuranceDataGenerator(GeneratorConfig(locale=locale, record_count=n, seed=5)).generate_data()
    return [customer_record(x) for x in c], [policy_record(x) for x in p]


def test_both_schemas_end_with_the_optional_locale_field():
    for schema in (CUSTOMER_SCHEMA, POLICY_SCHEMA):
        assert schema["fields"][-1] == FIELD


@pytest.mark.parametrize("fmt", ["json", "avro"])
@pytest.mark.parametrize("locale", ["en_US", "de", "en", "de_DE"])
def test_every_message_carries_the_locale_and_the_callers_lists_stay_untouched(fmt, locale, monkeypatch):
    sink = sink_for(fmt, monkeypatch)
    customers, policies = round_of(locales.canonical(locale))
    before = json.dumps([customers, policies], sort_keys=True)
    res = sink.write(customers, policies, locale)
    assert res.ok, res.errors
    assert json.dumps([customers, policies], sort_keys=True) == before and all("Locale" not in r for r in customers + policies)
    sent = [json.loads(v) for _, v in sink._producer.sent]
    assert len(sent) == len(customers) + len(policies) and {r["Locale"] for r in sent} == {"en" if locale.startswith("en") else "de"}


def test_avro_accepts_a_record_with_and_without_locale():
    from fastavro import parse_schema, validation
    customers, policies = round_of("de", 3)
    for rec, schema in ((customers[0], CUSTOMER_SCHEMA), (policies[0], POLICY_SCHEMA)):
        parsed = parse_schema(schema)
        assert avro_record(rec, schema["fields"])["Locale"] is None                           # not given: null
        validation.validate(avro_record(rec, schema["fields"]), parsed)
        with_locale = avro_record({**rec, "Locale": "de"}, schema["fields"])
        assert with_locale["Locale"] == "de"
        validation.validate(with_locale, parsed)
        assert avro_record({**rec, "Locale": ""}, schema["fields"])["Locale"] is None         # empty text is null as for the other optional fields


def test_an_old_reader_without_locale_still_reads_a_new_message_and_a_new_reader_reads_an_old_one():
    import fastavro
    old_customer = {**CUSTOMER_SCHEMA, "fields": CUSTOMER_SCHEMA["fields"][:-1]}
    customers, _ = round_of("de", 1)
    for writer, reader, rec in ((CUSTOMER_SCHEMA, old_customer, {**customers[0], "Locale": "de"}), (old_customer, CUSTOMER_SCHEMA, customers[0])):
        buf = io.BytesIO()
        fastavro.schemaless_writer(buf, fastavro.parse_schema(writer), avro_record(rec, writer["fields"]))
        buf.seek(0)
        got = fastavro.schemaless_reader(buf, fastavro.parse_schema(writer), fastavro.parse_schema(reader))
        assert got["CustID"] == customers[0]["CustID"] and got.get("Locale") == (None if reader is old_customer or writer is old_customer else "de")


@pytest.mark.parametrize("given, name, code", [("en", "en_US", "en"), ("en_US", "en_US", "en"), ("EN-us", "en_US", "en"), ("de", "de", "de"),
                                               ("de_DE", "de", "de"), (" De_de ", "de", "de")])
def test_all_four_spellings_of_a_language_are_accepted(given, name, code):
    from app.api import GeneratorConfigModel, SampleRequest, StreamRequest
    from app.config import Settings
    from app import kube
    assert locales.canonical(given) == name and locales.code(given) == code
    assert GeneratorConfigModel(locale=given).locale == name and SampleRequest(locale=given).locale == name
    assert StreamRequest(locale=given).locale == name and StreamRequest().locale is None
    assert Settings(STREAM_LOCALE=given).STREAM_LOCALE == name                  # the environment of the scheduled stream
    assert kube.validate_settings({"STREAM_LOCALE": given}) == {"STREAM_LOCALE": name}


@pytest.mark.parametrize("given", ["fr", "", "english", "en_GB", None, 5])
def test_other_languages_are_refused(given):
    from pydantic import ValidationError
    from app.api import GeneratorConfigModel
    with pytest.raises(ValueError):
        locales.canonical(given)
    with pytest.raises(ValidationError):
        GeneratorConfigModel(locale=given)
