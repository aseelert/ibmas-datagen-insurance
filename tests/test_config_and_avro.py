import pytest
from pydantic import ValidationError

from app.config import Settings
from app.sinks.kafka import CUSTOMER_SCHEMA, POLICY_SCHEMA, avro_record
from app.generator import GeneratorConfig, InsuranceDataGenerator
from app.records import customer_record, policy_record


def test_topic_names_with_dots_and_hyphens_are_valid():
    # the original validator rejected these although the platform uses them (retail.bronze.orders)
    assert Settings(KAFKA_CUSTOMER_TOPIC="insurance.cdc-customers_v1").KAFKA_CUSTOMER_TOPIC == "insurance.cdc-customers_v1"


def test_bad_values_are_rejected():
    for bad in ({"KAFKA_CUSTOMER_TOPIC": "bad topic!"}, {"POSTGRES_SCHEMA": "x; DROP TABLE y"}, {"KAFKA_MESSAGE_FORMAT": "xml"},
                {"KAFKA_ENABLED": "true", "KAFKA_MESSAGE_FORMAT": "avro"}):
        with pytest.raises(ValidationError):
            Settings(**bad)


def test_empty_env_values_mean_unset():
    s = Settings(KAFKA_SASL_USERNAME="", KAFKA_SCHEMA_REGISTRY_URL="")
    assert s.KAFKA_SASL_USERNAME is None and s.KAFKA_SCHEMA_REGISTRY_URL is None


def test_stream_sink_list():
    assert Settings(STREAM_SINKS=" postgres, Kafka ,").stream_sink_list == ["postgres", "kafka"]


def test_avro_records_fit_the_schemas_for_all_quality_issues():
    import fastavro  # shipped with confluent-kafka[avro]
    from fastavro import parse_schema, validation
    cfg = GeneratorConfig(locale="de", record_count=300, seed=3)
    cfg.quality_rules.missing_emails = cfg.quality_rules.missing_marital_status = 30
    c, p = InsuranceDataGenerator(cfg).generate_data()
    cs, ps = parse_schema(CUSTOMER_SCHEMA), parse_schema(POLICY_SCHEMA)
    for x in c:
        validation.validate(avro_record(customer_record(x), CUSTOMER_SCHEMA["fields"]), cs)
    for x in p:
        validation.validate(avro_record(policy_record(x), POLICY_SCHEMA["fields"]), ps)
