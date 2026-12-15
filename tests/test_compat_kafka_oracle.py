"""Characterization tests: what the original generator (aseelert/insurance-data-generator) exposed for Kafka and Oracle.
If one of these fails, an existing deployment or script would break. Change the code, not the test, unless that is intended."""
import os

import pytest
from pydantic import ValidationError

from app.config import Settings
from app.sinks import kafka as kafka_sink
from app.sinks.oracle import OracleSink

CLEAN = {k: v for k, v in os.environ.items()}


@pytest.fixture
def no_env(monkeypatch, tmp_path):
    """Defaults only: no KAFKA_*/ORACLE_*/POSTGRES_* from the shell and no .env file."""
    for k in list(os.environ):
        if k.split("_")[0] in ("KAFKA", "ORACLE", "POSTGRES", "CONNECT", "CMF", "STREAM"):
            monkeypatch.delenv(k)
    monkeypatch.chdir(tmp_path)


def test_original_variable_names_still_exist():
    original = ["KAFKA_ENABLED", "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_CUSTOMER_TOPIC", "KAFKA_POLICY_TOPIC", "KAFKA_MESSAGE_FORMAT",
                "KAFKA_SCHEMA_REGISTRY_URL", "KAFKA_SCHEMA_REGISTRY_API_KEY", "KAFKA_SCHEMA_REGISTRY_API_SECRET",
                "KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO", "KAFKA_SECURITY_PROTOCOL", "KAFKA_SASL_MECHANISM",
                "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD", "KAFKA_SSL_CA_LOCATION",
                "ORACLE_ENABLED", "ORACLE_CONNECTION_STRING", "ORACLE_USERNAME", "ORACLE_PASSWORD", "ORACLE_SCHEMA",
                "ORACLE_SCHEMA_PASSWORD", "ORACLE_CUSTOMERS_TABLE", "ORACLE_POLICIES_TABLE"]
    missing = [k for k in original if k not in Settings.model_fields]
    assert not missing, f"removed settings: {missing}"


def test_everything_is_off_by_default(no_env):
    s = Settings()
    assert (s.KAFKA_ENABLED, s.ORACLE_ENABLED, s.POSTGRES_ENABLED) == (False, False, False)
    assert s.KAFKA_SECURITY_PROTOCOL == "PLAINTEXT" and s.KAFKA_MESSAGE_FORMAT == "auto" and s.kafka_message_format == "json"
    assert s.ORACLE_CUSTOMERS_TABLE == "ibmas_customers" and s.ORACLE_POLICIES_TABLE == "ibmas_policies"   # upper-cased by the sink
    assert s.ALLOW_UI_CONNECTIONS is True and s.KAFKA_FLAVOR == "auto"


def test_plaintext_kafka_config_has_no_security_keys(no_env):
    cfg = kafka_sink.client_config("t", Settings(KAFKA_ENABLED=True, KAFKA_BOOTSTRAP_SERVERS="localhost:9092"))
    assert cfg["bootstrap.servers"] == "localhost:9092" and cfg["security.protocol"] == "PLAINTEXT"
    assert not [k for k in cfg if k.startswith(("sasl.", "ssl."))]


def test_confluent_platform_kafka_config(no_env, tmp_path):
    ca = tmp_path / "ca.crt"
    ca.write_text("x")
    cfg = kafka_sink.client_config("t", Settings(KAFKA_ENABLED=True, KAFKA_BOOTSTRAP_SERVERS="kafka.confluent.svc.cluster.local:9071",
                                                 KAFKA_SECURITY_PROTOCOL="SASL_SSL", KAFKA_SASL_USERNAME="u", KAFKA_SASL_PASSWORD="p",
                                                 KAFKA_SSL_CA_LOCATION=str(ca)))
    assert cfg["security.protocol"] == "SASL_SSL" and cfg["sasl.mechanism"] == "PLAIN"
    assert (cfg["sasl.username"], cfg["sasl.password"], cfg["ssl.ca.location"]) == ("u", "p", str(ca))


def test_confluent_cloud_kafka_config_uses_the_public_ca(no_env):
    s = Settings(KAFKA_ENABLED=True, KAFKA_BOOTSTRAP_SERVERS="pkc-12345.eu-central-1.aws.confluent.cloud:9092",
                 KAFKA_SECURITY_PROTOCOL="SASL_SSL", KAFKA_SASL_USERNAME="APIKEY", KAFKA_SASL_PASSWORD="secret")
    cfg = kafka_sink.client_config("t", s)
    assert s.kafka_flavor == "confluent_cloud"
    assert cfg["sasl.mechanism"] == "PLAIN" and cfg["sasl.username"] == "APIKEY" and "ssl.ca.location" not in cfg


def test_schema_registry_credentials_both_forms(no_env):
    a = Settings(KAFKA_SCHEMA_REGISTRY_URL="https://sr", KAFKA_SCHEMA_REGISTRY_API_KEY="k", KAFKA_SCHEMA_REGISTRY_API_SECRET="s")
    b = Settings(KAFKA_SCHEMA_REGISTRY_URL="https://sr", KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO="k:s")
    assert a.schema_registry_auth == b.schema_registry_auth == "k:s"
    assert Settings().schema_registry_auth is None


def test_avro_schemas_are_the_original_ones():
    assert kafka_sink.CUSTOMER_SCHEMA["namespace"] == kafka_sink.POLICY_SCHEMA["namespace"] == "com.ibm.insurance"
    assert [f["name"] for f in kafka_sink.CUSTOMER_SCHEMA["fields"]] == [
        "CustID", "FirstName", "LastName", "Gender", "DateOfBirth", "StreetAddress", "City", "PhoneNumber", "EmailAddress",
        "MaritalStatus", "Occupation", "DateJoined", "AnnualIncome", "HealthStatus", "PreferredContact", "Governance", "Locale"]      # Locale: optional, last, added in version 2
    assert [f["name"] for f in kafka_sink.POLICY_SCHEMA["fields"]] == [
        "ContractID", "CustID", "PolicyType", "PolicyStartDate", "PolicyEndDate", "PremiumAmount", "CoverageAmount", "Deductible",
        "PolicyStatus", "ClaimCount", "LastPaymentDate", "InsurerName", "PaymentFrequency", "SpecialBenefits", "Locale"]


def test_oracle_tables_and_sequences(no_env, monkeypatch):
    from app.config import settings
    monkeypatch.setattr(settings, "ORACLE_SCHEMA", "cdcdemo")
    o = OracleSink()
    assert o.tables["EN"] == {"customers": "CDCDEMO.IBMAS_CUSTOMERS_EN", "policies": "CDCDEMO.IBMAS_POLICIES_EN"}
    assert o.tables["DE"] == {"customers": "CDCDEMO.IBMAS_CUSTOMERS_DE", "policies": "CDCDEMO.IBMAS_POLICIES_DE"}
    assert o.seq["EN"] == {"customers": "CDCDEMO.CUSTOMER_SEQ", "policies": "CDCDEMO.POLICY_SEQ"}
    assert o.seq["DE"] == {"customers": "CDCDEMO.KUNDE_SEQ", "policies": "CDCDEMO.VERSICHERUNG_SEQ"}


def test_oracle_names_postgres_would_reject_are_accepted(no_env):
    # a common-user schema (C##...) and $/# are legal in Oracle; the PostgreSQL identifier rule must not apply to them
    for name in ("C##CDCDEMO", "APP$DATA", "CDCDEMO"):
        assert Settings(ORACLE_SCHEMA=name).ORACLE_SCHEMA == name
    for bad in ("x; DROP USER y", "a b", "1abc", ""):
        with pytest.raises(ValidationError):
            Settings(ORACLE_SCHEMA=bad)


def test_postgres_settings_do_not_change_kafka_or_oracle(no_env):
    plain = Settings(KAFKA_ENABLED=True, ORACLE_ENABLED=True, ORACLE_USERNAME="system", ORACLE_PASSWORD="x")
    with_pg = Settings(KAFKA_ENABLED=True, ORACLE_ENABLED=True, ORACLE_USERNAME="system", ORACLE_PASSWORD="x", POSTGRES_ENABLED=True,
                       POSTGRES_JDBC_URL="jdbc:postgresql://db:6432/other?sslmode=require", POSTGRES_PASSWORD="pw")
    for key in Settings.model_fields:
        if key.startswith(("KAFKA_", "ORACLE_")):
            assert getattr(plain, key) == getattr(with_pg, key), key
    assert kafka_sink.client_config("t", plain) == kafka_sink.client_config("t", with_pg)


def test_auto_format_follows_the_schema_registry(no_env):
    assert Settings(KAFKA_ENABLED=True, KAFKA_SCHEMA_REGISTRY_URL="http://r:8081").kafka_message_format == "avro"     # auto + registry
    assert Settings(KAFKA_ENABLED=True, SCHEMA_REGISTRY_ENABLED=False, KAFKA_SCHEMA_REGISTRY_URL="http://r:8081").kafka_message_format == "json"   # registry switched off
    with pytest.raises(ValueError, match="cannot be switched off"):
        Settings(KAFKA_ENABLED=True, SCHEMA_REGISTRY_ENABLED=False, KAFKA_MESSAGE_FORMAT="avro", KAFKA_SCHEMA_REGISTRY_URL="http://r:8081")
    assert Settings().kafka_message_format == "json"                                                # auto, no registry
    assert Settings(KAFKA_MESSAGE_FORMAT="json", KAFKA_SCHEMA_REGISTRY_URL="http://r:8081").kafka_message_format == "json"
    assert Settings(KAFKA_MESSAGE_FORMAT="avro", KAFKA_SCHEMA_REGISTRY_URL="http://r:8081").kafka_message_format == "avro"


def test_a_send_is_refused_when_the_topic_holds_the_other_format(monkeypatch):
    from app.sinks import kafka as k
    sink = k.KafkaSink("avro")
    monkeypatch.setattr(sink, "topic_format", lambda t, per_partition=3: "json")
    why = sink.format_conflict(["t"])
    assert "already holds JSON" in why and "AVRO" in why
    sink.force = True
    assert sink.format_conflict(["t"]) == ""
    sink.force = False
    monkeypatch.setattr(sink, "topic_format", lambda t, per_partition=3: "avro")
    assert sink.format_conflict(["t"]) == ""
    monkeypatch.setattr(sink, "topic_format", lambda t, per_partition=3: "mixed")
    assert "mix of Avro and JSON" in sink.format_conflict(["t"])
