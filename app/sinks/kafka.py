"""Kafka sink (JSON or Avro with Schema Registry) plus cluster validation helpers.

Fixes against the original producer:
  * delivery failures are counted (the original returned success after flush() even when every message failed);
  * message.timeout.ms 5 s -> 30 s, idempotent producer, acks=all, a full local queue is drained instead of failing the record;
  * topics are created with the configured partitions / replication factor / min.insync.replicas (original: always RF 1, 1 partition);
  * the connectivity probe uses the client metadata instead of a raw socket to the first broker (broke with SASL/TLS, IPv6, routes);
  * German CSV dates (dd.mm.yyyy) are no longer sent to Kafka: records are canonical (ISO dates, English field names);
  * the message key is the customer id (partitioning per customer, compaction possible), the original sent no key.
"""
import json
import random
import threading
import time
import uuid
from typing import Any

import structlog
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from .. import locales, tls
from ..config import settings
from ..redact import mask_url, scrub
from .base import WriteResult

log = structlog.get_logger()

CUSTOMER_SCHEMA = {"type": "record", "name": "Customer", "namespace": "com.ibm.insurance", "fields": [
    {"name": "CustID", "type": "int"}, {"name": "FirstName", "type": "string"}, {"name": "LastName", "type": "string"},
    {"name": "Gender", "type": "string"}, {"name": "DateOfBirth", "type": "string"}, {"name": "StreetAddress", "type": "string"},
    {"name": "City", "type": "string"}, {"name": "PhoneNumber", "type": "string"},
    {"name": "EmailAddress", "type": ["null", "string"], "default": None},
    {"name": "MaritalStatus", "type": ["null", "string"], "default": None}, {"name": "Occupation", "type": "string"},
    {"name": "DateJoined", "type": "string"}, {"name": "AnnualIncome", "type": "double"}, {"name": "HealthStatus", "type": "string"},
    {"name": "PreferredContact", "type": "string"}, {"name": "Governance", "type": ["null", "string"], "default": None},
    {"name": "Locale", "type": ["null", "string"], "default": None}]}      # added in version 2: "en" or "de", null in older messages
POLICY_SCHEMA = {"type": "record", "name": "Policy", "namespace": "com.ibm.insurance", "fields": [
    {"name": "ContractID", "type": "int"}, {"name": "CustID", "type": "int"}, {"name": "PolicyType", "type": "string"},
    {"name": "PolicyStartDate", "type": "string"}, {"name": "PolicyEndDate", "type": "string"},
    {"name": "PremiumAmount", "type": "double"}, {"name": "CoverageAmount", "type": "double"}, {"name": "Deductible", "type": "double"},
    {"name": "PolicyStatus", "type": "string"}, {"name": "ClaimCount", "type": "int"}, {"name": "LastPaymentDate", "type": "string"},
    {"name": "InsurerName", "type": "string"}, {"name": "PaymentFrequency", "type": "string"}, {"name": "SpecialBenefits", "type": "string"},
    {"name": "Locale", "type": ["null", "string"], "default": None}]}
STR_FIELDS = {"FirstName", "LastName", "Gender", "DateOfBirth", "StreetAddress", "City", "PhoneNumber", "Occupation", "DateJoined",
              "HealthStatus", "PreferredContact", "PolicyType", "PolicyStartDate", "PolicyEndDate", "PolicyStatus",
              "LastPaymentDate", "InsurerName", "PaymentFrequency", "SpecialBenefits"}
OPT_FIELDS = {"EmailAddress", "MaritalStatus", "Governance", "Locale"}
MAX_REGISTRY_FAILURES = 5                # in a row; every failed attempt waits for the registry for seconds


def client_config(client_id: str, s=None) -> dict[str, Any]:
    """librdkafka configuration from the settings. `s` is only passed by the connection probe (a candidate that is not saved yet)."""
    s = s or settings
    cfg: dict[str, Any] = {"bootstrap.servers": s.KAFKA_BOOTSTRAP_SERVERS, "client.id": client_id,
                           "security.protocol": s.KAFKA_SECURITY_PROTOCOL, "socket.timeout.ms": 10000}
    if s.KAFKA_SASL_USERNAME and s.KAFKA_SASL_PASSWORD:
        cfg.update({"sasl.mechanism": s.KAFKA_SASL_MECHANISM or "PLAIN", "sasl.username": s.KAFKA_SASL_USERNAME,
                    "sasl.password": s.KAFKA_SASL_PASSWORD})
    if s.KAFKA_SSL_CA_LOCATION:
        cfg["ssl.ca.location"] = s.KAFKA_SSL_CA_LOCATION
    return cfg


REGISTRY_TIMEOUT_SECONDS = 8


def schema_registry_client(s=None):
    s = s or settings
    tls.install()
    from confluent_kafka.schema_registry import SchemaRegistryClient
    conf = {"url": s.registry_url}
    if s.KAFKA_SSL_CA_LOCATION:
        conf["ssl.ca.location"] = s.KAFKA_SSL_CA_LOCATION
    if s.schema_registry_auth:
        conf["basic.auth.user.info"] = s.schema_registry_auth
    # Without these the client waits for ever on a registry that accepts the connection and stays silent: a round, a read-back
    # or the analytics reader would then hold its thread for good.
    conf["timeout"] = REGISTRY_TIMEOUT_SECONDS
    conf["max.retries"] = 1
    return SchemaRegistryClient(conf)


def avro_record(record: dict[str, Any], fields: list[dict]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for f in fields:
        n, v = f["name"], record.get(f["name"])
        if n in OPT_FIELDS:
            out[n] = None if v in (None, "") else str(v)
        elif n in STR_FIELDS:
            out[n] = "" if v is None else str(v)
        elif f["type"] == "int":
            if v in (None, ""):
                raise ValueError(f"field {n} is required")
            out[n] = int(v)
        else:
            if v in (None, ""):
                raise ValueError(f"field {n} is required")
            out[n] = float(v)
    return out


class KafkaSink:
    name = "kafka"

    def __init__(self, message_format: str | None = None, force: bool = False):
        self.enabled = settings.KAFKA_ENABLED
        self.force = force                     # send even when the topic already holds the other format
        self.message_format = (message_format if message_format in ("json", "avro") else settings.kafka_message_format).lower()
        self.error: str | None = None
        self._producer: Producer | None = None
        self._admin: AdminClient | None = None
        self._ser: dict[str, Any] = {}
        self._stopped: str | None = None     # why the last _send gave up before the end
        if self.message_format not in {"json", "avro"}:
            self.error = "message format must be json or avro"

    # ---- clients -------------------------------------------------------------------------------------------------
    @property
    def admin(self) -> AdminClient:
        if self._admin is None:
            self._admin = AdminClient(client_config("datagen-admin"))
        return self._admin

    def _get_producer(self) -> Producer:
        if self._producer is None:
            cfg = client_config(f"datagen-{settings.POD_NAME}")
            cfg.update({"enable.idempotence": True, "acks": "all", "linger.ms": 20, "compression.type": "lz4",
                        "message.timeout.ms": 30000, "queue.buffering.max.messages": 200000})
            self._producer = Producer(cfg)
        return self._producer

    def _serializer(self, kind: str):
        if kind not in self._ser:
            from confluent_kafka.schema_registry.avro import AvroSerializer
            schema = CUSTOMER_SCHEMA if kind == "customers" else POLICY_SCHEMA
            self._ser[kind] = AvroSerializer(schema_registry_client(), json.dumps(schema))
        return self._ser[kind]

    # ---- connectivity and topics ---------------------------------------------------------------------------------
    def broker_count(self) -> int:
        return len(self.admin.list_topics(timeout=8).brokers)

    def test_registry(self) -> tuple[bool, str]:
        """Does the Schema Registry answer? An Avro send registers the schema there before the first record."""
        url = (settings.registry_url or "").rstrip("/")
        if not url:
            return False, f"Avro needs a Schema Registry. {settings.why_off('registry')}: set it, switch it on, or send as JSON"
        auth = tuple(settings.schema_registry_auth.split(":", 1)) if settings.schema_registry_auth else None
        try:
            r = tls.session(settings.KAFKA_SSL_CA_LOCATION).get(f"{url}/subjects", timeout=8, auth=auth)
        except Exception as e:
            why = getattr(e.args[0], "reason", e) if e.args else e          # requests wraps the cause in "Max retries exceeded ..."
            log.warning("schema_registry_not_reachable", url=mask_url(url), error=type(e).__name__)
            return False, f"Schema Registry not reachable at {mask_url(url)}: {scrub(why)[:300]}"
        if r.status_code in (401, 403):
            return False, f"Schema Registry at {mask_url(url)} refused the login (HTTP {r.status_code}): check the API key and secret"
        if r.status_code >= 400:
            return False, f"Schema Registry at {mask_url(url)} answered HTTP {r.status_code}"
        return True, f"Schema Registry answers at {mask_url(url)}"

    def test_connection(self, registry: bool = True) -> tuple[bool, str]:
        """Brokers, and for Avro the Schema Registry too (`registry=False`: brokers only). Without the registry an Avro send
        would wait for it record by record."""
        if not self.enabled:
            return False, "Kafka is not enabled (KAFKA_ENABLED=false)"
        if self.error:
            return False, self.error
        try:
            md = self.admin.list_topics(timeout=8)
        except Exception as e:
            return False, f"Kafka connection failed: {e}"
        if registry and self.message_format == "avro":
            ok, msg = self.test_registry()
            if not ok:
                return False, msg
        return True, f"Connected to Kafka, cluster {md.cluster_id}, {len(md.brokers)} broker(s)"

    def ensure_topics(self, topics: list[str]) -> tuple[bool, str]:
        if not settings.KAFKA_AUTO_CREATE_TOPICS:
            return True, "topic auto-creation disabled"
        md = self.admin.list_topics(timeout=8)
        missing = [t for t in topics if t not in md.topics]
        if not missing:
            return True, "topics exist"
        rf = max(1, min(settings.KAFKA_REPLICATION_FACTOR, len(md.brokers)))
        isr = max(1, min(settings.KAFKA_MIN_ISR, rf))
        futures = self.admin.create_topics([NewTopic(t, settings.KAFKA_PARTITIONS, rf, config={"min.insync.replicas": str(isr)})
                                            for t in missing])
        errs = []
        for t, f in futures.items():
            try:
                f.result(timeout=20)
            except KafkaException as e:
                if "TOPIC_ALREADY_EXISTS" not in str(e):
                    errs.append(f"{t}: {e}")
        return (not errs), ("; ".join(errs) if errs else f"created {missing} (partitions={settings.KAFKA_PARTITIONS}, rf={rf}, min.isr={isr})")

    # ---- writing -------------------------------------------------------------------------------------------------
    def _send(self, topic: str, kind: str, records: list[dict], id_field: str, fields: list[dict]) -> tuple[int, list[str]]:
        prod = self._get_producer()
        lock = threading.Lock()
        state = {"ok": 0, "errors": []}
        self._stopped = None
        if not hasattr(self, "_blocked"):
            self._reset_blocked()
        # Rows with a wrong type are planted only in streaming rounds (service.stream_round sets `plant`). A one-shot send from the
        # Generate page delivers every row: there, 99 of 100 would read like a failure.
        breakers = settings.STREAM_SCHEMA_BREAKERS if (getattr(self, "plant", False) and kind == "customers" and self.message_format == "avro") else 0
        waiting: list[str] = []                         # records in a row the registry did not take

        def on_delivery(err, msg):
            with lock:
                if err is not None:
                    state["errors"].append(f"{msg.topic()}[{msg.partition()}]: {err}")
                else:
                    state["ok"] += 1

        from confluent_kafka.serialization import MessageField, SerializationContext
        for n, r in enumerate(records):
            planted = bool(breakers) and random.random() * 100 < breakers and "AnnualIncome" in r
            if planted:                                 # a wrong type on purpose: the schema says double, this is text
                r = {**r, "AnnualIncome": f"about {int(float(r['AnnualIncome']) // 1000)}k"}
            try:
                value = (self._serializer(kind)(avro_record(r, fields), SerializationContext(topic, MessageField.VALUE))
                         if self.message_format == "avro" else json.dumps(r, ensure_ascii=False).encode())
                if waiting:                             # it answers again: those records are lost one by one, the send goes on
                    state["errors"] += waiting
                    waiting = []
            except Exception as e:
                if planted and (isinstance(e, (ValueError, TypeError)) or type(e).__name__ == "SerializationError"):
                    self._blocked += 1                  # the wall did its job: counted, not an error
                    self._blocked_ids.add(r.get(id_field))
                    self._blocked_record = {k: v for k, v in r.items()}
                    self._blocked_reason = f"AnnualIncome={r['AnnualIncome']!r} is text, the Avro schema requires double: {scrub(e)[:160]}"
                    continue
                if self.message_format != "avro" or isinstance(e, (ValueError, TypeError)) or type(e).__name__ == "SerializationError":
                    state["errors"].append(f"serialize {id_field}={r.get(id_field)}: {e}")      # this record does not fit: the next one may
                    continue
                # Not the record: the registry did not answer or refused the schema. Every further record would wait for it
                # again (seconds each), so a large send would block for hours and return one error line per record.
                waiting.append(f"serialize {id_field}={r.get(id_field)}: {scrub(e)[:300]}")
                if len(waiting) < MAX_REGISTRY_FAILURES:
                    continue
                url = mask_url(settings.registry_url or "")
                what = "answered with an error" if type(e).__name__ == "SchemaRegistryError" else "not reachable"
                self._stopped = (f"Schema Registry {what}: {scrub(e)[:300]} ({url}), stopped after {n + 1} of {len(records)} {kind} "
                                 f"records, {len(waiting)} failed attempts in a row")
                log.error("kafka_send_stopped", topic=topic, registry=url, after=n + 1, of=len(records), error=type(e).__name__)
                break
            while True:
                try:
                    prod.produce(topic, value=value, key=str(r[id_field]).encode(), on_delivery=on_delivery)
                    break
                except BufferError:
                    prod.poll(0.5)          # local queue full: let delivery reports drain it
            prod.poll(0)
        remaining = prod.flush(60)
        if remaining:
            state["errors"].append(f"{remaining} message(s) not delivered after 60 s")
        if self._stopped:
            state["errors"].insert(0, self._stopped)    # one line instead of one per record
        else:
            state["errors"] += waiting
        return state["ok"], state["errors"]

    def _reset_blocked(self) -> None:
        """Rows refused on purpose, counted over one write (customers and policies), so the policies must not reset them."""
        self._blocked, self._blocked_reason, self._blocked_record, self._blocked_ids = 0, "", None, set()

    def write(self, customers: list[dict], policies: list[dict], locale: str = "en_US") -> WriteResult:
        self._reset_blocked()
        if not self.enabled:
            return WriteResult(self.name, False, message="Kafka is not enabled (KAFKA_ENABLED=false)")
        if self.error:
            return WriteResult(self.name, False, message=self.error)
        try:
            ok, msg = self.ensure_topics([settings.KAFKA_CUSTOMER_TOPIC, settings.KAFKA_POLICY_TOPIC])
            if not ok:
                return WriteResult(self.name, False, message=f"Topic setup failed: {msg}")
            clash = self.format_conflict([settings.KAFKA_CUSTOMER_TOPIC, settings.KAFKA_POLICY_TOPIC])
            if clash:
                log.error("kafka_format_conflict", message=clash[:200])
                return WriteResult(self.name, False, message=clash)       # the reason once, not again as an error line
            lang = locales.code(locale)                                    # "en" or "de", whichever spelling came in
            customers = [{**c, "Locale": lang} for c in customers]         # new dicts: the other sinks get the same lists
            policies = [{**p, "Locale": lang} for p in policies]
            c_ok, c_err = self._send(settings.KAFKA_CUSTOMER_TOPIC, "customers", customers, "CustID", CUSTOMER_SCHEMA["fields"])
            if self._stopped:                           # the policies need the same registry: do not wait for it a second time
                return WriteResult(self.name, False, c_ok, 0, self._stopped, c_err)
            blocked, why = self._blocked, self._blocked_reason
            if blocked:                                 # a refused customer is not on the topic: its policy would point at nobody
                policies = [p for p in policies if p.get("CustID") not in self._blocked_ids]
            p_ok, p_err = self._send(settings.KAFKA_POLICY_TOPIC, "policies", policies, "ContractID", POLICY_SCHEMA["fields"])
            errors = c_err + p_err
            fmt, wanted = self.message_format.upper(), len(customers) - blocked
            ok = not errors and c_ok == wanted and p_ok == len(policies)
            text = (f"{c_ok} customers and {p_ok} policies delivered as {fmt}" if ok else
                    f"{c_ok} of {wanted} customers and {p_ok} of {len(policies)} policies delivered as {fmt}"
                    + (f", {wanted - c_ok + len(policies) - p_ok} failed" if not errors else ""))
            if blocked:
                text += (f", {blocked} customer{'s' if blocked != 1 else ''} with a text income refused on purpose by the Avro schema "
                         f"(STREAM_SCHEMA_BREAKERS {settings.STREAM_SCHEMA_BREAKERS:g} %), {'their policies' if blocked != 1 else 'its policy'} not sent")
            return WriteResult(self.name, ok, c_ok, p_ok, text, errors, blocked=blocked, blocked_reason=why, blocked_record=self._blocked_record)
        except Exception as e:
            log.error("kafka_write_failed", error=str(e))
            return WriteResult(self.name, False, message=f"Kafka write failed: {e}", errors=[str(e)])

    # ---- validation helpers --------------------------------------------------------------------------------------
    def topic_format(self, topic: str, per_partition: int = 3) -> str:
        """What the topic holds now, from the newest messages: 'avro', 'json', 'mixed', 'empty' or 'unknown' (cannot be read)."""
        cfg = client_config("datagen-format")
        cfg.update({"group.id": f"datagen-format-{uuid.uuid4().hex[:8]}", "enable.auto.commit": False})
        try:
            c = Consumer(cfg)
        except Exception:
            return "unknown"
        kinds: set[str] = set()
        try:
            md = c.list_topics(topic, timeout=6)
            if topic not in md.topics or md.topics[topic].error:
                return "empty"
            tps = []
            for p in md.topics[topic].partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=6, cached=False)
                if hi > lo:
                    tps.append(TopicPartition(topic, p, max(lo, hi - per_partition)))
            if not tps:
                return "empty"
            c.assign(tps)
            end, got = time.time() + 6, 0
            while got < per_partition * len(tps) and time.time() < end:
                m = c.poll(0.4)
                if m is None:
                    if got:
                        break
                    continue
                if m.error():
                    continue
                got += 1
                v = m.value() or b""
                kinds.add("avro" if len(v) > 5 and v[0] == 0 else "json")
        except Exception:
            return "unknown"
        finally:
            try:
                c.close()
            except Exception:
                pass
        return "mixed" if len(kinds) > 1 else (kinds.pop() if kinds else "empty")

    def format_conflict(self, topics: list[str]) -> str:
        """'' when the topics can take this send, else the reason it would break their readers."""
        # The format this deployment is set to always goes through: after one forced send of the other format the topic would
        # otherwise refuse the configured one for good, and the scheduled stream (which cannot force) would fail every round.
        if self.force or self.message_format == settings.kafka_message_format:
            return ""
        for t in topics:
            have = self.topic_format(t)
            if have in ("avro", "json") and have != self.message_format:
                return (f"{t} already holds {have.upper()} messages and this send is {self.message_format.upper()}. A reader of the topic "
                        f"(Flink avro-confluent, Connect converter) would fail on the other format. Send as {have.upper()}, use another topic, "
                        f"or send anyway if this is a scratch topic.")
            if have == "mixed":
                return f"{t} already holds a mix of Avro and JSON messages. Clean the topic before sending more."
        return ""

    def verify_sent(self, topic: str, kind: str, records: list[dict], id_field: str, fields: list[dict], limit: int = 5) -> dict[str, Any]:
        """Read the newest messages of `topic` back and check them against what was chosen and sent. Returns
        {"ok", "format", "checked", "problems": [text], "summary"}. It never raises: a failure to read is reported as a problem.
        Avro: first byte 0 (registry wire format), the schema id exists in the registry, the record decodes and equals the sent one.
        JSON: parses, and has every field of the schema. Warns when the topic holds the other format, or a mix."""
        want = self.message_format
        out: dict[str, Any] = {"ok": False, "format": want, "checked": 0, "problems": [], "summary": ""}
        sent = {str(r.get(id_field)): r for r in records}
        names = [f["name"] for f in fields]
        cfg = client_config("datagen-verify")
        cfg.update({"group.id": f"datagen-verify-{uuid.uuid4().hex[:8]}", "enable.auto.commit": False})
        try:
            c = Consumer(cfg)
        except Exception as e:
            out["problems"].append(f"cannot read back: {scrub(e)[:200]}")
            out["summary"] = out["problems"][0]
            return out
        seen: dict[str, int] = {"avro": 0, "json": 0, "other": 0}
        try:
            md = c.list_topics(topic, timeout=8)
            parts = list(md.topics[topic].partitions)
            tps = []
            for p in parts:
                lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=8, cached=False)
                if hi > lo:
                    tps.append(TopicPartition(topic, p, max(lo, hi - max(limit, 1))))
            c.assign(tps)
            msgs, end = [], time.time() + 10
            while len(msgs) < limit * max(len(tps), 1) and time.time() < end:
                m = c.poll(0.5)
                if m is None:
                    if msgs:
                        break
                    continue
                if not m.error():
                    msgs.append(m)
            if not msgs:
                out["problems"].append(f"no messages found in {topic} to check")
            registry = schema_registry_client() if settings.registry_url else None
            deser = None
            if registry is not None:
                from confluent_kafka.schema_registry.avro import AvroDeserializer
                deser = AvroDeserializer(registry)
            from confluent_kafka.serialization import MessageField, SerializationContext
            for m in msgs[-limit:] if len(msgs) > limit else msgs:
                v = m.value() or b""
                key = (m.key() or b"").decode(errors="replace")
                is_avro = len(v) > 5 and v[0] == 0
                rec = None
                if is_avro:
                    seen["avro"] += 1
                    if want != "avro":
                        out["problems"].append(f"{topic} holds an Avro message (key {key}) but the send was JSON")
                        continue
                    sid = int.from_bytes(v[1:5], "big")
                    try:
                        if registry is None:
                            raise RuntimeError("no Schema Registry configured")
                        registry.get_schema(sid)
                        rec = deser(v, SerializationContext(topic, MessageField.VALUE))
                    except Exception as e:
                        out["problems"].append(f"key {key}: schema id {sid} or decoding failed: {scrub(e)[:160]}")
                        continue
                else:
                    try:
                        rec = json.loads(v)
                        seen["json"] += 1
                    except Exception:
                        seen["other"] += 1
                        out["problems"].append(f"key {key}: neither Avro nor JSON ({len(v)} bytes)")
                        continue
                    if want == "avro":
                        out["problems"].append(f"{topic} holds a JSON message (key {key}) but the send was Avro")
                        continue
                    missing = [n for n in names if n not in rec]
                    if missing:
                        out["problems"].append(f"key {key}: JSON lacks {', '.join(missing[:4])}")
                        continue
                out["checked"] += 1
                if key in sent and rec is not None:
                    ref = avro_record(sent[key], fields) if want == "avro" else sent[key]
                    diff = [n for n in names if str(rec.get(n)) != str(ref.get(n) if want == "avro" else (ref.get(n)))]
                    if diff and want == "avro":
                        out["problems"].append(f"key {key}: decoded record differs in {', '.join(diff[:4])}")
        except Exception as e:
            out["problems"].append(f"read-back failed: {scrub(e)[:200]}")
        finally:
            try:
                c.close()
            except Exception:
                pass
        if seen["avro"] and seen["json"]:
            out["problems"].append(f"{topic} holds a mix of Avro ({seen['avro']}) and JSON ({seen['json']}) messages")
        out["ok"] = out["checked"] > 0 and not out["problems"]
        out["summary"] = (f"read back {out['checked']} message(s) of {topic}: all {want.upper()}, schema and values as sent"
                          if out["ok"] else "; ".join(out["problems"][:3]) or f"nothing checked in {topic}")
        return out

    def registry_compatible(self, topic: str, schema: dict) -> tuple[bool, str]:
        """Before an Avro send: is the generator's schema compatible with what the registry already holds for this subject?
        A subject that does not exist yet is fine (the send registers it)."""
        if self.message_format != "avro" or not settings.registry_url:
            return True, ""
        try:
            from confluent_kafka.schema_registry import Schema
            reg = schema_registry_client()
            subject = f"{topic}-value"
            try:
                reg.get_latest_version(subject)
            except Exception:
                return True, ""
            ok = reg.test_compatibility(subject, Schema(json.dumps(schema), "AVRO"))
            return (True, "") if ok else (False, f"The schema is not compatible with the latest version of {subject} in the Schema Registry. "
                                                 f"Change the schema compatibly, or use another topic or subject.")
        except Exception as e:
            return True, ""      # the registry check is an extra: do not block a send because it could not be asked

    def canary_roundtrip(self, timeout: float = 20.0) -> tuple[bool, str, float]:
        """Produce one message to the canary topic and read it back with a fresh consumer group: proves produce, fetch, ACLs, listeners."""
        topic, token = settings.KAFKA_CANARY_TOPIC, uuid.uuid4().hex
        ok, msg = self.ensure_topics([topic])
        if not ok:
            return False, f"cannot create canary topic: {msg}", 0.0
        cfg = client_config("datagen-canary")
        cfg.update({"group.id": f"datagen-canary-{token[:8]}", "auto.offset.reset": "latest", "enable.auto.commit": False})
        consumer = Consumer(cfg)
        try:
            ready, problem = threading.Event(), []

            def on_assign(c, partitions):
                # "latest" is only looked up at the first fetch, which may be after the message below was written: it would then
                # never be read. Start at the end offsets of this moment instead, so the message is behind the start for sure.
                try:
                    for tp in partitions:
                        tp.offset = c.get_watermark_offsets(tp, timeout=5, cached=False)[1]
                    c.assign(partitions)
                except Exception as e:
                    problem.append(str(e))
                ready.set()

            consumer.subscribe([topic], on_assign=on_assign)
            end = time.time() + timeout
            while not ready.is_set() and time.time() < end:
                consumer.poll(0.2)
            if not ready.is_set():
                return False, "consumer did not get partitions assigned in time", 0.0
            if problem:
                return False, f"consumer could not read the end offsets of {topic}: {problem[0]}", 0.0
            t0 = time.time()
            prod = self._get_producer()
            report: dict[str, Any] = {}
            prod.produce(topic, value=json.dumps({"token": token, "ts": t0}).encode(), key=b"canary",
                         on_delivery=lambda err, msg: report.update(done=True, error=err))
            left = prod.flush(15)
            if report.get("error") is not None:         # flush() returns 0 for a message the brokers rejected, too
                return False, f"canary message was not accepted by the brokers: {report['error']}", 0.0
            if left or not report.get("done"):
                return False, "canary message was not acknowledged by the brokers within 15 s", 0.0
            while time.time() < end:
                m = consumer.poll(0.5)
                if m is None or m.error():
                    continue
                try:
                    if json.loads(m.value()).get("token") == token:
                        return True, "message produced, acknowledged and consumed", (time.time() - t0) * 1000
                except Exception:
                    continue
            return False, "canary message was produced but not consumed in time", 0.0
        finally:
            consumer.close()

    def describe_topics(self, topics: list[str]) -> dict[str, dict]:
        md = self.admin.list_topics(timeout=8)
        out: dict[str, dict] = {}
        res = {t: ConfigResource(ConfigResource.Type.TOPIC, t) for t in topics if t in md.topics}
        cfgs = {}
        if res:
            for r, f in self.admin.describe_configs(list(res.values())).items():
                try:
                    cfgs[r.name] = {k: v.value for k, v in f.result(timeout=10).items()}
                except Exception:
                    cfgs[r.name] = {}
        for t in topics:
            if t not in md.topics:
                out[t] = {"exists": False}
                continue
            parts = md.topics[t].partitions
            out[t] = {"exists": True, "partitions": len(parts),
                      "replication_factor": min((len(p.replicas) for p in parts.values()), default=0),
                      "min_isr": cfgs.get(t, {}).get("min.insync.replicas"),
                      "cleanup_policy": cfgs.get(t, {}).get("cleanup.policy"),
                      "under_replicated": sum(1 for p in parts.values() if len(p.isrs) < len(p.replicas))}
        return out

    def topic_stats(self, topic: str) -> dict[str, Any]:
        """Message count (high - low watermark per partition) and the timestamp of the newest message."""
        cfg = client_config("datagen-stats")
        cfg.update({"group.id": f"datagen-stats-{uuid.uuid4().hex[:8]}", "enable.auto.commit": False})
        c = Consumer(cfg)
        try:
            md = c.list_topics(topic, timeout=8)
            if topic not in md.topics or md.topics[topic].error:
                return {"exists": False}
            count, newest_parts = 0, []
            for p in md.topics[topic].partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=8)
                count += hi - lo
                if hi > lo:
                    newest_parts.append(TopicPartition(topic, p, hi - 1))
            newest = None
            for tp in newest_parts:
                c.assign([tp])
                m = c.poll(3)
                if m and not m.error() and m.timestamp()[1] > 0:
                    newest = max(newest or 0, m.timestamp()[1])
            return {"exists": True, "messages": count, "newest_ms": newest,
                    "age_seconds": round(time.time() - newest / 1000, 1) if newest else None}
        finally:
            c.close()
