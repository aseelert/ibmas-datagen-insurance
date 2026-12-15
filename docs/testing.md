# Tests and what was tested

Run the unit tests with `pip install -r requirements-dev.txt && pytest` from the repository root. No running service is needed.

## Fixed compared with the original code

Exact ages and `age_ranges` honoured; seeded generator; ASCII e-mail slugs; unique ids across runs (sequences instead
of random ids); Kafka producer idempotent with delivery checking and keyed messages; replication factor capped to the
broker count; Oracle `ORA-00904` in the sequence lookup; identifiers and topic names validated (no SQL injection);
UI without CDN dependencies and with correct button ids; job state shared between replicas.


## Tested and not tested

Tested locally: unit tests (350+, including characterization tests that pin the original Kafka and Oracle variables, schemas and
table names), PostgreSQL, Kafka JSON and Avro with Schema Registry (Apache Kafka in Docker), Oracle Free, Debezium CDC, `validate`,
governance SQL in Flink 2.3 batch mode. Tested on OpenShift with Confluent Platform (SASL_SSL, private CA): connection checks for
PostgreSQL, Kafka, Schema Registry, Connect and CMF, an Avro send and a PostgreSQL write from inside the cluster, and database
creation on a scratch database.

Tested for Insurance Bublex (December 2026): every page and dialog in a headless browser at 1600, 1280 and 1024 px (no horizontal
overflow, no cut-off text, no text below 11.5 px); locally generate, send to PostgreSQL and to Kafka as JSON and as Avro, streaming
rounds with the bubble view, validation, history, logs and schema versions; on OpenShift, with the new code in a scratch directory
of a running pod: the connection check of all services with their live lists, a PostgreSQL and an Avro send, a streaming round,
the validation (40 of 40 checks passed) and the schema versions of 25 subjects. The image was not rebuilt for this.

Known and not changed: the web page and the API have no login, so anyone who can reach the Route can use them (a stored password
is no longer sent to a changed address, see the connection settings).

Not tested: Confluent Cloud against a real cluster (only the configuration checks and the client configuration are covered by unit
tests).

## Live tests against Oracle

`tests/test_oracle_live.py` runs against a real Oracle and is skipped unless `TEST_ORACLE_DSN` is set. It uses the database of
the replication demo: Oracle Database Free `23.26.3.0` with ARCHIVELOG, FORCE LOGGING and AL32UTF8.

```bash
docker run -d --name oracle-free -p 1521:1521 -e ORACLE_PWD=<password> -e ORACLE_CHARACTERSET=AL32UTF8 \
  -e ENABLE_ARCHIVELOG=true -e ENABLE_FORCE_LOGGING=true container-registry.oracle.com/database/free:23.26.3.0
# wait for "DATABASE IS READY TO USE!" in docker logs oracle-free
TEST_ORACLE_DSN=localhost:1521/FREEPDB1 TEST_ORACLE_PASSWORD=<password> pytest tests/test_oracle_live.py
```

The tests log in as `SYSTEM` (like the generator in that demo) and work in a schema of their own, which they drop at the end.
They check:

* the connection check before and after the first send;
* the four tables `_EN` / `_DE`, created on the first send;
* every policy with the id its customer really got, one per customer;
* planted defects stored as NULL;
* 3,000 German customers with umlauts within the byte length of the columns;
* several batches in a row;
* a streaming round to Oracle only;
* a wrong password (ORA-01017);
* a schema prepared by a DBA.

Last run (December 2026, image 2.0.1 on Apple silicon): 9 of 9 passed. Also tested with the image in the configuration of
the replication demo (`SYSTEM`, schema `cdcdemo`): generate and send 2,000 English and 1,000 German customers, and a
streaming round. All policies had their customer.
The current streaming SQL requires live CMF verification. Existing insurance output topics created by legacy KafkaTopic manifests need compatible Schema Registry subjects or a planned migration before starting these statements.
