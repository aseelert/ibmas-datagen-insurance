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
tests), and the Oracle path after the Connections page was added (the Oracle sink code itself is unchanged).
The current streaming SQL requires live CMF verification. Existing insurance output topics created by legacy KafkaTopic manifests need compatible Schema Registry subjects or a planned migration before starting these statements.
