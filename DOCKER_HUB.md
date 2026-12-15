# Insurance Bublex, the insurance data generator

Fake insurance **customers** and **policies** for streaming demos, in English or German, with a few deliberate mistakes in
them (missing or malformed e-mail, missing marital status, age out of range). The generator writes them to **PostgreSQL**
and **Kafka** (Avro with Schema Registry, or JSON), and shows you live how far each row got through your pipeline:
Debezium, Kafka, Flink SQL, silver and gold. Web page, REST API and MCP server on port 8087.

**Documentation:** https://aseelert.github.io/ibmas-datagen-insurance/

## Try it: one command, no settings

```bash
docker run -d --name insurance-datagen -p 8087:8087 aseelert/insurance-data-generator:2.0.2
```

Open http://localhost:8087, pick a size and press **Generate**. Without a database or Kafka configured, you get CSV files
to download.

## With Kafka and PostgreSQL

The quickest way is the small test stack (Kafka, Schema Registry, PostgreSQL and this image, already connected):

```bash
git clone https://github.com/aseelert/ibmas-datagen-insurance.git
cd ibmas-datagen-insurance && docker compose up -d
```

For your own Kafka and PostgreSQL, put the addresses in a file and pass it with `--env-file`. The minimum:

```bash
POSTGRES_ENABLED=true
POSTGRES_HOST=db.example.com
POSTGRES_DB=insurance
POSTGRES_USER=datagen
POSTGRES_PASSWORD=change-me
KAFKA_ENABLED=true
KAFKA_BOOTSTRAP_SERVERS=kafka.example.com:9092
KAFKA_SCHEMA_REGISTRY_URL=http://schema-registry.example.com:8081
STREAM_SINKS=postgres,kafka
```

```bash
docker run -d --name insurance-datagen -p 8087:8087 --env-file datagen.env aseelert/insurance-data-generator:2.0.2
```

Optional, so the page and the checks also see the rest of the pipeline (read only):

```bash
# Debezium on Kafka Connect
CONNECT_URL=http://connect.example.com:8083
# Flink, ONE of the two: Confluent Manager for Flink (OpenShift) ...
CMF_URL=http://cmf-service.confluent.svc.cluster.local:80
# ... or open source Flink, its JobManager (Docker)
#FLINK_REST_URL=http://flink-jobmanager:8081
```

Oracle as a third target (Oracle Database Free or any Oracle with a service name). Logged in as `SYSTEM`, the generator
creates the schema user when it is missing:

```bash
ORACLE_ENABLED=true
ORACLE_CONNECTION_STRING=oracle.example.com:1521/FREEPDB1
ORACLE_USERNAME=SYSTEM
ORACLE_PASSWORD=change-me
ORACLE_SCHEMA=cdcdemo
ORACLE_SCHEMA_PASSWORD=change-me
STREAM_SINKS=postgres,kafka,oracle
```

Before you start, check the file. A misspelled name would otherwise be ignored without a word:

```bash
docker run --rm --env-file datagen.env aseelert/insurance-data-generator:2.0.2 check-env
```

The file holds start values: addresses, users, passwords and the switches can be changed later on the Connections page of the
app. Every setting with its default: [Settings](https://aseelert.github.io/ibmas-datagen-insurance/docker-hub/#settings).

## The whole streaming demo

Two repositories run this image together with Confluent Platform, Debezium and Flink SQL, already configured:

| Where | Repository | Documentation |
|---|---|---|
| Laptop (Docker Compose: OrbStack, Docker Desktop, Linux) | [ibmas-confluent-docker-all-in-one](https://github.com/aseelert/ibmas-confluent-docker-all-in-one) | [docs](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) |
| OpenShift (Confluent for Kubernetes) | [ibmas-confluent-openshift](https://github.com/aseelert/ibmas-confluent-openshift) | [docs](https://aseelert.github.io/ibmas-confluent-openshift/) |
| The generator itself: source, tests, image build | [ibmas-datagen-insurance](https://github.com/aseelert/ibmas-datagen-insurance) | [docs](https://aseelert.github.io/ibmas-datagen-insurance/) |

## Commands

The image runs the web application by default (`serve`). Other commands go after the image name:

| Command | Does |
|---|---|
| `init-db` | creates the database, users, tables and the Debezium publication (needs `POSTGRES_ADMIN_USER` and `POSTGRES_ADMIN_PASSWORD`) |
| `stream` | sends one round of new customers and updates |
| `validate` | checks the whole pipeline and prints PASS / FAIL per check |
| `schemas register` | registers the Avro schemas in Schema Registry |
| `check-env` | lists unknown (misspelled) settings and values it cannot read; exit code 1 when there is one |

Example: `docker run --rm --env-file datagen.env aseelert/insurance-data-generator:2.0.2 validate`

## Tags

| Tag | Platforms | |
|---|---|---|
| `2.0.2`, `2.0`, `2`, `latest` | linux/amd64, linux/arm64 | current version: Python 3.15 on Debian 13; sees Flink through CMF or open source Flink; `check-env` finds misspelled settings |
| `2.0.1` | linux/amd64, linux/arm64 | the same without `check-env` |
| `2.0.0` | linux/amd64, linux/arm64 | same application on Python 3.13 |
| `CFK-ORA-PG` | linux/amd64, linux/arm64 | same image as 2.0.0 (old name) |
| `1.2.0`, `1.1.0` | linux/amd64, linux/arm64 | previous version (September 2026) |

All four tags of the first row are the same image: pin `2.0.2` to stay exactly there, `2.0` or `2` to get fixes.

Port 8087, generated files and saved connections in `/app/output` (mount a volume to keep them), health at `/healthz`.
Runs as a non-root user with any user ID (fits OpenShift's restricted policy). The web page has no login: use it in a lab.

License: [Apache 2.0](https://github.com/aseelert/ibmas-datagen-insurance/blob/main/LICENSE).
