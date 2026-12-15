# Insurance data generator (Insurance Bublex)

Fake insurance customers and policies for streaming demos, in English and German, with deliberate data-quality defects
(missing or malformed e-mail, missing marital status, age out of range). Writes to **PostgreSQL**, **Kafka** (Avro with Schema
Registry, or JSON) and **Oracle**, and validates the pipeline behind them: brokers, Schema Registry, Kafka Connect with Debezium,
Flink and governance. Web UI, REST API and an MCP server on port 8087.

- Documentation: https://aseelert.github.io/ibmas-datagen-insurance/
- Source and build: https://github.com/aseelert/ibmas-datagen-insurance
- Confluent Platform with Docker Compose: https://github.com/aseelert/ibmas-confluent-docker-all-in-one
- Confluent Platform on OpenShift: https://github.com/aseelert/ibmas-confluent-openshift

## Tags

| Tag | Platforms | |
|---|---|---|
| `2.0.0`, `latest` | linux/amd64, linux/arm64 | current application |
| `CFK-ORA-PG` | linux/amd64, linux/arm64 | alias of 2.0.0 |
| `1.2.0`, `1.1.0` | linux/amd64, linux/arm64 | previous application (September 2026) |

## Run

```bash
docker run -d --name insurance-datagen -p 8087:8087 --env-file .env \
  -v insurance-datagen-output:/app/output aseelert/insurance-data-generator:2.0.0
```

The variables are listed in `.env.example` of the source repository and on the Configuration page of the documentation. Main ones:
`POSTGRES_ENABLED`, `POSTGRES_HOST`, `POSTGRES_PASSWORD`, `KAFKA_ENABLED`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SCHEMA_REGISTRY_URL`,
`ORACLE_ENABLED`, `CONNECT_URL`, `CMF_URL`.

Other commands: `init-db` (database, tables, Debezium publication), `stream` (one round), `validate` (end-to-end check),
`schemas register`. Example: `docker run --rm --env-file .env aseelert/insurance-data-generator:2.0.0 validate`.

Runs as a non-root user with any UID (OpenShift restricted SCC). No login on the web page: use it in a lab.
