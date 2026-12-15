# ibmas-datagen-insurance

**Insurance Bublex**, a generator for fake insurance customers and policies (English and German, with deliberate data-quality
defects). It writes them to PostgreSQL, Kafka (Avro with Schema Registry, or JSON) and Oracle, and validates the streaming
pipeline behind them: brokers, Schema Registry, Kafka Connect with Debezium, Flink and governance. Web UI, REST API and an MCP
server in one container.

Documentation: **https://aseelert.github.io/ibmas-datagen-insurance/**

This repository holds the code and is the only place where the image is built. The image is on Docker Hub as
[`aseelert/insurance-data-generator`](https://hub.docker.com/r/aseelert/insurance-data-generator). These repositories run it:

| Repository | Platform |
|---|---|
| [ibmas-confluent-docker-all-in-one](https://github.com/aseelert/ibmas-confluent-docker-all-in-one) | Confluent Platform with Docker Compose on a laptop (OrbStack, Docker Desktop, Linux) |
| [ibmas-confluent-openshift](https://github.com/aseelert/ibmas-confluent-openshift) | Confluent Platform on OpenShift (Confluent for Kubernetes, CMF) |

## What the data looks like

Customers and their policies, in English or German. A few customers get a defect on purpose, so the pipeline has something to find:

<!-- data-sample:start -->
<div class="data-sample" markdown="1">

| CustID | Governance | Name | DateOfBirth (age) | EmailAddress | MaritalStatus | AnnualIncome |
|---|---|---|---|---|---|---|
| 1001 | ✅ clean | Erica Hernandez | 2000-04-02 (26) | erica.hernandez@williams.org | Single | $24,184.99 |
| 1003 | `missingmarital` | Amy Brown | 1968-12-22 (57) | amy.brown@crawford.biz | <mark>⚠️ *(empty)*</mark> | $32,245.04 |
| 1009 | `wrongmail` | Kelli Harris | 1959-09-05 (67) | <mark>⚠️ kelli.harris@cox</mark> | Married | $20,526.77 |
| 1019 | `missingmail` | Gina Tran | 1960-12-10 (66) | <mark>⚠️ *(empty)*</mark> | Married | $20,817.68 |
| 1021 | `outofrangeage` | Wesley Parker | <mark>⚠️ 1932-09-03 (94)</mark> | wesley.parker@haas.com | Married | $47,477.29 |

</div>

<mark>⚠️ Highlighted</mark> values are defects planted on purpose; `Governance` names them. More rows, the policies, German data, JSON, CSV and the Kafka message: [What the data looks like](docs/data.md).
<!-- data-sample:end -->

## Quick start

```bash
git clone https://github.com/aseelert/ibmas-datagen-insurance.git && cd ibmas-datagen-insurance
docker compose up -d                # Kafka, Schema Registry, PostgreSQL 18 and the generator (image from Docker Hub)
open http://localhost:8087
```

Run only the image against your own Kafka and PostgreSQL:

```bash
cp .env.example .env                # every setting, with examples for local, Docker and OpenShift
docker run --rm --env-file .env docker.io/aseelert/insurance-data-generator:2.0.2 check-env   # typos and bad values
docker run -d -p 8087:8087 --env-file .env docker.io/aseelert/insurance-data-generator:2.0.2
```

## Build

```bash
scripts/build.sh                                 # local build for this machine
scripts/build.sh --push --tag 2.0.2 --latest     # linux/amd64 + linux/arm64, pushed to Docker Hub
pip install -r requirements-dev.txt && pytest    # tests, no services needed
```

See [Build it yourself](https://aseelert.github.io/ibmas-datagen-insurance/build/) for every option and the release checklist.

## Layout

| Path | Purpose |
|---|---|
| `app/` | FastAPI application, generator, sinks, validation, CLI (`python -m app.cli serve|init-db|stream|validate|schemas`) |
| `schemas/` | Avro value schemas (`customer.avsc`, `policy.avsc`) |
| `tests/` | pytest tests |
| `scripts/build.sh` | Image build and push |
| `docker-compose.yml` | Small local test stack |
| `docs/`, `mkdocs.yml` | Documentation site (MkDocs Material), published by `.github/workflows/docs.yml` |

The web page and the API have no login. Run it in a lab, or put authentication in front of it.

## License

[Apache License 2.0](LICENSE).
