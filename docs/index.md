# Insurance data generator

**Insurance Bublex** generates fake insurance customers and policies, in English and German, with deliberate data-quality
defects. It writes them to **PostgreSQL**, to **Kafka** (Avro with Schema Registry, or JSON) and to **Oracle**, and it checks the
whole streaming pipeline behind them: brokers, Schema Registry, Kafka Connect with Debezium, Flink, and governance.

This repository holds the code of the application and is the only place where its image is built. The image is published on
Docker Hub as [`aseelert/insurance-data-generator`](docker-hub.md). The two platform repositories run that image and bring the
rest of the pipeline:

| Repository | What it adds |
|---|---|
| [ibmas-confluent-docker-all-in-one](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) | Confluent Platform on a laptop with Docker Compose (OrbStack, Docker Desktop, Linux), based on Confluent's cp-all-in-one |
| [ibmas-confluent-openshift](https://aseelert.github.io/ibmas-confluent-openshift/) | Confluent Platform on OpenShift with Confluent for Kubernetes and Confluent Manager for Apache Flink |
| ibmas-datagen-insurance (this one) | The generator: code, tests, image build, documentation of the application |

## What flows where

```mermaid
flowchart LR
  UI["Web UI / API<br/>CronJob or Live stream"] --> GEN[Generator]
  GEN --> PG[(PostgreSQL)]
  GEN --> K["Kafka<br/>insurance.bronze.*_direct"]
  GEN --> ORA[(Oracle, optional)]
  PG -- Debezium --> CDC["Kafka<br/>insurance.bronze.customers / policies"]
  CDC --> FL[Flink SQL]
  K --> FL
  FL --> S["insurance.silver.*<br/>customers, policies_enriched, violations"]
  S --> G["insurance.gold.*<br/>customer_kpis, income_by_segment, customers_per_minute"]
```

The generator writes the bronze data. Debezium, Flink and the silver and gold topics belong to the platform. The application only
reads them, to show the result and to validate the pipeline.

## Data quality defects

Every customer can break up to four rules: e-mail missing (`missingmail`), e-mail malformed (`wrongmail`), marital status
missing (`missingmarital`) and age outside 18 to 90 (`outofrangeage`). You set the share of each one in the UI or with
`STREAM_*` variables. The Flink statements of the platform repositories apply the same four rules: clean customers reach silver,
and every broken rule becomes a row in `insurance.silver.violations`.

## Where to go next

- [Quick start](quickstart.md): run the image with a small local Kafka and PostgreSQL in two minutes.
- [Docker Hub image](docker-hub.md): tags, platforms and `docker run` examples.
- [Build it yourself](build.md): local build, multi-platform build and push, tests.
- [Using the application](user-guide.md) and [Configuration](configuration.md): every page and every variable.
