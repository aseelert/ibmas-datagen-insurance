# Pipeline and Flink SQL

The generator writes bronze data only. The Debezium connector, the Flink SQL statements and the silver and gold topics are part of
the platform repositories, because they differ by platform:

| | ibmas-confluent-openshift | ibmas-confluent-docker-all-in-one |
|---|---|---|
| Debezium connector | `Connector` resource of Confluent for Kubernetes (`datagen/insurance/openshift/connector.yaml`) | registered through the Connect REST API |
| Flink | Confluent Manager for Apache Flink (CMF), statements in the environment `insurance-demo` | open source Flink with the SQL client, all INSERTs as one job `insurance-pipeline` |
| How the generator sees Flink | statements and their phase through CMF (`CMF_URL`) | the job and its state through the JobManager REST API (`FLINK_REST_URL`) |

## The path of the data

--8<-- "docs/snippets/lineage-insurance.html"

The purple numbers are the Flink SQL files of the OpenShift repository. The Docker repository runs the same logic in files
`10`, `11`, `12` and `20`. Both sites show the SQL itself on their *Data lineage* page:
[OpenShift](https://aseelert.github.io/ibmas-confluent-openshift/lineage/),
[Docker](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/lineage/).

## The rules

Four rules decide whether a customer is clean: `missingmail`, `wrongmail`, `missingmarital`, `outofrangeage` (18 to 90). The
generator flags records itself (the `Governance` column), but no statement reads that column: Flink recomputes the rules from the
data.

| Statement | Reads | Writes |
|---|---|---|
| `20-customers-merge` | change topic and direct topic of customers | `insurance.silver.customers`: latest state of every customer that passes all four rules (upsert) |
| `21-violations` | the same | `insurance.silver.violations`: one row per broken rule, append-only history |
| `22-policies-enriched` | policies, silver customers | `insurance.silver.policies_enriched` |
| `23-gold-kpis`, `24-gold-segments`, `25-gold-minute` | silver | `insurance.gold.customer_kpis`, `income_by_segment`, `customers_per_minute` |

The current-state streams process PostgreSQL deletes. Silver records use the source row's `updated_at` as `changed_at` and carry
`locale` (`en` or `de`).

## What the application reads

The application never writes to silver or gold. It reads them for the Live stream picture, Streaming Analytics and the
validation. The topic names are variables (`CDC_*`, `CURATED_*`, `GOVERNANCE_TOPIC`, `AGGREGATE_TOPIC`, `GOLD_SEGMENT_TOPIC`,
`GOLD_MINUTE_TOPIC`; see [Configuration](configuration.md)), so a platform can use other names.
