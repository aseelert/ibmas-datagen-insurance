# API, MCP and validation

The web pages use a plain REST API under `/api`. The same application is an MCP server, and `python -m app.cli validate` runs the end-to-end check.

## Requests with a wrong field name

The API refuses a field it does not know. `POST /generate {"num_customers": 2000}` answers 422 and names the field, because the
right name is `record_count`. Before, the request ran with the default of 100 customers.

## Customer ids

Every `/generate` job and every stream round starts at a fresh id range, so a Kafka topic keyed by `CustID` never holds one id
for two people. The next free id is kept in `OUTPUT_DIR/.next_cust_id`. PostgreSQL and Oracle give their own ids.

## Age out of range

One rule everywhere (Rows, History, defects, Repair, validation and the round summaries): the age **today** must be 18 to 90,
like the Flink statements. A missing date of birth is not judged.

## MCP server: let Claude read and run the demo (`/mcp`)

The app is also an MCP server (Model Context Protocol over HTTP, JSON-RPC at `POST /mcp`, no extra package). A client such as Claude Code can look at the pipeline and run it in plain words ("is silver filling?", "show the newest rejected rows", "run a round of 50 customers").

```bash
claude mcp add --scope user --transport http insurance https://<route>/mcp
```

| Tool | What it does | Writes? |
|---|---|---|
| `pipeline_overview` | live counts and rates of every topic, last N minutes | no |
| `analytics_values` | age, income, marital status and e-mail provider distributions of silver and failed | no |
| `topic_records` | newest records of one topic (`bronze_customers`, `silver_customers`, `silver_violations`, `gold_kpis`, ...) | no |
| `validate_setup` | the end to end validation, every check | no, except the round-trip test message (`canary=false` switches it off) |
| `list_runs` | newest streaming rounds of the pod that answers | no |
| `data_settings` | realistic data, defect shares, schema breaker share | no |
| `flink_statements`, `data_model` | what each statement reads, writes and checks; the layers and topics | no |
| `run_round` | one streaming round now | **yes** |

Every tool calls the matching REST route of the app in process, so it answers like the page does. `MCP_WRITE=false` removes `run_round`, the only tool that writes rows. There is **no login on the route**: fine for a lab cluster, put authentication in front of it (OpenShift OAuth proxy, route allow list) before exposing it elsewhere. `GET /mcp` lists the tools without a client.

## Debezium objects in PostgreSQL (`GET /api/cdc`)

`dbz_insurance` (publication) and `debezium_insurance` (replication slot) are internal CDC objects, not data tables: the publication lists the tables whose changes PostgreSQL announces, the slot is Debezium's bookmark in the write-ahead log. Click **Debezium** in the flow picture to see both as tables, with the tables in the publication and the WAL a slot holds back. Details and the risk of an unused slot: the [data model page of the OpenShift site](https://aseelert.github.io/ibmas-confluent-openshift/DATA-MODEL/).


## Validation

`python -m app.cli validate` (also the **Validate pipeline** tab and `/api/validate`): Postgres (counts, integrity,
replication slot lag), Kafka (brokers, topics, ISR, canary produce/consume), Schema Registry (subjects, compatibility),
Connect (connector and task state), Flink (CMF statements, or the jobs of open source Flink), and reconciliation (Postgres vs CDC/silver/violations
topics, end-to-end freshness). Exit code 1 if any check fails or no check passes.

The round-trip message (canary) writes one small message to `KAFKA_CANARY_TOPIC` and reads it back with a new consumer group.
It proves producing, the listener address the brokers hand out, the access rules and fetching in one go, and it is the only
check that writes; `--no-canary`, `canary=false` or the switch on the page turns it off. Without `CONNECT_URL` a missing change
topic is reported as skipped, not as failed: a setup without Debezium is not a broken one.
`GET /api/validate/catalog` returns every check with its title and explanation without running anything.
