# Configuration

Every setting is an environment variable. [`.env.example`](https://github.com/aseelert/ibmas-datagen-insurance/blob/main/.env.example)
lists **all** of them, with a comment each and the value for a local run, the Docker all-in-one (`[docker]`) and OpenShift
(`[ocp]`) where they differ. Copy it to `.env` for a local run or to `datagen.env` for `docker run --env-file datagen.env`.
A test keeps the file complete: a new setting without a line in `.env.example` fails the build.

## Check your settings before you start

The generator ignores names it does not know, so `KAFKA_BOOTSTRAP_SERVER` (without the S) would silently leave the default
`localhost:9092` in place. `check-env` finds that:

| Where | Command |
|---|---|
| an env file, with Docker | `docker run --rm --env-file datagen.env docker.io/aseelert/insurance-data-generator:2.0.2 check-env` |
| an env file, local Python | `python -m app.cli check-env --file .env` |
| the Docker all-in-one | `bin/demo check-env` |
| OpenShift, the running pod | `oc exec deploy/insurance-datagen -- python -m app.cli check-env` |

It reports names it does not know (with the closest known name), values it cannot read (a word where a number belongs),
names set twice, and a `# comment` after a value. Exit code 0 means all is well, 1 means there is a problem.
An env file is checked strictly: every name in it must be a setting. The environment of a container also holds `PATH`, `HOME`
and the service variables Kubernetes adds (`KAFKA_SERVICE_HOST`, ...); there only names that look like a setting are reported.
At start the generator writes the same finding as a warning (`unknown_setting`) to its log.

!!! note "The environment is the start value, the Connections page can change it"
    Connection settings saved on the Connections page go to `<OUTPUT_DIR>/connections.json` and win over the environment
    until you press **Reset** there (see the next sections). So after a change in the UI the env file no longer tells the
    whole story. `check-env` in the running container says which settings the page overrides, which environment values are
    therefore not in use, and whether a stored value is no longer valid:

    ```text
    OK    36 known settings set in the environment
    OK    saved on the Connections page, wins over the environment: KAFKA_BOOTSTRAP_SERVERS
    OK    so these environment values are not in use: KAFKA_BOOTSTRAP_SERVERS (Reset on the page goes back to them)
    OK    no unknown settings, every value is valid
    ```

    With `ALLOW_UI_CONNECTIONS=false` the page is read-only and the environment is the only source.

## The variables

The full table of every setting with its default is on [Docker image](docker-hub.md#settings). In short:

`KAFKA_*`, `KAFKA_SCHEMA_REGISTRY_URL`, `POSTGRES_*` (+ `POSTGRES_ADMIN_*` for init), `ORACLE_*`, `CONNECT_URL`, `CMF_URL` or `FLINK_REST_URL`,
the switches `POSTGRES_ENABLED`, `KAFKA_ENABLED`, `ORACLE_ENABLED` (default false) and `SCHEMA_REGISTRY_ENABLED`, `CONNECT_ENABLED`, `FLINK_ENABLED` (default true),
`CMF_ENVIRONMENT`, `OPENSHIFT_CONSOLE_URL` (optional, makes the pod name in the top bar a link to the console), topic names (`CDC_*`; `CURATED_*`, `GOVERNANCE_TOPIC` and `AGGREGATE_TOPIC` keep their old names and point to silver customers/policies, silver violations and gold customer_kpis; `GOLD_SEGMENT_TOPIC`, `GOLD_MINUTE_TOPIC`), `STREAM_*`, `REALISTIC_DATA`, `MCP_WRITE`.
Empty values count as unset.

`POSTGRES_JDBC_URL` and `ORACLE_JDBC_URL` are an optional second way to give the address (`jdbc:postgresql://host:5432/db?sslmode=require`,
`jdbc:oracle:thin:@//host:1521/service`). They are split into the single variables at start; if both are set, the URL wins.

## What is needed, and what is only looked at

| Service | Role | Needed |
| --- | --- | --- |
| PostgreSQL, Kafka, Oracle | targets, the generator writes here | each one only if you send to it |
| Schema Registry | holds the Avro schemas | for Avro; `KAFKA_MESSAGE_FORMAT=auto` (default) sends Avro when `KAFKA_SCHEMA_REGISTRY_URL` is set and the registry is switched on, and JSON otherwise. A send into a topic that holds the other format is refused (UI: "Send anyway") |
| Kafka Connect (`CONNECT_URL`), Flink via CMF (`CMF_URL`) or open source Flink (`FLINK_REST_URL`) | never written to | only read by "Validate pipeline" and the Connections page |

Schema Registry, Kafka Connect and Flink can be switched off without removing their address: `SCHEMA_REGISTRY_ENABLED`, `CONNECT_ENABLED`,
`FLINK_ENABLED` (all true by default). They also count as off while what they build on is off: Schema Registry and Flink while Kafka is
off, Kafka Connect (Debezium) while Kafka or PostgreSQL is off. A service that is off is not checked and not validated; its probe
answers with the state `disabled`. With the registry off and the format `auto`, messages are JSON. While `KAFKA_MESSAGE_FORMAT=avro`
the registry cannot be switched off (the page and `PUT /api/connections` refuse it with 422).

## Flink: Confluent Manager for Flink or open source Flink

The generator never sends SQL to Flink. It only reads what runs, to show it on the Connections page and to check it in
"Validate pipeline". Set the address that matches your Flink:

| Your Flink | Set | The generator reads | Example |
|---|---|---|---|
| Confluent Platform with CMF (the OpenShift demo) | `CMF_URL`, `CMF_ENVIRONMENT` | the statements of the environment and their phase (RUNNING, COMPLETED, FAILED, ...) | `CMF_URL=http://cmf-service.confluent.svc.cluster.local:80` |
| Open source Flink (the Docker demo) | `FLINK_REST_URL` | the jobs of the JobManager and their state; a job that ended counts as not running | `FLINK_REST_URL=http://flink-jobmanager:8081` |

* Only statements or jobs whose name starts with `FLINK_STATEMENT_PREFIX` (default `insurance-`) count. On Docker the SQL
  client submits all INSERTs as one job, `insurance-pipeline`, which then stands for every statement.
* When both are set, `CMF_URL` is used.
* A JobManager host name that does not resolve (the Flink containers are not started) shows Flink as *not in this setup*,
  not as broken; the silver and gold checks are then skipped too.
* `FLINK_ENABLED=false` switches the Flink checks off. Flink also counts as off while Kafka is off.

## Connections page: environment first, changeable in the UI

Every connection value comes from the environment. The Connections page shows the active value and its source and lets you
replace it (for example another JDBC URL), test it without saving, and reset it. A saved change is written to
`<OUTPUT_DIR>/connections.json` (mode 0600, on the shared volume) and is used by the UI and the API of every replica.
The CronJob and the init Job never read that file, so a test against another database does not redirect the continuous stream.
Every card has an on/off switch. It stores an override like any other setting, and a value equal to the one of the environment
removes the override. A card that is off is grey and says "Off", or "Off with Kafka" when the service it builds on is off;
`GET /api/connections` names these services per card in `needs` and `blocked_by`.
Secrets can be written but are never returned by the API. `ALLOW_UI_CONNECTIONS=false` makes the page read-only; use that when
the Route is reachable without login, because otherwise anybody who reaches the page can point the saved credentials at another host.

Each service is checked in four steps and the first failing one is named: variables set, address reachable (DNS and TCP),
login accepted, objects present (database, schema, tables, topics, subjects, connector, statements). Nothing is written.
For PostgreSQL the page can create what is missing (database, schema, tables, grants, publication); an existing role keeps its password.

Every card also lists what is there right now, read only: the two tables with their row counts, the publication and the
replication slot (PostgreSQL); the topics of the pipeline with partitions and replication factor (Kafka); the subjects with their
latest version (Schema Registry); every connector with its state and running tasks (Kafka Connect); every statement with its phase
(Flink through CMF), or every job with its state (open source Flink). The same list is in `facts.items` of `GET /api/probe`.


## Apache Kafka, Confluent Platform, Confluent Cloud

The producer is the same for all three; address, security and CA differ. `KAFKA_FLAVOR` (`auto` by default: a `.confluent.cloud`
address means Cloud, a Schema Registry, Connect or CMF URL means Platform) only selects the checks and hints. Examples are in `.env.example` and in
the Guide inside the application.

| | Apache Kafka | Confluent Platform | Confluent Cloud |
| --- | --- | --- | --- |
| Kafka Connect | shown when you run a Connect cluster and set its REST URL | shown (connectors, tasks, states) | not shown: managed connectors are only reachable through the Cloud API with a Cloud API key |
| Flink SQL | shown through the JobManager REST API (`FLINK_REST_URL`): jobs and their state | shown through CMF (`CMF_URL`): statements and their phase | not shown: regional Flink API with its own key, CMF does not exist there |


## Realistic data distribution (`REALISTIC_DATA`, default on)

With `REALISTIC_DATA=false` every value is flat random (age uniform 18-90, income uniform 40k-150k). With it on, the generator draws from real shapes:

| Part | Model | Source |
|---|---|---|
| Age | adult age mix 18-29 20 %, 30-39 18 %, 40-49 16 %, 50-59 15 %, 60-69 15 %, 70-79 10 %, 80+ 5 %, weighted towards buyer ages | US Census Bureau, population estimates 2024 (weights: **assumption**) |
| Marital status | per age band, e.g. 18-29 94 % single, 40-49 62 % married and 11 % divorced, 80+ 33 % widowed | Census CPS ASEC 2023, table A1 |
| Income | log-normal around the median personal income of the age and marital group (married about 67k, single 50k at 25-44, 65+ about 27-37k), peak in the 40s and 50s | Census CPS ASEC 2026, tables PINC-02 and HINC-02 |
| Premium | annual, rises 3:1 from age 21 to 64, by policy type and health | rating curve shape as in the US federal rule, base values **assumption** |
| Coverage | 2 to 6 times the income | **assumption** |
| Claims | Poisson, rises with age and poor health | **assumption** |
| Status | 70 % active, 8 % pending, 14 % expired, 8 % cancelled | **assumption** |

Germany uses the same shapes in euro (no German source was used). Only new records change: existing PostgreSQL rows and topics keep the old flat shape until the database is reset and Flink recreated. The four data quality defects are applied afterwards as before.

## Rows the Schema Registry really refuses (`STREAM_SCHEMA_BREAKERS`, default 0.5 %)

In a streaming round (Live stream page, CronJob, `POST /api/stream/run`, MCP `run_round`) on the direct Kafka path with Avro, that share of customers is sent with a text income (`"about 50k"`). A send from the Generate page (`/send/...`) plants none and delivers every row. The Avro serializer, using the schema from Schema Registry, refuses them: they never reach the topic, the round counts them as `blocked` (not as errors) and the flow picture shows a real burst at the wall. Set `0` to switch it off. It only applies when the `kafka` sink is on (`STREAM_SINKS=postgres,kafka`); on the Debezium path PostgreSQL has already enforced the column types, so the registry never sees a wrong type there.


## Topics and tables are checked before anything is written

- **Topics.** The application creates its two topics itself before the first send (`KAFKA_AUTO_CREATE_TOPICS`, with
  `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` and `KAFKA_MIN_ISR`). It does not rely on the broker setting
  `auto.create.topics.enable`. When a topic is missing, the connection check sends the create request with `validate_only`: the
  brokers say whether they would accept it (permission, replication factor, name) and create nothing. The broker setting is read
  and shown as a fact; on Confluent Cloud it cannot be read.
- **Tables.** The check reports a missing database, schema or table and offers to create them. Existing tables are compared with
  the columns this version writes, and the user needs INSERT and UPDATE on both tables.

## Logging

One line per event on stdout: time, level, event, the id of the request (`rid`) and key=value details.

| Variable | Meaning |
| --- | --- |
| `LOG_LEVEL` | `DEBUG`, `INFO` (default), `WARNING` or `ERROR`. `DEBUG=true` is the same as `LOG_LEVEL=DEBUG` |
| `LOG_FORMAT` | `text` (default) or `json`, one JSON object per line for a log collector |
| `LOG_BUFFER_LINES` | How many lines a pod keeps in memory for the Logs page (default 600) |

Every HTTP answer carries the header `X-Request-ID`; the same id is on every line of that request. An error the code did not
expect is logged with its traceback and answered with `500` and that id. A refused request (4xx) is logged with its reason.
Service states are logged when they change, generation jobs, sends, streaming rounds and validation runs when they end.
Passwords, keys and tokens are replaced by `***` before a line is written or kept, also inside URLs.
`GET /api/logs?level=&q=&rid=&after=&limit=` returns the kept lines, `PUT /api/logs/level` changes the level of the pod that
answers until it restarts.

## What the console shows (`oc logs`, `docker logs`)

The output is written for someone reading a pod log. It starts with one block: the release, the address to open, the pod, when it
started, every target with its address, and where files go. Then the state of every service is checked once and written, one line
each. After that a line appears only when something happens:

```
------------------------------------------------------------------------------
  Insurance Bublex, the insurance data generator
------------------------------------------------------------------------------
  Release          2.0.1 (3f2a91c, built 2026-12-10T12:00Z)
  Open             https://insurance-datagen-confluent.apps.example.com
  Listens on       http://0.0.0.0:8087
  Runs as          pod insurance-datagen-76f7d9b984-mgbdj in namespace confluent, Python 3.15.3, pid 1
  PostgreSQL       postgres.confluent.svc.cluster.local:5432/insurance, schema insurance
  Kafka            kafka.confluent.svc.cluster.local:9071, messages as avro
  ...
------------------------------------------------------------------------------
2026-12-10T12:03:51.315Z INFO    service_state service=postgres state=ready was=unknown target=... detail="PostgreSQL 18.1, ..."
2026-12-10T12:03:51.315Z INFO    services_checked ready=5 disabled=1 ms=1820
2026-12-10T12:09:02.118Z WARNING service_state service=kafka state=down was=ready target=... detail="..."
```

- **Shown at INFO:** the start block, the first state of every service and every change of it (checked every 300 seconds,
  `STATE_WATCH_SECONDS`, 0 switches the regular check off), every generation, send, streaming round and validation, every saved
  setting, and the line `stopped` with the uptime.
- **Not shown at INFO:** a line per HTTP request that worked, health checks, and the web server's own start and access lines. A
  refused request is a WARNING with the reason, an unexpected error an ERROR with its traceback and request id.
- `LOG_LEVEL=DEBUG` adds every request. `LOG_FORMAT=json` writes one JSON object per line and no block (the facts are in the
  event `started`).
- `PUBLIC_URL` is the address users open (for example the Route). Without it the block shows the address the server listens on;
  inside a pod it says that the page is reached through the Route or Service of the deployment.
- `ALLOWED_HOSTS` lists extra Host names (comma separated) that a browser may use for writing requests and for `/mcp`. This
  protects against DNS rebinding: a page of another site that makes its own name point to this machine is refused, because its
  name is not known. Always allowed: `localhost`, IP addresses, the container or pod name (`HOSTNAME`), the host of `PUBLIC_URL`
  and the in-cluster Service names. Add a name here when you open the app under another DNS name or behind a proxy. Scripts and
  `curl` send no `Origin` and are not checked. In a pod where neither `PUBLIC_URL` nor `ALLOWED_HOSTS` is set, the Route host is
  not known and the check is left to the OpenShift router: set `PUBLIC_URL` to the Route address to switch it on.
- Schema Registry, Kafka Connect and Flink show their address, "not set", or "off" when the address is set but the service or what
  it builds on is switched off.
- The release is the git commit and build time that `scripts/build.sh` passes to the image build (`APP_RELEASE`, `APP_BUILT`).
  Without them the block says how old the newest application file is. `GET /healthz` returns the same release.
