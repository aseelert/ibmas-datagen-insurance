<!-- written by scripts/settings-doc.py from app/config.py and .env.example: do not edit by hand -->

### General

| Setting | Default | What it does |
|---|---|---|
| `DEBUG` | `false` | `true` is the same as `LOG_LEVEL=DEBUG` |
| `LOG_LEVEL` | `INFO` | DEBUG, INFO, WARNING or ERROR. DEBUG adds one line per HTTP request. DEBUG=true is the same as LOG_LEVEL=DEBUG |
| `LOG_FORMAT` | `text` | text, or json: one JSON object per line for a log collector |
| `LOG_BUFFER_LINES` | `600` | how many log lines are kept in memory for the Logs page |
| `STATE_WATCH_SECONDS` | `300` | how often the state of every service is checked for the log, in seconds; 0 = only when asked |
| `PUBLIC_URL` | *(not set)* | the address users open (for example the Route); shown in the first lines of the log. Example: `https://insurance-datagen.apps.example.com` |
| `ALLOWED_HOSTS` | *(not set)* | Extra names a browser may use to reach this app (comma separated), for example a second DNS name or a proxy name. Needed only for writing requests and MCP from a browser; localhost, IP addresses, the host name of the container or pod and the host of PUBLIC_URL are always allowed. The names are checked against DNS rebinding. In a pod without PUBLIC_URL the Route host is not known, so the check is left to the router: set PUBLIC_URL (or this) to switch it on. Example: `datagen.example.com,datagen.internal` |
| `PORT` | `8087` | port of the web application |
| `OUTPUT_DIR` | `output` | generated datasets and connections.json; the image uses /app/output (a volume) |
| `MAX_JOB_AGE_HOURS` | `24` | generated datasets are removed from OUTPUT_DIR after this time |
| `ALLOW_UI_CONNECTIONS` | `true` | Connections can be changed on the Connections page. A change is stored in &lt;OUTPUT_DIR&gt;/connections.json and wins over this file for the UI and the API. false makes the page read-only (recommended when the Route is reachable without login). |
| `OPENSHIFT_CONSOLE_URL` | *(not set)* | OpenShift console address. When set, the pod name in the top bar links to the pod page of the console. Example: `https://console-openshift-console.apps.example.com` |
| `EXPLAINER_URL` | *(not set)* | the solution guide behind the "Guide" link (default: the bundled copy, else the hosted page). Example: `https://aseelert.github.io/ibmas-confluent-openshift/explainer.html` |
| `REQUESTS_CA_BUNDLE` | *(not set)* | CA file for HTTPS calls to Connect, CMF, Flink and Schema Registry (**ocp** /etc/datagen-ca/tls.crt). Example: `/etc/datagen-ca/tls.crt` |

### PostgreSQL (system of record, read by Debezium)

| Setting | Default | What it does |
|---|---|---|
| `POSTGRES_ENABLED` | `false` | send to PostgreSQL. Example: `true` |
| `POSTGRES_JDBC_URL` | *(not set)* | Either the single values below or one JDBC URL (the URL wins): jdbc:postgresql://host:5432/db?sslmode=require&currentSchema=insurance. Example: `jdbc:postgresql://localhost:5432/insurance` |
| `POSTGRES_HOST` | `localhost` | **local** localhost   **docker** postgres   **ocp** postgres.confluent.svc.cluster.local |
| `POSTGRES_PORT` | `5432` | port of PostgreSQL |
| `POSTGRES_DB` | `insurance` | database |
| `POSTGRES_USER` | `datagen` | user the generator writes with |
| `POSTGRES_PASSWORD` | *(not set)* | its password |
| `POSTGRES_SCHEMA` | `insurance` | schema of the tables `customers` and `policies` |
| `POSTGRES_SSLMODE` | `prefer` | disable, allow, prefer, require, verify-ca or verify-full |
| `POSTGRES_CONNECT_TIMEOUT` | `5` | seconds to wait for a connection |
| `POSTGRES_SOURCE_SYSTEM` | `postgres` | the name the rows carry as source_system in Kafka and Flink |
| `POSTGRES_ADMIN_DB` | `postgres` | init-db only: the admin connection that creates the database, the user, the publication and the slot |
| `POSTGRES_ADMIN_USER` | `postgres` | `init-db` only: admin user |
| `POSTGRES_ADMIN_PASSWORD` | *(not set)* | `init-db` only: its password |
| `DEBEZIUM_ROLE` | `debezium` | init-db only: the role Debezium reads with. Its password is set only when the role is new (do not change it on a shared platform) |
| `DEBEZIUM_PASSWORD` | *(not set)* | `init-db` only: password of a new Debezium role |
| `PUBLICATION_NAME` | `dbz_insurance` | `init-db` only: the publication Debezium reads |
| `SLOT_NAME` | `debezium_insurance` | `init-db` only: the replication slot |

### Kafka

| Setting | Default | What it does |
|---|---|---|
| `KAFKA_ENABLED` | `false` | send to Kafka. Example: `true` |
| `KAFKA_FLAVOR` | `auto` | auto, kafka, confluent_platform or confluent_cloud. Only selects the checks and hints on the Connections page |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | **local** localhost:9092   **docker** broker:29092   **ocp** kafka.confluent.svc.cluster.local:9071 |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL (**ocp** SASL_SSL) |
| `KAFKA_SASL_MECHANISM` | *(not set)* | PLAIN (used when empty), SCRAM-SHA-256 or SCRAM-SHA-512. Example: `PLAIN` |
| `KAFKA_SASL_USERNAME` | *(not set)* | SASL user (Confluent Cloud: the cluster API key) |
| `KAFKA_SASL_PASSWORD` | *(not set)* | its password (Confluent Cloud: the API secret) |
| `KAFKA_SASL_CREDENTIALS_FILE` | *(not set)* | instead of username and password: a CFK style file with username=... and password=... lines (**ocp** /etc/datagen-kafka/plain.txt). Example: `/etc/datagen-kafka/plain.txt` |
| `KAFKA_SSL_CA_LOCATION` | *(not set)* | CA of the brokers (**ocp** /etc/datagen-ca/tls.crt; Confluent Cloud: none). Example: `/etc/datagen-ca/tls.crt` |
| `KAFKA_MESSAGE_FORMAT` | `auto` | auto (avro when KAFKA_SCHEMA_REGISTRY_URL is set and the registry is on, else json), json or avro |
| `KAFKA_AUTO_CREATE_TOPICS` | `true` | the application creates its two topics before the first send |
| `KAFKA_CUSTOMER_TOPIC` | `insurance.bronze.customers_direct` | topic of the customers the generator sends directly |
| `KAFKA_POLICY_TOPIC` | `insurance.bronze.policies_direct` | topic of their policies |
| `KAFKA_PARTITIONS` | `3` | partitions of a topic the generator creates |
| `KAFKA_REPLICATION_FACTOR` | `3` | capped to the number of brokers (**docker** 1) |
| `KAFKA_MIN_ISR` | `2` | capped to the replication factor (**docker** 1) |
| `KAFKA_CANARY_TOPIC` | `insurance.ops.healthcheck` | topic of the round-trip message of validate |

### Schema Registry

| Setting | Default | What it does |
|---|---|---|
| `KAFKA_SCHEMA_REGISTRY_URL` | *(not set)* | **local** http://localhost:8081   **docker** http://schema-registry:8081   **ocp** https://schemaregistry.confluent.svc.cluster.local:8081. Example: `http://localhost:8081` |
| `SCHEMA_REGISTRY_ENABLED` | `true` | false: the registry is not used although its URL is set (not possible with KAFKA_MESSAGE_FORMAT=avro). Also off while Kafka is off |
| `KAFKA_SCHEMA_REGISTRY_API_KEY` | *(not set)* | Confluent Cloud: the Schema Registry API key and secret (not the cluster key) |
| `KAFKA_SCHEMA_REGISTRY_API_SECRET` | *(not set)* | Confluent Cloud: the Schema Registry API secret |
| `KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_USER_INFO` | *(not set)* | or user:password, with the source USER_INFO |
| `KAFKA_SCHEMA_REGISTRY_BASIC_AUTH_CREDENTIALS_SOURCE` | `USER_INFO` | where the registry login comes from |
| `SCHEMA_DEMO_SUBJECT` | `insurance.demo.evolution-value` | subject of the schema evolution demo; the name must contain "demo" |

### Oracle (optional)

| Setting | Default | What it does |
|---|---|---|
| `ORACLE_ENABLED` | `false` | **docker** true with: bin/demo up --profile oracle |
| `ORACLE_JDBC_URL` | *(not set)* | Either ORACLE_CONNECTION_STRING (Easy Connect) or a JDBC URL (the URL wins). Example: `jdbc:oracle:thin:@//localhost:1521/FREEPDB1` |
| `ORACLE_CONNECTION_STRING` | `localhost:1521/FREEPDB1` | **local** localhost:1521/FREEPDB1   **docker** oracle:1521/FREEPDB1 |
| `ORACLE_USERNAME` | `SYSTEM` | logs in as this user; with SYSTEM the generator also creates ORACLE_SCHEMA when it is missing |
| `ORACLE_PASSWORD` | *(not set)* | password of `ORACLE_USERNAME` |
| `ORACLE_SCHEMA` | `CDCDEMO` | schema (user) of the tables |
| `ORACLE_SCHEMA_PASSWORD` | *(not set)* | password for a schema user the generator creates (empty: the schema must exist) |
| `ORACLE_CUSTOMERS_TABLE` | `ibmas_customers` | table names; the generator adds _EN or _DE |
| `ORACLE_POLICIES_TABLE` | `ibmas_policies` | policies table; the generator adds `_EN` or `_DE` |

### Pipeline checks: Debezium (Kafka Connect) and Flink (optional)

| Setting | Default | What it does |
|---|---|---|
| `CONNECT_URL` | *(not set)* | **docker** http://connect:8083   **ocp** https://connect.confluent.svc.cluster.local:8083 |
| `CONNECT_ENABLED` | `true` | false: Kafka Connect is not looked at although CONNECT_URL is set. Also off while Kafka or PostgreSQL is off |
| `CONNECTOR_NAME` | `cfk-connect-insurance-postgres` | **docker** insurance-postgres   **ocp** cfk-connect-insurance-postgres |
| `CMF_URL` | *(not set)* | Flink, set ONE of the two (CMF_URL wins when both are set): **ocp** Confluent Manager for Apache Flink: http://cmf-service.confluent.svc.cluster.local:80 |
| `CMF_ENVIRONMENT` | `insurance-demo` | CMF environment of the Flink statements |
| `FLINK_REST_URL` | *(not set)* | **docker** open source Flink, the JobManager REST API: http://flink-jobmanager:8081 |
| `FLINK_ENABLED` | `true` | false: Flink is not looked at although CMF_URL or FLINK_REST_URL is set. Also off while Kafka is off |
| `FLINK_STATEMENT_PREFIX` | `insurance-` | statement names (CMF) start with this |
| `CDC_CUSTOMER_TOPIC` | `insurance.bronze.customers` | topics written by Debezium (bronze) and Flink (silver, gold); the defaults match both demos |
| `CDC_POLICY_TOPIC` | `insurance.bronze.policies` | bronze policies written by Debezium |
| `CURATED_CUSTOMER_TOPIC` | `insurance.silver.customers` | silver: customers that passed all rules |
| `CURATED_POLICY_TOPIC` | `insurance.silver.policies_enriched` | silver: each policy with its customer |
| `GOVERNANCE_TOPIC` | `insurance.silver.violations` | silver: one event per broken rule |
| `AGGREGATE_TOPIC` | `insurance.gold.customer_kpis` | gold: counts per source |
| `GOLD_SEGMENT_TOPIC` | `insurance.gold.income_by_segment` | gold: average income per segment |
| `GOLD_MINUTE_TOPIC` | `insurance.gold.customers_per_minute` | gold: new customers per minute |

### Streaming (Live stream page, the stream command, the OpenShift CronJob)

| Setting | Default | What it does |
|---|---|---|
| `STREAM_SINKS` | `postgres` | comma separated: postgres,kafka,oracle |
| `STREAM_CUSTOMERS` | `5` | new customers per round |
| `STREAM_UPDATES` | `3` | changed customers per round |
| `STREAM_INTERVAL_SECONDS` | `10` | seconds between two rounds of `stream --loop` |
| `STREAM_DURATION_SECONDS` | `55` | how long one run of `stream --loop` keeps going (**ocp** 50, below the 60 s CronJob schedule) |
| `STREAM_MAX_CUSTOMERS` | `20000` | PostgreSQL keeps at most this many customers, the oldest are deleted; 0 = no limit |
| `STREAM_LOCALE` | `en_US` | en_US or de (de_DE and en mean the same) |
| `STREAM_MISSING_EMAILS` | `5` | share of new customers with each defect, in percent |
| `STREAM_MALFORMED_EMAILS` | `2` | percent with an e-mail address without top-level domain |
| `STREAM_MISSING_MARITAL` | `3` | percent without marital status |
| `STREAM_OUT_OF_RANGE_AGES` | `1` | percent with an age outside 18 to 90 |
| `STREAM_SCHEMA_BREAKERS` | `0.5` | percent of Kafka customers a round sends with a text income; the Avro schema refuses them (0 = none) |

### Data and tools

| Setting | Default | What it does |
|---|---|---|
| `REALISTIC_DATA` | `true` | age, marital status, income, premium and claims follow Census based shapes; false = flat random values |
| `MCP_WRITE` | `true` | MCP endpoint /mcp: false removes the tool run_round, the only one that writes rows |

Set by the platform, not by you: `HOSTNAME` (pod or container name), `APP_RELEASE` and `APP_BUILT` (the image build),
and on OpenShift `KUBE_API_URL`, `KUBE_NAMESPACE`, `KUBE_NAMESPACE_FILE`, `KUBE_TOKEN_FILE`, `KUBE_CA_FILE`, `CRON_NAME` and
`CRON_CONFIGMAP` (the CronJob switch).
