# Check that it works

The generator checks itself. Three of its pages tell you whether data really arrives. The screenshots below are from the
small test stack ([way B](quickstart.md#b-with-a-small-kafka-and-postgresql-recommended-to-try)) and, where marked, from
the [full Docker demo](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) with Debezium and Flink.

## 1. Connections: can the generator reach everything?

Open <http://localhost:8087/#connections>.

![Connections page: 3 ready, 0 to check, 0 not working; PostgreSQL and Kafka cards show Ready with four green steps](assets/screenshots/generator-connections.png)

**What this proves:** the large number on the left says how many services are **ready**. Each card goes through four steps
(*Configured → Reachable → Authenticated → Ready*); four green dots mean the generator can log in and its tables or topics
exist. The PostgreSQL card also counts the rows, so you can see them grow.

Grey cards are services you have not configured (for example Oracle). They are *not in use*, not broken.

## 2. Live stream: does data move?

Open <http://localhost:8087/#stream> and press **Run one round now**.

![Live stream page after one round: 5 new customers, 3 updates, PostgreSQL shows 305 customers, Schema Registry 5 checked and 1 blocked, the direct topics 301 events](assets/screenshots/generator-stream.png)

**What this proves:** *This session* counts the rounds and customers you just sent, and *failed rounds* stays at 0. In
*Watch the rows travel*, each box lights up when the rows of the last round arrived there:

- **PostgreSQL** shows the number of customers in the table, and "+5 in the last round".
- **Schema Registry** shows how many messages it checked, and **blocked** ones. One row with the *wrong shape* is sent on
  purpose (the switch "Also try a row with the wrong shape") to show that the registry refuses it.
- **Direct topics** shows the messages in Kafka.

In the small test stack, **Debezium**, **Change topics**, **Flink SQL**, **Silver** and **Gold** stay grey: *not in this
setup*. With the full Docker demo, Debezium and the change topics light up too, and Silver and Gold count their events:

![Full Docker demo: the rows travel through PostgreSQL, Debezium, Schema Registry and the topics, Flink SQL joins and checks them, Silver, Gold and Violations count them](assets/screenshots/generator-stream-full.png)

With Flink (Confluent Manager for Flink on OpenShift, open source Flink on Docker) the **Flink SQL** box joins and
checks every row, and Silver, Gold and Violations count what it wrote.

## 3. Analytics: do the clean customers arrive? *(full pipeline)*

Open <http://localhost:8087/#analytics>. This page reads the **silver** and **gold** topics that Flink fills. It needs
Flink, so it stays empty in the small test stack.

![Streaming Analytics with charts: customers by age, annual income, marital status, and the newest silver records](assets/screenshots/generator-analytics-full.png)

**What this proves:** Flink runs, applies the four quality rules, and writes the clean customers to
`insurance.silver.customers` and the numbers to the gold topics. The charts are built from what is really in Kafka.

## 4. Validate pipeline: the deep check

Open <http://localhost:8087/#validate> and press **Run validation**. You can also run it from a terminal:

```bash
docker compose exec datagen python -m app.cli validate
```

![Validate pipeline result: Passed in part, 16 passed, 0 warnings, 0 failed, 19 skipped, with the PostgreSQL and Schema Registry checks passed](assets/screenshots/generator-validate.png)

**What this proves:** every check is one question with a plain answer, such as "is `wal_level` logical?", "does the topic
exist?" or "is the schema registered?". **0 failed** is what counts.

*Skipped* means "not looked at", not "wrong": the yellow line names what was skipped and why. In the small test stack these
are Kafka Connect, Flink and the counts across the stages, because that stack has none of them. *Passed in part* is
therefore the expected result there. With the full demo, more checks run and pass.

## Something is not green?

| You see | Usually means | Do this |
|---|---|---|
| A card says **switched off** | the `*_ENABLED` setting is false | way B: nothing to do, it is on. Way C: add `POSTGRES_ENABLED=true` or `KAFKA_ENABLED=true` |
| **Reachable** is red | wrong host or port, or `localhost` inside a container | use the service's host name, or `host.docker.internal` |
| **Authenticated** is red | wrong user or password | check `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| **Ready** is red, "table missing" | the database was not prepared | run `python -m app.cli init-db` once (way B does this for you) |
| Flink says **not in this setup** | neither `CMF_URL` nor `FLINK_REST_URL` is set, or (Docker) the Flink containers are not started | Docker: `bin/demo flink`. Own setup: set one of the two, see [Start](quickstart.md) |
| Flink is red, "no job" or "not running" | the Flink SQL was not submitted, or the job ended | Docker: `bin/demo flink` (`--force` to submit again). OpenShift: `datagen/insurance/scripts/flink-setup.sh` in the OpenShift repository |
