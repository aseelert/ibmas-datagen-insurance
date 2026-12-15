# Start

Pick the way that fits. Each one takes a few minutes. Check first that you have [what you need](requirements.md).

## A. The generator alone: no settings at all

One command. Docker downloads the image from Docker Hub and starts it.

```bash
docker run -d --name insurance-datagen -p 8087:8087 docker.io/aseelert/insurance-data-generator:2.0.2
```

Open <http://localhost:8087>, choose a size (start with **100**) and press **Generate**. With no database and no Kafka
configured, the generator writes CSV files that you can download from the result. PostgreSQL and Kafka show as *switched off*;
that is expected.

Stop it again:

```bash
docker rm -f insurance-datagen
```

## B. With a small Kafka and PostgreSQL (recommended to try)

This repository has a `docker-compose.yml` that starts a small Kafka, Schema Registry, PostgreSQL and the generator, all
connected to each other. **You don't set anything:** the connection settings are already filled in, because the containers
know each other by name.

**Step 1: get the code**

```bash
git clone https://github.com/aseelert/ibmas-datagen-insurance.git
cd ibmas-datagen-insurance
```

**Step 2: start**

```bash
docker compose up -d
```

The first start downloads about 1.5 GB of images. Then a short helper (`datagen-init`) creates the database, the users and
the tables, and the generator starts.

**Step 3: wait until everything runs**

```bash
docker compose ps
```

You should see `kafka`, `schema-registry`, `postgres` and `datagen` as `running` (or `healthy`). `datagen-init` is allowed to
show `exited (0)`: it has done its job.

**Step 4: open the generator and send data**

Open <http://localhost:8087>:

1. Go to **Connections**. PostgreSQL, Kafka and Schema Registry should say **Ready**.
2. Go to **Live stream** and press **Run one round now**. Five new customers go to PostgreSQL and to Kafka.
3. Press **Start repeating** to send a round every 10 seconds.

What you should see is shown in [Check that it works](verify.md).

**Step 5: stop and clean up**

```bash
docker compose down -v
```

`-v` also removes the data. Without it, the database and the Kafka topics are kept for the next start.

!!! tip "Debezium, Flink and the silver and gold topics"
    The small stack has no Debezium and no Flink, so the generator shows those steps as *not in this setup*. For the whole
    pipeline use the [Docker all-in-one demo](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) on your laptop or
    the [OpenShift demo](https://aseelert.github.io/ibmas-confluent-openshift/) on a cluster. Both use this same image and
    have it already configured.

## C. With your own Kafka and PostgreSQL

When Kafka and PostgreSQL already run somewhere, start only the generator and tell it where they are. Create a file
`datagen.env` with the addresses. This is the minimum, with example values:

```bash title="datagen.env"
# PostgreSQL: the generator writes customers and policies here
POSTGRES_ENABLED=true
POSTGRES_HOST=db.example.com
POSTGRES_PORT=5432
POSTGRES_DB=insurance
POSTGRES_USER=datagen
POSTGRES_PASSWORD=change-me

# Kafka: the generator sends customers and policies as Avro messages
KAFKA_ENABLED=true
KAFKA_BOOTSTRAP_SERVERS=kafka.example.com:9092
KAFKA_SCHEMA_REGISTRY_URL=http://schema-registry.example.com:8081

# Where "Live stream" writes by default
STREAM_SINKS=postgres,kafka
```

Check the file. Every name must be one the generator knows; a misspelled name would otherwise be ignored without a word:

```bash
docker run --rm --env-file datagen.env docker.io/aseelert/insurance-data-generator:2.0.2 check-env
```

```text
OK    7 known settings set in the environment
OK    no unknown settings, every value is valid
```

A typo looks like this, and the exit code is 1:

```text
FAIL  unknown setting KAFKA_BOOTSTRAP_SERVER, did you mean KAFKA_BOOTSTRAP_SERVERS?
FAIL  invalid value STREAM_CUSTOMERS: Input should be a valid integer, unable to parse string as an integer
2 problem(s): see .env.example for every setting
```

Then:

```bash
docker run -d --name insurance-datagen -p 8087:8087 --env-file datagen.env \
  docker.io/aseelert/insurance-data-generator:2.0.2
```

Good to know:

- **Only Kafka, or only PostgreSQL?** Leave out the other block. Each target is off unless you switch it on.
- **No Schema Registry?** Leave out `KAFKA_SCHEMA_REGISTRY_URL`; the messages are then JSON instead of Avro.
- **`localhost` does not work inside a container.** Use the host name of the server, or `host.docker.internal` for a port
  on your own computer.
- **Comments go on their own line** in an env file. Docker does not strip a `# comment` at the end of a value.
- **The database and the tables** can be created by the generator: add `POSTGRES_ADMIN_USER` and `POSTGRES_ADMIN_PASSWORD`
  and run this once:
  `docker run --rm --env-file datagen.env docker.io/aseelert/insurance-data-generator:2.0.2 init-db`
- **Kafka with a login** (SASL, TLS) and the other settings are listed in [Configuration](configuration.md) and in the
  repository's `.env.example`.
- **Optional: let the checks see Debezium and Flink.** `CONNECT_URL=http://connect.example.com:8083` lets the Validate
  page check the Debezium connector. For Flink set one of two:
    - `CMF_URL=http://cmf-service.confluent.svc.cluster.local:80` with Confluent Manager for Apache Flink (as in the
      OpenShift demo): the generator reads the statements in `CMF_ENVIRONMENT`.
    - `FLINK_REST_URL=http://flink-jobmanager:8081` with open source Flink (as in the Docker demo): the generator reads
      the jobs from the JobManager REST API.

    Either way only jobs or statements whose name starts with `FLINK_STATEMENT_PREFIX` (default `insurance-`) count.

## D. Build the image yourself

Only needed when you change the code: see [Build it yourself](build.md). To use your own build in the test stack:

```bash
DATAGEN_IMAGE=insurance-data-generator:dev docker compose up -d --build
```
