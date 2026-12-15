# Quick start

You need Docker with Compose v2: [OrbStack](https://orbstack.dev/) on macOS, Docker Desktop, or Docker Engine on Linux. Podman
with `podman compose` works the same way.

## Run the generator with a small test stack

The `docker-compose.yml` of this repository starts Kafka (one KRaft node), Schema Registry, PostgreSQL 18 and the generator. The
generator is built from your checkout.

```bash
git clone https://github.com/aseelert/ibmas-datagen-insurance.git
cd ibmas-datagen-insurance
docker compose up -d --build
```

Open <http://localhost:8087>. The one-off container `datagen-init` creates the database `insurance`, the roles `datagen` and
`debezium`, the tables and the publication `dbz_insurance` before the web application starts. All passwords are `confluent`; set
`STACK_PASSWORD` to change that.

Send one streaming round to PostgreSQL and Kafka, then run the validation:

```bash
curl -s -X POST localhost:8087/api/stream/run -H 'content-type: application/json' \
  -d '{"customers": 50, "updates": 5, "sinks": ["postgres", "kafka"]}'
docker compose exec datagen python -m app.cli validate
```

The validation of this small stack passes the PostgreSQL, Kafka and Schema Registry checks. It reports Debezium and Flink as
skipped, because this stack has neither. Stop everything and remove the data:

```bash
docker compose down -v
```

!!! tip "The whole pipeline"
    For Debezium, Flink SQL, Control Center and the silver and gold topics, use
    [ibmas-confluent-docker-all-in-one](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) on a laptop or
    [ibmas-confluent-openshift](https://aseelert.github.io/ibmas-confluent-openshift/) on a cluster. Both pull the image from
    Docker Hub; nothing has to be built.

## Run only the image

When Kafka and PostgreSQL already run somewhere, start just the container and give it the addresses:

```bash
cp .env.example .env        # fill in the addresses and passwords
docker run -d --name insurance-datagen -p 8087:8087 --env-file .env \
  -v insurance-datagen-output:/app/output docker.io/aseelert/insurance-data-generator:CFK-ORA-PG
```

Inside a container `localhost` is the container itself. Use the host name of the service, or `host.docker.internal` for a port on
your machine. [Configuration](configuration.md) lists every variable.

## Run from source without Docker

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env
python -m app.cli serve      # http://localhost:8087
```
