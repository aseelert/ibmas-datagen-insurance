# Docker Hub image

The image is [`docker.io/aseelert/insurance-data-generator`](https://hub.docker.com/r/aseelert/insurance-data-generator). It is
built from this repository only (see [Build it yourself](build.md)); the platform repositories pull it and build nothing.

## Tags

| Tag | Platforms | What it is |
|---|---|---|
| `2.0.2`, `2.0`, `2`, `latest` | linux/amd64, linux/arm64 | The current application (Insurance Bublex), built from this repository on `python:3.15-slim` (Debian 13). Reads Flink through CMF (`CMF_URL`) or open source Flink (`FLINK_REST_URL`). `check-env` finds misspelled settings. Used by both platform repositories. |
| `2.0.1` | linux/amd64, linux/arm64 | The same without `check-env`. |
| `2.0.0` | linux/amd64, linux/arm64 | The same application on `python:3.13-slim`. |
| `CFK-ORA-PG` | linux/amd64, linux/arm64 | Alias of `2.0.0`, kept for deployments that still name it (it was the amd64-only test tag on OpenShift). |
| `1.2.0`, `1.1.0` | linux/amd64, linux/arm64 | The previous application from September 2026 (other variables, Oracle Instant Client inside). Do not use them with this documentation. |

All four tags of a row are the same image. Pin the full version (`2.0.2`) in anything you want to reproduce. `2.0` moves to every
bug-fix release of 2.0, `2` to every release of 2, and `latest` to every release.

## Run

```bash
docker run -d --name insurance-datagen -p 8087:8087 --env-file .env \
  -v insurance-datagen-output:/app/output docker.io/aseelert/insurance-data-generator:2.0.2
```

The container listens on port 8087 and runs as UID 1001 (any UID works, as OpenShift requires). Generated files and saved
connection settings go to `/app/output`; mount a volume there to keep them. The default command is `serve`. The other commands of
`python -m app.cli` are run by passing them as arguments:

| Command | What it does |
|---|---|
| `serve` | Web UI, REST API and MCP server on port 8087 (default) |
| `init-db` | Creates the database, schema, tables, roles and the Debezium publication. Needs `POSTGRES_ADMIN_*`; idempotent |
| `stream` | One streaming round, `stream --loop` repeats it every `STREAM_INTERVAL_SECONDS` |
| `validate` | End-to-end validation; exit code 1 when a check fails |
| `schemas register` / `schemas export` | Registers the Avro subjects when they are missing, or writes the `.avsc` files |
| `check-env` | Unknown (misspelled) settings and values it cannot read, in the environment or in `--file FILE`; exit code 1 when there is one |

Example: `docker run --rm --env-file .env docker.io/aseelert/insurance-data-generator:2.0.2 validate`.

## Settings

The image reads its settings from the environment: `--env-file datagen.env` with Docker, a ConfigMap and a Secret on OpenShift.
Without any setting it only makes CSV files to download. [`.env.example`](https://github.com/aseelert/ibmas-datagen-insurance/blob/main/.env.example)
holds every setting with an example; copy it, keep what you need, and check the file before you start:

```bash
docker run --rm --env-file datagen.env docker.io/aseelert/insurance-data-generator:2.0.2 check-env
```

These are **start values**. Addresses, users, passwords, topics and the on/off switches can be changed later on the Connections
page; a saved change wins over the environment until *Reset* (see [Configuration](configuration.md#connections-page-environment-first-changeable-in-the-ui)).
Only the settings of the generator are listed here; the platform repositories have their own (`DATAGEN_TAG`, ports, profiles).

**Default** is what the program uses when the setting is missing. Where `.env.example` suggests something else, the example
follows the explanation. **local**, **docker** and **ocp** give the value for the generator on your computer, in the Docker
all-in-one and on OpenShift.

--8<-- "docs/snippets/settings.md"

## Health and release

`GET /healthz` returns `{"status": "ok", "release": ...}`. The release is the git commit the image was built from, set by
`scripts/build.sh`. The image also has a Docker `HEALTHCHECK` on that address.

## Text for the Docker Hub page

The repository overview on Docker Hub is kept in [`DOCKER_HUB.md`](https://github.com/aseelert/ibmas-datagen-insurance/blob/main/DOCKER_HUB.md).
Paste it into the description field of the repository on Docker Hub after a release.
