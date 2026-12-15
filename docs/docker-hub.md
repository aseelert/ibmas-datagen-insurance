# Docker Hub image

The image is [`docker.io/aseelert/insurance-data-generator`](https://hub.docker.com/r/aseelert/insurance-data-generator). It is
built from this repository only (see [Build it yourself](build.md)); the platform repositories pull it and build nothing.

## Tags

| Tag | Platforms | What it is |
|---|---|---|
| `CFK-ORA-PG` | linux/amd64 | The current application (Insurance Bublex), as tested on OpenShift with Confluent Platform 8.4 in December 2026. Used by both platform repositories. |
| `latest`, `1.2.0`, `1.1.0` | linux/amd64, linux/arm64 | The **previous** application from September 2026 (other variables, Oracle Instant Client inside). Do not use them with the current documentation. |

!!! note "Planned tag scheme"
    The next push builds `linux/amd64` and `linux/arm64` together and tags it with a version (`2.0.0` and so on). `latest` then
    moves to that version, and `CFK-ORA-PG` stays as an alias until the platform repositories have switched. Until then, Apple
    Silicon machines run `CFK-ORA-PG` through amd64 emulation (OrbStack and Docker Desktop do this on their own; it is slower
    but works).

## Run

```bash
docker run -d --name insurance-datagen -p 8087:8087 --env-file .env \
  -v insurance-datagen-output:/app/output docker.io/aseelert/insurance-data-generator:CFK-ORA-PG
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

Example: `docker run --rm --env-file .env docker.io/aseelert/insurance-data-generator:CFK-ORA-PG validate`.

## Health and release

`GET /healthz` returns `{"status": "ok", "release": ...}`. The release is the git commit the image was built from, set by
`scripts/build.sh`. The image also has a Docker `HEALTHCHECK` on that address.

## Text for the Docker Hub page

The repository overview on Docker Hub is kept in [`DOCKER_HUB.md`](https://github.com/aseelert/ibmas-datagen-insurance/blob/main/DOCKER_HUB.md).
Paste it into the description field of the repository on Docker Hub after a release.
