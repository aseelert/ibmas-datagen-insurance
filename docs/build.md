# Build it yourself

The image is built from this repository with `scripts/build.sh`. It wraps `docker buildx build` and passes the git commit and the
build time into the image, so the log and `/healthz` say which build runs.

## Prerequisites

- Docker with Buildx (OrbStack, Docker Desktop, or Docker Engine with the buildx plugin). Podman works for a local build with
  `podman build .`, without the release information.
- For a push: `docker login` to the target registry.

## Local build

```bash
scripts/build.sh                    # docker.io/aseelert/insurance-data-generator:dev, for this machine, loaded into Docker
IMAGE=insurance-data-generator scripts/build.sh --tag test
```

Nothing is pushed. To run what you built, use it in the compose file of this repository (`DATAGEN_IMAGE=insurance-data-generator:test
docker compose up -d`) or in one of the platform repositories (both read the image name from a variable).

To build and run your working copy in one step: `DATAGEN_IMAGE=insurance-data-generator:dev docker compose up -d --build`. Without
`DATAGEN_IMAGE`, `--build` would tag the build with the Docker Hub name and hide the published image on this machine.

## Multi-platform build and push

```bash
docker login
scripts/build.sh --push --tag 2.0.2              # linux/amd64 and linux/arm64, pushes IMAGE:2.0.2
scripts/build.sh --push --tag 2.0.2 --latest     # also moves IMAGE:latest
scripts/build.sh --push --tag 2.0.2 --aliases --latest   # also moves IMAGE:2.0 and IMAGE:2 (one build, four tags)
IMAGE=quay.io/you/insurance-data-generator scripts/build.sh --push --tag 2.0.2
```

The first `--push` creates a Buildx builder named `datagen-builder` (driver `docker-container`), because the default builder cannot
build two platforms at once. The image has no native libraries (python-oracledb runs in thin mode), so the arm64 build needs no
extra packages.

| Option or variable | Default | Meaning |
|---|---|---|
| `--tag T` / `TAG` | `dev` | Image tag |
| `--push` | off | Build for `PLATFORMS` and push |
| `--latest` | off | With `--push`: also tag `latest` |
| `--aliases` | off | With `--push` and a tag `X.Y.Z`: also tag `X.Y` and `X` |
| `--platforms P` / `PLATFORMS` | this machine, or `linux/amd64,linux/arm64` with `--push` | Target platforms |
| `--explainer FILE` | none | Copies a solution guide (one HTML file) into the image; the pages then link to `/explainer` instead of the hosted guide |
| `IMAGE` | `docker.io/aseelert/insurance-data-generator` | Repository |
| `BASE_IMAGE` | `python:3.15-slim` | Base image |
| `RELEASE` | git commit, `-dirty` with local changes | Shown in the log and on `/healthz` |

The solution guide ("Confluent Platform on OpenShift", one HTML file) lives in the repository ibmas-confluent-openshift as
`docs/explainer.html`. Without `--explainer` the pages link to its hosted copy; set `EXPLAINER_URL` at runtime to link elsewhere.

## Release checklist

1. `pytest` passes.
2. `DATAGEN_IMAGE=insurance-data-generator:dev docker compose up -d --build`, `check-env`, one streaming round and `docker compose exec datagen python -m app.cli validate` pass
   (see [Quick start](quickstart.md)).
3. `scripts/build.sh --push --tag X.Y.Z --aliases --latest`. Always a new full tag: never push a released `X.Y.Z` again, a pulled
   copy would not change. Only `X.Y`, `X` and `latest` move.

The logo for Docker Hub (a profile picture, 1000 × 1000 px) is `docs/assets/brand/insurance-bublex-avatar.png`. Docker Hub shows the
account's picture on every repository of a personal account; a logo per repository is only offered to verified publishers and
sponsored open source projects.
4. Update the tag in the platform repositories (`DATAGEN_TAG` in ibmas-confluent-docker-all-in-one, the `image:` in
   `datagen/insurance/openshift/datagen.yaml` of ibmas-confluent-openshift) and the tag table on [Docker Hub image](docker-hub.md).
5. Paste `DOCKER_HUB.md` into the Docker Hub description.

## Tests

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
pytest
```

The tests need no running service. Two tests check the OpenShift manifest of ibmas-confluent-openshift. They run when
`DATAGEN_MANIFEST` points at that file and are skipped otherwise:

```bash
DATAGEN_MANIFEST=../ibmas-confluent-openshift/datagen/insurance/openshift/datagen.yaml pytest tests/test_cron.py
```

The GitHub workflow `tests` runs `pytest` on every push and pull request.

## Layout

| Path | Purpose |
|---|---|
| `app/` | FastAPI application (`api.py`), generator, sinks (`sinks/postgres.py`, `kafka.py`, `oracle.py`), `validation.py`, `cli.py` |
| `app/templates`, `app/static` | The web pages: plain HTML, CSS and JavaScript, no build step |
| `schemas/` | The Avro value schemas as `.avsc` files (a test keeps them equal to the code) |
| `tests/` | pytest tests |
| `scripts/build.sh` | Image build and push |
| `docker-compose.yml` | Small local test stack |
| `docs/`, `mkdocs.yml` | This site |
