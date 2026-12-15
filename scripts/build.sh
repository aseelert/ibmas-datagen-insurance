#!/usr/bin/env bash
# Build the image of the insurance data generator, optionally for several platforms and pushed to a registry.
#
#   scripts/build.sh                          build for this machine and load it into the local Docker (no push)
#   scripts/build.sh --push --tag 2.0.2       build linux/amd64 + linux/arm64 and push IMAGE:2.0.2 (needs docker login)
#   scripts/build.sh --push --tag 2.0.2 --latest   also move IMAGE:latest to this build
#   scripts/build.sh --push --tag 2.0.2 --aliases --latest   also move IMAGE:2.0, IMAGE:2 and IMAGE:latest (one build, four tags)
#
# Options and variables:
#   --tag T          image tag (default: TAG or "dev")
#   --push           multi-platform build and push (default platforms linux/amd64,linux/arm64)
#   --latest         with --push: also tag and push :latest
#   --aliases        with --push and a tag X.Y.Z: also tag and push X.Y and X (they move to every new patch or minor release)
#   --platforms P    comma separated list, overrides PLATFORMS
#   --explainer F    copy the solution guide (one HTML file) into the image; the pages then link to /explainer
#   IMAGE            repository (default docker.io/aseelert/insurance-data-generator)
#   BASE_IMAGE       base image (default python:3.15-slim)
#   RELEASE          shown in the log and on /healthz (default: git commit, "-dirty" with local changes)
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
IMAGE=${IMAGE:-docker.io/aseelert/insurance-data-generator}
TAG=${TAG:-dev}; PUSH=0; LATEST=0; ALIASES=0; PLATFORMS=${PLATFORMS:-}; EXPLAINER=""
while [ $# -gt 0 ]; do
  case "$1" in
    --tag) TAG=$2; shift 2 ;;
    --push) PUSH=1; shift ;;
    --latest) LATEST=1; shift ;;
    --aliases) ALIASES=1; shift ;;
    --platforms) PLATFORMS=$2; shift 2 ;;
    --explainer) EXPLAINER=$2; shift 2 ;;
    -h|--help) sed -n '2,19p' "$0"; exit 0 ;;
    *) echo "unknown option: $1 (see --help)" >&2; exit 2 ;;
  esac
done
[ "$LATEST" = 1 ] && [ "$PUSH" = 0 ] && { echo "--latest needs --push" >&2; exit 2; }
[ "$ALIASES" = 1 ] && [ "$PUSH" = 0 ] && { echo "--aliases needs --push" >&2; exit 2; }
[ "$ALIASES" = 1 ] && ! [[ "$TAG" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] && { echo "--aliases needs a tag like 2.0.2, not $TAG" >&2; exit 2; }

RELEASE=${RELEASE:-$(git -C "$D" rev-parse --short HEAD 2>/dev/null || echo dev)$(git -C "$D" diff --quiet HEAD 2>/dev/null || echo -dirty)}
BUILT=$(date -u +%Y-%m-%dT%H:%MZ)
BUNDLED="$D/app/static/explainer.html"
cleanup() { [ -n "$EXPLAINER" ] && rm -f "$BUNDLED"; return 0; }
trap cleanup EXIT
if [ -n "$EXPLAINER" ]; then
  [ -f "$EXPLAINER" ] || { echo "no such file: $EXPLAINER" >&2; exit 2; }
  cp "$EXPLAINER" "$BUNDLED"
fi

TAGS=(-t "$IMAGE:$TAG"); [ "$LATEST" = 1 ] && TAGS+=(-t "$IMAGE:latest")
[ "$ALIASES" = 1 ] && TAGS+=(-t "$IMAGE:${TAG%.*}" -t "$IMAGE:${TAG%%.*}")       # 2.0.2 -> 2.0 and 2
ARGS=(--build-arg BASE_IMAGE="${BASE_IMAGE:-python:3.15-slim}" --build-arg RELEASE="$RELEASE" --build-arg BUILT="$BUILT" "${TAGS[@]}")
if [ "$PUSH" = 1 ]; then
  PLATFORMS=${PLATFORMS:-linux/amd64,linux/arm64}
  # a docker-container builder is needed for several platforms at once; create it once
  docker buildx inspect datagen-builder >/dev/null 2>&1 || docker buildx create --name datagen-builder --driver docker-container >/dev/null
  echo "building $IMAGE for $PLATFORMS (release $RELEASE) and pushing the tags: $(printf '%s ' "${TAGS[@]}" | sed "s#-t $IMAGE:##g")"
  docker buildx build --builder datagen-builder --platform "$PLATFORMS" "${ARGS[@]}" --push "$D"
else
  echo "building $IMAGE:$TAG for ${PLATFORMS:-this machine} (release $RELEASE), loaded into the local Docker"
  docker buildx build ${PLATFORMS:+--platform "$PLATFORMS"} "${ARGS[@]}" --load "$D"
fi
