# Insurance data generator (Docker, Podman, OpenShift). No Oracle Instant Client: python-oracledb runs in thin mode (pure Python).
# Runs as an arbitrary non-root UID (OpenShift restricted-v2 SCC): everything the app writes is group-0 writable.
ARG BASE_IMAGE=python:3.15-slim
FROM ${BASE_IMAGE}
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt
COPY app ./app
# Shown in the first lines of the log and on GET /healthz. scripts/build.sh passes the git commit and the build time.
ARG RELEASE=dev
ARG BUILT=
ENV APP_RELEASE=${RELEASE} APP_BUILT=${BUILT}
LABEL org.opencontainers.image.title="Insurance Bublex" org.opencontainers.image.licenses="Apache-2.0" org.opencontainers.image.revision="${RELEASE}" org.opencontainers.image.created="${BUILT}"
RUN mkdir -p /app/output && chgrp -R 0 /app && chmod -R g=u /app
USER 1001
EXPOSE 8087
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8087/healthz', timeout=4).status==200 else 1)"
ENTRYPOINT ["python", "-m", "app.cli"]
CMD ["serve"]
