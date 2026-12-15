# What you need

## For the generator alone, or with the small test stack

| | Minimum | Check it with |
|---|---|---|
| **Docker** | Docker Engine 24 or newer: [OrbStack](https://orbstack.dev/) or Docker Desktop on a Mac, Docker Engine on Linux, Docker Desktop on Windows | `docker version` |
| **Docker Compose** | version 2 (the `docker compose` command, with a space) | `docker compose version` |
| **Memory for Docker** | 1 GB for the image alone, 2 GB with the test stack | OrbStack: *Settings → System → Memory*. Docker Desktop: *Settings → Resources* |
| **Disk** | about 1.5 GB for the images | `docker system df` |
| **Free ports** | 8087 (web page). The test stack also uses 9092, 8081 and 5432 | `lsof -i :8087` shows nothing when the port is free |
| **A browser** | any current one | |
| **git** | only to get the test stack | `git --version` |

The image runs natively on Intel/AMD (`amd64`) and on Apple silicon or other ARM computers (`arm64`). Docker picks the right
one by itself.

Nothing else: no Java, no Python, no Kafka tools on your computer.

!!! note "Two stacks on one computer"
    The test stack of this repository and the
    [Docker all-in-one demo](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) use the same ports. Run one at a
    time, or stop the other with `docker compose down`.

## For the whole pipeline

The full demo with Debezium, Flink, Control Center and the silver and gold topics lives in the platform repositories. Each
one lists what it needs:

- **Laptop:** [what the Docker all-in-one demo needs](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/requirements/).
  In short: Docker with 6 to 8 GB of memory for Docker and about 10 GB of disk.
- **Cluster:** [what the OpenShift demo needs](https://aseelert.github.io/ibmas-confluent-openshift/requirements/).
  In short: OpenShift 4.16 or newer with at least 3 worker nodes, a storage class, and cluster-admin for the operator
  install.

## To build the image yourself

Only if you want to change the code. You need Docker with `buildx` (part of OrbStack and Docker Desktop) and, for the tests,
Python 3.12. See [Build it yourself](build.md).
