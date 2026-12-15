# Insurance data generator

A streaming demo needs data that moves. This generator makes it: fake insurance **customers** and **policies**, in English or
German, with a few deliberate mistakes in them (a missing e-mail, an impossible age). It writes them into a **PostgreSQL**
database and into **Kafka**. Then it shows you, live, how far each row got through your pipeline.

You don't need to know Kafka to start. Open the web page, choose how many customers you want, and press **Generate**.

![The generator's Demo page: choose the size and the data quality on the left, see the result on the right](assets/screenshots/generator-alone.png)

## What it is good for

- **Showing a streaming pipeline.** New customers arrive every few seconds, so there is always something moving in Kafka,
  Debezium and Flink.
- **Showing data quality rules.** About one customer in ten breaks a rule. The Flink SQL of the demo sorts them into
  "clean" (silver) and "violations", so you can watch governance happen. See [What the data looks like](data.md) for real rows,
  with the defects highlighted.
- **Checking a setup.** The *Connections* and *Validate* pages test every step, from the database login to the Flink jobs,
  and tell you in plain words what is missing.

## Three ways to use it

| You want to… | Use | You need |
|---|---|---|
| Just look at the app, or download data as CSV | the image alone, no settings | Docker |
| Try it with a small Kafka and PostgreSQL | `docker compose up` in this repository | Docker, about 2 GB of memory |
| See the **whole** pipeline: Debezium, Flink, silver and gold | one of the two platform repositories below | Docker with 8 GB, or an OpenShift cluster |

[Start here](quickstart.md). It walks you through all three, one step at a time.

## How it fits with the other repositories

The generator is one piece of a bigger demo. This repository holds its code and is the only place where its image is
built. The image is published on Docker Hub as [`aseelert/insurance-data-generator`](docker-hub.md), and the two
platform repositories pull it from there:

| Repository | What it is |
|---|---|
| [ibmas-confluent-docker-all-in-one](https://aseelert.github.io/ibmas-confluent-docker-all-in-one/) | The whole Confluent demo on your laptop with Docker Compose (OrbStack, Docker Desktop, Linux) |
| [ibmas-confluent-openshift](https://aseelert.github.io/ibmas-confluent-openshift/) | The same demo on an OpenShift cluster, with Confluent for Kubernetes |
| ibmas-datagen-insurance (this one) | The generator: code, tests, image build, how to use it |

## A few words you will meet

| Word | Meaning here |
|---|---|
| **Kafka** | A log of events. The generator writes each new customer as a message into a Kafka *topic*. |
| **Schema Registry** | Stores the format (schema) of the messages, so every reader knows what a customer looks like. |
| **Debezium** | Reads every change in PostgreSQL and writes it to Kafka. This is called *change data capture* (CDC). |
| **Flink SQL** | Runs SQL on the Kafka topics, all the time, and writes the results to new topics. |
| **Bronze, silver, gold** | Raw events → clean and checked rows → numbers. See [the data's path](pipeline.md). |
