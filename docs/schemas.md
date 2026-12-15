# Avro schemas

The tab "Schema versions" (Connections, Kafka / Schema Registry) has three tools.

- **Use these schemas in another registry:** Copy schema, Copy curl and Download .avsc for the customer and the policy schema. The
  same files and import commands are in [`schemas/`](https://github.com/aseelert/ibmas-datagen-insurance/tree/main/schemas) and below, for Confluent Platform, Confluent Cloud, Karapace and
  Apicurio (the last three commands are written from the documentation and were not run here).
- **Register missing schemas:** appears when a subject of the generator is not in the registry. It never changes a subject that
  exists. On the command line: `python -m app.cli schemas register`. An Avro send registers the subjects too; with JSON nothing is
  registered.
- **Try schema evolution:** start, add an optional field, try a breaking change, reset. It only works on the demo subject
  `insurance.demo.evolution-value`. The breaking change is tested with the registry's compatibility check and is never stored.

English and German data use the same Avro schema and the same field names. Only the values differ. Every message on the direct Kafka
topics carries the field `Locale` (`en` or `de`), the last, optional field of both schemas (the registry stores it as version 2 of
each subject; messages written before that have no value). In PostgreSQL the column `locale` says the same under the generator's own
names (`en_US`, `de`). Wherever a language is set (the `locale` of a request, `STREAM_LOCALE`, the form of the scheduled stream), `en`,
`en_US`, `de` and `de_DE` are all accepted: `en` and `en_US` are the same, and so are `de` and `de_DE`.


The generator writes two kinds of Kafka messages when `KAFKA_MESSAGE_FORMAT=avro`. Their Avro value schemas are in this folder:

| File | Record | Default subject | Default topic |
|---|---|---|---|
| `customer.avsc` | `com.ibm.insurance.Customer` (17 fields) | `insurance.bronze.customers_direct-value` | `insurance.bronze.customers_direct` |
| `policy.avsc` | `com.ibm.insurance.Policy` (15 fields) | `insurance.bronze.policies_direct-value` | `insurance.bronze.policies_direct` |

The files are written from the constants `CUSTOMER_SCHEMA` and `POLICY_SCHEMA` in `app/sinks/kafka.py`. A test (`tests/test_schema_tools.py`)
fails when a file differs from the code. After a change in the code, write them again:

    python -m app.cli schemas export          # writes schemas/customer.avsc and schemas/policy.avsc
    python -m app.cli schemas export --dir /tmp/avsc

A subject is `<topic>-value`. If you use other topic names (`KAFKA_CUSTOMER_TOPIC`, `KAFKA_POLICY_TOPIC`), use the subject of your topic.
The page Connections, dialog Kafka / Schema Registry, tab Schema versions shows the same commands with the subjects of your setup
(buttons Copy schema, Copy curl, Download .avsc), and `GET /api/schemas/export` returns them as JSON.

## Import into a Schema Registry

All registries below take the same request: `POST /subjects/<subject>/versions` with the body `{"schemaType":"AVRO","schema":"<the schema as one JSON string>"}`.
The schema must be a JSON-escaped string inside the body, which is awkward to write by hand. `jq` does it:

### Confluent Schema Registry (Confluent Platform, or Apache-licensed Schema Registry)

    SR=http://localhost:8081
    for f in customer:insurance.bronze.customers_direct policy:insurance.bronze.policies_direct; do
      jq -Rs '{schemaType:"AVRO", schema:.}' schemas/${f%%:*}.avsc |
        curl -s -X POST "$SR/subjects/${f##*:}-value/versions" \
          -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @-
      echo
    done

The answer is `{"id":1,...}`. Registering a schema that is already there changes nothing and returns the same id. Without `jq`, use the
`curl` command of the page (it has the escaped body inline), or this single command for one subject:

    curl -X POST "http://localhost:8081/subjects/insurance.bronze.customers_direct-value/versions" \
      -H "Content-Type: application/vnd.schemaregistry.v1+json" \
      -d '{"schemaType": "AVRO", "schema": "{\"type\": \"record\", \"name\": \"Customer\", ...}"}'

With basic authentication (Confluent Platform with a login) add `-u "<USER>:<PASSWORD>"`; with HTTPS and a private CA add `--cacert ca.pem`.

### Confluent Cloud

The address is the Schema Registry endpoint of your environment (Stream Governance), the login an API key and secret **for the Schema Registry**,
not the Kafka cluster key:

    SR=https://<SCHEMA_REGISTRY_ENDPOINT>
    jq -Rs '{schemaType:"AVRO", schema:.}' schemas/customer.avsc |
      curl -s -X POST "$SR/subjects/insurance.bronze.customers_direct-value/versions" \
        -u "<API_KEY>:<API_SECRET>" \
        -H "Content-Type: application/vnd.schemaregistry.v1+json" -d @-

### Karapace (open source, Aiven)

Karapace speaks the Confluent API on its own address (default port 8081). Same request, nothing else changes:

    curl -X POST "http://<karapace-host>:8081/subjects/insurance.bronze.customers_direct-value/versions" \
      -H "Content-Type: application/vnd.schemaregistry.v1+json" \
      -d "$(jq -Rs '{schemaType:"AVRO", schema:.}' schemas/customer.avsc)"

### Apicurio Registry (open source, Red Hat)

Apicurio offers the Confluent API under `/apis/ccompat/v7` (the plain Apicurio API under `/apis/registry/v2` is a different one, do not use it here):

    curl -X POST "http://<apicurio-host>:8080/apis/ccompat/v7/subjects/insurance.bronze.customers_direct-value/versions" \
      -H "Content-Type: application/vnd.schemaregistry.v1+json" \
      -d "$(jq -Rs '{schemaType:"AVRO", schema:.}' schemas/customer.avsc)"

For the loop above set `SR=http://<apicurio-host>:8080/apis/ccompat/v7`. Do the same for `policy.avsc` and the policy subject.

Not verified here: only the Confluent Schema Registry in `docker-compose.local.yml` was tested against these commands. Karapace, Apicurio
and Confluent Cloud implement the same calls; if one of them answers differently, its own message says why.

### Check

    curl -s "$SR/subjects/insurance.bronze.customers_direct-value/versions/latest" | jq -r .schema | jq .

## Make sure the subjects exist (also locally)

An Avro send registers the schema by itself with the first message (the serializer's default). `KAFKA_MESSAGE_FORMAT` defaults to `auto`:
Avro when `KAFKA_SCHEMA_REGISTRY_URL` is set and the registry is switched on (`SCHEMA_REGISTRY_ENABLED`, true by default), JSON otherwise. With JSON (or `KAFKA_MESSAGE_FORMAT=json`) nothing is registered. So on a fresh
local stack (`docker compose -f docker-compose.local.yml up -d`) the Schema Registry is empty until the first Avro send, and stays empty for a
setup that sends JSON. `docker-compose.local.yml` needs no extra container for this: the application has its own register action.

* Page: the tab Schema versions shows a note "Register missing schemas" while a subject of the generator is missing.
* API: `POST /api/schemas/register`. Per subject the answer says `existed`, `registered` (with id and version) or `failed` (with the registry's reason).
  A subject that exists is never changed, also when its latest schema is another one (it is reported with `matches: false`).
  Running it twice changes nothing. It uses the registry address and login of the Connections page.
* Command line: `python -m app.cli schemas register`. Exit code 0 when both subjects are there, 1 when the registry refused, 2 when no registry is set.

## Try schema evolution

The tab Schema versions has a card **Try schema evolution**. It works on a separate demo subject, `insurance.demo.evolution-value`
(change it with `SCHEMA_DEMO_SUBJECT`; the name must contain `demo` and must not be a subject of the pipeline). The generator's subjects are never touched.

1. Start: registers the customer schema as version 1 and sets the compatibility rule `BACKWARD` on the demo subject.
2. Add an optional field: version 2 adds `LoyaltyTier` (`["null","string"]`, default `null`). Accepted.
3. Try a breaking change: asks the registry whether `CustID` int to string, and a new required field without a default, would be accepted.
   Both are refused, with the registry's own reason. This step only uses the compatibility check of the registry (`POST /compatibility/subjects/<s>/versions/latest?verbose=true`),
   it never registers, so nothing incompatible is stored, also when the registry's compatibility is `NONE`. In that case the card says
   that the registry would have accepted the change.
4. Reset: deletes the demo subject, first soft, then permanent.

API: `GET /api/schemas/demo` (state and next step), `POST /api/schemas/demo` with `{"step": "start" | "compatible" | "incompatible" | "reset"}`.

BACKWARD compatibility means: a consumer that has moved to the new schema can read every message written with the older one. That is why
a new field needs a default and the type of a field cannot change.

## English and German data use the same schema

`locale` only changes the values the generator invents. It is English (`en`, also written `en_US`) or German (`de`, also written `de_DE`): all four spellings are accepted. Both are written with the same Avro schema, the same field
names (English), ISO dates and the same schema id, and the message key is the customer id. The language is also in each message: the last field, `Locale`, is optional (`["null","string"]`, default null) and holds the short code, `en` or `de`; it is null in messages written before it was added (schema version 1).
The PostgreSQL tables store it in the column `locale`, under the generator's own names `en_US` and `de`; the Flink sources turn both into the short code. What differs are the values:

* names, streets and cities (German Faker data, umlauts and ß are sent as UTF-8);
* phone numbers (`+49-...` against `(xxx) xxx-xxxx`);
* the words in `Gender`, `MaritalStatus`, `Occupation`, `HealthStatus`, `PreferredContact`, `PolicyType`, `PolicyStatus`,
  `PaymentFrequency`, `InsurerName` and `SpecialBenefits`.

German CSV downloads have German column headers and dd.mm.yyyy dates. Kafka and PostgreSQL never get those: they receive the canonical records.
