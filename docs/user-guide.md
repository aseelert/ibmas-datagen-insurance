# Using the application

The pages of the application and what each one shows. The application opens on **Demo**; the switch **Demo / Expert** in the top bar shows every page.

## Demo and Expert view

The application opens on **Demo**. On the left everything to set: language, number of customers (four sizes or an exact number),
data quality (three presets, or the share of each of the four defects with a slider) and the targets (CSV files are always
written; PostgreSQL, Kafka with JSON or Avro, Oracle as switches; the gear of a target opens its address and login). On the right
the result: one button generates the dataset and sends it, the dark card shows the real numbers of the job (customers, clean,
with a defect, policies) with the downloads, five tiles show the customers per broken rule, and "Where the rows travel" shows
the way of the rows; parts that are not in use are grey. Each tile there shows two things apart, because a topic cannot tell
whose events it holds: the big number is what this run sends on (from the job and the send results: 2,000 inserts, 1,781 clean
rows per source), the line under it is measured (how much the table or topic really grew since the run started, for example
"change topic +4,022, 2,022 by others"). The others are the deletes of the table limit (`STREAM_MAX_CUSTOMERS`: every customer
removed is a delete event of Debezium) and the rounds of the scheduled stream. The page reads for up to a minute, until this
run has arrived: Flink writes its results at its checkpoints.

In Demo the rail shows Demo, Live stream, Analytics and Connections, and those pages show only what a presentation needs. The
switch **Demo / Expert** in the top bar brings back every page and every detail (Generate, Validate, History, Logs, Guide, the
scheduled stream, the repair card); opening one of those pages by a link switches to Expert by itself. The choice is kept in the
browser.


## The pages

| Page | What it is for |
| --- | --- |
| Connections | State of every service, its settings in a dialog (click a card), what is registered or running there |
| Generate | Size, language and the share of each defect; example rows before anything is written; files; send to a target |
| Live stream | One round of new customers and updates, or a repeat every n seconds from the browser tab (1 to 3600 s) |
| Validate pipeline | The deep check, each check with a sentence on why it matters |
| History | Streaming rounds of the pod that answers (rounds started on the Live stream page; the CronJob runs in its own pods and is not listed), the datasets still on the volume, and the newest rows in PostgreSQL for a look by eye |
| Logs | The newest log lines of the pod, filter by level, text or request id, change the level while it runs |

**Generate is one shot, Live stream is continuous, and both use the same data settings.** Generate writes one dataset to files,
once; nothing reaches a target until Send is pressed in the row of a target, and every press sends that dataset again (each row
shows whether and when it was sent). Language, defect shares and the age range set on the Generate page are also used by every round
started on the Live stream page: the page sends them with the round (`locale`, `quality_rules`, `age_ranges` in
`POST /api/stream/run`). The form starts with the values of the environment (`STREAM_LOCALE`, `STREAM_MISSING_EMAILS`,
`STREAM_MALFORMED_EMAILS`, `STREAM_MISSING_MARITAL`, `STREAM_OUT_OF_RANGE_AGES`). The scheduled CronJob has no browser and keeps
those environment values; the Live stream page says so when the form differs from them.

A streaming round asks for a number of updates and makes exactly that many when the rows exist: half on policies, half on
customers. A round with 0 new customers and only updates is valid. While `STREAM_MAX_CUSTOMERS` is set, every round that writes
to PostgreSQL removes the oldest customers above that number (at most 5,000 per round), also when it was started in the UI.

Endpoints behind the History page: `GET /api/runs` (the last rounds of this pod from its memory, plus the totals; nothing is written to your database, the ring buffer keeps 2000 rounds per pod and the browser keeps a copy), `GET /api/jobs` (datasets on the volume and where
they were sent), `GET /api/rows?limit=&flagged=&changed=` (newest customers with their policy, read only).


## Streaming Analytics

The page `#analytics` reads Kafka only (PostgreSQL may be off): events per second per topic (end offsets sampled every 5 s into a
ring buffer in the pod's memory, 24 h at most, plus a copy in the browser), silver and gold KPIs with the change since the last
refresh, customers per source system (latest value per key of `AGGREGATE_TOPIC`, which counts correct customers only), violations per rule (tail of
`GOVERNANCE_TOPIC`) and the newest records of a chosen topic. API: `GET /api/analytics/overview?minutes=`,
`GET /api/analytics/values?minutes=`, `GET /api/analytics/topic/{key}?limit=`. Kafka off or a missing topic answers `{available:false, reason}`.
A long-lived consumer per pod keeps the silver and gold topics as a materialised view in memory (started by the first viewer, stopped 10 min after the last) and `GET /api/analytics/stream` pushes the changes as Server-Sent Events; the GET endpoints read the same memory and remain the fallback.


## Watching the rows travel (Live stream)

After a round the page shows up to 14 of its new rows as bubbles that float from left to right through six steps: Generator,
PostgreSQL and Debezium (or directly), the Schema Registry wall, the Kafka topics, Flink SQL, then Silver and Violations, and
from Silver on to Gold. Inside the cards the bubbles drift freely over the whole height, behind the texts; at the Schema Registry
wall they all squeeze through the small door, spread again in the topics and in Flink, and take straight lanes to the results. Every bubble is a real row and opens it when clicked; the small bubble beside it is its policy, which is
joined to the customer in Flink. Light blue rows pass the four rules of `flink-sql/21-violations`, light red rows break one; the
page applies the rules to the real fields and does not read the `Governance` column for that.

- **Where the bubbles end:** correct rows line up in rows in Silver, every correct row sends one gold bubble on to Gold, where
  they stack as a pyramid, and rows that break a rule fall into the bin of Violations.
- **Flink box:** a bubble visits "1 join" (its policy merges into it) and "2 checks" (the square of a broken rule lights up: red
  e-mail missing, yellow e-mail malformed, purple marital status missing, blue age out of range). A click on one of the two steps
  explains only that step; a click elsewhere on the card shows all statements.
- **Numbers on every card:** a green value is measured (customers in PostgreSQL, events in the topics). The lines under it say how
  much it grew in the last round and since the page was loaded; "unchanged since page load" means it is still the first number read. A dashed chip and the numbers at Silver, Gold and Violations are counted in the page.
  They count every row of the round, not only the bubbles: the answer of a round carries the clean and defective rows and the
  hits per rule (`quality`).
- **Both sources feed Flink,** as the two merge statements do. A customer written to PostgreSQL and to Kafka arrives twice, once
  per source system.
- **Wrong type at the wall:** in a streaming round with Kafka in Avro, `STREAM_SCHEMA_BREAKERS` (0.5 %) of the customers are sent with the income as
  text ("about 50k") where the schema wants a number. The Avro serializer refuses them against the schema in Schema Registry;
  they are counted as blocked and never reach the topic. With a few rows per round that is rare, so the switch "Also try a row
  with the wrong shape" checks one damaged row against the real schema in every round. That demonstration row is never sent.
  A send from the Generate page never carries such rows.
- **Size:** the picture is one drawing that is scaled as a whole. Below a window width of about 1280 px it keeps its size and
  scrolls sideways inside its card.

Stations that are not in use (switched off, no address, or not answering) are greyed out and labelled, and no bubble travels
there: the rows of a round end where they really end. In the real Flink statements a defective customer does not
reach the silver topic; it only produces violation events. The Debezium logo is the project's own; Schema Registry has no logo of
its own, so it has a drawn symbol.

## Schema Registry: why, and which versions

A topic stores bytes; the Schema Registry holds the contract for them. The dialog of Kafka and Schema Registry explains this and
has a tab **Schema versions**: every subject with its versions, schema ids and fields, and what each version changed against the
one before (`GET /api/schemas`). Without a registered subject it shows the two schemas the application registers on its first
Avro send.


## Real numbers in the bubble view, and repairing defects

A green chip in "Watch the rows travel" is a measured number: customers in PostgreSQL and events in the direct, change, silver
and violations topics, with the change since the last round and since the page was opened. A topic holds events, not customers.
A defective customer is kept out of the silver topic and produces one violation event per broken
rule for every change event. Parts that are not in the setup keep the calculated picture, labelled "calculated here".

"Repair defects" counts defective customers per rule from the real columns (never from the Governance column). "Repair 10" and
"Repair all" fix the newest ones in one transaction: an e-mail built from the name, a marital status in the language of the row,
a date of birth for an age between 25 and 70. Every repaired customer is an update event for Debezium.
API: `GET /api/flow/counts`, `GET /api/defects`, `POST /api/repair`.

## Remembered settings, presets and scenarios

- The settings of Generate and Live stream are kept in this browser. "Reset to defaults" restores the environment values.
- Presets on Generate fill the four defect shares: Clean demo, Typical, Bad data day, As the scheduled stream.
- Scenario on Live stream, while repeating: Spike (2 minutes with 30 % missing and 15 % malformed e-mail) or Slow decay
  (3 minutes, falling back to the Generate settings). The "Data settings" row shows the shares of the next round and the time
  left. A manual round always uses the Generate settings.

## Charts on History

The card "Over time" has a period switch (15 min, 1 h, 6 h, 24 h). Left: new customers per bar, stacked into clean and the four
defects, and the share of defective customers. Right: rows written by streaming rounds and the round duration (median and
longest); a red dot marks a bar with a failed round. A customer with several defects is counted once, under the first matching
rule. End-to-end delay over time is not charted, because no stage stores a time per record.

## Controlling the scheduled stream (OpenShift only, optional)

When the page runs on OpenShift and its service account has the optional Role at the end of `datagen/insurance/openshift/datagen.yaml` (repository ibmas-confluent-openshift), the Live
stream page shows whether the CronJob runs or is paused, its last five runs, a Pause / Resume button and a form for the
`STREAM_*` values in the ConfigMap. A saved change is used by the next CronJob run, within a minute; the web pods keep the values
they started with until they restart. Everywhere else (Docker, a laptop, a cluster without the Role) the page shows the plain
information card and one line saying why control is not offered. Applying the manifest again resets the `STREAM_*` values to the
ones in the file. This part was tested against a simulated Kubernetes API only.

## Checks that can now fail, and German values

- "Numbers across the stages" fails only when the stage in front runs and the stage behind stays silent: Debezium running with no
  events for rows of the last 24 hours, Flink running with an empty silver or violations topic, or a change stream more than
  5 minutes behind. A stopped part only warns here; what cannot be judged is skipped.
- The delay of the change stream is worded for both directions: a topic as new as or newer than the newest row change is "up to
  date".
- "Every policy has a customer" fails on a policy without a customer and warns when the foreign key is missing.
- German datasets carry Männlich / Weiblich and German job titles. Rows written before this change keep their old values.
