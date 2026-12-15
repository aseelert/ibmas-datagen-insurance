# What the data looks like

These are real rows of the generator, made with the same code that runs in the image (`scripts/data-sample-page.py`, fixed seed).
Every customer gets exactly one policy. A small share of the customers gets a **defect on purpose**, so that the pipeline has
something to find: Flink SQL checks every customer against the same four rules and writes the ones that break a rule to the
violations topic, and the Validate page counts them.

<mark>⚠️ Highlighted</mark> values are the planted defects. The field `Governance` says which defects a customer got
(empty means clean). It travels with the row, so you can compare what was planted with what Flink found.

## The four defects

| `Governance` | Field | What is planted | How the pipeline recognises it |
|---|---|---|---|
| `missingmail` | `EmailAddress` | no e-mail address (empty) | EmailAddress is empty |
| `wrongmail` | `EmailAddress` | an e-mail address without top-level domain (`anna.smith@example`) | the address does not match `^[^@ ]+@[^@ ]+\.[^@ ]+$` |
| `missingmarital` | `MaritalStatus` | no marital status (empty) | MaritalStatus is empty |
| `outofrangeage` | `DateOfBirth` | an age outside 18 to 90 (0 to 17 or 91 to 120) | the age, calculated from DateOfBirth, is below 18 or above 90 |

How many customers get a defect is a percentage per rule: on the Generate and Demo pages, or `STREAM_MISSING_EMAILS`,
`STREAM_MALFORMED_EMAILS`, `STREAM_MISSING_MARITAL` and `STREAM_OUT_OF_RANGE_AGES` for the live stream (defaults 5, 2, 3 and
1 percent). The rows on this page were made with 12 percent for each rule, so every kind shows up in a few rows.
Policies never get a defect.

### A fifth kind: rows the schema refuses

The four defects above are allowed by the Avro schema (e-mail and marital status may be null), so they reach Kafka and Flink
has to find them. The live stream also plants a few rows of the **wrong type**: `AnnualIncome` as text instead of a number
(`STREAM_SCHEMA_BREAKERS`, default 0.5 percent; only on the live stream, only to Kafka with Avro). The Avro serializer checks
every row against the schema registered in Schema Registry and refuses them before they are sent, so they never reach a topic,
and their policy is not sent either. The generator counts them and shows the refused row on the Live stream page.

<details markdown="1">
<summary>A row the schema refuses (CustID 1004) and what the generator reports</summary>

```json hl_lines="14"
{
  "CustID": 1004,
  "FirstName": "Jennifer",
  "LastName": "Sherman",
  "Gender": "Female",
  "DateOfBirth": "1962-07-08",
  "StreetAddress": "955 Wheeler Prairie",
  "City": "Jonesland",
  "PhoneNumber": "(354) 284-3887",
  "EmailAddress": "jennifer.sherman@mahoney.com",
  "MaritalStatus": "Married",
  "Occupation": "Physician",
  "DateJoined": "2026-09-05",
  "AnnualIncome": "about 38k",
  "HealthStatus": "Fair",
  "PreferredContact": "Mail",
  "Governance": ""
}
```

```text
AnnualIncome='about 38k' is text, the Avro schema requires double
```

</details>

## Customers (English)

<div class="data-sample" markdown="1">

| CustID | Governance | Name | DateOfBirth (age) | EmailAddress | MaritalStatus | AnnualIncome |
|---|---|---|---|---|---|---|
| 1001 | ✅ clean | Erica Hernandez | 2000-04-02 (26) | erica.hernandez@williams.org | Single | $24,184.99 |
| 1002 | ✅ clean | Travis Ray | 2008-06-15 (18) | travis.ray@williams-walker.net | Single | $15,872.82 |
| 1003 | `missingmarital` | Amy Brown | 1968-12-22 (57) | amy.brown@crawford.biz | <mark>⚠️ *(empty)*</mark> | $32,245.04 |
| 1009 | `wrongmail` | Kelli Harris | 1959-09-05 (67) | <mark>⚠️ kelli.harris@cox</mark> | Married | $20,526.77 |
| 1019 | `missingmail` | Gina Tran | 1960-12-10 (66) | <mark>⚠️ *(empty)*</mark> | Married | $20,817.68 |
| 1021 | `outofrangeage` | Wesley Parker | <mark>⚠️ 1932-09-03 (94)</mark> | wesley.parker@haas.com | Married | $47,477.29 |
| 1024 | `missingmail` `outofrangeage` | Amanda Conley | <mark>⚠️ 1932-12-14 (94)</mark> | <mark>⚠️ *(empty)*</mark> | Married | $32,763.91 |

</div>

*Age is not a field: it is calculated from `DateOfBirth` on the day the page was made. Income, age and marital status follow US
Census shapes (`REALISTIC_DATA=true`, the default).*

<details markdown="1">
<summary>A clean customer as JSON (CustID 1001)</summary>

```json
{
  "CustID": 1001,
  "FirstName": "Erica",
  "LastName": "Hernandez",
  "Gender": "Female",
  "DateOfBirth": "2000-04-02",
  "StreetAddress": "301 Barnes Garden",
  "City": "New Rogershire",
  "PhoneNumber": "(288) 644-7851",
  "EmailAddress": "erica.hernandez@williams.org",
  "MaritalStatus": "Single",
  "Occupation": "Marketing Manager",
  "DateJoined": "2022-07-29",
  "AnnualIncome": 24184.99,
  "HealthStatus": "Excellent",
  "PreferredContact": "Mail",
  "Governance": ""
}
```

</details>

<details markdown="1">
<summary>A customer with a defect as JSON (CustID 1009); the highlighted lines are the defect and its Governance tag</summary>

```json hl_lines="10 17"
{
  "CustID": 1009,
  "FirstName": "Kelli",
  "LastName": "Harris",
  "Gender": "Female",
  "DateOfBirth": "1959-09-05",
  "StreetAddress": "148 Odonnell Knolls Apt. 888",
  "City": "Danaborough",
  "PhoneNumber": "(744) 355-9577",
  "EmailAddress": "kelli.harris@cox",
  "MaritalStatus": "Married",
  "Occupation": "Project Manager",
  "DateJoined": "2025-12-26",
  "AnnualIncome": 20526.77,
  "HealthStatus": "Good",
  "PreferredContact": "Email",
  "Governance": "wrongmail"
}
```

</details>

## Their policies

<div class="data-sample" markdown="1">

| ContractID | CustID | PolicyType | PolicyStartDate | PremiumAmount | CoverageAmount | PolicyStatus | ClaimCount |
|---|---|---|---|---|---|---|---|
| 1001 | 1001 | Health Coverage | 2023-07-21 | $2,527.63 | $60,000.00 | Cancelled | 1 |
| 1002 | 1002 | Senior Health | 2026-11-02 | $3,433.25 | $41,000.00 | Active | 0 |
| 1003 | 1003 | Critical Illness | 2026-11-19 | $5,348.46 | $115,000.00 | Active | 0 |
| 1009 | 1009 | Health Coverage | 2026-10-11 | $8,753.70 | $81,000.00 | Active | 1 |
| 1019 | 1019 | Critical Illness | 2026-02-06 | $5,154.32 | $84,000.00 | Expired | 0 |
| 1021 | 1021 | Critical Illness | 2025-12-01 | $7,337.42 | $163,000.00 | Active | 3 |
| 1024 | 1024 | Health Coverage | 2026-03-21 | $14,305.44 | $95,000.00 | Active | 2 |

</div>

*Every policy has more fields (end date, deductible, last payment, insurer, payment interval, benefits): see the JSON.*

<details markdown="1">
<summary>The policy of customer 1001 as JSON</summary>

```json
{
  "ContractID": 1001,
  "CustID": 1001,
  "PolicyType": "Health Coverage",
  "PolicyStartDate": "2023-07-21",
  "PolicyEndDate": "2028-07-19",
  "PremiumAmount": 2527.63,
  "CoverageAmount": 60000.0,
  "Deductible": 1000.0,
  "PolicyStatus": "Cancelled",
  "ClaimCount": 1,
  "LastPaymentDate": "2025-09-07",
  "InsurerName": "WellCare Health Plans",
  "PaymentFrequency": "Annually",
  "SpecialBenefits": "Dental Coverage"
}
```

</details>

## Customers (German)

With the language set to German (`de`), names, addresses, cities and texts are German, amounts are in euro and the tables in
PostgreSQL and Oracle have German column names. The CSV download writes dates as `dd.mm.yyyy`; JSON and Kafka keep the English
field names and ISO dates, so every consumer reads one format.

<div class="data-sample" markdown="1">

| KundenID | Governance | Name | Geburtsdatum (Alter) | E-Mail | Familienstand | Jahreseinkommen |
|---|---|---|---|---|---|---|
| 5001 | ✅ sauber | Inna Römer | 16.09.1959 (67) | inna.roemer@mentzel.de | Verheiratet | 22.201,99 € |
| 5002 | ✅ sauber | Tilman Täsche | 23.02.1975 (51) | tilman.taesche@berger.de | Verheiratet | 57.964,50 € |
| 5003 | `missingmarital` | Donald Hendriks | 06.08.2005 (21) | donald.hendriks@becker.de | <mark>⚠️ *(empty)*</mark> | 12.000,00 € |
| 5004 | `missingmarital` `wrongmail` | Augustin Mielcarek | 08.11.1972 (54) | <mark>⚠️ augustin.mielcarek@holsten</mark> | <mark>⚠️ *(empty)*</mark> | 81.938,28 € |

</div>

<details markdown="1">
<summary>A German customer with a defect as JSON (CustID 5003)</summary>

```json hl_lines="11 17"
{
  "CustID": 5003,
  "FirstName": "Donald",
  "LastName": "Hendriks",
  "Gender": "Männlich",
  "DateOfBirth": "2005-08-06",
  "StreetAddress": "Junkenstraße 144",
  "City": "Paderborn",
  "PhoneNumber": "+49-156-8506543",
  "EmailAddress": "donald.hendriks@becker.de",
  "MaritalStatus": null,
  "Occupation": "Projektleiter",
  "DateJoined": "2024-05-18",
  "AnnualIncome": 12000.0,
  "HealthStatus": "Ausgezeichnet",
  "PreferredContact": "Post",
  "Governance": "missingmarital"
}
```

</details>

## The same rows in each target

| Target | Format | Example |
|---|---|---|
| Download (Generate page) | `customers.csv`, `policies.csv` (localized headers) and `.jsonl`, in a ZIP | below |
| Kafka | key `CustID` (or `ContractID`), value = the JSON record plus `Locale`, as Avro with Schema Registry or as JSON | below |
| PostgreSQL | tables `insurance.customers` and `insurance.policies`; Debezium turns every change into an event | see [Pipeline](pipeline.md) |
| Oracle | `CDCDEMO.IBMAS_CUSTOMERS_EN` / `_DE` and `IBMAS_POLICIES_EN` / `_DE` | see [Configuration](configuration.md) |

<details markdown="1">
<summary>customers.csv, English and German (first rows)</summary>

```text
CustID,FirstName,LastName,Gender,DateOfBirth,StreetAddress,City,PhoneNumber,EmailAddress,MaritalStatus,Occupation,DateJoined,AnnualIncome,HealthStatus,PreferredContact,Governance
1001,Erica,Hernandez,Female,2000-04-02,301 Barnes Garden,New Rogershire,(288) 644-7851,erica.hernandez@williams.org,Single,Marketing Manager,2022-07-29,24184.99,Excellent,Mail,
1002,Travis,Ray,Male,2008-06-15,6281 Castro Springs,North Bonnie,(799) 664-6924,travis.ray@williams-walker.net,Single,Sales Representative,2026-10-09,15872.82,Fair,Email,
1003,Amy,Brown,Female,1968-12-22,9754 Laura Square Apt. 194,Goldenmouth,(266) 262-6072,amy.brown@crawford.biz,,Accountant,2023-05-25,32245.04,Fair,Email,missingmarital
```

```text
KundenID,Vorname,Nachname,Geschlecht,Geburtsdatum,Straße,Stadt,Telefonnummer,E-Mail,Familienstand,Beruf,Beitrittsdatum,Jahreseinkommen,Gesundheitsstatus,BevorzugterKontakt,Governance
5001,Inna,Römer,Weiblich,16.09.1959,Hans-Friedrich-Peukert-Straße 48,Brilon,+49-153-8492589,inna.roemer@mentzel.de,Verheiratet,Vertriebsmitarbeiterin,10.03.2024,22201.99,Schlecht,Post,
5002,Tilman,Täsche,Männlich,23.02.1975,Mentzelweg 66,Schwäbisch Gmünd,+49-160-4853154,tilman.taesche@berger.de,Verheiratet,Projektleiter,12.01.2022,57964.5,Befriedigend,Telefon,
5003,Donald,Hendriks,Männlich,06.08.2005,Junkenstraße 144,Paderborn,+49-156-8506543,donald.hendriks@becker.de,,Projektleiter,18.05.2024,12000.0,Ausgezeichnet,Post,missingmarital
```

</details>

<details markdown="1">
<summary>The Kafka message of customer 1001 (topic insurance.bronze.customers_direct)</summary>

```json
{
  "key": "1001",
  "value": {
    "CustID": 1001,
    "FirstName": "Erica",
    "LastName": "Hernandez",
    "Gender": "Female",
    "DateOfBirth": "2000-04-02",
    "StreetAddress": "301 Barnes Garden",
    "City": "New Rogershire",
    "PhoneNumber": "(288) 644-7851",
    "EmailAddress": "erica.hernandez@williams.org",
    "MaritalStatus": "Single",
    "Occupation": "Marketing Manager",
    "DateJoined": "2022-07-29",
    "AnnualIncome": 24184.99,
    "HealthStatus": "Excellent",
    "PreferredContact": "Mail",
    "Governance": "",
    "Locale": "en_US"
  }
}
```

</details>

## What happens to a defect

1. The generator writes the row with its defect to PostgreSQL, Kafka or Oracle, exactly as shown above.
2. From PostgreSQL, Debezium sends every change to `insurance.bronze.customers`; the direct Kafka rows are already in
   `insurance.bronze.customers_direct`.
3. Flink SQL checks every customer with the four rules, on the real columns (never on `Governance`, so the check is honest).
   A customer that breaks a rule goes to `insurance.silver.violations`, once per broken rule, and `customer_clean` is false on
   its policies in `insurance.silver.policies_enriched`. Clean customers go to `insurance.silver.customers`.
   <details markdown="1">
   <summary>What Flink writes to insurance.silver.violations for customer 1009</summary>

   ```json
   {"entity": "customer", "source_system": "postgres", "entity_id": 1009, "rule": "wrongmail", "detail": "e-mail without valid domain", "detected_at": 1797300000000}
   ```

   </details>

4. Validate compares the counts: customers with a defect in PostgreSQL against the violation events in Kafka.
   **Repair** on the Live stream page fixes the defects in PostgreSQL, and the next change events show the clean rows.
