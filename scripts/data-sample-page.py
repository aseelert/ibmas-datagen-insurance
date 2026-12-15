"""Write docs/data.md: real rows of the generator, as tables and as JSON, with the planted defects highlighted.

    python scripts/data-sample-page.py

The rows come from app/generator.py with a fixed seed, so the page changes only when the generator changes. Run it again after
a change to the generator or to the record format and commit the result. Works on GitHub (Markdown with <mark> and <details>)
and on the documentation site (MkDocs Material: highlighted JSON lines, collapsible blocks)."""
import json
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.generator import InsuranceDataGenerator  # noqa: E402
from app.records import CSV_HEADERS, CUSTOMER_FIELDS, POLICY_FIELDS, csv_row, customer_record, policy_record  # noqa: E402
from app.service import build_config  # noqa: E402

RULES = {"missing_emails": 12, "malformed_emails": 12, "missing_marital_status": 12, "out_of_range_ages": 12}
DEFECT = {   # Governance tag: (field, what was planted, how it is recognised)
    "missingmail": ("EmailAddress", "no e-mail address (empty)", "EmailAddress is empty"),
    "wrongmail": ("EmailAddress", "an e-mail address without top-level domain (`anna.smith@example`)", "the address does not match `^[^@ ]+@[^@ ]+\\.[^@ ]+$`"),
    "missingmarital": ("MaritalStatus", "no marital status (empty)", "MaritalStatus is empty"),
    "outofrangeage": ("DateOfBirth", "an age outside 18 to 90 (0 to 17 or 91 to 120)", "the age, calculated from DateOfBirth, is below 18 or above 90"),
}
TODAY = date.today()


def generate(locale, n=300, seed=7, start=1001):
    cfg = build_config(locale, n, RULES, seed=seed, id_start=start, realistic=True)
    customers, policies = InsuranceDataGenerator(cfg).generate_data()
    return [customer_record(c) for c in customers], [policy_record(p) for p in policies]


def age(dob: str) -> int:
    b = date.fromisoformat(dob)
    return TODAY.year - b.year - ((TODAY.month, TODAY.day) < (b.month, b.day))


def pick(customers):
    """Two clean customers, one per defect, and one with two defects: sorted by CustID."""
    out, seen = [], set()
    clean = [c for c in customers if not c["Governance"]][:2]
    for c in customers:
        tags = [t for t in (c["Governance"] or "").split(",") if t]
        key = ",".join(tags)
        if len(tags) == 1 and key not in seen:
            seen.add(key)
            out.append(c)
    two = next((c for c in customers if len([t for t in c["Governance"].split(",") if t]) == 2), None)
    return sorted(clean + out + ([two] if two else []), key=lambda c: c["CustID"])


def mark(value, bad):
    v = "*(empty)*" if value in (None, "") else str(value)
    return f"<mark>⚠️ {v}</mark>" if bad else v


def money(v, cur):
    return f"{cur}{v:,.2f}" if cur == "$" else f"{v:,.2f} €".replace(",", "X").replace(".", ",").replace("X", ".")


def customer_table(rows, de=False):
    head = (["KundenID", "Governance", "Name", "Geburtsdatum (Alter)", "E-Mail", "Familienstand", "Jahreseinkommen"] if de else
            ["CustID", "Governance", "Name", "DateOfBirth (age)", "EmailAddress", "MaritalStatus", "AnnualIncome"])
    lines = ['<div class="data-sample" markdown="1">', "", "| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    for c in rows:
        tags = set(t for t in (c["Governance"] or "").split(",") if t)
        dob = date.fromisoformat(c["DateOfBirth"]).strftime("%d.%m.%Y") if de else c["DateOfBirth"]
        gov = " ".join(f"`{t}`" for t in sorted(tags)) if tags else "✅ clean" if not de else "✅ sauber"
        lines.append("| " + " | ".join([
            str(c["CustID"]), gov, f'{c["FirstName"]} {c["LastName"]}',
            mark(f"{dob} ({age(c['DateOfBirth'])})", "outofrangeage" in tags),
            mark(c["EmailAddress"], bool(tags & {"missingmail", "wrongmail"})),
            mark(c["MaritalStatus"], "missingmarital" in tags),
            money(c["AnnualIncome"], "" if de else "$")]) + " |")
    return "\n".join(lines + ["", "</div>"])


def policy_table(policies, ids):
    head = ["ContractID", "CustID", "PolicyType", "PolicyStartDate", "PremiumAmount", "CoverageAmount", "PolicyStatus", "ClaimCount"]
    lines = ['<div class="data-sample" markdown="1">', "", "| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    for p in policies:
        if p["CustID"] in ids:
            lines.append("| " + " | ".join([str(p["ContractID"]), str(p["CustID"]), p["PolicyType"], p["PolicyStartDate"],
                                             f'${p["PremiumAmount"]:,.2f}', f'${p["CoverageAmount"]:,.2f}', p["PolicyStatus"], str(p["ClaimCount"])]) + " |")
    return "\n".join(lines + ["", "</div>"])


def json_block(record, title, extra=None):
    """A collapsible JSON block; the lines of defective fields are highlighted on the site."""
    rec = {**record, **(extra or {})}
    text = json.dumps(rec, indent=2, ensure_ascii=False)
    tags = [t for t in (record.get("Governance") or "").split(",") if t]
    fields = {DEFECT[t][0] for t in tags} | ({"Governance"} if tags else set())
    hl = [str(i + 1) for i, line in enumerate(text.splitlines()) if any(line.strip().startswith(f'"{f}"') for f in fields)]
    attr = f' hl_lines="{" ".join(hl)}"' if hl else ""
    return f'<details markdown="1">\n<summary>{title}</summary>\n\n```json{attr}\n{text}\n```\n\n</details>'


def violation_block(c):
    """The shape of the violation event Flink writes for this customer (detected_at is the time of the change)."""
    tags = [t for t in (c["Governance"] or "").split(",") if t]
    detail = {"missingmail": "e-mail is missing", "wrongmail": "e-mail without valid domain", "missingmarital": "marital status is missing",
              "outofrangeage": f"age {age(c['DateOfBirth'])} outside 18..90"}
    events = [{"entity": "customer", "source_system": "postgres", "entity_id": c["CustID"], "rule": t, "detail": detail[t],
               "detected_at": 1797300000000} for t in tags]
    body = "\n".join(json.dumps(e, ensure_ascii=False) for e in events)
    return (f'   <details markdown="1">\n   <summary>What Flink writes to insurance.silver.violations for customer {c["CustID"]}</summary>\n\n'
            f'   ```json\n' + "\n".join("   " + line for line in body.splitlines()) + '\n   ```\n\n   </details>')


def breaker_block(c):
    """A clean customer as the live stream would damage it (app/sinks/kafka.py): the income becomes text."""
    rec = {**c, "AnnualIncome": f"about {int(float(c['AnnualIncome']) // 1000)}k"}
    text = json.dumps(rec, indent=2, ensure_ascii=False)
    hl = [str(i + 1) for i, line in enumerate(text.splitlines()) if line.strip().startswith('"AnnualIncome"')]
    return (f'<details markdown="1">\n<summary>A row the schema refuses (CustID {c["CustID"]}) and what the generator reports</summary>\n\n'
            f'```json hl_lines="{hl[0]}"\n{text}\n```\n\n'
            f'```text\nAnnualIncome=\'{rec["AnnualIncome"]}\' is text, the Avro schema requires double\n```\n\n</details>')


def csv_lines(records, kind, locale, fields, n=3):
    import csv
    import io
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(CSV_HEADERS[kind][locale])
    for r in records[:n]:
        w.writerow(csv_row(r, fields, locale))
    return buf.getvalue().strip()


def main():
    en_c, en_p = generate("en_US")
    de_c, de_p = generate("de", seed=11, start=5001)
    rows = pick(en_c)
    ids = {c["CustID"] for c in rows}
    de_rows = [c for c in de_c if not c["Governance"]][:2] + [c for c in de_c if c["Governance"]][:2]
    de_rows.sort(key=lambda c: c["CustID"])
    bad = next(c for c in rows if "wrongmail" in (c["Governance"] or "") or "missingmail" in (c["Governance"] or ""))
    good = next(c for c in rows if not c["Governance"])
    good_policy = next(p for p in en_p if p["CustID"] == good["CustID"])
    de_bad = next(c for c in de_rows if c["Governance"])
    breaker = next(c for c in en_c if not c["Governance"] and c["CustID"] not in ids)

    rules = "\n".join(f"| `{t}` | `{f}` | {what} | {how} |" for t, (f, what, how) in DEFECT.items())
    page = f"""# What the data looks like

These are real rows of the generator, made with the same code that runs in the image (`scripts/data-sample-page.py`, fixed seed).
Every customer gets exactly one policy. A small share of the customers gets a **defect on purpose**, so that the pipeline has
something to find: Flink SQL checks every customer against the same four rules and writes the ones that break a rule to the
violations topic, and the Validate page counts them.

<mark>⚠️ Highlighted</mark> values are the planted defects. The field `Governance` says which defects a customer got
(empty means clean). It travels with the row, so you can compare what was planted with what Flink found.

## The four defects

| `Governance` | Field | What is planted | How the pipeline recognises it |
|---|---|---|---|
{rules}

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

{breaker_block(breaker)}

## Customers (English)

{customer_table(rows)}

*Age is not a field: it is calculated from `DateOfBirth` on the day the page was made. Income, age and marital status follow US
Census shapes (`REALISTIC_DATA=true`, the default).*

{json_block(good, f"A clean customer as JSON (CustID {good['CustID']})")}

{json_block(bad, f"A customer with a defect as JSON (CustID {bad['CustID']}); the highlighted lines are the defect and its Governance tag")}

## Their policies

{policy_table(en_p, ids)}

*Every policy has more fields (end date, deductible, last payment, insurer, payment interval, benefits): see the JSON.*

{json_block(good_policy, f"The policy of customer {good['CustID']} as JSON")}

## Customers (German)

With the language set to German (`de`), names, addresses, cities and texts are German, amounts are in euro and the tables in
PostgreSQL and Oracle have German column names. The CSV download writes dates as `dd.mm.yyyy`; JSON and Kafka keep the English
field names and ISO dates, so every consumer reads one format.

{customer_table(de_rows, de=True)}

{json_block(de_bad, f"A German customer with a defect as JSON (CustID {de_bad['CustID']})")}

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
{csv_lines(en_c, "customers", "en_US", CUSTOMER_FIELDS)}
```

```text
{csv_lines(de_c, "customers", "de", CUSTOMER_FIELDS)}
```

</details>

<details markdown="1">
<summary>The Kafka message of customer {good['CustID']} (topic insurance.bronze.customers_direct)</summary>

```json
{json.dumps({"key": str(good["CustID"]), "value": {**good, "Locale": "en_US"}}, indent=2, ensure_ascii=False)}
```

</details>

## What happens to a defect

1. The generator writes the row with its defect to PostgreSQL, Kafka or Oracle, exactly as shown above.
2. From PostgreSQL, Debezium sends every change to `insurance.bronze.customers`; the direct Kafka rows are already in
   `insurance.bronze.customers_direct`.
3. Flink SQL checks every customer with the four rules, on the real columns (never on `Governance`, so the check is honest).
   A customer that breaks a rule goes to `insurance.silver.violations`, once per broken rule, and `customer_clean` is false on
   its policies in `insurance.silver.policies_enriched`. Clean customers go to `insurance.silver.customers`.
{violation_block(bad)}

4. Validate compares the counts: customers with a defect in PostgreSQL against the violation events in Kafka.
   **Repair** on the Live stream page fixes the defects in PostgreSQL, and the next change events show the clean rows.
"""
    out = ROOT / "docs" / "data.md"
    out.write_text(page, encoding="utf-8")
    # the README shows a short excerpt between two markers
    readme = ROOT / "README.md"
    text = readme.read_text(encoding="utf-8")
    start, end = "<!-- data-sample:start -->", "<!-- data-sample:end -->"
    if start in text and end in text:
        few = [c for c in rows if not c["Governance"]][:1] + [c for c in rows if c["Governance"]][:4]
        excerpt = (f"{start}\n{customer_table(sorted(few, key=lambda c: c['CustID']))}\n\n"
                   "<mark>⚠️ Highlighted</mark> values are defects planted on purpose; `Governance` names them. "
                   "More rows, the policies, German data, JSON, CSV and the Kafka message: "
                   "[What the data looks like](docs/data.md).\n" + end)
        readme.write_text(text[:text.index(start)] + excerpt + text[text.index(end) + len(end):], encoding="utf-8")
    print(f"wrote {out.relative_to(ROOT)}: {len(rows)} English and {len(de_rows)} German customers")


if __name__ == "__main__":
    main()
