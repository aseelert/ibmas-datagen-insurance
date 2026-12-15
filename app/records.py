"""Canonical record format shared by every sink: English field names, ISO dates, plain numbers.
CSV downloads are rendered from it with localized headers; Kafka, PostgreSQL and Oracle consume it directly."""
import json
from datetime import date
from typing import Any, Iterable

from .generator import Customer, Policy

CUSTOMER_FIELDS = ["CustID", "FirstName", "LastName", "Gender", "DateOfBirth", "StreetAddress", "City", "PhoneNumber",
                   "EmailAddress", "MaritalStatus", "Occupation", "DateJoined", "AnnualIncome", "HealthStatus",
                   "PreferredContact", "Governance"]
POLICY_FIELDS = ["ContractID", "CustID", "PolicyType", "PolicyStartDate", "PolicyEndDate", "PremiumAmount",
                 "CoverageAmount", "Deductible", "PolicyStatus", "ClaimCount", "LastPaymentDate", "InsurerName",
                 "PaymentFrequency", "SpecialBenefits"]

CSV_HEADERS = {
    "customers": {
        "en_US": CUSTOMER_FIELDS,
        "de": ["KundenID", "Vorname", "Nachname", "Geschlecht", "Geburtsdatum", "Straße", "Stadt", "Telefonnummer",
               "E-Mail", "Familienstand", "Beruf", "Beitrittsdatum", "Jahreseinkommen", "Gesundheitsstatus",
               "BevorzugterKontakt", "Governance"]},
    "policies": {
        "en_US": POLICY_FIELDS,
        "de": ["VertragsID", "KundenID", "Versicherungsart", "Vertragsbeginn", "Vertragsende", "Prämienbetrag",
               "Versicherungssumme", "Selbstbeteiligung", "Vertragsstatus", "Schadensanzahl", "LetzteZahlung",
               "Versicherer", "Zahlungsintervall", "Sonderleistungen"]},
}
DATE_FIELDS = {"DateOfBirth", "DateJoined", "PolicyStartDate", "PolicyEndDate", "LastPaymentDate"}


def customer_record(c: Customer) -> dict[str, Any]:
    return {"CustID": c.id, "FirstName": c.first_name, "LastName": c.last_name, "Gender": c.gender,
            "DateOfBirth": c.birth_date.isoformat(), "StreetAddress": c.street_address, "City": c.city,
            "PhoneNumber": c.phone_number, "EmailAddress": c.email, "MaritalStatus": c.marital_status,
            "Occupation": c.occupation, "DateJoined": c.date_joined.isoformat(), "AnnualIncome": c.annual_income,
            "HealthStatus": c.health_status, "PreferredContact": c.preferred_contact, "Governance": c.bias}


def policy_record(p: Policy) -> dict[str, Any]:
    return {"ContractID": p.contract_id, "CustID": p.customer_id, "PolicyType": p.type,
            "PolicyStartDate": p.start_date.isoformat(), "PolicyEndDate": p.end_date.isoformat(),
            "PremiumAmount": p.premium, "CoverageAmount": p.coverage_amount, "Deductible": p.deductible,
            "PolicyStatus": p.status, "ClaimCount": p.claim_count, "LastPaymentDate": p.last_payment_date.isoformat(),
            "InsurerName": p.insurer_name, "PaymentFrequency": p.payment_frequency, "SpecialBenefits": p.special_benefits}


def parse_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


def csv_row(record: dict[str, Any], fields: list[str], locale: str) -> list[Any]:
    row = []
    for name in fields:
        v = record.get(name)
        if v is None:
            v = ""
        elif name in DATE_FIELDS and locale == "de":
            v = date.fromisoformat(v).strftime("%d.%m.%Y")
        row.append(v)
    return row


def read_jsonl(path, limit: int | None = None) -> list[dict[str, Any]]:
    """All records, or only the first `limit` (a preview of 10 rows must not parse a file with 100,000)."""
    out: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                out.append(json.loads(line))
                if limit is not None and len(out) >= limit:
                    break
    return out


def write_jsonl(path, records: Iterable[dict[str, Any]]) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
