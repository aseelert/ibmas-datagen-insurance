"""Oracle sink. Same tables as the original (<SCHEMA>.<name>_EN / _DE) so existing CDC setups keep working.

Fixes against the original:
  * policies referenced the ORIGINAL customer id while customers got a NEW id from a sequence -> foreign key violations (ORA-02291)
    or policies attached to the wrong customer. Policies now use the id that their customer actually received.
  * rows were inserted one by one with a sequence round trip each; now one NEXTVAL batch and executemany, one transaction.
  * German vs English was guessed per record from field names; it now follows the explicit `locale` of the batch.
  * the schema password was interpolated into DDL unquoted and the table/sequence names came from unchecked settings;
    identifiers are validated in config.py and the password is quoted.
  * python-oracledb thin mode is used (no Instant Client in the image); thick mode is only needed for very old databases.
"""
import re
from typing import Any

import oracledb
import structlog

from ..config import settings
from ..records import parse_date
from .base import WriteResult

log = structlog.get_logger()

TABLE_COLS = {
    "EN": {
        "customers": ["cust_id", "first_name", "last_name", "gender", "date_of_birth", "street_address", "city", "phone_number",
                      "email_address", "marital_status", "occupation", "date_joined", "annual_income", "health_status",
                      "preferred_contact", "governance"],
        "policies": ["contract_id", "cust_id", "policy_type", "policy_start_date", "policy_end_date", "premium_amount",
                     "coverage_amount", "deductible", "policy_status", "claim_count", "last_payment_date", "insurer_name",
                     "payment_frequency", "special_benefits"]},
    "DE": {
        "customers": ["kunden_id", "vorname", "nachname", "geschlecht", "geburtsdatum", "strasse", "stadt", "telefonnummer",
                      "e_mail", "familienstand", "beruf", "beitrittsdatum", "jahreseinkommen", "gesundheitsstatus",
                      "bevorzugter_kontakt", "governance"],
        "policies": ["vertrags_id", "kunden_id", "versicherungsart", "vertragsbeginn", "vertragsende", "praemienbetrag",
                     "versicherungssumme", "selbstbeteiligung", "vertragsstatus", "schadensanzahl", "letzte_zahlung",
                     "versicherer", "zahlungsintervall", "sonderleistungen"]}}
CUSTOMER_KEYS = ["CustID", "FirstName", "LastName", "Gender", "DateOfBirth", "StreetAddress", "City", "PhoneNumber", "EmailAddress",
                 "MaritalStatus", "Occupation", "DateJoined", "AnnualIncome", "HealthStatus", "PreferredContact", "Governance"]
POLICY_KEYS = ["ContractID", "CustID", "PolicyType", "PolicyStartDate", "PolicyEndDate", "PremiumAmount", "CoverageAmount",
               "Deductible", "PolicyStatus", "ClaimCount", "LastPaymentDate", "InsurerName", "PaymentFrequency", "SpecialBenefits"]
DATE_KEYS = {"DateOfBirth", "DateJoined", "PolicyStartDate", "PolicyEndDate", "LastPaymentDate"}
ORA_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]*$")


class OracleSink:
    name = "oracle"

    def __init__(self):
        self.enabled = settings.ORACLE_ENABLED
        self.schema = settings.ORACLE_SCHEMA.upper()
        base_c, base_p = settings.ORACLE_CUSTOMERS_TABLE.upper(), settings.ORACLE_POLICIES_TABLE.upper()
        for ident in (base_c, base_p):
            if not ORA_RE.match(ident):
                raise ValueError(f"unsafe Oracle table name {ident!r}")
        self.tables = {"EN": {"customers": f"{self.schema}.{base_c}_EN", "policies": f"{self.schema}.{base_p}_EN"},
                       "DE": {"customers": f"{self.schema}.{base_c}_DE", "policies": f"{self.schema}.{base_p}_DE"}}
        self.seq = {"EN": {"customers": f"{self.schema}.CUSTOMER_SEQ", "policies": f"{self.schema}.POLICY_SEQ"},
                    "DE": {"customers": f"{self.schema}.KUNDE_SEQ", "policies": f"{self.schema}.VERSICHERUNG_SEQ"}}
        self._verified = False

    def _connect(self):
        return oracledb.connect(user=settings.ORACLE_USERNAME, password=settings.ORACLE_PASSWORD, dsn=settings.ORACLE_CONNECTION_STRING)

    def test_connection(self) -> tuple[bool, str]:
        if not self.enabled:
            return False, "Oracle is not enabled (ORACLE_ENABLED=false)"
        try:
            with self._connect() as conn, conn.cursor() as cur:
                cur.execute("SELECT 1 FROM dual")
                cur.fetchone()
            return True, f"Connected to Oracle at {settings.ORACLE_CONNECTION_STRING} as {settings.ORACLE_USERNAME}"
        except oracledb.DatabaseError as e:
            return False, f"Oracle database error: {e.args[0].message}"
        except Exception as e:
            return False, f"Oracle connection failed: {e}"

    def _exists(self, cur, kind: str, owner: str, name: str) -> bool:
        view, ocol, ncol = ("all_tables", "owner", "table_name") if kind == "table" else ("all_sequences", "sequence_owner", "sequence_name")
        cur.execute(f"SELECT COUNT(*) FROM {view} WHERE {ocol} = :o AND {ncol} = :n", o=owner, n=name)
        return cur.fetchone()[0] > 0

    def ensure_schema(self, conn) -> None:
        cur = conn.cursor()
        try:
            cur.execute("SELECT COUNT(*) FROM all_users WHERE username = :u", u=self.schema)
            if cur.fetchone()[0] == 0 and settings.ORACLE_SCHEMA_PASSWORD:
                pw = settings.ORACLE_SCHEMA_PASSWORD.replace('"', '""')
                cur.execute(f'CREATE USER {self.schema} IDENTIFIED BY "{pw}"')
                cur.execute(f"GRANT CREATE SESSION, CREATE TABLE, CREATE SEQUENCE, CREATE VIEW, UNLIMITED TABLESPACE TO {self.schema}")
        except oracledb.DatabaseError as e:
            if e.args[0].code != 1031:   # ORA-01031 insufficient privileges: assume the schema was prepared by a DBA
                raise
        t, s = self.tables, self.seq
        ddl = {
            t["EN"]["customers"]: f"""CREATE TABLE {t['EN']['customers']} (cust_id NUMBER PRIMARY KEY, first_name VARCHAR2(100), last_name VARCHAR2(100),
                gender VARCHAR2(10), date_of_birth DATE, street_address VARCHAR2(255), city VARCHAR2(100), phone_number VARCHAR2(50),
                email_address VARCHAR2(255), marital_status VARCHAR2(20), occupation VARCHAR2(100), date_joined DATE,
                annual_income NUMBER(12,2), health_status VARCHAR2(50), preferred_contact VARCHAR2(50), governance VARCHAR2(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
            t["DE"]["customers"]: f"""CREATE TABLE {t['DE']['customers']} (kunden_id NUMBER PRIMARY KEY, vorname VARCHAR2(100), nachname VARCHAR2(100),
                geschlecht VARCHAR2(10), geburtsdatum DATE, strasse VARCHAR2(255), stadt VARCHAR2(100), telefonnummer VARCHAR2(50),
                e_mail VARCHAR2(255), familienstand VARCHAR2(20), beruf VARCHAR2(100), beitrittsdatum DATE,
                jahreseinkommen NUMBER(12,2), gesundheitsstatus VARCHAR2(50), bevorzugter_kontakt VARCHAR2(50), governance VARCHAR2(255),
                erstellt_am TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""",
            t["EN"]["policies"]: f"""CREATE TABLE {t['EN']['policies']} (contract_id NUMBER PRIMARY KEY, cust_id NUMBER, policy_type VARCHAR2(50),
                policy_start_date DATE, policy_end_date DATE, premium_amount NUMBER(10,2), coverage_amount NUMBER(12,2),
                deductible NUMBER(10,2), policy_status VARCHAR2(20), claim_count NUMBER, last_payment_date DATE,
                insurer_name VARCHAR2(100), payment_frequency VARCHAR2(50), special_benefits VARCHAR2(255),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT fk_customer_en FOREIGN KEY (cust_id) REFERENCES {t['EN']['customers']}(cust_id))""",
            t["DE"]["policies"]: f"""CREATE TABLE {t['DE']['policies']} (vertrags_id NUMBER PRIMARY KEY, kunden_id NUMBER, versicherungsart VARCHAR2(50),
                vertragsbeginn DATE, vertragsende DATE, praemienbetrag NUMBER(10,2), versicherungssumme NUMBER(12,2),
                selbstbeteiligung NUMBER(10,2), vertragsstatus VARCHAR2(20), schadensanzahl NUMBER, letzte_zahlung DATE,
                versicherer VARCHAR2(100), zahlungsintervall VARCHAR2(50), sonderleistungen VARCHAR2(255),
                erstellt_am TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT fk_kunde_de FOREIGN KEY (kunden_id) REFERENCES {t['DE']['customers']}(kunden_id))""",
        }
        # customers before policies (foreign key)
        for full in (t["EN"]["customers"], t["DE"]["customers"], t["EN"]["policies"], t["DE"]["policies"]):
            owner, name = full.split(".")
            if not self._exists(cur, "table", owner, name):
                cur.execute(ddl[full])
        for lang in ("EN", "DE"):
            for kind in ("customers", "policies"):
                owner, name = self.seq[lang][kind].split(".")
                if not self._exists(cur, "sequence", owner, name):
                    cur.execute(f"CREATE SEQUENCE {self.seq[lang][kind]} START WITH 1 INCREMENT BY 1 CACHE 100")
        conn.commit()

    @staticmethod
    def _row(record: dict, keys: list[str]) -> list[Any]:
        return [parse_date(record.get(k)) if k in DATE_KEYS else (record.get(k) if record.get(k) != "" else None) for k in keys]

    def write(self, customers: list[dict], policies: list[dict], locale: str) -> WriteResult:
        if not self.enabled:
            return WriteResult(self.name, False, message="Oracle is not enabled (ORACLE_ENABLED=false)")
        if not customers:
            return WriteResult(self.name, False, message="No customer data to send")
        lang = "DE" if locale == "de" else "EN"
        try:
            with self._connect() as conn:
                if not self._verified:
                    self.ensure_schema(conn)
                    self._verified = True
                cur = conn.cursor()
                cur.execute(f"SELECT {self.seq[lang]['customers']}.NEXTVAL FROM dual CONNECT BY LEVEL <= :n", n=len(customers))
                cids = [r[0] for r in cur.fetchall()]
                idmap = {c["CustID"]: new for c, new in zip(customers, cids)}
                cols = TABLE_COLS[lang]["customers"]
                cur.executemany(f"INSERT INTO {self.tables[lang]['customers']} ({','.join(cols)}) VALUES ({','.join(f':{i+1}' for i in range(len(cols)))})",
                                [[idmap[c["CustID"]]] + self._row(c, CUSTOMER_KEYS)[1:] for c in customers])
                ok_pol = [p for p in policies if p["CustID"] in idmap]
                if ok_pol:
                    cur.execute(f"SELECT {self.seq[lang]['policies']}.NEXTVAL FROM dual CONNECT BY LEVEL <= :n", n=len(ok_pol))
                    pids = [r[0] for r in cur.fetchall()]
                    pcols = TABLE_COLS[lang]["policies"]
                    rows = []
                    for pid, p in zip(pids, ok_pol):
                        r = self._row(p, POLICY_KEYS)
                        r[0], r[1] = pid, idmap[p["CustID"]]
                        rows.append(r)
                    cur.executemany(f"INSERT INTO {self.tables[lang]['policies']} ({','.join(pcols)}) VALUES ({','.join(f':{i+1}' for i in range(len(pcols)))})", rows)
                conn.commit()
            skipped = len(policies) - len(ok_pol)
            return WriteResult(self.name, skipped == 0, len(customers), len(ok_pol),
                               f"{len(customers)} customers, {len(ok_pol)} policies written to {self.schema} ({lang})",
                               [f"{skipped} policies skipped (customer not in batch)"] if skipped else [])
        except oracledb.DatabaseError as e:
            msg = e.args[0].message
            log.error("oracle_write_failed", error=msg)
            return WriteResult(self.name, False, message=f"Oracle database error: {msg}", errors=[msg])
        except Exception as e:
            log.error("oracle_write_failed", error=str(e))
            return WriteResult(self.name, False, message=f"Oracle write failed: {e}", errors=[str(e)])
