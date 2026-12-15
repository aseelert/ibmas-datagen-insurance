"""Insurance customer and policy generator (ported from the original ibmas-versicherungsdaten, with fixes).

Fixes against the original:
  * age_ranges (normal/anomaly) are honoured; the original accepted them in the API and ignored them.
  * age is exact: a generated age of 40 is 40 today, so the governance checks (SQL and Flink) agree with the generator.
  * e-mail local parts are ASCII only ("Müller" -> "mueller"); the original produced umlauts, which look "malformed".
  * a seedable random generator (tests) and an id_start (streaming, several batches) instead of always 1..N.
"""
import math
import random
import re
import unicodedata
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Callable, Optional

from faker import Faker

TRANSLIT = str.maketrans({"ä": "ae", "ö": "oe", "ü": "ue", "ß": "ss", "Ä": "Ae", "Ö": "Oe", "Ü": "Ue"})


def ascii_slug(text: str) -> str:
    t = unicodedata.normalize("NFKD", text.translate(TRANSLIT)).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9-]", "", t) or "user"


@dataclass
class QualityRules:
    missing_emails: float = 0
    malformed_emails: float = 0
    missing_marital_status: float = 0
    out_of_range_ages: float = 0


@dataclass
class AgeRange:
    min: int
    max: int


@dataclass
class AgeRanges:
    normal: AgeRange = field(default_factory=lambda: AgeRange(18, 90))
    senior: AgeRange = field(default_factory=lambda: AgeRange(65, 90))
    anomaly: AgeRange = field(default_factory=lambda: AgeRange(0, 120))


@dataclass
class GeneratorConfig:
    locale: str = "en_US"
    record_count: int = 100
    quality_rules: QualityRules = field(default_factory=QualityRules)
    age_ranges: AgeRanges = field(default_factory=AgeRanges)
    seed: Optional[int] = None
    id_start: int = 1
    realistic: bool = False          # True: age, marital status, income, premium and claims follow real-world distributions (see REALISM below)


@dataclass
class Customer:
    id: int
    first_name: str
    last_name: str
    gender: str
    birth_date: date
    street_address: str
    city: str
    phone_number: str
    email: Optional[str]
    marital_status: Optional[str]
    occupation: str
    date_joined: date
    annual_income: float
    health_status: str
    preferred_contact: str
    bias: str


@dataclass
class Policy:
    contract_id: int
    customer_id: int
    type: str
    start_date: date
    end_date: date
    premium: float
    coverage_amount: float
    deductible: float
    status: str
    claim_count: int
    last_payment_date: date
    insurer_name: str
    payment_frequency: str
    special_benefits: str


# ---- REALISM: distributions behind realistic=True ---------------------------------------------------------------------------------
# Sources (US Census Bureau, downloaded 11 Dec 2026):
#   AGE_MIX      Population estimates 2024 (nc-est2024-agesex-res), adults by age band.
#   MARITAL      CPS ASEC 2023, table A1 "Marital status of people 15 and over by age" (married = spouse present or absent, divorced incl. separated;
#                the 18-24 row is the 15-24 row of the table).
#   INCOME       CPS ASEC 2026, table PINC-02 "Marital status by total money income in 2025": median personal income by age and marital status.
#   HOUSEHOLD    CPS ASEC 2026, table HINC-02: median household income by age of householder, used only for the shape inside a band.
# Assumptions of this project (not from a source): BUYER weights (who buys insurance), the age rating curve of the premium (ACA style 3:1 from 21 to
# 64), premium base per type, coverage as a multiple of income, claim rates, policy status shares, retired share. Germany uses the same shapes in euro.
AGE_BANDS = [(18, 29), (30, 39), (40, 49), (50, 59), (60, 69), (70, 79), (80, 120)]
AGE_MIX = [20.2, 17.7, 16.0, 15.3, 15.3, 10.5, 5.1]
BUYER = [0.6, 1.0, 1.1, 1.2, 1.2, 0.9, 0.5]
# (single, married, divorced, widowed) in percent, by age band
MARITAL = [(93.7, 5.1, 1.1, 0.1), (55.1, 40.2, 4.3, 0.4), (25.7, 62.2, 11.3, 0.8), (14.0, 64.6, 17.9, 3.3),
           (10.4, 62.8, 18.5, 8.3), (8.4, 62.3, 17.6, 11.7), (4.2, 51.0, 11.5, 33.2)]
# median personal income in dollars: age group -> (single, married, divorced, widowed); 18-24: Census has no divorced/widowed figure, single is used
INCOME = {(18, 24): (21200, 36200, 21200, 21200), (25, 44): (49770, 66960, 53830, 46420), (45, 64): (45160, 65500, 53570, 45710),
          (65, 120): (29390, 37360, 32380, 27170)}
HOUSEHOLD = {18: 60.9, 25: 87.6, 30: 101.1, 35: 110.1, 40: 119.3, 45: 120.1, 50: 120.2, 55: 109.0, 60: 89.3, 65: 71.4, 70: 66.0, 75: 50.9}
INCOME_SIGMA = 0.55
POLICY_BASE = (2600.0, 2000.0, 3200.0)       # annual premium base by policy type (health, critical illness, senior) at age 21
STATUS_SHARE = (70, 8, 14, 8)                 # active, pending, expired, cancelled in percent


def _household(age: int) -> float:
    return HOUSEHOLD[max(k for k in HOUSEHOLD if k <= max(age, 18))]


def _band_index(age: int) -> int:
    for i, (lo, hi) in enumerate(AGE_BANDS):
        if age <= hi:
            return i
    return len(AGE_BANDS) - 1


def age_curve(age: int) -> float:
    """Premium relative to a 21 year old: 3:1 from 21 to 64 (the US federal rating curve is of this shape), flat below, slow rise above."""
    a = max(21, age)
    if a <= 64:
        return 3 ** ((a - 21) / 43)
    return 3.0 * (1 + 0.012 * (a - 64))


LOCALES = {"en_US": "en_US", "de": "de_DE"}

TEXT = {
    "en_US": dict(
        policy_types=["Health Coverage", "Critical Illness", "Senior Health"],
        statuses=["Active", "Pending", "Expired", "Cancelled"],
        frequencies=["Monthly", "Quarterly", "Annually"],
        health=["Excellent", "Good", "Fair", "Poor"],
        contact=["Email", "Phone", "Mail"],
        genders=["Male", "Female"],
        marital=["Single", "Married", "Divorced", "Widowed"],
        occupations=["Software Engineer", "Marketing Manager", "Physician", "Teacher", "Sales Representative",
                     "Business Analyst", "Attorney", "Accountant", "Project Manager", "Retired"],
        benefits={"Health Coverage": ["Wellness Checkup", "Preventative Care", "Dental Coverage"],
                  "Critical Illness": ["Cancer Treatment", "Heart Disease Coverage", "Stroke Recovery"],
                  "Senior Health": ["Home Health Visits", "Prescription Coverage", "Long-term Care"]},
        insurers=["UnitedHealth Group", "Anthem Blue Cross", "Aetna", "Cigna", "Humana", "Blue Shield of California",
                  "Kaiser Permanente", "Molina Healthcare", "Centene", "WellCare Health Plans"]),
    "de": dict(
        policy_types=["Krankenversicherung", "Schwere Krankheiten", "Senioren Gesundheit"],
        statuses=["Aktiv", "Ausstehend", "Abgelaufen", "Gekündigt"],
        frequencies=["Monatlich", "Vierteljährlich", "Jährlich"],
        health=["Ausgezeichnet", "Gut", "Befriedigend", "Schlecht"],
        contact=["E-Mail", "Telefon", "Post"],
        genders=["Männlich", "Weiblich"],
        marital=["Ledig", "Verheiratet", "Geschieden", "Verwitwet"],
        occupations=["Softwareentwickler", "Marketingleiter", "Arzt", "Lehrer", "Vertriebsmitarbeiter",
                     "Wirtschaftsanalytiker", "Rechtsanwalt", "Buchhalter", "Projektleiter", "Rentner"],
        benefits={"Krankenversicherung": ["Vorsorgeuntersuchung", "Präventive Pflege", "Zahnversicherung"],
                  "Schwere Krankheiten": ["Krebstherapie", "Herzerkrankungen", "Schlaganfall-Behandlung"],
                  "Senioren Gesundheit": ["Hausbesuche", "Arzneimittelversorgung", "Langzeitpflege"]},
        insurers=["Deutsche Gesundheit AG", "Allianz Kranken", "Munich Health GmbH", "Vital Versicherung",
                  "MediPlus Deutschland", "Gesund & Sicher AG", "BavariaHealth AG", "Deutsche Vorsorge",
                  "Krankenversicherung Plus", "Gesundheit Direct"]),
}

# German job titles for women (the list above holds the masculine form). The English list has no gender forms.
FEMALE_OCCUPATIONS_DE = {"Softwareentwickler": "Softwareentwicklerin", "Marketingleiter": "Marketingleiterin", "Arzt": "Ärztin",
                         "Lehrer": "Lehrerin", "Vertriebsmitarbeiter": "Vertriebsmitarbeiterin",
                         "Wirtschaftsanalytiker": "Wirtschaftsanalytikerin", "Rechtsanwalt": "Rechtsanwältin",
                         "Buchhalter": "Buchhalterin", "Projektleiter": "Projektleiterin", "Rentner": "Rentnerin"}


class InsuranceDataGenerator:
    def __init__(self, config: GeneratorConfig):
        if config.locale not in LOCALES:
            raise ValueError(f"unsupported locale {config.locale!r}")
        self.config = config
        self.rnd = random.Random(config.seed)
        self.faker = Faker(LOCALES[config.locale])
        if config.seed is not None:
            self.faker.seed_instance(config.seed)
        self.t = TEXT[config.locale]
        self.today = date.today()

    # ---- helpers -------------------------------------------------------------------------------------------------
    def _pct(self, value: float) -> bool:
        return self.rnd.random() < value / 100

    def _birth_date_for_age(self, age: int) -> date:
        """A date of birth whose exact age today is `age` (calendar years)."""
        month, day = self.rnd.randint(1, 12), self.rnd.randint(1, 28)
        year = self.today.year - age - (1 if (month, day) > (self.today.month, self.today.day) else 0)
        return date(year, month, day)

    def _anomaly_age(self) -> int:
        n, a = self.config.age_ranges.normal, self.config.age_ranges.anomaly
        low = list(range(a.min, min(n.min, a.max + 1)))      # younger than normal
        high = list(range(max(n.max + 1, a.min), a.max + 1))  # older than normal
        pool = low + high
        if pool:
            return self.rnd.choice(pool)
        # the anomaly range lies inside the normal one (for example normal 0..120): nothing is out of range, so take the nearest ages outside it
        return self.rnd.choice([n.min - 1, n.max + 1] if n.min > 0 else [n.max + 1])

    def _phone(self) -> str:
        if self.config.locale == "de":
            return f"+49-{self.rnd.randint(150, 180)}-{self.rnd.randint(1000000, 9999999)}"
        return f"({self.rnd.randint(200, 999)}) {self.rnd.randint(200, 999)}-{self.rnd.randint(1000, 9999)}"

    def _occupation(self, male: bool, age: int = 40) -> str:
        pool = self.t["occupations"]
        if age < 60:                                   # nobody is retired at 25
            pool = [o for o in pool if o not in ("Retired", "Rentner")]
        job = self.rnd.choice(pool)
        return job if male or self.config.locale != "de" else FEMALE_OCCUPATIONS_DE.get(job, job)

    @staticmethod
    def _adult_from(birth: date, age: int) -> date:
        """A customer joins as an adult (18th birthday at the earliest); an anomaly age below 18 joins at birth."""
        return min(date(birth.year + 18, birth.month, birth.day), date.today()) if age >= 18 else birth

    def _street(self) -> str:
        if self.config.locale == "de":                  # faker's de_DE house numbers go up to 9999; real ones rarely pass 150
            return f"{self.faker.street_name()} {self.rnd.randint(1, 150)}"
        return self.faker.street_address().replace("\n", ", ")

    def _email(self, first: str, last: str) -> tuple[Optional[str], Optional[str]]:
        q = self.config.quality_rules
        if self._pct(q.missing_emails):
            return None, "missingmail"
        # German customers get German domains (faker's de_DE mixes .com/.net in); English ones keep faker's.
        domain = (ascii_slug(self.faker.domain_word()) + ".de") if self.config.locale == "de" else self.faker.domain_name()
        email = f"{ascii_slug(first)}.{ascii_slug(last)}@{domain}"
        if self._pct(q.malformed_emails):
            local, domain = email.split("@")
            return f"{local}@{domain.split('.')[0]}", "wrongmail"   # drop the top-level domain
        return email, None


    # ---- realistic model -----------------------------------------------------------------------------------------
    def _real_age(self) -> int:
        n = self.config.age_ranges.normal
        bands = [(max(lo, n.min), min(hi, n.max), m * b) for (lo, hi), m, b in zip(AGE_BANDS, AGE_MIX, BUYER) if max(lo, n.min) <= min(hi, n.max)]
        if not bands:
            return self.rnd.randint(n.min, n.max)
        lo, hi, _ = self.rnd.choices(bands, weights=[w for *_, w in bands])[0]
        return self.rnd.randint(lo, hi)

    def _real_marital(self, age: int) -> str:
        values = self.t["marital"]                      # single, married, divorced, widowed in both locales
        return self.rnd.choices(values, weights=MARITAL[_band_index(age)])[0]

    def _real_income(self, age: int, marital: Optional[str]) -> float:
        col = self.t["marital"].index(marital) if marital in self.t["marital"] else 1
        for (lo, hi), med in INCOME.items():
            if lo <= max(age, 18) <= hi:
                base = med[col]
                inside = [a for a in range(max(lo, 18), min(hi, 90) + 1)]
                shape = _household(age) / (sum(_household(a) for a in inside) / len(inside))
                return round(min(max(self.rnd.lognormvariate(math.log(base * shape), INCOME_SIGMA), 12000.0), 600000.0), 2)
        return round(self.rnd.uniform(40000, 150000), 2)

    def _real_health(self, age: int) -> str:
        good = max(0.05, 0.55 - 0.006 * max(age - 25, 0))        # share Excellent/Good falls with age
        worse = 1 - good
        w = (good * 0.45, good * 0.55, worse * 0.65, worse * 0.35)
        return self.rnd.choices(self.t["health"], weights=w)[0]

    def _poisson(self, lam: float) -> int:
        limit, k, p = math.exp(-lam), 0, 1.0
        while True:
            p *= self.rnd.random()
            if p <= limit:
                return k
            k += 1

    # ---- records -------------------------------------------------------------------------------------------------
    def generate_customer(self, cust_id: int) -> Customer:
        f, q, n = self.faker, self.config.quality_rules, self.config.age_ranges.normal
        issues: list[str] = []
        gender = self.rnd.choice(self.t["genders"])          # "Male"/"Female" in English, "Männlich"/"Weiblich" in German
        male = gender == self.t["genders"][0]
        first = f.first_name_male() if male else f.first_name_female()
        last = f.last_name_male() if male else f.last_name_female()

        email, email_issue = self._email(first, last)
        if email_issue:
            issues.append(email_issue)

        real = self.config.realistic
        age = self._real_age() if real else self.rnd.randint(n.min, n.max)
        true_marital = self._real_marital(age) if real else self.rnd.choice(self.t["marital"])
        marital = None if self._pct(q.missing_marital_status) else true_marital
        if marital is None:
            issues.append("missingmarital")
        if self._pct(q.out_of_range_ages):
            age = self._anomaly_age()
            issues.append("outofrangeage")

        birth = self._birth_date_for_age(age)
        return Customer(
            id=cust_id, first_name=first, last_name=last, gender=gender, birth_date=birth,
            street_address=self._street(), city=f.city(), phone_number=self._phone(),
            email=email, marital_status=marital, occupation=self._occupation(male, age),
            date_joined=f.date_between(start_date=max(self._adult_from(birth, age), self.today - timedelta(days=5 * 365)), end_date="today"), annual_income=self._real_income(age, true_marital) if real else round(self.rnd.uniform(40000, 150000), 2),
            health_status=self._real_health(age) if real else self.rnd.choice(self.t["health"]), preferred_contact=self.rnd.choice(self.t["contact"]),
            bias=",".join(issues))

    def generate_policy(self, contract_id: int, customer_id: int, joined: Optional[date] = None, customer: Optional[Customer] = None) -> Policy:
        """`joined`: the customer's join date; a policy never starts before its customer joined."""
        ptype = self.rnd.choice(self.t["policy_types"])
        low = max(joined, self.today - timedelta(days=5 * 365)) if joined else "-5y"
        start = self.faker.date_between(start_date=low, end_date="today")
        real = self.config.realistic and customer is not None
        status = self.rnd.choices(self.t["statuses"], weights=STATUS_SHARE)[0] if real else self.rnd.choice(self.t["statuses"])
        end = start + timedelta(days=365 * 5)
        if status == self.t["statuses"][2]:             # "Expired" must have ended already
            days = (self.today - start).days
            if days > 0:
                end = start + timedelta(days=self.rnd.randint(1, days))
            else:
                status = self.t["statuses"][0]
        premium = round(self.rnd.uniform(300, 700), 2)
        coverage = round(self.rnd.uniform(50000, 500000), 2)
        deductible = round(self.rnd.uniform(1000, 2500), 2)
        claims = self.rnd.randint(0, 5)
        if real:
            age = max(18, (self.today - customer.birth_date).days // 365)
            health_factor = {0: 0.9, 1: 1.0, 2: 1.15, 3: 1.35}[self.t["health"].index(customer.health_status)]
            type_base = POLICY_BASE[self.t["policy_types"].index(ptype)]
            premium = round(type_base * age_curve(age) * health_factor * self.rnd.lognormvariate(0, 0.12), 2)
            coverage = round(min(max(customer.annual_income * self.rnd.uniform(2.0, 6.0), 25000.0), 1500000.0), -3)
            deductible = float(self.rnd.choices((500, 1000, 1500, 2500, 5000), weights=(15, 35, 20, 20, 10))[0])
            claims = min(self._poisson(0.35 + 0.012 * max(age - 20, 0) + 0.25 * self.t["health"].index(customer.health_status)), 9)
        return Policy(
            contract_id=contract_id, customer_id=customer_id, type=ptype, start_date=start,
            end_date=end, premium=premium,
            coverage_amount=coverage, deductible=deductible,
            status=status, claim_count=claims,
            last_payment_date=self.faker.date_between(start_date=start, end_date="today"),
            insurer_name=self.rnd.choice(self.t["insurers"]), payment_frequency=self.rnd.choice(self.t["frequencies"]),
            special_benefits=self.rnd.choice(self.t["benefits"][ptype]))

    def generate_data(self, callback: Optional[Callable[[float], None]] = None) -> tuple[list[Customer], list[Policy]]:
        """One policy per customer, contract id = customer id (as before), numbering starts at config.id_start."""
        customers, policies = [], []
        total, step = self.config.record_count, max(1, self.config.record_count // 50)
        for i in range(total):
            cid = self.config.id_start + i
            customers.append(self.generate_customer(cid))
            policies.append(self.generate_policy(cid, cid, customers[-1].date_joined, customers[-1]))
            if callback and ((i + 1) % step == 0 or i + 1 == total):
                callback((i + 1) / total * 100)
        return customers, policies
