"""One definition of "age out of range", used by every page, the repair and the round summaries.

The age is the age today (the same as the Flink statements, which use TIMESTAMPDIFF(YEAR, dob, CURRENT_DATE)): a customer who was
17 when the row was written and is 18 today is clean. A missing date of birth is not judged.
"""
from __future__ import annotations

from datetime import date

AGE_MIN, AGE_MAX = 18, 90


def age_on(born: date, today: date | None = None) -> int:
    """Full years between the birth date and today."""
    t = today or date.today()
    return t.year - born.year - ((t.month, t.day) < (born.month, born.day))


def age_out_of_range(born: date, today: date | None = None) -> bool:
    return not AGE_MIN <= age_on(born, today) <= AGE_MAX


def age_sql(column: str = "date_of_birth") -> str:
    """SQL (PostgreSQL) for the age today of a date-of-birth column. Static text: never built from a request."""
    return f"date_part('year', age(current_date, {column}))"


def out_of_range_sql(column: str = "date_of_birth") -> str:
    """SQL condition: the date of birth is set and the age today is outside 18..90."""
    return f"({column} IS NOT NULL AND {age_sql(column)} NOT BETWEEN {AGE_MIN} AND {AGE_MAX})"
