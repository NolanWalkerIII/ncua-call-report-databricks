# Databricks notebook source
# Pure validation helpers loaded with %run before any task accesses storage.
import re
from datetime import date

_MIN_QUARTER = "1994-03"
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}", re.ASCII)
_QUARTER = re.compile(r"[0-9]{4}-(?:03|06|09|12)", re.ASCII)
_QUARTER_END_DAYS = {3: 31, 6: 30, 9: 30, 12: 31}


def uc_name(label: str, value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"{label} must be a simple Unity Catalog name (letters, digits, underscores)")
    return value


def parse_bool(label: str, value: str) -> bool:
    value = value.strip().lower()
    if value not in {"true", "false"}:
        raise ValueError(f"{label} must be true or false")
    return value == "true"


def parse_quarter(label: str, value: str) -> str:
    if not _QUARTER.fullmatch(value) or value < _MIN_QUARTER:
        raise ValueError(f"{label} must be a quarter in YYYY-MM format, from 1994-03 onward")
    return value


def parse_force_periods(value: str) -> str | set[str]:
    value = value.strip()
    if not value:
        return set()
    if value.lower() == "all":
        return "all"
    return {parse_quarter("force_periods", period.strip()) for period in value.split(",")}


def quarter_end_date(period: str) -> date:
    parse_quarter("period", period)
    year, month = map(int, period.split("-"))
    return date(year, month, _QUARTER_END_DAYS[month])


def last_completed_quarter(today: date) -> str:
    year = today.year
    for month, day in reversed(tuple(_QUARTER_END_DAYS.items())):
        if date(year, month, day) < today:
            return f"{year}-{month:02d}"
    return f"{year - 1}-12"


def quarter_periods(start: str, end: str, latest: str) -> list[str]:
    start = parse_quarter("start_period", start)
    end = parse_quarter("end_period", end)
    latest = parse_quarter("latest period", latest)
    if not start <= end <= latest:
        raise ValueError("Require start_period <= end_period <= the last completed quarter")
    year, month = map(int, start.split("-"))
    periods = []
    while (period := f"{year}-{month:02d}") <= end:
        periods.append(period)
        month += 3
        if month > 12:
            year, month = year + 1, 3
    return periods
