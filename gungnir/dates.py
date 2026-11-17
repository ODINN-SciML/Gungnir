"""Date helpers for the data products Gungnir reads (dates as decimal years)."""

import calendar
from datetime import datetime


def decimal_year(date):
    """Date as a decimal year, e.g. 16 February 2000 -> 2000.126."""
    start = datetime(date.year, 1, 1)
    length = datetime(date.year + 1, 1, 1) - start
    return date.year + (date - start) / length


def rgi_date_to_decimal_year(value):
    """RGI date `YYYYMMDD` as a decimal year, or `None` if the year is unknown.

    The RGI writes the date as text (`"20030799"`), with 99 for an unknown day or month
    (`20030799` is July 2003, with no day), and a negative number or 9999 for an unknown
    year. An unknown day is the 15th and an unknown month is July, so that the error is small.
    A missing value (`None`, NaN, empty text) gives `None`.
    """
    try:
        value = int(value)
    except (TypeError, ValueError):
        return None
    if value < 0:
        return None
    year, month, day = value // 10000, (value // 100) % 100, value % 100
    if year < 1800 or year > 2100:
        return None
    month = 7 if month < 1 or month > 12 else month
    # At most the last day of the month
    day = 15 if day < 1 or day > 31 else min(day, calendar.monthrange(year, month)[1])
    return decimal_year(datetime(year, month, day, 12))
