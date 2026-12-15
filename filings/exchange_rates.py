"""Foreign-currency rates for statement period ends, in units per one US dollar.

A rate series is the stored ``core.usd_exchange_rates`` rows of one currency;
this module converts amounts by it. Downloading the rates is the market-data
source's (``filings.market``).
"""

from bisect import bisect_right
from datetime import date
from decimal import Decimal
from typing import List, Optional, Sequence, Tuple

# A period end on a weekend or holiday takes a rate from this many days before.
LOOKBACK_DAYS = 14

RateRow = Tuple[str, date, Decimal]


def rate_on_or_before(
    series: Sequence[tuple[date, Decimal]], period_end: date
) -> Optional[Decimal]:
    """Return the latest rate on or before ``period_end``.

    Args:
        series: Rates for one currency, sorted by date.
        period_end: Date of the amount.

    Returns:
        Foreign-currency units per one US dollar, or None when every rate is
        later than the date.
    """
    dates = [item[0] for item in series]
    index = bisect_right(dates, period_end) - 1
    if index < 0:
        return None
    return series[index][1]


def convert_series(
    period_values: Sequence[tuple[date, float]],
    series: Sequence[tuple[date, Decimal]],
) -> Optional[List[float]]:
    """Divide each amount by the rate on or before its date.

    Args:
        period_values: Date and amount, in the caller's order.
        series: Rates for one currency, sorted by date.

    Returns:
        Converted amounts, or None when any date has no positive rate. A
        partial result would mix currencies inside one series.
    """
    converted: List[float] = []
    for period_end, value in period_values:
        rate = rate_on_or_before(series, period_end)
        if rate is None or rate == 0:
            return None
        converted.append(float(Decimal(str(value)) / rate))
    return converted
