"""Analyst consensus as a provider serves it on one day (docs/estimates.md).

The provider adapters return these and the estimates store keeps them as
snapshots: one row per run of days a consensus stood at the same values.
A period is dated by the provider's own period end, placed on the
company's fiscal calendar only when read (phase 2).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Literal, Optional

#: What an estimate is of.
EPS: Literal["eps"] = "eps"
REVENUE: Literal["revenue"] = "revenue"
EPS_GROWTH_LONG_TERM: Literal["eps_growth_long_term"] = "eps_growth_long_term"
Metric = Literal["eps", "revenue", "eps_growth_long_term"]
METRICS: tuple[str, ...] = (EPS, REVENUE, EPS_GROWTH_LONG_TERM)
#: Metrics whose figure is per share: put on today's count at a split.
PER_SHARE = frozenset({EPS})

#: The span an estimate covers: a fiscal quarter, a fiscal year, or the
#: years ahead (a long-term growth rate, which has no period end).
QUARTER: Literal["quarter"] = "quarter"
YEAR: Literal["year"] = "year"
LONG_TERM: Literal["long_term"] = "long_term"
Period = Literal["quarter", "year", "long_term"]
PERIODS: tuple[str, ...] = (QUARTER, YEAR, LONG_TERM)

#: How a stored row was observed: the live response, the provider's own
#: record of an earlier day's mean (Yahoo's EPS trend), its per-quarter
#: history, an archived copy of its page.
PROVIDER: Literal["provider"] = "provider"
TREND: Literal["trend"] = "trend"
HISTORY: Literal["history"] = "history"
ARCHIVE: Literal["archive"] = "archive"
Origin = Literal["provider", "trend", "history", "archive"]
ORIGINS: tuple[str, ...] = (PROVIDER, TREND, HISTORY, ARCHIVE)


@dataclass(frozen=True)
class Estimate:
    """One metric's consensus for one period."""

    metric: Metric
    period: Period
    #: The provider's period end (a month end at Yahoo); None for a
    #: long-term rate.
    period_end: Optional[date]
    mean: Decimal
    low: Optional[Decimal] = None
    high: Optional[Decimal] = None
    analysts: Optional[int] = None
    #: The provider's figure for the same period a year earlier: an actual
    #: where it was reported, else its own estimate.
    year_ago: Optional[Decimal] = None
    currency: Optional[str] = None

    @property
    def group(self) -> tuple[str, str, Optional[date]]:
        """The key a snapshot is kept under."""
        return (self.metric, self.period, self.period_end)


@dataclass(frozen=True)
class TrendPoint:
    """A period's mean as it stood on an earlier day, as the provider
    remembers it (Yahoo's 7, 30, 60 and 90 days ago)."""

    metric: Metric
    period: Period
    period_end: Optional[date]
    day: date
    mean: Decimal
    currency: Optional[str] = None

    @property
    def group(self) -> tuple[str, str, Optional[date]]:
        return (self.metric, self.period, self.period_end)


@dataclass(frozen=True)
class Actual:
    """A reported period as the provider records it: its figure, on the
    street's basis, and the consensus it was set against."""

    metric: Metric
    period_end: date
    reported_on: Optional[date]
    actual: Optional[Decimal]
    estimate: Optional[Decimal]
    currency: Optional[str] = None


@dataclass(frozen=True)
class Consensus:
    """Everything one response gives for one listing."""

    symbol: str
    #: The day the response stands for: the date in New York when it was
    #: read.
    as_of: date
    estimates: tuple[Estimate, ...]
    trend: tuple[TrendPoint, ...]
    actuals: tuple[Actual, ...]
    next_earnings: Optional[date]
    next_earnings_estimated: Optional[bool]
    #: The response as received, canonical JSON, kept in the blob store.
    payload: bytes
    #: Where it came from, without a session token.
    url: str


# --- The snapshot store -------------------------------------------------
#
# A snapshot row is a group (``metric, period, period_end``) and its values
# in the order of :data:`SNAPSHOT_VALUES`; an actual's group is ``metric,
# period_end`` and its values :data:`ACTUAL_VALUES`. The merge rules
# (``filings.market.estimates.snapshots``) and the store
# (``filings.db.estimates``) both read rows in this shape.

SNAPSHOT_VALUES = ("mean", "low", "high", "analysts", "year_ago", "currency")
ACTUAL_VALUES = ("reported_on", "actual", "estimate", "currency")

#: What a stored payload is: a live quoteSummary response (later phases add
#: the quarterly history and archived pages).
QUOTE_SUMMARY = "quote_summary"


@dataclass(frozen=True)
class StoredRow:
    """A stored snapshot or actual of one listing and source."""

    id: int
    origin: str
    group: tuple
    as_of: date
    seen_through: date
    values: tuple


@dataclass(frozen=True)
class NewRow:
    """A snapshot or actual to insert."""

    origin: str
    group: tuple
    as_of: date
    seen_through: date
    values: tuple


@dataclass
class RowChanges:
    """What one observation writes to one table."""

    inserted: list[NewRow] = field(default_factory=list)
    #: Stored rows whose ``seen_through`` moves: id and the new day.
    extended: list[tuple[int, date]] = field(default_factory=list)
    #: Stored rows first seen that day whose values change: id and values.
    replaced: list[tuple[int, tuple]] = field(default_factory=list)

    def __bool__(self) -> bool:
        return bool(self.inserted or self.extended or self.replaced)

    @property
    def rows(self) -> int:
        """Rows inserted or given new values: what a reader sees change."""
        return len(self.inserted) + len(self.replaced)


@dataclass(frozen=True)
class Payload:
    """A response as kept in the blob store: gzipped canonical JSON."""

    kind: str
    observed_on: date
    url: str
    sha256: str


def snapshot_values(estimate: Estimate) -> tuple:
    """An estimate's values, in :data:`SNAPSHOT_VALUES` order."""
    return (
        estimate.mean,
        estimate.low,
        estimate.high,
        estimate.analysts,
        estimate.year_ago,
        estimate.currency,
    )


def trend_values(point: TrendPoint) -> tuple:
    """A trend point's values: a mean and its currency, nothing else known."""
    return (point.mean, None, None, None, None, point.currency)


def actual_values(actual: Actual) -> tuple:
    """An actual's values, in :data:`ACTUAL_VALUES` order."""
    return (actual.reported_on, actual.actual, actual.estimate, actual.currency)
