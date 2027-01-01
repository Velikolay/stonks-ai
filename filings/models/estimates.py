"""Analyst consensus as a provider serves it on one day (docs/estimates.md).

The provider adapters return these and the estimates store keeps them as
snapshots: one row per run of days a consensus stood at the same values.
A period is dated by the provider's own period end, placed on the
company's fiscal calendar only when read (phase 2).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timezone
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
#: history, an archived copy of its page, the EPS trend that copy
#: printed, the mean 7, 30, 60 and 90 days before it, and an archived copy
#: of another site's page (stockanalysis.com, MarketWatch, Barron's), read
#: only where no figure of the provider's is known (docs/estimates.md,
#: section 10): its own figures, and the figures it printed for a month and
#: three months before it.
PROVIDER: Literal["provider"] = "provider"
TREND: Literal["trend"] = "trend"
HISTORY: Literal["history"] = "history"
ARCHIVE: Literal["archive"] = "archive"
ARCHIVE_TREND: Literal["archive_trend"] = "archive_trend"
OTHER_SITE: Literal["other_site"] = "other_site"
Origin = Literal[
    "provider", "trend", "history", "archive", "archive_trend", "other_site"
]
ORIGINS: tuple[str, ...] = (
    PROVIDER,
    TREND,
    HISTORY,
    ARCHIVE,
    ARCHIVE_TREND,
    OTHER_SITE,
)
#: A figure an agent read from a public page (``config.manual_estimates``):
#: placed beside the stored ones, never stored in ``raw``.
MANUAL: Literal["manual"] = "manual"

#: A snapshot is read for a day up to this many days after the last day it
#: was seen; after that the period has no consensus that day
#: (docs/estimates.md, section 9): the API's consensus as known on a day,
#: and the forward bases the daily ratios divide by.
STALE_DAYS = 120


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
class Report:
    """A reported quarter as the provider's record keeps it: dated by the
    day it was reported, its figures on the share count of the day the
    record was read (Yahoo's quarterly record, docs/estimates.md section
    10)."""

    metric: Metric
    reported_on: date
    actual: Optional[Decimal]
    estimate: Optional[Decimal]
    currency: Optional[str] = None


@dataclass(frozen=True)
class Record:
    """The provider's record of every quarter it reported, as read on one
    day."""

    symbol: str
    as_of: date
    reports: tuple[Report, ...]
    payload: bytes
    url: str


_ARCHIVE_WEB = "https://web.archive.org/web/"


@dataclass(frozen=True)
class Capture:
    """A copy of the provider's page an archive holds: its 14-digit UTC
    timestamp and the address it was made of."""

    timestamp: str
    original: str

    @property
    def taken(self) -> datetime:
        """When the copy was made."""
        return datetime.strptime(self.timestamp[:14], "%Y%m%d%H%M%S").replace(
            tzinfo=timezone.utc
        )

    @property
    def url(self) -> str:
        """The copy as it was received, without the archive's own markup."""
        return f"https://web.archive.org/web/{self.timestamp}id_/{self.original}"

    @property
    def link(self) -> str:
        """The copy as a reader opens it."""
        return f"https://web.archive.org/web/{self.timestamp}/{self.original}"

    @classmethod
    def from_link(cls, link: Optional[str]) -> Optional["Capture"]:
        """The copy a :attr:`link` or :attr:`url` names, or None where the
        address is not the archive's."""
        if not link or not link.startswith(_ARCHIVE_WEB):
            return None
        timestamp, _, original = link[len(_ARCHIVE_WEB) :].partition("/")
        timestamp = timestamp.removesuffix("id_")
        if len(timestamp) < 14 or not timestamp[:14].isdigit() or not original:
            return None
        return cls(timestamp, original)


@dataclass(frozen=True)
class ArchivedPage:
    """What one archived copy of the page says: the consensus as it stood
    on the copy's day, each estimate with the text it was read from where
    the page printed it as a table."""

    capture: Capture
    #: The copy's day where the US markets are.
    as_of: date
    #: Which of the page's layouts it was read as (see the archive adapter).
    layout: str
    estimates: tuple[Estimate, ...]
    quotes: tuple[tuple[tuple, str], ...]
    #: What the parser read, kept in the blob store: the quoteSummary JSON
    #: the page carried, or its text.
    payload: bytes
    #: The page's EPS trend: each period's mean 7, 30, 60 and 90 days
    #: before the copy, each with the text it was read from ("" for the
    #: JSON layouts).
    recalled: tuple[tuple[TrendPoint, str], ...] = ()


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
#: A report's group is ``metric, reported_on``.
REPORT_VALUES = ("actual", "estimate", "currency")

#: What a stored payload is: a live quoteSummary response, the quarterly
#: record, an archived page as read, and an archived page that gave no
#: consensus (its text kept for a parser that reads it later).
QUOTE_SUMMARY = "quote_summary"
HISTORY_PAYLOAD = "history"
ARCHIVE_PAYLOAD = "archive"
ARCHIVE_UNREAD = "archive_unread"
PAYLOAD_KINDS: tuple[str, ...] = (
    QUOTE_SUMMARY,
    HISTORY_PAYLOAD,
    ARCHIVE_PAYLOAD,
    ARCHIVE_UNREAD,
)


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
    #: An archived snapshot's page and the text read from it.
    source_url: Optional[str] = None
    quote: Optional[str] = None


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


def report_values(report: Report) -> tuple:
    """A report's values, in :data:`REPORT_VALUES` order."""
    return (report.actual, report.estimate, report.currency)
