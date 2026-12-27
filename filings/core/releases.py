"""The earnings release that reports a fiscal quarter (docs/ratios.md,
section 6, gap 11, and decision 10).

One rule for every reader of it: the price charts' earnings markers, the
day the IR documents of a quarter came out, the fiscal period a stock
split is placed in, and the day a quarter's figures take effect in the
ratios.

A quarter's release is the first EDGAR 8-K or 6-K document after the
quarter's end, within :data:`RELEASE_DAYS` and no later than the end of
the quarter after it, whose own tables print a three-month figure of the
quarter on a revenue, income or per-share row: a column dated on the
quarter's end (a fourth quarter of 16 or 17 weeks reads as four months,
Costco's) or labelled with it ("Q3 FY27", read as "Q3 2027"). Item 2.02
does not set a results release apart, so the first 8-K alone was often
another one: Tesla's deliveries releases, three to five weeks before its
letters; Walmart's and Costco's monthly sales; preliminary releases
(Apple's of January 2, 2019, AMD's of October 6, 2022).

Where no document prints the quarter so (letters set as images, prose
releases, tables the parser does not date), the release is the first
document that prints nothing of the quarter at all, which passes over a
deliveries release (it prints the quarter's units, not its revenue), else
the first document, as before.
"""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Collection, Mapping, Optional, Sequence

#: A release reports the quarter that ended at most this many days before.
RELEASE_DAYS = 100
#: A results row: the lines whose three-month figure a results release
#: prints and an operating report (deliveries, monthly sales) does not.
RESULTS_ROWS = (
    "(revenue|net sales|sales|net income|net earnings|net loss|per share"
    "|operating income)"
)
#: A cell of a results row counts in these units: an amount, or a figure the
#: parser read with no unit (Visa's 2019-2021 releases set each row's label
#: and figures in one cell).
AMOUNT_UNITS = ("currency", "per_share", "unknown")
#: A cell's fiscal label as the parser writes it: "Q3 2027".
QUARTER_LABEL = "^Q[1-4] [0-9]{4}$"
#: A column dated within this many days of the quarter's end is the
#: quarter's: a 52/53-week calendar ends a quarter on a weekday.
DATE_DAYS = 7


@dataclass(frozen=True)
class QuarterPrint:
    """A column of a quarter an 8-K or 6-K document's tables print: its date
    and months, or its fiscal label, and whether a results row has an
    amount in it."""

    period_end: Optional[date]
    months: Optional[int]
    label: Optional[str]
    results: bool

    def of(self, end: date, label: str, fourth: bool) -> bool:
        """Whether the column is the quarter that ends on ``end``, labelled
        ``label``: three months to its end (four for a fourth quarter), or
        its label."""
        if self.label is not None and self.label == label:
            return True
        return (
            self.period_end is not None
            and abs((self.period_end - end).days) <= DATE_DAYS
            and (self.months == 3 or (fourth and self.months == 4))
        )


def quarter_label(fiscal_year: int, fiscal_quarter: int) -> str:
    """The fiscal label the parser gives a quarter's column."""
    return f"Q{fiscal_quarter} {fiscal_year}"


def release_of(
    end: date,
    fiscal_year: int,
    fiscal_quarter: int,
    days: Sequence[date],
    prints: Mapping[date, Collection[QuarterPrint]],
    last: Optional[date] = None,
) -> Optional[date]:
    """The day of the quarter's release among ``days`` (sorted: the days
    the company's EDGAR 8-K and 6-K documents came out), by the columns
    their tables print (``prints``, by day): the first after ``end``,
    within :data:`RELEASE_DAYS` and on or before ``last`` (the next
    quarter's end), that prints the quarter on a results row; else the
    first that prints nothing of it; else the first."""
    i = bisect_right(days, end)
    candidates = []
    for day in days[i:]:
        if day > end + timedelta(days=RELEASE_DAYS) or (
            last is not None and day > last
        ):
            break
        candidates.append(day)
    if not candidates:
        return None
    label = quarter_label(fiscal_year, fiscal_quarter)
    fourth = fiscal_quarter == 4
    quiet = None
    for day in candidates:
        own = [p for p in prints.get(day, ()) if p.of(end, label, fourth)]
        if any(p.results for p in own):
            return day
        if not own and quiet is None:
            quiet = day
    return quiet or candidates[0]


def prints_sql(company: str) -> str:
    """The columns of a quarter the company's EDGAR 8-K and 6-K documents
    print, one row per day and column, with ``company`` the placeholder of
    the company's id (``:company_id``, ``$1``)."""
    units = ", ".join(f"'{u}'" for u in AMOUNT_UNITS)
    return (
        "SELECT DISTINCT d.published_date, c.period_end, c.period_months, "
        f"c.fiscal_label, (c.unit IN ({units}) "
        f"AND c.row_label ~* '{RESULTS_ROWS}') AS results "
        "FROM docs.source_documents d "
        "JOIN docs.document_cells c ON c.document_id = d.id "
        f"WHERE d.company_id = {company} AND c.company_id = {company} "
        "AND d.source = 'edgar' "
        "AND (d.form_type LIKE '8-K%' OR d.form_type LIKE '6-K%') "
        "AND c.column_kind <> 'forecast' "
        f"AND (c.period_months IN (3, 4) OR c.fiscal_label ~ '{QUARTER_LABEL}')"
    )


def by_day(
    rows: Collection[tuple[date, Optional[date], Optional[int], Optional[str], bool]],
) -> dict[date, frozenset[QuarterPrint]]:
    """``prints_sql``'s rows as :func:`release_of` reads them."""
    found: dict[date, set[QuarterPrint]] = {}
    for day, period_end, months, label, results in rows:
        found.setdefault(day, set()).add(
            QuarterPrint(period_end, months, label, bool(results))
        )
    return {day: frozenset(p) for day, p in found.items()}
