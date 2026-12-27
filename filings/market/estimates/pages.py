"""Reading a consensus from public pages, for the agent tier
(docs/estimates.md, section 11). Pure rules; ``make estimates-pages``
fetches the pages and the ``source-consensus-estimates`` skill decides
what of them goes into a company's ``manual-estimates.csv``.

The provider serves two fiscal years. Of the free pages measured in
December 2026, two print more (``references/sources.md`` of the skill):

- **WallStreetZen**'s forecast page prints EPS for three fiscal years in
  sentences that name them ("analysts forecast that AAPL's EPS will be
  $10.73 for 2028, with the lowest EPS forecast at $8.19, ..."; "In 2029,
  AAPL's EPS is forecast to hit $11.88 (min: $8.37, max: $14.04)") and
  revenue for three in boxes it numbers, not names ("Avg 3 year Forecast
  $609.4B"). Its revenue sentences print figures thousands of times too
  large and are not read.
- **Finviz**'s quote page prints the EPS consensus of the next quarter and
  the next fiscal year and a five-year EPS growth rate ("EPS next 5Y
  8.56%").

A page is no provider: it names its years its own way (WallStreetZen
labels a calendar-year company's boxes a year late, Broadcom's EPS a year
early just after its year end), and its consensus is its own panel's. So
a page's figure is placed by the provider's consensus of the same day
(:func:`place_wallstreetzen`, :func:`place_finviz`): its figures for the
provider's two fiscal years, the anchors, must each be within
:data:`TOLERANCE` of the provider's, else nothing of that metric is read.
A year past the provider's two is a far year, the agent tier's figure.
"""

from __future__ import annotations

import html
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Iterable, Optional, Sequence

from filings.models.estimates import EPS, EPS_GROWTH_LONG_TERM, REVENUE

WALLSTREETZEN = "wallstreetzen"
FINVIZ = "finviz"
SITES = (WALLSTREETZEN, FINVIZ)
#: The currency a ``$`` on these pages is in.
DOLLAR = "USD"

#: How far a page's figure for one of the provider's fiscal years may sit
#: from the provider's, as a fraction: farther, the page stands on another
#: basis, fiscal year or currency. Measured on WallStreetZen against Yahoo
#: (2026-12-27): EPS 1.9% apart at the median, 34 of 37 years within 5%,
#: and the misses a year label shifted (Broadcom, 35%) or one panel's
#: outlier (Tesla's 2027, 5.6%); revenue, its boxes on the provider's
#: years, within 3% for 16 of 19 companies.
TOLERANCE = {EPS: Decimal("0.05"), REVENUE: Decimal("0.03")}
#: The year labels a page may be off by: a year either way.
SHIFTS = (0, 1, -1)

#: What a placed figure is to the agent tier.
ANCHOR = "anchor"
FAR = "far"
RATE = "rate"

_SCALE = {"K": Decimal(10) ** 3, "M": Decimal(10) ** 6, "B": Decimal(10) ** 9}
_SCALE["T"] = Decimal(10) ** 12
_MONEY = r"(-?\$-?[\d.,]+)"
_WSZ_EPS_YEAR = re.compile(
    r"On average, analysts forecast that [A-Z.]+'s EPS will be "
    + _MONEY
    + r" for (\d{4}), with the lowest EPS forecast at "
    + _MONEY
    + r", and the highest EPS forecast at "
    + _MONEY
    + r"\."
)
_WSZ_EPS_IN_YEAR = re.compile(
    r"In (\d{4}), [A-Z.]+'s EPS is forecast to hit "
    + _MONEY
    + r" \(min: "
    + _MONEY
    + r", max: "
    + _MONEY
    + r"\)\."
)
_WSZ_REVENUE = re.compile(
    r"What is [A-Z.]+ ?'s revenue in the next 3 years based on estimates "
    r"from \d+ analyst ?s ?\? "
    r"Avg 1 year Forecast \$([\d.,]+)([KMBT]) [-+][\d.,]+% "
    r"Avg 2 year Forecast \$([\d.,]+)([KMBT]) [-+][\d.,]+% "
    r"Avg 3 year Forecast \$([\d.,]+)([KMBT]) [-+][\d.,]+%"
)
_FINVIZ_FIGURE = re.compile(r"\b(EPS next Q|EPS next Y) (-?[\d.,]+)(?= )")
_FINVIZ_RATE = re.compile(r"\bEPS next 5Y (-?[\d.,]+)%")


def wallstreetzen_url(ticker: str, exchange: str) -> str:
    """WallStreetZen's forecast page of a US listing."""
    return (
        f"https://www.wallstreetzen.com/stocks/us/{exchange.lower()}/"
        f"{ticker.lower()}/stock-forecast"
    )


def finviz_url(ticker: str) -> str:
    """Finviz's quote page."""
    return f"https://finviz.com/quote.ashx?t={ticker.upper()}"


def page_text(document: str) -> str:
    """A page's visible text on one line: scripts, styles and tags out,
    entities read, runs of space one space."""
    stripped = re.sub(
        r"<script.*?</script>|<style.*?</style>", " ", document, flags=re.S
    )
    text = html.unescape(re.sub(r"<[^>]+>", " ", stripped))
    return re.sub(r"\s+", " ", text).strip()


def _amount(printed: str) -> Decimal:
    """``$10.73``, ``-$0.12``, ``$1,234.5`` or a sentence's ``$10.75.``."""
    digits = printed.replace("$", "").replace(",", "").rstrip(".")
    try:
        return Decimal(digits)
    except InvalidOperation as e:
        raise ValueError(f"no amount in {printed!r}") from e


@dataclass(frozen=True)
class Printed:
    """One figure as a page prints it."""

    site: str
    metric: str
    mean: Decimal
    quote: str
    #: The fiscal year the page names, where it names one.
    year: Optional[int] = None
    #: The place of a box the page numbers instead (1 for the first year
    #: the provider has not reported), or of Finviz's ``next Q`` (1) and
    #: ``next Y`` (2: the year after the current).
    order: Optional[int] = None
    low: Optional[Decimal] = None
    high: Optional[Decimal] = None
    currency: Optional[str] = DOLLAR


def read_wallstreetzen(text: str) -> list[Printed]:
    """The EPS years and revenue boxes of WallStreetZen's forecast page."""
    found: list[Printed] = []
    for m in _WSZ_EPS_YEAR.finditer(text):
        found.append(
            Printed(
                WALLSTREETZEN,
                EPS,
                _amount(m.group(1)),
                m.group(0),
                year=int(m.group(2)),
                low=_amount(m.group(3)),
                high=_amount(m.group(4)),
            )
        )
    for m in _WSZ_EPS_IN_YEAR.finditer(text):
        found.append(
            Printed(
                WALLSTREETZEN,
                EPS,
                _amount(m.group(2)),
                m.group(0),
                year=int(m.group(1)),
                low=_amount(m.group(3)),
                high=_amount(m.group(4)),
            )
        )
    revenue = _WSZ_REVENUE.search(text)
    if revenue:
        for order in (1, 2, 3):
            value, scale = revenue.group(2 * order - 1), revenue.group(2 * order)
            found.append(
                Printed(
                    WALLSTREETZEN,
                    REVENUE,
                    _amount(value) * _SCALE[scale],
                    revenue.group(0),
                    order=order,
                )
            )
    return found


def read_finviz(text: str) -> list[Printed]:
    """Finviz's next quarter and next year EPS, and its five-year rate."""
    found: list[Printed] = []
    seen: set[str] = set()
    for m in _FINVIZ_FIGURE.finditer(text):
        label = m.group(1)
        if label in seen:
            continue
        seen.add(label)
        found.append(
            Printed(
                FINVIZ,
                EPS,
                _amount(m.group(2)),
                m.group(0),
                order=1 if label.endswith("Q") else 2,
            )
        )
    rate = _FINVIZ_RATE.search(text)
    if rate:
        found.append(
            Printed(
                FINVIZ,
                EPS_GROWTH_LONG_TERM,
                _amount(rate.group(1)) / 100,
                rate.group(0),
                currency=None,
            )
        )
    return found


@dataclass(frozen=True)
class Consensus:
    """The provider's consensus of one period on the day a page is read."""

    metric: str
    fiscal_year: int
    #: 1-4, or 0 for the year.
    fiscal_quarter: int
    mean: Decimal
    currency: Optional[str]


@dataclass(frozen=True)
class Placed:
    """A printed figure on the company's fiscal period."""

    printed: Printed
    role: str
    fiscal_year: Optional[int]
    fiscal_quarter: Optional[int]
    #: The provider's figure for the period, for an anchor.
    provider: Optional[Decimal] = None

    @property
    def off(self) -> Optional[float]:
        """How far the page is from the provider, as a fraction."""
        if self.provider is None or self.provider == 0:
            return None
        return float(self.printed.mean / self.provider - 1)


def _off(printed: Printed, provider: Consensus) -> Optional[Decimal]:
    """How far apart in ratio, or None where the two cannot be compared
    (another currency, a zero, opposite signs)."""
    if printed.currency != provider.currency or provider.mean == 0:
        return None
    if (printed.mean > 0) != (provider.mean > 0):
        return None
    return abs(printed.mean / provider.mean - 1)


def _other_currency(
    prints: Sequence[Printed], provider: Sequence[Consensus]
) -> Optional[str]:
    """Why a page cannot be set against the provider's figures, where
    the two are in different currencies (ASML's EPS: euros at the
    provider, dollars a share of the ADR at Finviz)."""
    mine = {p.currency for p in prints if p.currency}
    theirs = {c.currency for c in provider if c.currency}
    if mine and theirs and mine != theirs:
        return (
            f"the page prints {', '.join(sorted(mine))}, the provider "
            f"{', '.join(sorted(theirs))}"
        )
    return None


def _years(provider: Iterable[Consensus], metric: str) -> list[Consensus]:
    """The provider's fiscal years of ``metric``, earliest first."""
    return sorted(
        (c for c in provider if c.metric == metric and c.fiscal_quarter == 0),
        key=lambda c: c.fiscal_year,
    )


def _place_years(
    prints: Sequence[Printed], provider: Sequence[Consensus], metric: str
) -> tuple[list[Placed], Optional[str]]:
    """One metric's printed years on fiscal years: the shift of the
    page's labels (a numbered box's label is the provider's years in order)
    that puts its figures within :data:`TOLERANCE` of the provider's two
    years, the nearest where two shifts do."""
    mine = [p for p in prints if p.metric == metric]
    if not mine:
        return [], None
    years = _years(provider, metric)
    if len(years) < 2:
        return [], f"{metric}: the provider names {len(years)} fiscal year, not two"
    first, second = years[0], years[1]
    other = _other_currency(mine, (first, second))
    if other:
        return [], f"{metric}: {other}; nothing of it is read"
    # A numbered box is labelled as the provider's years in order; the
    # shift finds the boxes that open on a year already reported
    # (Microsoft's and Visa's, whose first box is the year just closed).
    by_label = {
        p.year if p.year is not None else first.fiscal_year + (p.order or 0) - 1: p
        for p in mine
    }
    tolerance = TOLERANCE[metric]
    best: Optional[tuple[Decimal, int]] = None
    shown = []
    for shift in SHIFTS:
        offs = []
        for anchor in (first, second):
            printed = by_label.get(anchor.fiscal_year + shift)
            off = _off(printed, anchor) if printed is not None else None
            offs.append(off)
        if None in offs:
            continue
        worst = max(o for o in offs if o is not None)
        shown.append(f"shift {shift:+d}: {float(worst):.1%}")
        if worst <= tolerance and (best is None or worst < best[0]):
            best = (worst, shift)
    if best is None:
        tried = "; ".join(shown) or "no figure for both years"
        return [], (
            f"{metric}: the page's figures for fiscal {first.fiscal_year} and "
            f"{second.fiscal_year} are not within {float(tolerance):.0%} of the "
            f"provider's ({tried}); nothing of it is read"
        )
    shift = best[1]
    placed = []
    for label, printed in sorted(by_label.items()):
        fiscal_year = label - shift
        if fiscal_year in (first.fiscal_year, second.fiscal_year):
            anchor = first if fiscal_year == first.fiscal_year else second
            placed.append(Placed(printed, ANCHOR, fiscal_year, 0, anchor.mean))
        elif fiscal_year > second.fiscal_year:
            placed.append(Placed(printed, FAR, fiscal_year, 0))
    return placed, None


def place_wallstreetzen(
    prints: Sequence[Printed], provider: Sequence[Consensus]
) -> tuple[list[Placed], list[str]]:
    """WallStreetZen's EPS and revenue on fiscal years, with why a metric
    was not read."""
    placed: list[Placed] = []
    problems: list[str] = []
    for metric in (EPS, REVENUE):
        rows, problem = _place_years(prints, provider, metric)
        placed += rows
        if problem:
            problems.append(f"{WALLSTREETZEN} {problem}")
    if not prints:
        problems.append(f"{WALLSTREETZEN}: the page prints no forecast")
    return placed, problems


def quarter_after(quarter: tuple[int, int]) -> tuple[int, int]:
    """The fiscal quarter after ``quarter``."""
    year, number = quarter
    return (year + 1, 1) if number >= 4 else (year, number + 1)


def place_finviz(
    prints: Sequence[Printed],
    provider: Sequence[Consensus],
    next_quarter: Optional[tuple[int, int]] = None,
) -> tuple[list[Placed], list[str]]:
    """Finviz's next quarter and year on the provider's, and its five-year
    rate where every figure set against the provider's agrees with it.

    The next year is the provider's second year not reported. The next
    quarter is ``next_quarter``, the quarter after the latest one
    reported, where it is known, else the provider's first quarter. Where
    the provider has no figure for that quarter (Yahoo names Costco's
    third quarter after its first was reported, and none for the second),
    the quarter is set against nothing, and the rate rests on the year."""
    quarters = sorted(
        (c for c in provider if c.metric == EPS and c.fiscal_quarter != 0),
        key=lambda c: (c.fiscal_year, c.fiscal_quarter),
    )
    years = _years(provider, EPS)
    if next_quarter is None:
        first = quarters[0] if quarters else None
    else:
        first = next(
            (q for q in quarters if (q.fiscal_year, q.fiscal_quarter) == next_quarter),
            None,
        )
    targets = {1: first}
    targets[2] = years[1] if len(years) > 1 else None
    placed: list[Placed] = []
    problems: list[str] = []
    unmatched = 0
    for printed in (p for p in prints if p.metric == EPS):
        target = targets.get(printed.order or 0)
        label = printed.quote.rsplit(" ", 1)[0]
        if target is None and printed.order == 1 and next_quarter is not None:
            unmatched += 1
            problems.append(
                f"{FINVIZ}: {label} is fiscal {next_quarter[0]} Q{next_quarter[1]}, "
                "which the provider has no figure for; not compared, not recorded"
            )
            continue
        if target is None:
            problems.append(f"{FINVIZ}: the provider has no period for {label}")
            continue
        other = _other_currency([printed], [target])
        if other:
            problems.append(f"{FINVIZ}: {label}: {other}")
            continue
        off = _off(printed, target)
        if off is None or off > TOLERANCE[EPS]:
            problems.append(
                f"{FINVIZ}: {label} {printed.mean} is not within "
                f"{float(TOLERANCE[EPS]):.0%} of the provider's "
                f"{target.mean} for fiscal {target.fiscal_year}"
                + (f" Q{target.fiscal_quarter}" if target.fiscal_quarter else "")
            )
            continue
        placed.append(
            Placed(
                printed, ANCHOR, target.fiscal_year, target.fiscal_quarter, target.mean
            )
        )
    rate = next((p for p in prints if p.metric == EPS_GROWTH_LONG_TERM), None)
    compared = sum(1 for p in prints if p.metric == EPS) - unmatched
    if rate is not None:
        if placed and len(placed) == compared:
            placed.append(Placed(rate, RATE, None, None))
        else:
            problems.append(
                f"{FINVIZ}: {rate.quote} is not read, since its EPS figures "
                "do not all agree with the provider's"
            )
    if not prints:
        problems.append(f"{FINVIZ}: the page prints no estimate")
    return placed, problems
