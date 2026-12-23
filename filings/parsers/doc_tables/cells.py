"""One grid to numeric cells.

The grid is split into header rows and body rows. A header row prints text
or years over the value columns; a body row prints numbers. Header rows
above the first body row are the table's header; a later run of header rows
that names a period ("Six Months Ended") starts a new header for the rows
below it. Each column's header is every header row's text over it, joined
" | ", read by :mod:`.headers`.

Body rows without numbers are section rows ("Operating expenses:"); the row
path is the stack of sections above a row, nested by indent where the
source shows indents. Each value cell then gets a unit, currency and scale
from, in order, the cell itself, its row label and section, its column
header, and the table's header, title and the text just above it.
"""

from __future__ import annotations

import itertools
import re
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal
from typing import Optional, Sequence, cast

from . import Grid, TableCell
from .headers import (
    Period,
    column_kind,
    has_period_words,
    is_span_alone,
    months_of,
    read_period,
    yoy_period,
)
from .values import (
    SUPERSCRIPT_MARK,
    Parsed,
    currency_in,
    is_year,
    normalize,
    parse_value,
    split_footnote,
)

_SCALE_WORDS = {
    "billion": Decimal(1_000_000_000),
    "million": Decimal(1_000_000),
    "thousand": Decimal(1_000),
}
_CUR = r"(?:us\$|nt\$|hk\$|\$|€|£|¥|usd|eur|twd|ntd|rmb|dollars)"


def _scale_pattern(word: str, short: str, bare: str) -> str:
    """A scale word or abbreviation. A bare abbreviation in parentheses
    counts only in capitals ("(B)", "(MM)"): "(b)" is a footnote mark, and
    "30,000 (b)" in a 2006 Google reconciliation read as billions. The
    singular counts before a currency ("Expressed in Million New Taiwan
    Dollars", TSMC's 2005-2006 statements)."""
    return (
        rf"\bin\s+{word}s\b"
        rf"|\bin\s+{word}\s+(?:of\s+)?(?:new\s+taiwan\s+|u\.?\s?s\.?\s+)?{_CUR}"
        rf"|\(\s*{_CUR}?\s*(?:in\s+)?{word}s?\b"
        rf"|{_CUR}\s*(?:in\s+)?{word}s?\b"
        rf"|\b{word}s\s+of\s+{_CUR}"
        rf"|\(\s*{_CUR}\s*{short}\s*\)"
        rf"|\(\s*(?-i:{bare})\s*\)"
        rf"|\(\s*in\s+{short}\s*\)"
    )


_SCALES = [
    (
        re.compile(_scale_pattern("billion", r"(?:b|bn)", r"(?:B|BN|Bn)"), re.I),
        Decimal(1_000_000_000),
    ),
    (
        re.compile(_scale_pattern("million", r"(?:m|mm|mn)", r"(?:M|MM|MN|Mn)"), re.I),
        Decimal(1_000_000),
    ),
    (
        re.compile(
            # "(000’s)" with a curly apostrophe too (Costco's cardholders).
            _scale_pattern("thousand", r"(?:k|000['’]?s?)", r"(?:K|000['’]?[sS]?)")
            + r"|\b000['’]?s\b|\$\s*000s?\b",
            re.I,
        ),
        Decimal(1_000),
    ),
]
_MAY_SCALE = re.compile(r"\(|000|billion|million|thousand", re.I)
_EXCEPT_IN = re.compile(
    r"([a-z][a-z'-]*)\s+(?:are\s+|is\s+)?(?:in|reported\s+in)\s+(thousands|millions|billions)",
    re.I,
)

_PER_SHARE = re.compile(
    r"\bper\s+(?:diluted\s+|basic\s+|common\s+|ordinary\s+|class\s+\w\s+)*"
    r"(?:share|ads|adr)s?\b|\beps\b|\bearnings\s+per\b|\bdividends?\s+(?:declared\s+)?per\b"
    r"|\bper\s+(?:diluted|basic)\b|\bloss\s+per\b|\bincome\s+per\b",
    re.I,
)
_SHARE_COUNT = re.compile(
    r"\bshares\b|\bshare\s+count\b|\bweighted[\s-]+average\b", re.I
)
#: Share counts whose label also says "per share" ("Shares used in per share
#: computation"), so they are checked before per-share amounts.
_SHARES_USED = re.compile(
    r"\bshares\s+(?:used|outstanding|issued)\b"
    r"|\bweighted[\s-]+average\s+(?:number\s+of\s+)?(?:[\w-]+\s+){0,3}shares\b"
    r"|\bnumber\s+of\s+shares\b|\bshare\s+count\b",
    re.I,
)
_PER_UNIT = re.compile(
    r"\b(?:average\s+)?revenues?\s+per\b|\barpu\b|\barpp\b|\barm\b|\barpap\b"
    r"|\bper\s+(?:paid\s+|paying\s+|average\s+|active\s+)?(?:member|membership|user|subscriber|customer"
    r"|account|unit|trip|order|vehicle|delivery)s?\b",
    re.I,
)
_COUNT = re.compile(
    r"\b(?:members?|memberships?|subscribers?|subscriptions?|users?|customers?"
    r"|dau|mau|daus|maus|daps?|maps?|mapcs?|dap|trips|deliveries|units|stores"
    r"|warehouses|clubs|employees|headcount|accounts|households|orders|riders"
    r"|drivers|couriers|vehicles|locations|cardholders|cards|transactions"
    r"|products|net\s+(?:membership\s+)?additions|shares)\b",
    re.I,
)
_MONEY_WORDS = re.compile(
    r"\b(?:revenues?|income|sales|expenses?|costs?|profit|cash|fees?|spend"
    r"|bookings|ebitda|earnings|loss|losses|payments?|volume|value|assets?"
    r"|liabilit\w+|debt|capital|price|receivables?|payables?|accrued|deferred"
    r"|taxes|tax|interest|investments?|securities|inventor(?:y|ies)|goodwill"
    r"|equity|lease|leases|par\s+value|dividends?|proceeds|purchases?|deposits?"
    r"|collateral|repurchases?|fair\s+value)\b",
    re.I,
)
#: Share amounts in money: "Common stock, $0.01 par value", "Repurchase of
#: shares".
_SHARE_MONEY = re.compile(
    r"\bpar\s+value\b|\bfair\s+value\b|\brepurchases?\b|\bproceeds\b"
    r"|\bpurchases?\b|\bdividends?\b|\bissuance\b|\bstock\s+\$",
    re.I,
)
_PERCENT_LABEL = re.compile(
    r"margin$|%$|\(%\)|\bas\s+a\s+(?:%|percent(?:age)?)\s+of\b|\bpercent(?:age)?\s+of\b"
    r"|% of\b|\bmargin\s*\(",
    re.I,
)
_RATIO_LABEL = re.compile(r"\bratio\b|\bcoverage\b|\(x\)", re.I)
_TOTAL = re.compile(r"^total\b", re.I)
#: A row that says it counts single units, whatever the table's scale.
_UNITS_LABEL = re.compile(r"\((?:in\s+)?(?:units|number|#|actual)\)", re.I)
#: Words a period label may hold besides its dates and fiscal tokens.
_PERIOD_WORDS = (
    r"\b(?:jan|feb|mar|apr|may|jun|jul|aug|sept?|oct|nov|dec)[a-z]*\.?"
    r"|\b(?:three|six|nine|twelve|months?|weeks?|ended|ending|quarter|year|fiscal"
    r"|first|second|third|fourth|as\s+of|at|full)\b"
)


@dataclass
class _Row:
    index: int
    label: str
    footnote: Optional[str]
    level: int
    texts: dict[int, str]
    parsed: dict[int, Parsed]
    kind: str = "body"  # body, header, section, empty, title
    # A header only because it renames the header's last row (``_renames``).
    renames: bool = False


@dataclass(frozen=True)
class _Column:
    header: str
    kind: str
    period: Period
    scale: Optional[Decimal]
    currency: Optional[str]
    percent: bool
    # A change column that names the later of two years it compares, or
    # sits between them: the period its percentages grow to (``_change_to_year``).
    # Only a percent cell is a year's change; a dollar change beside it stays
    # a change.
    yoy_percent: Optional[Period] = None


#: A value column no header row reaches.
_NO_COLUMN = _Column("", "other", Period(), None, None, False)


_BLOCK_HEADING = re.compile(r"^[A-Za-z][A-Za-z&/'’ ()-]*$")


#: A row naming the basis of the sections under it.
_QUALIFIER = re.compile(
    r"^(?:excluding|including)\b|\b(?:constant|neutral) currency\b|\bcurrency[- ]neutral\b",
    re.I,
)


def _is_block_heading(label: str) -> bool:
    """A short name that can head a block: no sentence, number or note."""
    return (
        bool(_BLOCK_HEADING.match(label))
        and len(label.split()) <= 5
        and scale_in(label) is None
    )


def _totals(label: str, heading: str) -> bool:
    """Whether ``label`` totals the block ``heading`` names: "Total assets"
    under "Assets", "TOTAL REVENUE" under "Revenue"."""
    words = re.sub(r"[^a-z ]", "", label.lower()).split()
    named = re.sub(r"[^a-z ]", "", heading.lower()).split()
    return words[:1] == ["total"] and words[1 : 1 + len(named)] == named


#: Lines two sections must both print to be blocks of one table.
_BLOCK_LINES = 3

_TRAILING_PAREN = re.compile(r"(\s*\([^()]*\))+$")


def _line_key(label: str) -> str:
    """A line's label as blocks compare it: without case or a trailing
    parenthetical, since one block's "Total noninterest income (loss)" is
    another's "Total noninterest income"."""
    return _TRAILING_PAREN.sub("", label).casefold()


def _labels_repeated_under_siblings(rows: list[_Row]) -> set[tuple[int, str]]:
    """The (section row, label) pairs where another section at the same
    indent prints the label too.

    A "Total ..." row at its section's indent usually totals the section
    ("Total revenue" under "Revenue") and closes it. A table of blocks, one
    per segment, prints the same lines under each heading at the heading's
    own indent ("Lending", then "Total interest income", "Total net
    revenue", "Contribution profit"; then "Financial Services" and the same
    rows): there a total is the block's own line, and its heading stays
    over the rows after it. A section is such a block where another at its
    indent prints at least ``_BLOCK_LINES`` of its lines, indented
    subtotals included, and its lines at its indent that any other block
    prints there count, so a statement's "Total"
    under "Revenue" and again under "Expenses" still closes each, and so
    does a "Total revenue" printed once more under a geographic split.
    Labels compare by ``_line_key``.
    """
    heading: dict[int, int] = {}  # indent -> row index of its section
    labels: dict[int, set[str]] = {}  # lines at the section's own indent
    lines: dict[int, set[str]] = {}  # every line under it, subtotals too
    for i, row in enumerate(rows):
        if row.kind == "section":
            for level in [lv for lv in heading if lv >= row.level]:
                del heading[level]
            heading[row.level] = i
            labels[i] = set()
            lines[i] = set()
        elif row.kind == "body" and row.label:
            for level in [lv for lv in heading if lv > row.level]:
                del heading[level]
            if row.level in heading:
                labels[heading[row.level]].add(_line_key(row.label))
            if heading:
                lines[heading[max(heading)]].add(_line_key(row.label))

    def siblings(i: int) -> list[int]:
        name = rows[i].label.casefold()
        return [
            j
            for j in labels
            if j != i
            and rows[j].level == rows[i].level
            and rows[j].label.casefold() != name
        ]

    blocks = {
        i
        for i in labels
        if any(len(lines[i] & lines[j]) >= _BLOCK_LINES for j in siblings(i))
    }
    out: set[tuple[int, str]] = set()
    for i in blocks:
        for j in siblings(i):
            if j in blocks:
                out.update((i, label) for label in labels[i] & labels[j])
    return out


def grid_cells(grid: Grid) -> list[TableCell]:
    """The numeric cells of one grid, in row then column order."""
    width = max((len(r) for r in grid.rows), default=0)
    if width < 2:
        return []
    texts = [[normalize(c) for c in r] + [""] * (width - len(r)) for r in grid.rows]
    parsed = [
        [_parse(grid, i, j, texts[i][j]) for j in range(width)]
        for i in range(len(texts))
    ]
    first = _first_value_column(texts, parsed)
    _span_over_values(texts, parsed, first, width)
    indents = (
        list(grid.indents) if len(grid.indents) == len(texts) else [0] * len(texts)
    )
    rows = [_row(i, texts[i], parsed[i], first, indents[i]) for i in range(len(texts))]
    _classify(rows)

    header_text = " ".join(
        " ".join([r.label] + list(dict.fromkeys(r.texts.values())))
        for r in rows
        if r.kind in {"header", "title"}
    )
    # A label-only row above the first figures can state the scale too:
    # "(Amounts in thousands EUR except per share data)" under ASML's dates.
    lead = list(itertools.takewhile(lambda r: r.kind != "body", rows))
    lead_text = " ".join(r.label for r in lead if _is_scale_row(r, leading=True))
    header_text = " ".join([header_text, lead_text]).strip()
    table_text = " ".join([header_text, grid.context, grid.title])
    table_scale = (
        scale_in(header_text) or scale_in(grid.context) or scale_in(grid.title)
    )
    exceptions = _except_scales(table_text)
    table_currency = (
        currency_in(header_text)
        or currency_in(grid.context)
        or next(
            (
                p.currency
                for r in rows
                if r.kind == "body"
                for p in r.parsed.values()
                if p.currency
            ),
            None,
        )
    )
    skip = _footnote_cells(rows)
    title = _with_corner(grid.title, rows)
    day = ended_on(f"{grid.title} {grid.context}")
    months = title_span(f"{grid.title} {grid.context}") if day else None
    # The day a header that names its span ends on, where nothing else
    # dates it: the document's.
    span_day = grid.document_day
    led = None if day else lead_in(grid.context)
    if led is not None:
        if led[1] in (3, 6, 9):
            # Bare years under "for the six months ended June 30:" are the
            # six months (S&P Global's 10-Q cash flow tables).
            day, months = led
        else:
            # "for the periods ended June 30:" over "Three Months | 2024";
            # bare years under "for the years ended December 31:" keep the
            # fiscal year they name.
            span_day = led[0]
    span_title = grid.title or ""
    if not _SPAN.search(span_title):
        # A span alone in the table's first rows names no table
        # (``html._inner_title``) and stands for its title here.
        span_title = _leading_span(texts)
    if (
        not day
        and grid.document_day
        and len(_SPAN.findall(span_title)) == 1
        and not _MONTH.search(span_title)
    ):
        # A title that names a span and no day, "(unaudited) Three Months"
        # (S&P Global's revenue by type, 2026): the day the document's
        # other tables end on.
        day = grid.document_day
        months = months_of(span_title)
    quarterly = bool(_QUARTERLY_TITLE.search(grid.title or ""))
    title_months = _title_months(grid.title)
    title_year = _title_fiscal_year(grid.title)
    # A span line above the header heads no column where another column
    # names a span of its own (ASML's ``_under_span_words`` reads it so).
    lead_months = None if title_months is not None else _lead_span_months(rows)
    own_period = _table_period(grid, rows)

    out: list[TableCell] = []
    block: list[_Row] = []
    columns: dict[int, _Column] = _lead_columns(grid.context, first, width)
    in_header = False
    # [label, level, saw_deeper_child, row index, heads_the_table]
    sections: list[list] = []
    repeated = _labels_repeated_under_siblings(rows)
    row_years = _year_rows(rows)
    years = frozenset(row_years.values())
    # Whether a row of figures came before: only the table's first row can
    # head it (``_is_block_heading``).
    figures_seen = False
    # The labels the header rows so far print in the label column.
    header_labels: set[str] = set()
    # The last line a change-only row ("Y/Y % Growth") qualifies.
    previous_line = ""
    # A label-only line naming a span and its day ("Nine Months Ended
    # October 31,") over a header of bare years: Walmart's reconciliations
    # stack the quarter's and the year to date's blocks in one table.
    span_line = ""
    # Whether a header row comes before the next row of figures: only then
    # does a span line or a name under it head the next block's columns.
    header_ahead = [False] * len(rows)
    ahead = False
    for i in range(len(rows) - 1, -1, -1):
        kind = rows[i].kind
        if kind == "header":
            ahead = True
        elif kind not in {"empty", "title", "section"}:
            ahead = False
        header_ahead[i] = ahead
    span_words = ""
    # The rows the columns were read from, periods kept from a header above
    # included, and those of the header before the current one, whose
    # periods a header repeated in the body may leave out.
    heading: list[_Row] = []
    above: list[_Row] = []
    for i, row in enumerate(rows):
        if row.kind == "header":
            if not in_header:
                renamed = (
                    block[:-1]
                    if block
                    and row.renames
                    and not span_line
                    and _renames(row, set(block[-1].texts.values()))
                    else []
                )
                if heading:
                    above = heading
                block = renamed
                if span_words and not span_line and not block and _distinct_years(row):
                    # A span on a line of its own over bare years, its day
                    # left to the title or the document: "(unaudited) Nine
                    # Months" over "2026 | 2025" (S&P Global's free cash
                    # flow, 2026).
                    span_line = span_words
            if (
                figures_seen
                and _words(row.label) in header_labels
                and _names_rows(row.label)
            ):
                # A header that repeats an earlier header's label starts the
                # table again, and its rows' paths afresh: Mastercard's 2007
                # operating performance table prints "All MasterCard Credit,
                # Charge and Debit Programs" beside the measures over each
                # year's block, and the second year's regions read under the
                # first block's last section, "MasterCard Debit Programs".
                sections = []
            if _words(row.label):
                header_labels.add(_words(row.label))
            block.append(row)
            in_header = True
            columns = _columns(
                block,
                width,
                first,
                grid.numbers is not None,
                day,
                span_line,
                span_words=span_words,
                months=months,
                document_day=span_day,
                document_months=(
                    None if months or led is not None else grid.document_months
                ),
                title_year=title_year,
            )
            columns, heading = _with_periods_above(
                columns,
                block,
                above,
                width,
                first,
                grid.numbers is not None,
                day,
                months=months,
                document_day=span_day,
                document_months=(
                    None if months or led is not None else grid.document_months
                ),
            )
            if quarterly:
                columns = _quarters(columns)
            elif title_months is not None:
                columns = _quarters(columns, title_months)
            elif lead_months is not None and not any(
                _SPAN_WORDS.search(c.header) for c in columns.values()
            ):
                columns = _quarters(columns, lead_months)
            columns = _on_own_period(columns, own_period, _block_rows(rows, i))
            continue
        if (
            in_header
            and row.kind == "title"
            and not row.texts
            and row.label
            and row.label == block[-1].label
            and i + 1 < len(rows)
            and rows[i + 1].kind == "header"
        ):
            # A label cell spanning the header rows repeats on the spacer
            # between them, which does not end the header: Visa's fiscal 2021
            # summaries print "(in millions ...)" beside "Three Months Ended
            # June 30, 2021 | YoY Change", on a spacer, and beside "GAAP |
            # Non-GAAP".
            continue
        if (
            in_header
            and row.kind == "title"
            and not row.texts
            and _DAY_ALONE.fullmatch(row.label or "")
            and i + 1 < len(rows)
            and rows[i + 1].kind == "header"
            and any(months_of(t) for t in block[-1].texts.values())
        ):
            # A day alone in the label cell between a span and its years is
            # the header's middle row: Alphabet's 10-Q Executive Overview
            # prints "Three Months Ended" over the two years, "March 31," in
            # the label column and "2022 | 2023" below, whose years had read
            # as fiscal years (parser 45).
            block.append(replace(row, texts={k: row.label for k in block[-1].texts}))
            continue
        if in_header:
            span_line = ""
        in_header = False
        if not header_ahead[i]:
            # Rows of figures follow with no header: the span line heads no
            # block, and the sections under it are the rows' own.
            span_line = ""
        # A span printed over two lines, its words above its day ("Three
        # Months Ended" over "April 30,": Walmart's first-quarter fiscal 2026
        # release, whose years sit beside the scale line), is one span line.
        joined = f"{span_words} {row.label}" if span_words and row.label else ""
        span_words = ""
        if (
            joined
            and row.kind in {"title", "section"}
            and header_ahead[i]
            and is_span_line(joined)
        ):
            span_line = joined
            sections = []
            continue
        if (
            row.kind in {"title", "section"}
            and header_ahead[i]
            and _SPAN.search(row.label or "")
            and not _MONTH.search(row.label or "")
            and len(row.label) <= 40
        ):
            span_words = row.label
        if row.kind in {"empty", "title"} or (
            row.kind == "section" and is_span_line(row.label) and header_ahead[i]
        ):
            if is_span_line(row.label):
                span_line = row.label
                sections = []
            elif row.kind == "title" and span_line and row.label:
                span_line = f"{span_line} | {row.label}"
            continue
        if _is_scale_row(row, leading=any(row is r for r in lead)):
            continue  # the table's scale, not a section
        if row.kind == "section" and span_line and not in_header:
            # A name between the span line and its years heads the block's
            # columns with it: "Nine Months Ended October 31," | "Consolidated".
            span_line = f"{span_line} | {row.label}"
            continue
        if row.kind == "section":
            # The table's first row, a short name, right above another
            # section at its indent heads the table: "Revenue" over
            # "Segments" over the segments' rows, then "Operating Income /
            # (Loss)" over "Segments" again (Microsoft's fiscal 2005
            # releases), and "Assets" over "Current assets", then
            # "Non-current assets". It stays over every later section at its
            # indent until the row that totals it ("Total assets"), or a
            # section another section follows at that indent ("Liabilities
            # and equity" over "Current liabilities"), which closes it and
            # heads nothing. Rows at its own indent are in none of them.
            if (
                not figures_seen
                and len(sections) == 1
                and sections[0][3] == i - 1
                and sections[0][1] == row.level
                and _is_block_heading(sections[0][0])
                and row.label != sections[0][0]
            ):
                sections[0][4] = True
            else:
                opens_block = (
                    i + 1 < len(rows)
                    and rows[i + 1].kind == "section"
                    and rows[i + 1].level == row.level
                )
                while sections and sections[-1][1] >= row.level:
                    if sections[-1][4] and sections[-1][1] == row.level:
                        if not opens_block:
                            break
                    sections.pop()
            if sections and sections[-1][1] < row.level:
                sections[-1][2] = True
            level: float = row.level
            if (
                sections
                and sections[-1][1] < row.level
                and _QUALIFIER.match(row.label)
                and i + 1 < len(rows)
                and rows[i + 1].kind == "section"
                and rows[i + 1].level == row.level
            ):
                # A basis printed as its own row under a heading qualifies the
                # sections after it at its indent: Amazon's 2010-2011 10-Qs
                # print "Year-over-year percentage growth:" over "Excluding the
                # effect of exchange rates" over "International" and
                # "Consolidated", whose growth had read as reported.
                level = row.level - 0.5
            # label, indent, has indented children, row index, heads the table
            sections.append([row.label, level, False, i, False])
            # A new section's change row qualifies its own lines only.
            previous_line = ""
            continue
        if not row.label:
            continue
        while sections and sections[-1][1] > row.level:
            sections.pop()
        if (
            sections
            and sections[-1][1] == row.level
            and sections[-1][2]
            and not sections[-1][4]
        ):
            # A row back at the section's own indent after deeper children
            # closes the section ("Total revenue" under "Revenue:"); the
            # table's heading stays over it ("Corporate", "Total revenue").
            # A line another heading's block prints too is this block's
            # own, after an indented subtotal of its lines ("Total net
            # revenue" under "Lending", then "Adjusted net revenue"): the
            # section stays, and its rows at its indent are its lines again.
            if (sections[-1][3], _line_key(row.label)) in repeated:
                sections[-1][2] = False
            else:
                sections.pop()
        if sections and sections[-1][1] < row.level:
            sections[-1][2] = True
        figures_seen = True
        path_labels = [s[0] for s in sections]
        if sections and sections[-1][4]:
            # A row in none of the heading's sections keeps the path it had:
            # "Corporate" and "Total revenue" after "Revenue > Segments", a
            # statement's "Gross margin" and its indented "Total operating
            # expenses" under "Statements of Operations Data".
            path_labels = []
            if _totals(row.label, sections[-1][0]):
                # "Total assets" ends the block: the liabilities after it
                # are no assets.
                sections = []
        if _CHANGE_ROW.match(row.label):
            # "Revenues" then "Y/Y % Growth": the growth row is a change of
            # the line above it, so that line ends its path.
            if previous_line:
                path_labels = [*path_labels, previous_line]
        else:
            previous_line = row.label
        out.extend(
            _row_cells(
                grid,
                row,
                path_labels,
                columns,
                table_scale,
                table_currency,
                exceptions,
                skip,
                row_years.get(row.index),
                years,
            )
        )
        if (
            _TOTAL.match(row.label)
            and sections
            and sections[-1][1] == row.level
            and (sections[-1][3], _line_key(row.label)) not in repeated
        ):
            sections.pop()
    if title != grid.title:
        out = [replace(c, table_title=title) for c in out]
    return _on_lead_basis(_percent_blocks(_common_size(out)), grid.context)


def _span_over_values(
    texts: list[list[str]],
    parsed: list[list[Optional[Parsed]]],
    first: int,
    width: int,
) -> None:
    """A span printed alone in the label cell of a one-column table's first
    row heads that column.

    Costco's first-quarter releases of fiscal 2014 to 2016 print "12 Weeks"
    left of an empty cell over "U.S. | 3%", and the span read as the table's
    title and its rows' section, so the figures had no period.
    """
    if width - first != 1:
        return
    for i, row in enumerate(texts):
        if not any(row):
            continue
        if row[0] and not any(row[first:]) and is_span_alone(row[0]):
            row[first], row[0] = row[0], ""
            parsed[i][first] = None
        return


#: A row or header that names its own basis.
_OWN_BASIS = re.compile(r"\bexclud|\bgaap\b|\badjusted\b|\breported\b", re.I)
#: Words a lead-in's basis runs to: "..., excluding these effects, comparable
#: sales were as follows:".
_BASIS_END = re.compile(r"\s+(?:were|are|was|is)\b.*$", re.I)


def lead_basis(context: str) -> str:
    """The basis a table's lead-in names, "" for none.

    The lead-in is the sentence right above the table that ends in a colon;
    its basis is what it says the figures exclude: "Excluding these effects,
    comparable sales were as follows:" (Costco's releases from 2009 to 2017
    print the comparable sales excluding gasoline prices and foreign
    exchange as a second table, its header and rows the same as the first's).
    """
    text = context.strip()
    if not text.endswith(":"):
        return ""
    sentence = re.split(r"(?<=[.!?])\s+", text)[-1]
    match = re.search(r"\bexcluding\b[^,:;()]*", sentence, re.I)
    if not match:
        return ""
    return _BASIS_END.sub("", match.group(0)).strip()


def _on_lead_basis(cells: list[TableCell], context: str) -> list[TableCell]:
    """Period columns with the basis their lead-in names in their header, so
    they read on that basis (``other``): a second table "excluding these
    effects" is no figure as reported.

    Only a table of rates whose rows and headers name no basis of their
    own: a reconciliation prints its basis in its rows ("Gross profit,
    excluding stock-based compensation") or its columns ("Total -
    Non-GAAP"), and a lead-in over amounts ("principal repayments ...
    excluding interest expense") says what the amounts leave out.
    """
    basis = lead_basis(context)
    if not basis or not cells:
        return cells
    if any(
        c.unit != "percent"
        or _OWN_BASIS.search(c.row_label)
        or _OWN_BASIS.search(c.column_header)
        for c in cells
    ):
        return cells
    out = []
    for cell in cells:
        if cell.column_kind == "period":
            header = f"{cell.column_header} | {basis}" if cell.column_header else basis
            period = Period(cell.period_end, cell.period_months, cell.fiscal_label)
            cell = replace(
                cell, column_header=header, column_kind=column_kind(header, period)
            )
        out.append(cell)
    return out


#: A currency sign in a row label.
_MONEY_SIGN = re.compile(r"[$€£¥]|\bUS\$|\bNT\$")
#: A cell that prints a bare figure: no currency sign, no unit word.
_BARE_FIGURE = re.compile(r"^\(?-?[\d,]+(?:\.\d+)?\)?$")


def _percent_blocks(cells: list[TableCell]) -> list[TableCell]:
    """Bare figures under a section's first percentage are percentages.

    A block of rates prints "%" on its first row only: Amazon's "Segment
    Highlights" read "Y/Y net sales growth" over "North America 11%",
    "International 14", "AWS 20" and "Consolidated 13", and "Net sales mix"
    the same way, and the bare rows took the table's dollars. A cell is
    carried only under the first cell of its section (its row path), in the
    same column and header block, where it prints a bare number of at most
    1,000; a figure with a currency sign or a unit of its own is left as it
    is, and so is a section whose first figure is no percentage.
    """
    blocks: dict[tuple[int, str, str], list[TableCell]] = {}
    for cell in cells:
        if cell.value is not None and cell.row_path:
            key = (cell.column_index, cell.column_header, cell.row_path)
            blocks.setdefault(key, []).append(cell)
    carried: set[int] = set()
    for block in blocks.values():
        if len(block) < 2:
            continue
        block.sort(key=lambda c: c.row_index)
        if block[0].unit != "percent" or not block[0].raw_text.strip().endswith("%"):
            continue
        for cell in block[1:]:
            if (
                cell.value is not None
                and cell.unit in ("currency", "unknown")
                and _BARE_FIGURE.match(cell.raw_text.strip())
                and abs(cell.value) <= 1000
                # A row that states its own money or scale is no rate:
                # ASML's "Cash commitments - Charity (x €1,000)" under a
                # pay-ratio row.
                and not _MONEY_SIGN.search(cell.row_label)
                and scale_in(cell.row_label) is None
            ):
                carried.add(id(cell))
    if not carried:
        return cells
    return [
        (
            replace(c, unit="percent", scale=Decimal(1), currency=None)
            if id(c) in carried
            else c
        )
        for c in cells
    ]


#: The line a common-size statement's shares are of: revenue or sales.
_SHARE_BASE = re.compile(
    r"^(?:total\s+)?(?:net\s+)?(?:revenues?|sales)(?:,?\s+net)?"
    r"(?:\s+and\s+(?:other\s+)?(?:revenues?|income))?\s*(?:\(\d+\))?$",
    re.I,
)


def _opens_on_base(column: list[TableCell]) -> bool:
    """Whether the column opens on revenue at 100, or on its parts and then
    revenue at 100 where the parts add up to it (each rounded to a tenth)."""
    for k, cell in enumerate(column):
        if cell.value == 100 and _SHARE_BASE.match(cell.row_label.strip()):
            parts = [c.value for c in column[:k] if c.value is not None]
            return not parts or (
                len(parts) > 1
                and abs(sum(parts, Decimal(0)) - 100) <= Decimal("0.05") * len(parts)
            )
    return False


def _common_size(cells: list[TableCell]) -> list[TableCell]:
    """A column whose first figure is revenue at "100%" and whose other
    figures are percentages or print no unit holds percentages of revenue.

    A common-size statement prints "%" on its first and last rows only:
    NVIDIA's 10-Q "Results of Operations" reads "Revenue 100.0%", then
    "Total operating expenses 34.7" and "Net income (loss) 6.9%", and the
    34.7 was read as an amount. The first row must be the line the others
    are shares of, so a growth or ownership rate of 100% above amounts
    leaves them as they are, and each header block of a column is judged on
    its own. The line may follow its parts instead, where they open the
    column with "%" and add up to it: Netflix's 2002-2005 10-Qs print
    "Subscription 97.9%", "Sales 2.1", "Total revenues 100.0", then
    "Operating income (loss) (6.2)", which was read as $6.20.
    """
    columns: dict[tuple[int, str], list[TableCell]] = {}
    for cell in cells:
        if cell.value is not None:
            key = (cell.column_index, cell.column_header)
            columns.setdefault(key, []).append(cell)
    shares = set()
    for key, column in columns.items():
        column.sort(key=lambda c: c.row_index)
        first = column[0]
        if (
            first.unit == "percent"
            and _opens_on_base(column)
            and any(c.unit == "unknown" for c in column)
            and all(c.unit in ("percent", "unknown") for c in column)
        ):
            shares.add(key)
    if not shares:
        return cells
    return [
        (
            replace(c, unit="percent", scale=Decimal(1), currency=None)
            if (c.column_index, c.column_header) in shares
            and c.unit == "unknown"
            and c.value is not None
            else c
        )
        for c in cells
    ]


def _parse(grid: Grid, i: int, j: int, text: str) -> Optional[Parsed]:
    """A cell's number; a workbook's stored number wins over its display."""
    number = None
    if grid.numbers is not None and i < len(grid.numbers) and j < len(grid.numbers[i]):
        number = grid.numbers[i][j]
    if number is None:
        return parse_value(text) if text else None
    shown = parse_value(text) if text else None
    if shown is not None and shown.unit == "percent":
        # The workbook stores the fraction; the cell shows it times 100.
        return replace(shown, value=(number * 100).normalize(), footnote_like=False)
    if shown is None:
        # Shown as text (a date): a header, not a value.
        return None
    return replace(shown, value=number, footnote_like=False)


def _first_value_column(
    texts: list[list[str]], parsed: list[list[Optional[Parsed]]]
) -> int:
    """First column holding a value printed to the right of a label."""
    best: Optional[int] = None
    for row, row_parsed in zip(texts, parsed):
        seen_label = False
        for j, (text, p) in enumerate(zip(row, row_parsed)):
            if not text:
                continue
            if p is None:
                seen_label = True
                continue
            if seen_label and p.value is not None:
                best = j if best is None else min(best, j)
                break
            if not seen_label:
                break
    return best if best is not None else 1


def _row(i: int, texts: list[str], parsed: list, first: int, level: int) -> _Row:
    label, footnote = clean_label(" ".join(t for t in texts[:first] if t))
    values = {j: texts[j] for j in range(first, len(texts)) if texts[j]}
    numbers = {j: parsed[j] for j in values if parsed[j] is not None}
    return _Row(i, label, footnote, level, values, numbers)


_SUPERSCRIPTS = re.compile(SUPERSCRIPT_MARK, re.I)


def clean_label(text: str) -> tuple[str, Optional[str]]:
    """Row label without trailing ":" and footnote marks, and the marks."""
    text = normalize(text)
    marks: list[str] = []
    supers = _SUPERSCRIPTS.findall(text)
    if supers:
        text = normalize(_SUPERSCRIPTS.sub(" ", text))
        _, mark = split_footnote("x" + "".join(supers))
        if mark:
            marks.append(mark)
    while True:
        stripped = text.rstrip(" :")
        body, mark = split_footnote(stripped)
        if mark is None or not body:
            text = stripped
            break
        marks.insert(0, mark)
        text = body
    text = text.rstrip(" :,")
    return text, ",".join(marks) if marks else None


def _is_header_like(row: _Row) -> bool:
    """Text or years over the value columns, and no other number."""
    if not row.texts:
        return False
    for j, text in row.texts.items():
        p = row.parsed.get(j)
        if p is None:
            continue
        if not is_year(split_footnote(text)[0]):
            return False
    return True


#: A corner word that heads the label column rather than naming the table.
_NOT_CORNER = re.compile(r"\(|:$|\b(?:unaudited|audited|continued)\b", re.I)


def _is_caption(corner: str) -> bool:
    """A corner in capitals of two words or more is a caption: a statement's
    or the company's name ("ADVANCED MICRO DEVICES, INC.", "SUBJECT TO
    RECLASSIFICATION"), not a segment's ("U.S.", "MIS")."""
    letters = re.findall(r"[A-Za-z]+", corner)
    return len(letters) > 1 and corner.upper() == corner and len("".join(letters)) > 4


def _names_rows(label: str) -> bool:
    """A header row's label that names the rows under it, not their scale
    ("(Thousands)"), period or basis."""
    return (
        bool(re.search(r"[A-Za-z]", label))
        and not _NOT_CORNER.search(label)
        and scale_in(label) is None
        and not has_period_words(label)
    )


#: A corner's name followed by the table's scale in parentheses: "GAAP ($ in
#: billions, except earnings per share)".
_NAMED_SCALE = re.compile(r"^(?P<name>[^()]+?)\s*\((?P<scale>[^()]+)\)$")


def _corner_name(corner: str) -> str:
    """The corner without a trailing parenthetical that states the scale,
    which the scale rules read; the words before it name the table."""
    found = _NAMED_SCALE.match(corner)
    if found and scale_in(found["scale"]) is not None:
        return found["name"]
    return corner


def _names_table(name: str, title: str) -> bool:
    """A short name, not a scale, period, caption or the title again."""
    return not (
        not name
        or len(name.split()) > 5
        or not re.search(r"[A-Za-z]", name)
        or _NOT_CORNER.search(name)
        or _is_caption(name)
        or scale_in(name) is not None
        or has_period_words(name)
        or name.casefold() in title.casefold()
    )


def _with_corner(title: str, rows: list[_Row]) -> str:
    """The table's title, with the name its corner cell prints.

    The first header row's label sits over the row labels and names what
    the table is about: Walmart's segment tables print "U.S.", "Walmart
    U.S." or "Sam's Club U.S." there and a logo above, so the heading over
    them ("Segment results", "Business Highlights and Strategic
    Initiatives") is the same for every segment. A corner that states the
    scale ("(in millions)") or a period ("Three Months Ended") is read
    elsewhere and adds nothing; one of more than five words is a caption.
    A name followed by the scale in parentheses keeps the name ("Contractual
    obligations (in thousands)"). Where the corner names nothing, the one
    title row the table prints above its header names it instead: a results
    summary printed twice on two bases spans "GAAP" and "Non-GAAP" over the
    header, which only that row tells apart.
    """
    at = next((k for k, r in enumerate(rows) if r.kind == "header"), None)
    if at is None:
        return title
    corner = _corner_name(rows[at].label.strip())
    if not _names_table(corner, title):
        lines = [r.label.strip() for r in rows[:at] if r.kind == "title" and r.label]
        corner = lines[0] if len(lines) == 1 else ""
        if not _names_table(corner, title):
            return title
    return f"{title} > {corner}" if title else corner


def _renames(row: _Row, lead_texts: set[str]) -> bool:
    """A row of headers in the body, with no label, that renames the last
    row of the table's header: Palantir's financial summaries head
    "Third Quarter | Amount" over revenue and "Amount | Margin" further
    down, over operating income and its margin. A row that names a period
    or a year opens a block of its own: S&P Global's "2009 | 2008" over its
    operating profit, Tesla's balances under "Three Months Ended"."""
    texts = set(row.texts.values())
    return (
        not row.label
        and len(texts) >= 2
        and bool(texts & lead_texts)
        and not any(has_period_words(t) or is_year(split_footnote(t)[0]) for t in texts)
    )


def _classify(rows: list[_Row]) -> None:
    body_start = next(
        (k for k, r in enumerate(rows) if r.texts and not _is_header_like(r)),
        len(rows),
    )
    last_header = -1
    for k in range(body_start):
        if _is_header_like(rows[k]):
            last_header = k
    # A later header names its period in its first row; the rows right
    # under it are that header's too ("Year Ended December 31, | 2021" over
    # "MIS | MA | Eliminations | Consolidated", or over the measures of a
    # reconciliation laid out across).
    in_header = False
    after_span = False
    lead_texts = set(rows[last_header].texts.values()) if last_header >= 0 else set()
    for k, row in enumerate(rows):
        if not row.label and not row.texts:
            row.kind = "empty"
        elif k < body_start:
            if row.texts:
                row.kind = "header"
            elif k < last_header:
                row.kind = "title"
            else:
                row.kind = "section"
        elif not row.texts:
            row.kind = "section" if row.label else "empty"
            in_header = False
            # A span line opens a block of its own, its header a row or two
            # below ("Nine Months Ended October 31," | "Consolidated" |
            # "2023 | 2022"); a section line between them keeps it open.
            after_span = is_span_line(row.label) or (after_span and bool(row.label))
            continue
        elif _is_header_like(row):
            names_period = any(has_period_words(t) for t in row.texts.values())
            row.renames = not (names_period or in_header or after_span) and _renames(
                row, lead_texts
            )
            row.kind = (
                "header"
                if names_period or in_header or after_span or row.renames
                else "empty"
            )
            in_header = row.kind == "header"
        else:
            row.kind = "body"
            in_header = False
        after_span = False
    # A row of headers that names no period, right above one that does, is
    # that header's group: Walmart's comparable sales tables print "With
    # Fuel | Without Fuel | Fuel Impact" over "13 Weeks Ended" and again over
    # "52 Weeks Ended", and the second block's groups were lost.
    for k in range(len(rows) - 2, body_start - 1, -1):
        row = rows[k]
        if (
            row.kind == "empty"
            and len(row.texts) >= 2
            and _is_header_like(row)
            and rows[k + 1].kind == "header"
            # A renaming row heads no block of its own (Apple's summary
            # data: "Units K | Rev $M" under "Q4 2007 | ...").
            and not rows[k + 1].renames
        ):
            row.kind = "header"


def _filled(block: list[_Row], width: int, first: int) -> list[dict[int, str]]:
    """Header texts with a workbook's unmerged sub-headers carried right.

    A workbook often merges "Three Months Ended" over a group of columns but
    types the date below it in the group's first cell only. Inside the span
    of the row above, a blank takes the text to its left.
    """
    out = [dict(row.texts) for row in block]
    for k in range(1, len(out)):
        above, here = out[k - 1], out[k]
        for j in range(first + 1, width):
            if j in here or (j - 1) not in here:
                continue
            if above.get(j) and above.get(j) == above.get(j - 1):
                here[j] = here[j - 1]
    return out


_YEAR_IN = re.compile(r"\b(?:19|20)\d\d\b")
_DAY = (
    r"(?:January|February|March|April|May|June|July|August|September"
    r"|October|November|December)\s+\d{1,2}"
)
#: A title that dates a table's columns: "Periods ended March 31, 2007 and
#: 2006". The words before "ended" name its span, where they name one.
_ENDED_ON = re.compile(
    rf"((?:[\w'’-]+\s+){{0,4}})\bended\s+({_DAY})\s*,?\s*(?:19|20)\d\d\s+and\s+"
    r"(?:19|20)\d\d\b",
    re.I,
)
#: A lead-in that ends on the day and leaves the years to the columns:
#: "... for the periods ended June 30:", "... for the six months ended June
#: 30:" (S&P Global's 10-Q MD&A).
_ENDED_LEAD = re.compile(
    rf"((?:[\w'’-]+\s+){{0,4}})\bended\s+({_DAY})\b[^.:;\d]{{0,30}}:\s*$", re.I
)
#: Two spans in one phrase: "Three and six months ended".
_TWO_SPANS = re.compile(r"\band\b|&|,|/", re.I)
#: The words that name a span the title gives bare years.
_SPAN_NAMES = {
    3: "Three Months",
    6: "Six Months",
    9: "Nine Months",
    12: "Twelve Months",
}
_MONTH = re.compile(
    r"\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s+\d", re.I
)
#: A day and nothing else: "March 31,", "Sept. 30".
_DAY_ALONE = re.compile(
    r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s+\d{1,2},?",
    re.I,
)
_MONTH_DAY = re.compile(
    r"\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s+\d{1,2}\b",
    re.I,
)
_SAYS_YEAR = re.compile(r"\b(?:FY|fiscal|full[\s-]+year|year|twelve months)\b", re.I)
_HEADER_YEAR = re.compile(r"(?:^|(?<=\| ))((?:19|20)\d\d)(?= \||$)")


def ended_on(text: str) -> Optional[str]:
    """The day a title dates its columns by: "Periods ended March 31, 2007
    and 2006" gives "March 31". Only a title naming two years, so a single
    date heading one column is left to that column, or a lead-in that ends
    on the day ("for the periods ended June 30:")."""
    match = _ENDED_ON.search(text)
    return match.group(2) if match else None


def _span_named(words: str) -> Optional[int]:
    """The months the words before "ended" name: "Three months" is 3,
    "Years" 12, "Periods" or "Three and six months" none."""
    return None if _TWO_SPANS.search(words) else months_of(f"{words}ended")


def title_span(text: str) -> Optional[int]:
    """The months a title's dated phrases name, where they name one span:
    "Three months ended March 31, 2011 and 2010" is 3. None for "Periods
    ended", for "Three and six months ended", and where two phrases name
    two spans."""
    spans = {_span_named(m.group(1)) for m in _ENDED_ON.finditer(text)}
    return next(iter(spans)) if len(spans) == 1 else None


def lead_in(context: str) -> Optional[tuple[str, Optional[int]]]:
    """The day and span of a lead-in that ends on the day, right above its
    table: "for the six months ended June 30:" is ("June 30", 6)."""
    match = _ENDED_LEAD.search(context)
    return (match.group(2), _span_named(match.group(1))) if match else None


def _same_day(day: str) -> str:
    return " ".join(day.split()).casefold()


def _leading_span(texts: list[list[str]]) -> str:
    """A span alone in a label cell of the table's first rows, before any
    text over the value columns: "Three Months" over S&P Global's revenue by
    type, whose heading above names the table."""
    for row in texts:
        if any(row[1:]):
            return ""
        if row and is_span_alone(row[0]):
            return row[0]
    return ""


def _dating_text(grid: Grid) -> str:
    """The text that dates a table for the whole document: its title, the
    lines above it and a span with its day in its own first rows, which
    names no table (``is_dated_span``): S&P Global's first-quarter 2012
    release prints "Three months ended March 31, 2012 and 2011" under the
    cash flow statement's name, and that line dates its reconciliations."""
    own = []
    for row in grid.rows:
        if not row or any(row[1:]):
            break
        if is_dated_span(row[0]):
            own.append(row[0])
    return " ".join([grid.title, grid.context, *own])


def document_day(grids: Sequence[Grid]) -> str:
    """The day a document's tables are dated by, where their titles name
    one: S&P Global's releases date the income statement and the segment
    results "Three and six months ended June 30, 2025 and 2024", and head
    the reconciliations after them "Three Months | 2025" under a title that
    names no day. Two days (a filing that reprints other quarters) give
    none."""
    days: dict[str, str] = {}
    for grid in grids:
        lead = lead_in(grid.context)
        day = ended_on(_dating_text(grid)) or (lead[0] if lead else None)
        if day:
            days.setdefault(_same_day(day), day)
    return next(iter(days.values())) if len(days) == 1 else ""


def document_months(grids: Sequence[Grid]) -> Optional[int]:
    """The one span a document's dated titles and lead-ins name, where
    every one names the same: S&P Global's first-quarter releases date the
    income statement, the cash flows and the revenue table "Three months
    ended March 31, 2026 and 2025", and head the reconciliations after them
    with bare years under titles that name no period. A title that names
    two spans ("Three and six months ended") or none ("Periods ended")
    gives none."""
    spans = set()
    for grid in grids:
        text = _dating_text(grid)
        if ended_on(text):
            spans.add(title_span(text))
        else:
            lead = lead_in(grid.context)
            if lead:
                spans.add(lead[1])
    return next(iter(spans)) if len(spans) == 1 else None


def _year_pair(values: Sequence[str]) -> bool:
    """Header texts that are two years a year apart, each once, beside
    nothing but plain change columns: a quarter and its comparative."""
    years = [
        int(split_footnote(t)[0].strip())
        for t in values
        if is_year(split_footnote(t)[0])
    ]
    others = [t for t in values if not is_year(split_footnote(t)[0])]
    return (
        len(years) == 2
        and abs(years[0] - years[1]) == 1
        and all(_PLAIN_CHANGE.fullmatch(split_footnote(t)[0].strip()) for t in others)
    )


#: Nothing but a fiscal period: "Q4 2025", "2025", "Third Quarter 2024".
_PERIOD_ALONE = re.compile(
    r"(?:Q[1-4]|[1-4]Q)\s*'?(?:19|20)?\d\d|(?:FY\s*)?(?:19|20)\d\d"
    r"|(?:first|second|third|fourth)\s+quarter\s+(?:of\s+)?(?:fiscal\s+)?(?:19|20)\d\d",
    re.I,
)
#: A title naming a span, a year's whole or a forecast: not one quarter's
#: results.
_NOT_ONE_QUARTER = re.compile(
    r"\b(?:months|weeks|year[\s-]+to[\s-]+date|ytd|half|full[\s-]+year|annual"
    r"|outlook|guidance|forecasts?|projected|projections?|estimated?|targets?)\b",
    re.I,
)
#: A column header that is a range's end or a forecast: a table with one is
#: never dated by its title.
_FIGURE_IN_HEADER = re.compile(r"\d\s*%|[$€£¥]\s*\d")
_RANGE_OR_FORECAST = re.compile(
    r"\b(?:low|high|range|midpoint|outlook|guidance|forecast|projected|estimated?)\b",
    re.I,
)


#: A column header that names another span or an earlier period than the
#: table's own: a quarter's title does not date it ("Year-to-Date", "Prior
#: Year Quarter", "Last Year", "Six Months").
_NOT_OWN_PERIOD = re.compile(
    r"\b(?:year[- ]to[- ]date|ytd|prior|previous|last|months?|weeks?)\b", re.I
)


def is_period_alone(text: str) -> bool:
    """Whether a line is nothing but a fiscal period ("Q4 2025", "2025")."""
    return bool(_PERIOD_ALONE.fullmatch(text.strip()))


def _table_period(grid: Grid, rows: list["_Row"]) -> Optional[Period]:
    """The one period a table reports on, for columns that name none.

    Tesla's production and deliveries releases head the columns
    "Production | Deliveries | Subject to operating lease accounting" over
    its models' rows and print the period only outside the columns: alone
    in the table's first cell ("Q4 2020", "2020" over the year's table),
    alone on the line above it ("Q4 2025"), or in the release's title
    ("Tesla Q3 2019 Vehicle Production & Deliveries", "... for First
    Quarter 2022"). A title is read only where it names one quarter, one
    year, and no span or forecast.
    """
    head = next((r for r in rows if r.kind != "empty"), None)
    if (
        head is not None
        and not any(t.strip() for t in head.texts.values())
        and is_period_alone(head.label)
    ):
        return read_period(head.label)
    if grid.period_line:
        return read_period(grid.period_line)
    title = grid.title or ""
    period = read_period(title)
    if (
        (period.fiscal_label or "").startswith("Q")
        and len(_YEAR_IN.findall(title)) == 1
        and not _NOT_ONE_QUARTER.search(title)
    ):
        return period
    return None


def _distinct_years(row: "_Row") -> bool:
    """A header row of years only, each once: one span heads them all."""
    texts = [split_footnote(t)[0] for t in row.texts.values()]
    return (
        bool(texts) and all(is_year(t) for t in texts) and len(set(texts)) == len(texts)
    )


def _block_rows(rows: list["_Row"], at: int) -> list["_Row"]:
    """The rows of figures under the header row ``at``, to the next header."""
    out: list["_Row"] = []
    for row in rows[at + 1 :]:
        if row.kind == "header":
            if out:
                break
            continue
        if row.kind == "body":
            out.append(row)
    return out


def _on_own_period(
    columns: dict[int, "_Column"],
    period: Optional[Period],
    rows: Sequence["_Row"] = (),
) -> dict[int, "_Column"]:
    """Columns that name no period, put on the table's own (``_table_period``).

    Only where no column names a period and none is a range's end or a
    forecast; a change column keeps no period.
    """
    if period is None or not columns:
        return columns
    if any(c.period.found for c in columns.values()):
        return columns
    if any(_RANGE_OR_FORECAST.search(c.header) for c in columns.values()):
        return columns
    if any(_FIGURE_IN_HEADER.search(c.header) for c in columns.values()):
        # A header that prints a figure compares or forecasts: Broadcom's
        # fiscal 2009 "GAAP | Up 7% to 10%" beside the quarter's results.
        return columns
    by_header: dict[str, list[int]] = {}
    for j, column in columns.items():
        by_header.setdefault(column.header, []).append(j)
    twins = [js for js in by_header.values() if len(js) > 1]
    if any(sum(j in row.texts for j in js) > 1 for js in twins for row in rows):
        # Two columns under one name that both print a row's figure are not
        # both the period's: one is a change or a margin the header rows
        # did not name (Visa's "GAAP" twice, the amount and its change).
        return columns
    out = {}
    for j, column in columns.items():
        if _NOT_OWN_PERIOD.search(column.header):
            out[j] = column
            continue
        kind = column_kind(column.header, period)
        out[j] = (
            replace(column, kind=kind, period=period) if kind == "period" else column
        )
    return out


def _dated(header: str, day: Optional[str], months: Optional[int] = None) -> str:
    """A header of a span and a year, given the title's day: "Three Months |
    2007" becomes "Three Months | March 31, 2007". A header that names
    anything else ("Subscription | 2016 | Three Months", a member of a
    revenue split) is left as printed. A bare year takes the span the title
    names (``months``): under "Three months ended March 31, 2011 and 2010",
    "2011" is the quarter."""
    if not day or _MONTH.search(header):
        return header
    parts = header.split(" | ")
    if not all(is_year(p) or has_period_words(p) or _is_scale_part(p) for p in parts):
        return header
    dated = _HEADER_YEAR.sub(lambda m: f"{day}, {m.group(1)}", header, count=1)
    if dated != header and months in _SPAN_NAMES and months_of(header) is None:
        dated = f"{_SPAN_NAMES[months]} Ended {dated}"
    return dated


#: Words of a span printed on a line of their own: "Ended", "As of".
_SPAN_FILLER = re.compile(r"(?:ended|ending|as of|for the|periods?)[,:]?", re.I)
#: A measure's or member's name in a header: words that open on a capital
#: and name no month, year or lead-in ("Diluted EPS", "Previously
#: Reported Historical Results").
_MEASURE_NAME = re.compile(
    r"(?!.*\b(?:19|20)\d\d\b)"
    r"(?!.*\b(?i:January|February|March|April|May|June|July|August|Sept?"
    r"|September|October|November|December)\b)"
    r"[A-Z&%][^:;()]*(?:\([^()]*\))?"
)


def _measure_period(
    header: str, day: Optional[str], months: Optional[int]
) -> Optional[Period]:
    """The period of a header that names a measure or member beside its
    span and year (parser 45): S&P Global's "2026 | Diluted EPS | Three
    Months" (its adjusted EPS tables, 2017-2026), "Three Months | Revenue |
    2026" (operating results by segment) and "Three Months | 2014 |
    Performance" (reported against performance, 2008-2016), dated by the
    day of the table's title or, without one, of the document's other
    tables. The header must print one year and at most one span; with no
    span of its own the title's (``months``) is taken. Such a column is
    the kind ``other``, so a mapping reads it only where it names the
    column (``column_kind`` ``other`` and a ``column_pattern``): a member's
    column never reads as the line (issue 342)."""
    if not day or _MONTH.search(header):
        return None
    parts = [p.strip() for p in header.split("|")]
    years = [p for p in parts if is_year(split_footnote(p)[0])]
    spans = [p for p in parts if p not in years and has_period_words(p)]
    rest = [
        p
        for p in parts
        if p not in years
        and p not in spans
        and not _is_scale_part(p)
        and not _SPAN_FILLER.fullmatch(p)
    ]
    if len(years) != 1 or len(spans) > 1 or not rest:
        return None
    if not all(_MEASURE_NAME.fullmatch(p) for p in rest + spans):
        # "2026 | Senior | Notes | due 2030": a debt maturity, no measure;
        # "commentary: | Three Months Ended September | 30, | 2022": a
        # lead-in run into the header over a day split from its month.
        return None
    span = months_of(spans[0]) if spans else months
    if span not in _SPAN_NAMES:
        return None
    found = read_period(
        f"{_SPAN_NAMES[span]} Ended {day}, {split_footnote(years[0])[0]}"
    )
    return found if found.period_end is not None else None


#: A header segment that only states the scale: "(in thousands, except per
#: share data)", "(in millions)".
_SCALE_PART = re.compile(
    r"\(?\s*(?:(?:amounts|dollars|figures)\s+)?in\s+(?:thousands|millions|billions)\b"
    r"[^()]*\)?",
    re.I,
)


def _is_scale_part(part: str) -> bool:
    return bool(_SCALE_PART.fullmatch(part.strip()))


#: A row that states only a change of the line above it: "Y/Y % Growth",
#: "F/X Neutral Y/Y % Growth", "% change", "Y/Y Change" (Netflix's letters).
_CHANGE_ROW = re.compile(
    r"^(?:f/x neutral |fx[- ]neutral |constant currency )?"
    r"(?:y/y|yoy|year[- ]over[- ]year)?\s*%?\s*"
    r"(?:growth|change)(?:\s*\(%\))?$|^%\s*(?:growth|change)$",
    re.I,
)


#: A line that is nothing but a scale statement: "Amounts in millions,
#: except per share amounts" (Moody's 2008 releases), "Dollars in thousands".
_SCALE_STATEMENT = re.compile(
    r"^(?:(?:amounts|dollars|figures|numbers)\s+(?:are\s+)?)?(?:expressed\s+)?"
    r"in\s+(?:thousands|millions|billions)\b",
    re.I,
)


def _is_scale_row(row: "_Row", leading: bool) -> bool:
    """A label-only row that states the table's scale, "(Amounts in thousands
    EUR except per share data)": no section, and the scale of the figures
    below it. Above the first figures (``leading``) the parentheses may be
    missing; further down, an unbracketed line is a section that scales
    its own rows ("Shares used in calculation (000's):")."""
    if row.kind != "section" or not scale_in(row.label):
        return False
    return row.label.startswith("(") or (
        leading and bool(_SCALE_STATEMENT.match(row.label))
    )


#: A column of shares of a total that prints no "%" in its cells: Broadcom's
#: "(As a percentage of net revenue)" beside the dollar columns.
_AS_PERCENTAGE = re.compile(r"\b(?:as\s+a\s+)?percent(?:age)?\s+of\b", re.I)

#: A table whose title says its columns are quarters: ASML's "Quarterly
#: Summary Ratios and other data" heads each column with a bare date.
_QUARTERLY_TITLE = re.compile(r"\bquarterly\b", re.I)
_SPAN_WORDS = re.compile(
    r"\b(?:months?|weeks?|quarters?|years?|ytd|fiscal|fy|q[1-4])\b", re.I
)


#: A title that is a span and nothing else: "Three Months Ended", "Year
#: Ended", printed over columns headed by their dates alone.
_SPAN_TITLE = re.compile(
    r"(?:(?:three|six|nine|twelve)\s+months|(?:fiscal\s+)?years?|quarters?)"
    r"\s+ended:?",
    re.I,
)


#: A title that names a fiscal year: "Fiscal Year 2020 Financial
#: Highlights", "Fiscal 2016 Results", "FY2019 GAAP Results", "TSMC’s 2005
#: results", "TSMC’s 2006 consolidated results" (parser 46).
_TITLE_FISCAL_YEAR = re.compile(
    r"\b(?:fiscal\s+(?:year\s+)?|FY\s?|full[- ]year\s+)((?:19|20)\d\d)\b"
    r"|\b((?:19|20)\d\d)\s+(?:(?:un)?consolidated\s+)?results\b",
    re.I,
)
_TITLE_QUARTER = re.compile(
    r"\b(?:quarters?|Q[1-4]|[1-4]Q|months|weeks|half|interim|year[- ]to[- ]date)\b",
    re.I,
)


def _title_fiscal_year(title: str) -> Optional[int]:
    """The one fiscal year a title names, where it names no quarter or
    other span short of a year (parser 45): Broadcom heads its annual
    tables "Fiscal Year 2020 Financial Highlights" over "2020 | 2019 |
    Change"."""
    years = {int(a or b) for a, b in _TITLE_FISCAL_YEAR.findall(title or "")}
    if len(years) != 1 or _TITLE_QUARTER.search(title or ""):
        return None
    return years.pop()


def _title_months(title: str) -> Optional[int]:
    """The span a title that names only a span gives its columns."""
    if not _SPAN_TITLE.fullmatch((title or "").strip()):
        return None
    return months_of(title)


def _lead_span_months(rows: list["_Row"]) -> Optional[int]:
    """The span a line printing a span alone right above the first header
    gives its columns, as a title of that span alone does: "Three Months
    Ended" in the label cell over "April 30, | May 1," and "| 2005", where
    the table's title is the heading above it (NVIDIA's 10-Q MD&A)."""
    line = ""
    for row in rows:
        if row.kind == "header":
            return _title_months(line)
        if row.kind == "empty":
            continue
        if row.kind not in {"title", "section"} or row.texts:
            return None
        line = row.label
    return None


def _quarters(columns: dict[int, "_Column"], months: int = 3) -> dict[int, "_Column"]:
    """Under a quarterly title, a column of a bare date is the quarter
    ending that day; a header that prints its own span keeps it. Under a
    title that is a span alone ("Year Ended" over "January 28, 2007"), a
    bare date ends that span."""
    out = {}
    for j, column in columns.items():
        period = column.period
        if (
            period.period_end is not None
            and period.months is None
            and not _SPAN_WORDS.search(column.header)
        ):
            column = replace(column, period=replace(period, months=months))
        out[j] = column
    return out


_SPAN = re.compile(
    r"\b(?:three|six|nine|twelve)\s+months(?:\s+ended)?|\bquarters?\s+ended", re.I
)


def is_dated_span(label: str) -> bool:
    """A line that names a span and nothing but its day and years: "Three
    months ended,", "Three Months Ended March 31, 2026 and 2025"."""
    if not label or len(label) > 80 or not _SPAN.search(label):
        return False
    rest = _SPAN.sub(" ", label)
    rest = _MONTH_DAY.sub(" ", rest)
    rest = _YEAR_IN.sub(" ", rest)
    rest = re.sub(r"\b(?:for|the|and)\b", " ", rest, flags=re.I)
    return not re.search(r"[A-Za-z0-9]", rest)


def is_span_line(label: str) -> bool:
    """A label-only line that names a span and the day it ends: "Three
    Months Ended October 31,", "Nine Months Ended October 31,"."""
    return (
        bool(label)
        and len(label) <= 80
        and bool(_SPAN.search(label))
        and bool(_MONTH.search(label))
    )


_YEARS_NAMED = re.compile(r",?\s*(?:and\s+|&\s*)?\b(?:19|20)\d\d\b")


def _without_years(label: str) -> str:
    """A span line without the years it names: "Three Months Ended March 31,
    2012 and 2011" is "Three Months Ended March 31"."""
    return _YEARS_NAMED.sub("", label).strip(" ,")


def _spans_from_labels(
    block: list[_Row], texts: list[dict[int, str]], first: int
) -> list[dict[int, str]]:
    """A span printed in the label cell heads the empty columns after it.

    "(unaudited) Three Months" left of two blank cells and "Six Months" over
    the next group (S&P Global's releases): the blank columns are the three
    months.
    """
    out = [dict(t) for t in texts]
    for row, row_texts in zip(block, out):
        match = _SPAN.search(row.label or "")
        filled = [k for k in row_texts if k >= first]
        if not match or not filled:
            continue
        if is_span_line(row.label) and all(
            is_year(row_texts[k])
            or _PLAIN_CHANGE.fullmatch(split_footnote(row_texts[k])[0])
            for k in filled
        ):
            # A whole span line in the label cell beside bare years heads
            # them: Microsoft's fiscal 2004 10-Qs print "Three Months Ended
            # Sept. 30 | 2002 | 2003" under "Revenue" and "Operating
            # Income/(Loss)", whose years had no span and were never placed.
            # A label that names its years too ("Three Months Ended March
            # 31, 2012 and 2011") gives the span and day alone, as a span
            # line above the table does: each column keeps its own year.
            span = _without_years(row.label)
            for k in filled:
                row_texts[k] = f"{span} | {row_texts[k]}"
            continue
        if first in row_texts:
            continue
        for j in range(first, min(filled)):
            row_texts[j] = match.group(0)
    return out


def _under_span_words(
    texts: list[dict[int, str]], first: int, width: int, span_words: str
) -> list[dict[int, str]]:
    """A span's words alone above a header that prints each column's day
    and year head those columns.

    "Three months ended," alone in the label cell over "Jun 29, | Sep 28,
    | ..." and "2014 | 2014 | ..." (ASML's quarterly summaries): the
    columns had a date and no span, and none was placed. Only where every
    column with a header names a day and a year and no span of its own.
    """
    joined = {j: " ".join(t[j] for t in texts if t.get(j)) for j in range(first, width)}
    filled = {j: h for j, h in joined.items() if h}
    if not filled or not all(
        _MONTH.search(h) and _YEAR_IN.search(h) and not _SPAN.search(h)
        for h in filled.values()
    ):
        return texts
    return [{j: span_words for j in filled}, *texts]


def _names_own_period(text: str) -> bool:
    """A header text that names a span, a day or a quarter of its own."""
    return (
        months_of(text) is not None
        or bool(_MONTH.search(text))
        or (read_period(text).fiscal_label or "").startswith("Q")
    )


def _under_span_line(
    texts: list[dict[int, str]],
    first: int,
    width: int,
    span_line: str,
    values: Sequence[str],
) -> tuple[list[dict[int, str]], str]:
    """A span line over a header of measures, bases or years and their
    words heads every column of it (parser 46).

    Microsoft's releases print "Three Months Ended December 31," alone in
    the label cell over "Revenue | Operating Income | Net Income" (its
    constant currency reconciliations, fiscal 2015 to 2022), over "2026 |
    As Reported (GAAP)" and "Percentage Change Y/Y | GAAP" (fiscal 2026),
    and "Three Months Ended June 30, 2018" over its products' "Percentage
    Change Y/Y (GAAP) | Constant Currency Impact": the columns had no span
    and the years read as fiscal years. Only where no column names a span,
    a day or a quarter of its own. A line that names its years ("Three
    months ended March 31, 2012 and 2011") over columns that print theirs
    gives its span and day alone, and over columns that print none heads
    them only where it names one year.
    """
    # A scale line printed between the span line and the header joined it
    # ("Three Months Ended June 30, | ($ in millions ...)"): the table's
    # scale, read from the header text already, heads no column.
    span = " | ".join(p for p in span_line.split(" | ") if not scale_in(p))
    if _YEAR_IN.search(span_line):
        if any(_YEAR_IN.search(t) for t in values):
            span = _without_years(span)
        elif len(set(_YEAR_IN.findall(span_line))) != 1:
            return texts, ""
    return [{j: span for j in range(first, width)}, *texts], span


def _names_member(header: str, span: str) -> bool:
    """Whether a column under a span line (``_under_span_line``) prints
    more than its year and the scale: a member, a measure or a basis
    ("ASML excl. Cymer", "Effects Cymer acquisition: Amortization
    intangible assets" under "Three months ended Dec 31, 2013", "2026 | As
    Reported (GAAP)"). Such a column is the kind ``other``, as a member's
    column beside its span and year is (``_measure_period``): only a
    mapping that names it reads it, unless its rows name the years and the
    basis (``_year_rows``)."""
    own = header[len(span) :].strip(" |") if header.startswith(span) else ""
    own = " | ".join(p for p in own.split(" | ") if p and not scale_in(p))
    return bool(own) and not is_year(split_footnote(own)[0])


def _columns(
    block: list[_Row],
    width: int,
    first: int,
    fill: bool,
    day: Optional[str] = None,
    span_line: str = "",
    span_words: str = "",
    months: Optional[int] = None,
    document_day: str = "",
    document_months: Optional[int] = None,
    title_year: Optional[int] = None,
) -> dict[int, _Column]:
    texts = _filled(block, width, first) if fill else [row.texts for row in block]
    texts = _spans_from_labels(block, texts, first)
    if span_words and not span_line:
        texts = _under_span_words(texts, first, width, span_words)
    values = [t for row_texts in texts for j, t in row_texts.items() if j >= first]
    span_over = ""
    if (
        span_line
        and any(is_year(t) for t in values)
        and all(
            is_year(t) or _PLAIN_CHANGE.fullmatch(split_footnote(t)[0]) for t in values
        )
    ):
        if _YEAR_IN.search(span_line):
            # A span line that names its years ("Three months ended March
            # 31, 2012 and 2011", S&P Global's 2012 releases) gives the day
            # alone; each column keeps its own year, and the span the line
            # names.
            if not day:
                day = ended_on(span_line)
                months = title_span(span_line) if day else None
        else:
            # The span line heads every column of bare years below it, and
            # a plain change column beside them ("2025 | 2024 | Percent
            # Change").
            texts = [{j: span_line for j in range(first, width)}, *texts]
    elif span_line and values and not any(map(_names_own_period, values)):
        texts, span_over = _under_span_line(texts, first, width, span_line, values)
    # Bare years a year apart under a title that names no period, in a
    # document whose dated titles all name one span short of a year: that
    # span to the document's day (S&P Global's first-quarter
    # reconciliations, "2026 | 2025 | % Change" under "Adjusted Operating
    # Profit").
    quarter_years = (
        not day
        and bool(document_day)
        and document_months in (3, 6, 9)
        and _year_pair(values)
    )
    out = {}
    for j in range(first, width):
        segments: list[str] = []
        for row_texts in texts:
            text = row_texts.get(j, "")
            if text and (not segments or segments[-1] != text):
                segments.append(text)
        header = " | ".join(segments)
        dated = _dated(header, day, months)
        if dated == header and not day and document_day and months_of(header):
            # "Three Months | 2025" under a title that names no day: the
            # day the document's other tables are dated by.
            dated = _dated(header, document_day)
        elif dated == header and quarter_years and is_year(split_footnote(header)[0]):
            dated = _dated(header, document_day, document_months)
        period = yoy_period(dated) or read_period(dated)
        if (
            day
            and dated == header
            and period.period_end is None
            and (period.fiscal_label or "").startswith("FY")
            and not _SAYS_YEAR.search(header)
        ):
            # Under "Three months ended March 31, 2017 and 2016", "Revenue
            # | 2016" is not fiscal 2016: the title dates it, the header
            # does not say how, so it is left unplaced.
            period = Period(months=period.months)
        kind = column_kind(header, period)
        if (
            kind == "period"
            and period.period_end is None
            and not (period.fiscal_label or "").startswith("Q")
            and (named := _measure_period(header, day or document_day, months))
        ):
            # A column that names a measure or member between its span and
            # year: dated, as a column only a mapping that names it reads.
            period, kind = named, "other"
        elif kind == "period" and span_over and _names_member(header, span_over):
            # The same, where the span line above gives the span: Microsoft's
            # "Three Months Ended March 31, | 2026 | As Reported (GAAP)".
            kind = "other"
        out[j] = _Column(
            header=header,
            kind=kind,
            period=period,
            scale=scale_in(header),
            currency=currency_in(header),
            percent="%" in header,
        )
    return _year_over_year(_growth_of_measures(_shares_of_sales(out)), title_year)


#: A change column's own header that says only "growth", with a basis
#: ("Growth (Local)", "Growth (Nominal USD)"), or names its measure first
#: ("Purchase Trans. Growth").
_GROWTH = re.compile(r"(?:(?P<measure>.*\S)\s+)?growth(?:\s*\([^()]*\))?", re.I)


def _words(text: str) -> str:
    """The words and figures of a text, without case or punctuation."""
    return " ".join(re.findall(r"[a-z0-9]+", text.casefold()))


#: A column of each line's share of sales or revenue, beside the amounts:
#: "% of Sales", "% of | Sales", "As a % of net revenue".
_SHARE_OF_SALES = re.compile(
    r"(?:as\s+a\s+)?(?:%|percent(?:age)?)\s+of\s+(?:total\s+)?(?:net\s+)?"
    r"(?:sales|revenues?)",
    re.I,
)


def _shares_of_sales(columns: dict[int, _Column]) -> dict[int, _Column]:
    """A column of shares of sales takes the period of the amounts it
    divides, as kind ``other`` (parser 46).

    TSMC's 2002-2005 management reports print "Q4 2004 | USD", "Q4 2004 |
    NTD", "% of | Sales", "Q4 2003 | NTD" under "Year over Year
    Comparison": the shares are of the amounts in the column just before
    them, which is a period column under the same header group. The column
    stays ``other``, read only by a mapping whose pattern names it, since
    its cells are no amounts of their rows' lines; a share column with a
    period of its own, or none before it under its group, is left alone.
    """
    out = dict(columns)
    for j, column in columns.items():
        if (
            column.kind != "other"
            or column.period.period_end
            or column.period.fiscal_label
        ):
            continue
        parts = [s.strip() for s in column.header.split("|") if s.strip()]
        own, group = None, parts
        for n in (1, 2):
            if len(parts) >= n and _SHARE_OF_SALES.fullmatch(" ".join(parts[-n:])):
                own, group = " ".join(parts[-n:]), parts[:-n]
                break
        if own is None:
            continue
        left = columns.get(j - 1)
        if left is None or left.kind != "period":
            continue
        left_parts = [s.strip() for s in left.header.split("|") if s.strip()]
        if left_parts[: len(group)] != group or len(left_parts) <= len(group):
            continue
        if column.period.months not in (None, left.period.months):
            continue
        out[j] = replace(column, period=left.period)
    return out


def _growth_of_measures(columns: dict[int, _Column]) -> dict[int, _Column]:
    """A growth column inside a dated group of measures is the measure's
    change over the year, and is named after it.

    Mastercard's and Visa's operating performance tables head one period's
    block "Three Months Ended September 30, 2026", then "GDV (Bil.) |
    Growth (USD) | Growth (Local) | Purchase Volume (Bil.) | Growth (Local)
    | ... | Cash Volume (Bil.) | Growth (Local)": each growth column grows
    the measure column before it, over the same period a year earlier, and
    three of them read "Growth (Local)" alone. Such a column takes the
    measure's header before its own ("... | GDV (Bil.) | Growth (Local)")
    and the kind ``yoy``, on the group's period. A growth column that names
    its measure ("Purchase Trans. Growth") keeps its header where the column
    before it is that measure's. Only a column whose period has a date and a
    span, under the same header group as a measure column of that period
    before it, with nothing but other growth columns between.
    """
    out = dict(columns)
    for j, column in columns.items():
        if column.kind != "change" or column.period.period_end is None:
            continue
        if column.period.months is None:
            continue
        segments = [s.strip() for s in column.header.split("|")]
        measure: Optional[_Column] = None
        for k in sorted((k for k in columns if k < j), reverse=True):
            before = columns[k]
            if before.kind == "change" and before.period == column.period:
                continue
            if before.kind == "period" and before.period == column.period:
                measure = before
            break
        if measure is None:
            continue
        theirs = [s.strip() for s in measure.header.split("|")]
        shared = 0
        while (
            shared < min(len(segments), len(theirs)) - 1
            and segments[shared] == theirs[shared]
        ):
            shared += 1
        if shared == 0:
            continue
        own = " ".join(split_footnote(s)[0] for s in segments[shared:])
        named = " ".join(theirs[shared:])
        found = _GROWTH.fullmatch(own)
        if not found or not re.search(r"[A-Za-z]", named) or has_period_words(named):
            continue
        if found["measure"]:
            if not _words(named).startswith(_words(found["measure"])):
                continue
            header = column.header
        else:
            header = " | ".join([*segments[:shared], named, own])
        out[j] = replace(column, header=header, kind="yoy")
    return out


def _with_periods_above(
    columns: dict[int, _Column],
    block: list[_Row],
    above: list[_Row],
    width: int,
    first: int,
    fill: bool,
    day: Optional[str],
    months: Optional[int] = None,
    document_day: str = "",
    document_months: Optional[int] = None,
) -> tuple[dict[int, _Column], list[_Row]]:
    """A header repeated in the body keeps the periods it leaves out.

    A data sheet prints its quarters once, over the segments' units and
    revenue, and over the products' rows repeats only "Units K | Rev $M"
    and the change columns, so the products' figures had no period; a
    segment table prints "Three Months" and "Twelve Months" once, over its
    revenue, and over its expenses and operating profit repeats only the
    years. A header block in the body that names no period and repeats a
    heading of the header above it takes each column's period from the
    rows of that header that name one, but for rows it repeats whole,
    where they date the column (parser 41). The kept columns are dated as
    the block's own are, by the title's span and the document's day and
    span. Returns the columns and the rows they were read from, so the next
    block repeated keeps them too.
    """
    if not above or any(r is a for r in block for a in above):
        return columns, block
    if any(c.period.found for c in columns.values()):
        return columns, block
    own = {t for r in block for t in r.texts.values()}
    if not own & {t for r in above for t in r.texts.values()}:
        return columns, block
    dated = [
        r
        for r in above
        if any(read_period(t).found for t in r.texts.values())
        and not set(r.texts.values()) <= own
    ]
    if not dated:
        return columns, block
    kept = _columns(
        dated + block,
        width,
        first,
        fill,
        day,
        months=months,
        document_day=document_day,
        document_months=document_months,
    )
    return {
        j: kept[j] if kept[j].period.found else column for j, column in columns.items()
    }, dated + block


#: A change column's own segment when it says nothing but "change":
#: "Percent Change", "% Chg", "% Increase (Decrease)", "Growth", and a
#: change that says which sign is favorable ("% Change Favorable
#: (Unfavorable)"), which names no basis.
_CHANGE_BASIS = re.compile(r"\s*\([A-Za-z][A-Za-z .-]*\)$")
#: A header segment that only says the change is a percentage.
_PERCENT_ALONE = re.compile(r"%|percent(?:age)?", re.I)


def _without_marks(text: str) -> str:
    """A header's words without its footnote marks, wherever they sit: a
    superscript inside a parenthetical as well as one at the end."""
    text = normalize(_SUPERSCRIPTS.sub(" ", text)).replace(" )", ")")
    return split_footnote(text)[0]


_PLAIN_CHANGE = re.compile(
    r"(?:%|percent(?:age)?)?\s*"
    r"(?:change|chg\.?|growth|increase\s*(?:/\s*)?\(?decrease\)?"
    r"|inc\.?\s*(?:/\s*)?\(?\s*dec\.?\s*\)?)"
    r"(?:\s+favou?rable\s*/?\s*\(\s*unfavou?rable\s*\))?",
    re.I,
)


#: A change column that names the year it is from: "% Change in NT$ from
#: 2023".
_FROM_YEAR = re.compile(r"\bfrom\s+(?:FY\s?)?((?:19|20)\d\d)\s*$", re.I)


def _year_before(columns: dict[int, _Column], j: int, year: int) -> Optional[Period]:
    """The year ``year`` as the nearest period column before column ``j``
    prints it, or None where that column is another period."""
    for k in sorted((k for k in columns if k < j), reverse=True):
        c = columns[k]
        if c.kind in ("change", "yoy"):
            continue
        if c.kind != "period":
            return None
        p = c.period
        if p.months not in (None, 12):
            return None
        if p.period_end is not None:
            return p if p.period_end.year == year else None
        return p if p.fiscal_label == f"FY {year}" else None
    return None


def _unscaled_segments(header: str) -> list[str]:
    """A header's segments without those that only state the scale: Meta's
    10-Qs print "(in millions, except percentages)" under every column,
    "% change" included, so it is no column's own words (parser 45)."""
    parts = [s.strip() for s in header.split("|")]
    kept = [p for p in parts if not _is_scale_part(p)]
    return kept or parts


#: Two fiscal labels set against each other: "Q1-06 vs Q1-05", "Q3'26 vs.
#: Q3'25".
_LABELS_COMPARED = re.compile(
    r"(?P<a>\S+(?:\s\d{2,4})?)\s+vs\.?\s+(?P<b>\S+(?:\s\d{2,4})?)", re.I
)


def _labels_compared(header: str) -> Optional[Period]:
    """The later of two fiscal periods a change header sets against each
    other, where they are the same quarter or fiscal year a year apart:
    AMD's 2006-2008 releases head "Change | Q1-06 vs Q1-05" beside "Q1-06 vs
    Q4-05" (parser 45), which stays a change. Only its percent cells are
    dated."""
    for part in header.split("|"):
        found = _LABELS_COMPARED.fullmatch(part.strip())
        if found is None:
            continue
        if any(is_year(found.group(g)) for g in ("a", "b")):
            # "2014 vs. 2013": bare years stay a change.
            return None
        a, b = (read_period(found.group(g)).fiscal_label for g in ("a", "b"))
        if not a or not b:
            return None
        (qa, ya), (qb, yb) = (label.rsplit(" ", 1) for label in (a, b))
        if qa != qb or abs(int(ya) - int(yb)) != 1:
            return None
        return read_period(found.group("a") if int(ya) > int(yb) else found.group("b"))
    return None


def _year_over_year(
    columns: dict[int, _Column], title_year: Optional[int] = None
) -> dict[int, _Column]:
    """A plain change column beside the two years it compares is ``yoy``.

    Walmart's income statement heads its columns "Three Months Ended |
    January 31, | 2026", "... | 2025" and "... | Percent Change": the
    change is over the year to the later column's date. It is dated so only
    where the columns under its own header group are exactly two, of one
    span, a year apart; anything else stays ``change``. A table with no
    header group is one group: S&P Global's first-quarter tables head
    theirs "2025", "2024" and "% Change", the span read from the table.
    """
    out = dict(columns)
    for j, column in columns.items():
        if column.kind != "change":
            continue
        base = next(
            (
                m
                for s in column.header.split("|")
                if (m := _FROM_YEAR.search(s.strip()))
            ),
            None,
        )
        if base:
            # A change that names the year it is from ("% Change in NT$ from
            # 2023", TSMC's 20-F) is the change to the year after it, where
            # the nearest period column before it is that year.
            late = _year_before(columns, j, int(base.group(1)) + 1)
            if late is not None:
                out[j] = replace(column, kind="yoy", period=late)
            continue
        named = _named_year_over_year(columns, column)
        if named is not None:
            out[j] = replace(column, kind="yoy", period=named)
            continue
        compared = _labels_compared(column.header)
        if compared is not None:
            out[j] = replace(column, yoy_percent=compared)
            continue
        prior = _from_prior_period(columns, column)
        if prior is not None:
            out[j] = replace(column, yoy_percent=prior)
            continue
        short = _short_year_over_year(columns, column, title_year)
        if short is not None:
            out[j] = replace(column, yoy_percent=short)
            continue
        to_year = _change_to_year(columns, j)
        if to_year is not None:
            out[j] = replace(column, yoy_percent=to_year)
            continue
        parts = _unscaled_segments(column.header)
        # A change read only once its scale line is left out dates its
        # percent cells alone: NVIDIA's 10-Qs head dollar changes "Change |
        # (in millions)".
        scaled = parts != [s.strip() for s in column.header.split("|")]

        def dated_to(late: Period, column: _Column = column) -> _Column:
            if scaled:
                return replace(column, yoy_percent=late)
            return replace(column, kind="yoy", period=late)

        # A header broken over two rows is one segment: "% Change Favorable"
        # over "(Unfavorable)" names no basis in its parenthetical, and
        # "Percentage" over "Inc./ (Dec.)" (Microsoft's fiscal 2004 10-Qs).
        if (
            len(parts) >= 2
            and (parts[-1].startswith("(") or _PERCENT_ALONE.fullmatch(parts[-2]))
            and _PLAIN_CHANGE.fullmatch(f"{parts[-2]} {parts[-1]}")
        ):
            parts = [*parts[:-2], f"{parts[-2]} {parts[-1]}"]
        *group, own = parts
        # A basis in parentheses after it is the change's own: "% Change
        # (Constant Currency)" beside "% Change" (Uber's segment revenue).
        # "% Increase (Decrease)" is plain as it stands, before a
        # parenthetical is read as a basis. A footnote mark inside the
        # basis is no part of it: "% Change (Constant Currency ⁽¹⁾)" (Uber's
        # releases and 10-Ks from 2019).
        own_text = _without_marks(own)
        if _YEAR_ON_YEAR.fullmatch(own_text.rstrip("*† ")):
            late = _labelled_year_pair(columns, j)
            if late is not None and column.period.months in (None, late.months):
                out[j] = replace(column, kind="yoy", period=late)
            elif late is None and (late := _labelled_year_pair(columns, j, title_year)):
                # Bare years under the title's fiscal year date its percent
                # cells alone, as the D9 rules do.
                out[j] = replace(column, yoy_percent=late)
            continue
        if not (
            _PLAIN_CHANGE.fullmatch(own_text)
            or _PLAIN_CHANGE.fullmatch(_CHANGE_BASIS.sub("", own_text))
        ):
            continue
        dated = [
            c.period
            for c in columns.values()
            if c.kind == "period"
            and c.period.period_end is not None
            and _unscaled_segments(c.header)[:-1] == group
        ]
        if not dated:
            late = _labelled_pair_before(columns, j) or (
                _dated_pair_before(columns, j) if not group else None
            )
            if late is not None and column.period.months in (None, late.months):
                out[j] = dated_to(late)
            elif late is None and (
                late := _labelled_pair_before(columns, j, title_year, repeats=True)
            ):
                out[j] = replace(column, yoy_percent=late)
            elif late is None and not group and (left := _between_years(columns, j)):
                out[j] = replace(column, yoy_percent=left)
            elif late is None and not group and (left := _after_years(columns, j)):
                out[j] = replace(column, yoy_percent=left)
            continue
        if len(dated) != 2 or dated[0].months != dated[1].months:
            continue
        early, late = sorted(dated, key=lambda p: cast(date, p.period_end))
        days = (cast(date, late.period_end) - cast(date, early.period_end)).days
        if not 360 <= days <= 371:
            continue
        if sum(c.header == column.header for c in columns.values()) > 1:
            # Two changes headed alike under one pair of years are each
            # year's own ("2009 | Percent of Total | Percent Change | 2008 |
            # ... | Percent Change", Walmart's 10-Q segment tables): only the
            # one after the later year is its change.
            before = [
                c.period
                for k, c in sorted(columns.items())
                if k < j
                and c.kind == "period"
                and c.period.period_end is not None
                and _unscaled_segments(c.header)[:-1] == group
            ]
            if not before or before[-1] != late:
                continue
        if column.period.months not in (None, late.months):
            continue
        out[j] = dated_to(late)
    return out


#: Two years a change column compares, in either order: "2025 vs. 2024",
#: "’25 vs ’24", "2017 vs. 2018", "2005 versus 2004", "2023 to 2024"
#: (Uber's and Meta's 10-Ks, parser 46).
_YEARS_COMPARED = re.compile(
    r"(?<![\d$])(?P<a>(?:19|20)\d\d|['’‘]\d\d)\s+(?:vs\.?|versus|to)\s+"
    r"(?P<b>(?:19|20)\d\d|['’‘]\d\d)(?![\d%])",
    re.I,
)
#: A change column's own words beside the years: "% Change", "Percent
#: Increase (Decrease)", "Reported Change". A dollar change, a basis
#: ("Constant Currency Change") or anything else is not.
_CHANGE_WORDS = re.compile(
    r"(?:reported\s+)?(?:%|percent(?:age)?)?\s*"
    r"(?:change|chg\.?|growth|increase\s*(?:/\s*)?\(?\s*decrease\s*\)?)?",
    re.I,
)
#: A year printed on its own beside the change words: "Percent Increase
#: (Decrease) | 2013", "2024 Increase/ (Decrease)".
_CHANGE_AND_YEAR = re.compile(
    r"(?P<pre>[^|]*?)\s*(?<![\d$])(?P<y>(?:19|20)\d\d)(?!\d)\s*(?P<post>[^|]*)"
)


def _two_digit_year(text: str) -> int:
    digits = text.lstrip("'’‘")
    year = int(digits)
    return year if year > 99 else (2000 + year if year < 70 else 1900 + year)


def _column_year(period: Period) -> Optional[int]:
    if period.period_end is not None:
        return period.period_end.year
    found = _FISCAL.fullmatch(period.fiscal_label or "")
    return int(found["y"]) if found and found["q"] == "FY" else None


def _years_of_change(header: str) -> Optional[tuple[int, int]]:
    """The later and earlier year a change column's own header names, or
    None. Segments that only state a span, a day or the scale are the
    group's, not the column's own words."""
    own = [
        s.strip()
        for s in header.split("|")
        if s.strip() and not _is_scale_part(s.strip())
    ]
    if (
        _OTHER_BASIS.search(header)
        or "$" in header
        or re.search(r"\bdollar", header, re.I)
    ):
        return None
    found: Optional[tuple[int, int]] = None
    words = []
    for segment in own:
        text = split_footnote(segment)[0].strip()
        vs = _YEARS_COMPARED.search(text)
        if vs:
            if found:
                return None
            a, b = _two_digit_year(vs["a"]), _two_digit_year(vs["b"])
            if abs(a - b) != 1:
                return None
            found = (max(a, b), min(a, b))
            words.append(text[: vs.start()] + " " + text[vs.end() :])
            continue
        if is_year(text) and not found:
            found = (int(text), int(text) - 1)
            continue
        alone = _CHANGE_AND_YEAR.fullmatch(text)
        if (
            alone
            and not found
            and _CHANGE_WORDS.fullmatch(f"{alone['pre']} {alone['post']}".strip())
            and (alone["pre"].strip() or alone["post"].strip())
        ):
            found = (int(alone["y"]), int(alone["y"]) - 1)
            words.append(f"{alone['pre']} {alone['post']}")
            continue
        if has_period_words(text) and not re.search(r"\bvs\b|\bversus\b", text, re.I):
            # The group's span ("Three Months Ended September 30,").
            continue
        words.append(text)
    said = [w.strip() for w in words if w.strip()]
    if found is None or not said:
        return None
    if not all(_CHANGE_WORDS.fullmatch(w) for w in said):
        return None
    return found


#: A basis that makes a change no plain change over the year.
_OTHER_BASIS = re.compile(
    r"constant\s+currency|\bcc\b|\bfxn?\b|\bf/x\b|currency|exchange|\badjust"
    r"|\borganic\b|\bpro\s*forma\b|\bexcluding\b|\bdue\s+to\b|\bimpact\b|\beffect\b"
    r"|\bnon-?\s*gaap\b"
    r"|\bsequential\b|\bq/q\b|\bqoq\b|\bpoints?\b|\bbps\b",
    re.I,
)


def _period_of_year(
    columns: dict[int, _Column], j: int, year: int, months: Optional[int]
) -> Optional[Period]:
    """The period of the column nearest ``j`` that prints ``year``, before
    it first, of the span ``months`` where that is known."""
    order = sorted((k for k in columns if k < j), reverse=True) + sorted(
        k for k in columns if k > j
    )
    for k in order:
        c = columns[k]
        if c.kind != "period" or _column_year(c.period) != year:
            continue
        if months is not None and c.period.months != months:
            continue
        return c.period
    return None


def _change_to_year(columns: dict[int, _Column], j: int) -> Optional[Period]:
    """The period a change column that names its years grows to (parser 45).

    S&P Global's 10-K MD&A heads its segment tables "Years ended December
    31, | 2025 | 2024 | 2023 | % Change | ’25 vs ’24 | % Change | ’24 vs
    ’23", SoFi's 10-Qs "Three Months Ended June 30, | 2021 | 2020 | 2021 vs
    2020 % Change", and Mastercard's 10-Ks "2013 | 2012 | 2011 | Percent
    Increase (Decrease) | 2013 | 2012": each change is to the later year it
    names, against the year before. It takes the period of the table's
    column of that year, the nearest one before it first, where the table
    also prints the year before on the same span. A dollar change, a change
    on another basis or sequential, and a header with words beside the
    change are left alone.
    """
    column = columns[j]
    years = _years_of_change(column.header)
    if years is None:
        return None
    late, early = years
    found = _period_of_year(columns, j, late, column.period.months)
    if found is None or _period_of_year(columns, j, early, found.months) is None:
        return None
    return found


def _between_years(columns: dict[int, _Column], j: int) -> Optional[Period]:
    """The period of the column left of a plain change column, where the
    column right of it is the year before (parser 45).

    Apple's 10-Ks head their tables "2014 | Change | 2013 | Change | 2012":
    each change is to the year on its left, against the year on its right.
    Both neighbours must be period columns of one span a year apart, the
    later on the left.
    """
    left, right = columns.get(j - 1), columns.get(j + 1)
    if left is None or right is None or left.kind != "period" or right.kind != "period":
        return None
    a, b = left.period, right.period
    if a.months != b.months:
        return None
    if a.period_end is not None and b.period_end is not None:
        days = (a.period_end - b.period_end).days
        return a if 360 <= days <= 371 else None
    ya, yb = _column_year(a), _column_year(b)
    if a.period_end is None and b.period_end is None and ya and yb and ya - yb == 1:
        return a
    return None


def _after_years(columns: dict[int, _Column], j: int) -> Optional[Period]:
    """The period of the column left of a plain change column, where the
    period column before that one, change columns aside, is the year
    before (parser 46).

    Microsoft's fiscal 2004 10-K heads its segment tables "2002 | 2003 |
    Percentage inc./ (dec.) | 2004 | Percentage inc./ (dec.)": each change
    follows the later of the two years it compares. Every change column of
    the table must read so, and none may be followed by another change, so
    a 10-K's three years followed by two changes, or "2024 | Change | 2025
    | Change", says nothing of which pair each is.
    """
    changes = [k for k, c in columns.items() if c.kind == "change"]
    if j not in changes:
        return None
    found = {k: _after_year_pair(columns, k) for k in changes}
    return found[j] if all(found.values()) else None


def _after_year_pair(columns: dict[int, _Column], j: int) -> Optional[Period]:
    """The period of the column left of column ``j`` where the period
    column before that one, change columns aside, is the year before."""
    left, after = columns.get(j - 1), columns.get(j + 1)
    if left is None or left.kind != "period":
        return None
    if after is not None and after.kind in ("change", "yoy"):
        return None
    before = next(
        (
            columns[k]
            for k in sorted((k for k in columns if k < j - 1), reverse=True)
            if columns[k].kind not in ("change", "yoy")
        ),
        None,
    )
    if before is None or before.kind != "period":
        return None
    a, b = left.period, before.period
    if a.months != b.months:
        return None
    if a.period_end is not None and b.period_end is not None:
        days = (a.period_end - b.period_end).days
        return a if 360 <= days <= 371 else None
    ya, yb = _column_year(a), _column_year(b)
    if a.period_end is None and b.period_end is None and ya and yb and ya - yb == 1:
        return a
    return None


#: A header that spells out that its change is over the year: "Year/Year
#: Change", "Year-over-Year". The short forms ("Y/Y", "YoY") are dated the
#: same way on their percent cells only (``_short_year_over_year``):
#: measured on every company's documents, 3,911 of 3,941 such cells whose
#: row prints both periods agree with them (NVIDIA 30 of 30, TSMC 476 of
#: 477), the rest rounding and percentage points.
_SAYS_YEAR_OVER_YEAR = re.compile(
    r"\byear\s*/\s*year\b|\byear[\s-]+over[\s-]+year\b", re.I
)


#: A change against the period a table compares with: "% Change from Prior
#: Period | As Reported".
_FROM_PRIOR_PERIOD = re.compile(
    r"change\s+from\s+prior\s+period\s*(?:\|\s*as\s+reported\s*)?$", re.I
)


def _from_prior_period(
    columns: dict[int, _Column], column: _Column
) -> Optional[Period]:
    """A change "from prior period" is over the year where the table's two
    periods are a year apart (parser 45).

    Alphabet's releases from Q4 2022 print revenues by geography twice, once
    against the quarter a year back and once against the quarter before,
    each table's change headed "Quarter Ended September 30, 2026 | % Change
    from Prior Period | As Reported". The table's period columns must be
    exactly two, of one span, the later on the change's own date where it
    prints one, 360 to 371 days apart; the change against the quarter before
    stays a change.
    """
    if not _FROM_PRIOR_PERIOD.search(split_footnote(column.header)[0]):
        return None
    periods = []
    for c in columns.values():
        if c.kind == "period" and c.period not in periods:
            periods.append(c.period)
    if len(periods) != 2 or any(p.period_end is None for p in periods):
        return None
    early, late = sorted(periods, key=lambda p: cast(date, p.period_end))
    if early.months != late.months:
        return None
    if column.period.period_end not in (None, late.period_end):
        return None
    days = (cast(date, late.period_end) - cast(date, early.period_end)).days
    return late if 360 <= days <= 371 else None


#: The short forms of a change over the year: "Y/Y", "YoY", "YOY".
_SHORT_YEAR_OVER_YEAR = re.compile(r"\by\s*/\s*y\b|\byoy\b", re.I)


def _short_year_over_year(
    columns: dict[int, _Column], column: _Column, title_year: Optional[int] = None
) -> Optional[Period]:
    """A "Y/Y" or "YoY" column dated as "Year/Year Change" is, on its
    percent cells only (parser 45)."""
    if not _SHORT_YEAR_OVER_YEAR.search(column.header):
        return None
    if _OTHER_BASIS.search(_SHORT_YEAR_OVER_YEAR.sub(" ", column.header)):
        return None
    return _named_year_over_year(columns, column, short=True, title_year=title_year)


def _named_year_over_year(
    columns: dict[int, _Column],
    column: _Column,
    short: bool = False,
    title_year: Optional[int] = None,
) -> Optional[Period]:
    """The period a change column that says it is over the year ends on,
    where the table's periods hold one such pair (parser 41).

    Apple's data sheets head their columns "Q3'06 Actual | Q4'05 Actual |
    Q4'06 Actual | Sequential Change | Year/Year Change": the year's change
    is to the one quarter whose quarter a year before is in the table too.
    Only fiscal periods count (a quarter or a fiscal year the headers name,
    or a date), every column of the table, each period once; two such pairs
    or none leave the column a change. Bare years count under a title that
    names the later fiscal year (parser 46): TSMC's "TSMC’s 2005 results"
    over "2005 | Amount*", "2004 | Amount" and "YoY | Inc. (Dec.)%".
    """
    if not short and not _SAYS_YEAR_OVER_YEAR.search(column.header):
        return None
    if column.period.found:
        return None
    periods: list[Period] = []
    for c in columns.values():
        if c.kind == "period" and c.period not in periods:
            periods.append(c.period)
    pairs = []
    for late in periods:
        for early in periods:
            if late.months != early.months:
                continue
            if late.months is None and not (
                title_year is not None and late.fiscal_label == f"FY {title_year}"
            ):
                continue
            if late.fiscal_label and early.fiscal_label:
                a = _FISCAL.fullmatch(late.fiscal_label)
                b = _FISCAL.fullmatch(early.fiscal_label)
                if a and b and a["q"] == b["q"] and int(a["y"]) - int(b["y"]) == 1:
                    pairs.append(late)
            elif late.period_end and early.period_end:
                if 360 <= (late.period_end - early.period_end).days <= 371:
                    pairs.append(late)
    return pairs[0] if len(pairs) == 1 else None


_FISCAL = re.compile(r"(?P<q>Q[1-4]|FY) (?P<y>\d{4})")
#: A header that names its quarter or fiscal year ("Q4 FY20", "FY20"), not a
#: bare year, which a quarter's table prints too.
_NAMES_FISCAL = re.compile(r"\b(?:Q[1-4]|[1-4]Q|FY|F)\s*'?\d{2,4}\b|\bFY\b", re.I)


def _labelled_pair_before(
    columns: dict[int, _Column],
    j: int,
    title_year: Optional[int] = None,
    repeats: bool = False,
) -> Optional[Period]:
    """The later of the two fiscal periods a change column follows.

    Walmart's "Key results" table heads its columns "Q4 FY20 | Q4 FY19 |
    Change | Change | FY20 | FY19 | Change | Change": no dates and no header
    groups, so each change is read against the two columns just before it,
    with only change columns between. Both headers must name a quarter or a
    fiscal year ("Q4 FY20", "FY20"), and the same one a year apart. A bare
    year counts only where the table's title names that later fiscal year
    and no quarter (Broadcom's "Fiscal Year 2020 Financial Highlights",
    parser 45), since a quarter's table prints bare years too. With
    ``repeats``, a column that repeats the label just read is the same
    period's second measure and is passed over: Broadcom's segment tables
    print each quarter's amount and its share of revenue, "Q2 20 | Q2 20 |
    Q2 19 | Q2 19 | Change". Either reading dates the change's percent
    cells alone.
    """
    before = sorted(k for k in columns if k < j)
    pair: list[Period] = []
    bare = False
    for k in reversed(before):
        c = columns[k]
        if c.kind == "change" and not pair:
            continue
        own = c.header.split("|")[-1].strip()
        if repeats and pair and c.kind == "period" and c.period == pair[-1]:
            continue
        year = c.kind == "period" and is_year(split_footnote(own)[0])
        if (
            c.kind != "period"
            or c.period.period_end is not None
            or not (_NAMES_FISCAL.search(own) or (year and title_year is not None))
        ):
            break
        bare = bare or year
        pair.append(c.period)
        if len(pair) == 2:
            break
    if len(pair) != 2:
        return None
    a, b = (_FISCAL.fullmatch(p.fiscal_label or "") for p in pair)
    if not a or not b or a["q"] != b["q"] or abs(int(a["y"]) - int(b["y"])) != 1:
        return None
    if bare and (a["q"] != "FY" or max(int(a["y"]), int(b["y"])) != title_year):
        return None
    return pair[0] if int(a["y"]) > int(b["y"]) else pair[1]


#: A change column whose header names the comparison as over the year:
#: "Y/Y", "YoY", "Y-o-Y", "Year over year", with a "%" or "change".
_YEAR_ON_YEAR = re.compile(
    r"(?:%\s*)?(?:change\s+)?(?:y\s*/\s*y|yoy|y-o-y|year[- ]over[- ]year)"
    r"(?:\s*(?:%|change))?",
    re.I,
)


def _labelled_year_pair(
    columns: dict[int, _Column], j: int, title_year: Optional[int] = None
) -> Optional[Period]:
    """The later of the one pair of fiscal periods a year apart among the
    labelled columns a year-over-year change column follows.

    A summary heads "Q3 FY27 | Q2 FY27 | Q3 FY26 | Q/Q | Y/Y": the change
    that says it is over the year compares the quarter with the same
    quarter a year back, whatever columns stand between. The run of
    columns naming a quarter or a fiscal year right before it, with only
    change columns between, must hold exactly one such pair. Bare years
    count as in ``_labelled_pair_before``, under a title that names the
    later fiscal year: Broadcom's "Fiscal Year 2016 Financial Results" over
    "2016 | 2015 | Change Y/Y".
    """
    run: list[Period] = []
    bare = False
    for k in sorted((k for k in columns if k < j), reverse=True):
        c = columns[k]
        if c.kind in {"change", "yoy"} and not run:
            continue
        own = c.header.split("|")[-1].strip()
        year = c.kind == "period" and is_year(split_footnote(own)[0])
        if (
            c.kind != "period"
            or c.period.period_end is not None
            or not (_NAMES_FISCAL.search(own) or (year and title_year is not None))
        ):
            break
        bare = bare or year
        run.append(c.period)
    labelled = [
        (p, found)
        for p in run
        if (found := _FISCAL.fullmatch(p.fiscal_label or "")) is not None
    ]
    pairs = [
        (later, earlier)
        for later, a in labelled
        for earlier, b in labelled
        if a["q"] == b["q"] and int(a["y"]) - int(b["y"]) == 1
    ]
    if len(pairs) != 1:
        return None
    later = _FISCAL.fullmatch(pairs[0][0].fiscal_label or "")
    if bare and (not later or later["q"] != "FY" or int(later["y"]) != title_year):
        return None
    return pairs[0][0]


def _dated_pair_before(columns: dict[int, _Column], j: int) -> Optional[Period]:
    """The later of the two dated columns a change column with no header
    group of its own follows.

    Uber's segment revenue tables group "2025 | 2026" under "Three Months
    Ended September 30," and print "% Change" and "% Change (Constant
    Currency)" after the group, under nothing. The two columns just before
    it, with only change columns between, must be of one span and a year
    apart. A third dated column of that span before them makes it a 10-K's
    change between three years, which says nothing of which pair it is.
    """
    pair: list[Period] = []
    for k in sorted((k for k in columns if k < j), reverse=True):
        c = columns[k]
        if c.kind in {"change", "yoy"} and not pair:
            continue
        if c.kind != "period" or c.period.period_end is None:
            break
        pair.append(c.period)
        if len(pair) == 3:
            break
    if len(pair) == 3 and pair[2].months == pair[0].months:
        return None
    pair = pair[:2]
    if len(pair) != 2 or pair[0].months != pair[1].months:
        return None
    early, late = sorted(pair, key=lambda p: cast(date, p.period_end))
    days = (cast(date, late.period_end) - cast(date, early.period_end)).days
    return late if 360 <= days <= 371 else None


_LEAD = re.compile(
    r"\b(?:to|for)\s+(?:the\s+)?(?P<span>(?:three|six|nine|twelve)\s+months|years?)"
    r"\s+ended\s+(?P<date>[A-Z][a-z]+\.?\s+\d{1,2},\s*(?:19|20)\d\d)"
    r"\s*:\s*(?:\([^)]*\)\s*)?$"
)


_LEAD_YEARS = re.compile(
    r"\bfrom\s+(?:fiscal\s+(?:year\s+)?)?(?P<early>(?:19|20)\d\d)"
    r"\s+to\s+(?:fiscal\s+(?:year\s+)?)?(?P<late>(?:19|20)\d\d)"
    r"\s*:\s*(?:\([^)]*\)\s*)?$",
    re.I,
)


def _lead_columns(context: str, first: int, width: int) -> dict[int, _Column]:
    """The one value column of a table with no header row, from its lead-in.

    Some tables print no header at all and say their period in the sentence
    that introduces them: "The following table presents changes in paid
    clicks ... to the three months ended March 31, 2023:" (Alphabet's
    first-quarter 10-Qs), or name the two years it compares ("... from 2021
    to 2022:", its 10-Ks), which is the later fiscal year's. Only a sentence
    ending the context with a colon, and only a table with a single value
    column, is read this way.
    """
    if width - first != 1:
        return {}
    match = _LEAD.search(context.strip())
    years = _LEAD_YEARS.search(context.strip())
    if match:
        span = match.group("span").lower()
        header = (
            f"{span.title()} Ended {match.group('date')}"
            if "month" in span
            else f"Year Ended {match.group('date')}"
        )
    elif years and int(years.group("late")) - int(years.group("early")) == 1:
        # "changes in paid clicks and cost-per-click (expressed as a
        # percentage) from 2021 to 2022:" (Alphabet's 10-Ks from fiscal
        # 2022) is the later fiscal year's.
        header = f"Fiscal Year {years.group('late')}"
    else:
        return {}
    period = read_period(header)
    if period.period_end is None and period.fiscal_label is None:
        return {}
    return {
        first: _Column(
            header=header,
            kind="period",
            period=period,
            scale=scale_in(context),
            currency=currency_in(context),
            percent=False,
        )
    }


def _footnote_cells(rows: list[_Row]) -> set[tuple[int, int]]:
    """Cells that print "(1)" as a footnote mark, not as -1.

    Either the whole column holds nothing but such marks (a footnote column
    between the label and the values), or every other value in the column is
    at least 1,000, where a lone -1 is far less likely than a footnote.
    """
    by_column: dict[int, list[tuple[int, Parsed]]] = {}
    for row in rows:
        if row.kind != "body":
            continue
        for j, p in row.parsed.items():
            if p.value is not None:
                by_column.setdefault(j, []).append((row.index, p))
    out: set[tuple[int, int]] = set()
    for j, cells in by_column.items():
        marks = [(i, p) for i, p in cells if p.footnote_like]
        if not marks:
            continue
        others = [p for _, p in cells if not p.footnote_like]
        # Every parsed cell here has a value (``by_column`` keeps no other).
        if not others or all(abs(cast(Decimal, p.value)) >= 1000 for p in others):
            out.update((i, j) for i, _ in marks)
    return out


def scale_in(text: str) -> Optional[Decimal]:
    """The scale a piece of text states first ("in millions" = 1e6)."""
    found = scale_match(text)
    return found[1] if found else None


def scale_match(text: str) -> Optional[tuple[re.Match[str], Decimal]]:
    """Where a piece of text first states a scale, and the scale."""
    # Every pattern needs a scale word, a parenthesis or "000": most labels
    # have none, and the patterns are slow to rule out.
    if not _MAY_SCALE.search(text):
        return None
    best: Optional[tuple[re.Match[str], Decimal]] = None
    for pattern, scale in _SCALES:
        match = pattern.search(text)
        if match and (best is None or match.start() < best[0].start()):
            best = (match, scale)
    return best


def _except_scales(text: str) -> dict[str, Decimal]:
    """Per-row scales an "except" clause names ("subscribers in thousands")."""
    out: dict[str, Decimal] = {}
    lowered = text.lower()
    at = lowered.find("except")
    if at < 0:
        return out
    clause = lowered[at:].split(")")[0]
    for match in _EXCEPT_IN.finditer(clause):
        word = match.group(1).rstrip("s")
        if word in {"except", "and", "data", "amount", "dollar"}:
            continue
        out[word] = _SCALE_WORDS[match.group(2).rstrip("s")]
    return out


def _row_period(label: str) -> Optional[Period]:
    """The period a row label is, when the label is nothing but a period."""
    if len(label) > 40 or not has_period_words(label):
        return None
    if re.search(r"[a-z]{3,}", re.sub(_PERIOD_WORDS, "", label, flags=re.I)):
        return None
    period = read_period(label)
    if period.period_end is None and period.fiscal_label is None:
        return None
    return period


#: A row label that opens on the year it reports: "2024 As Reported (GAAP)",
#: "Fiscal 2025 As Adjusted"; not a range ("2022 - 2023 Program"), a date's
#: tail ("2009, respectively)") or a figure.
_OPENS_ON_YEAR = re.compile(
    r"^(?:fiscal\s+(?:year\s+)?|fy\s*)?((?:19|20)\d\d)(?=$|\s+[A-Za-z(])", re.I
)


def _year_rows(rows: Sequence[_Row]) -> dict[int, int]:
    """The year each row of figures reports, in a table that sets a period
    against the year before row by row (parser 46).

    Microsoft's constant currency reconciliations print the measures in the
    columns under "Three Months Ended December 31," and the years in the
    rows: "2023 As Reported (GAAP)", "2024 As Reported (GAAP)", then
    "Percentage Change Y/Y (GAAP)", "Constant Currency Impact" and
    "Percentage Change Y/Y Constant Currency", which are the later year's.
    Only where the rows that open on a year name exactly two, a year apart,
    and a change row follows a row of each: a schedule of years ("2018
    Notes", "2019 Notes", "2021 Notes"; amortization by year to come) sets
    nothing against the year before. A row that opens on no year reports
    the year of the row above that does.
    """
    body = [r for r in rows if r.kind == "body"]
    opens = {
        r.index: int(m.group(1))
        for r in body
        if (m := _OPENS_ON_YEAR.match(r.label)) and not _MONTH.search(r.label)
    }
    years = set(opens.values())
    if len(years) != 2 or max(years) - min(years) != 1:
        return {}
    # The change row compares the two: it follows a row of each year.
    both = max(min(i for i, y in opens.items() if y == year) for year in years)
    if not any(
        r.index > both and column_kind(r.label, Period()) == "change" for r in body
    ):
        return {}
    out: dict[int, int] = {}
    year: Optional[int] = None
    for r in body:
        year = opens.get(r.index, year)
        if year is not None:
            out[r.index] = year
    return out


def _on_row_year(
    column: _Column, label: str, unit: str, year: int, years: frozenset[int]
) -> Optional[tuple[Period, str]]:
    """The period and kind of a cell under a column that names a span and
    its day but no year, in a row that names the year (``_year_rows``).

    The row's basis words decide the kind as a column's would: "As
    Reported (GAAP)" is the period, "As Adjusted (non-GAAP)" and "Constant
    Currency Impact" ``other``, "Percentage Change Y/Y" a change, whose
    percent cells are the change over the year where the table prints the
    year before.
    """
    period = column.period
    if (
        column.kind not in ("period", "other")
        or period.months is None
        or period.period_end is not None
        or period.fiscal_label is not None
        or not _MONTH_DAY.search(column.header)
    ):
        return None
    end = read_period(f"{column.header} | {year}").period_end
    if end is None:
        return None
    dated = Period(period_end=end, months=period.months)
    kind = column_kind(f"{column.header} | {label}", dated)
    if kind == "change" and unit == "percent" and year - 1 in years:
        kind = "yoy"
    return dated, kind


def _row_currency(row: _Row) -> Optional[str]:
    for text in row.texts.values():
        code = currency_in(text)
        if code:
            return code
    for group in re.findall(r"\(([^)]*)\)", row.label):
        code = currency_in(group)
        if code:
            return code
    return None


#: A row naming an amount and its per-share figure on either side of a
#: slash ("Non-GAAP net income / earnings per share", "GAAP net loss / EPS").
_AMOUNT_PER_SHARE = re.compile(
    r"^(?P<amount>[^/]*\w[^/]*?)\s*/\s*(?P<per_share>[^/]*\w[^/]*)$"
)


def _amount_columns(
    label: str, row: _Row, columns: dict[int, _Column]
) -> tuple[str, set[int]]:
    """The amount's own label and the grid columns that print it, for a row
    that prints an amount and its per-share figure under each header.

    AMD's reconciliations print "Non-GAAP net income / earnings per share"
    with two figures under every period ("$1,504 | $0.92"), and both read as
    per share. Where the label's first half names no per-share figure and
    its second does, and every header over the row's figures holds exactly
    two of them, the first of each pair is the amount, under the first half
    of the label; the second keeps the row's label. Else nothing changes.
    """
    match = _AMOUNT_PER_SHARE.match(label)
    if not match or _PER_SHARE.search(match["amount"]):
        return label, set()
    if not _PER_SHARE.search(match["per_share"]):
        return label, set()
    under: dict[_Column, list[int]] = {}
    for j in sorted(row.parsed):
        if row.parsed[j].value is None:
            continue
        column = columns.get(j)
        if column is None or not column.header:
            return label, set()
        under.setdefault(column, []).append(j)
    if not under or any(len(js) != 2 for js in under.values()):
        return label, set()
    return match["amount"].strip(), {js[0] for js in under.values()}


#: A financial statement's title: its dashes are nil.
_STATEMENT_TABLE = re.compile(
    r"statements?\s+of\s+(?:consolidated\s+|condensed\s+)*(?:cash\s+flows?"
    r"|operations|income|earnings|comprehensive\s+(?:income|loss)"
    r"|financial\s+(?:position|condition)"
    r"|(?:stockholders|shareholders|shareowners)[’']?\s+equity)"
    r"|balance\s+sheets?|income\s+statements?|cash\s+flows?\s+statements?",
    re.I,
)
#: A dash alone, after a currency sign: "—", "$ —", "$-".
_BARE_DASH = re.compile(r"(?:[$€£¥]|NT\$|US\$)?\s*(?:—|–|-|−|--|---)")


def _row_cells(
    grid: Grid,
    row: _Row,
    path: list[str],
    columns: dict[int, _Column],
    table_scale: Optional[Decimal],
    table_currency: Optional[str],
    exceptions: dict[str, Decimal],
    skip: set[tuple[int, int]],
    row_year: Optional[int] = None,
    years: frozenset[int] = frozenset(),
) -> list[TableCell]:
    out = []
    label = row.label
    section = path[-1] if path else ""
    row_currency = _row_currency(row)
    numbers = [p.value for p in row.parsed.values() if p.value is not None]
    small = bool(numbers) and all(abs(v) <= 100 for v in numbers)
    if _SHARES_USED.search(label) and not _SHARE_MONEY.search(label):
        row_unit = "count"
    elif _PER_SHARE.search(label):
        row_unit = "per_share"
    elif _SHARE_COUNT.search(label) and not _MONEY_WORDS.search(label):
        row_unit = "count"
    elif _SHARES_USED.search(section) and not _SHARE_MONEY.search(section):
        row_unit = "count"
    elif _PER_SHARE.search(section):
        row_unit = "per_share"
    elif _PER_UNIT.search(label):
        row_unit = "per_unit"
    elif _PERCENT_LABEL.search(label) and small and not row_currency:
        row_unit = "percent"
    elif _RATIO_LABEL.search(label) and not row_currency:
        row_unit = "ratio"
    elif (
        _COUNT.search(label)
        and not row_currency
        and not _MONEY_WORDS.search(label)
        and not _MONEY_WORDS.search(section)
    ):
        row_unit = "count"
    else:
        row_unit = None
    row_scale = scale_in(label)
    if row_scale is None and _UNITS_LABEL.search(label):
        row_scale = Decimal(1)
    if row_scale is None:
        for name in reversed(path):
            row_scale = scale_in(name)
            if row_scale:
                break
    if row_scale is None:
        lowered = label.lower()
        for word, scale in exceptions.items():
            if re.search(rf"\b{re.escape(word)}", lowered):
                row_scale = scale
                break
    amount_label, amount_columns = _amount_columns(label, row, columns)
    # A statement prints nil as a dash: "—" beside figures in other columns
    # of the row is 0 (tsla B3, issue 300).
    dash_zero = bool(numbers) and bool(_STATEMENT_TABLE.search(grid.title or ""))
    row_period = _row_period(label)
    if row_period is not None and row_period.months is None:
        months = next(
            (m for m in map(months_of, reversed(path)) if m is not None), None
        )
        row_period = replace(row_period, months=months)
    for j in sorted(row.parsed):
        p = row.parsed[j]
        if (row.index, j) in skip:
            continue
        column = columns.get(j) or _NO_COLUMN
        is_amount = j in amount_columns
        if p.unit:
            unit = p.unit
        elif is_amount:
            unit = "currency"
        elif row_unit == "per_unit":
            unit = "currency"
        elif row_unit:
            unit = row_unit
        elif row_year is not None and _PER_SHARE.search(column.header.split(" | ")[-1]):
            # The measure is the column's where the rows name the years:
            # "Three Months Ended June 30, | Diluted Earnings per Share".
            unit = "per_share"
        elif column.percent and column.kind not in ("period", "forecast"):
            unit = "percent"
        elif _AS_PERCENTAGE.search(column.header):
            unit = "percent"
        elif p.currency or row_currency or column.currency or table_currency:
            unit = "currency"
        else:
            unit = "unknown"
        currency = None
        if unit in {"currency", "per_share"}:
            currency = p.currency or row_currency or column.currency or table_currency
        if is_amount and unit == "currency":
            scale = p.scale or row_scale or column.scale or table_scale or Decimal(1)
        elif unit in {"per_share", "percent", "bps", "ratio"} or row_unit == "per_unit":
            scale = Decimal(1)
        else:
            scale = p.scale or row_scale or column.scale or table_scale or Decimal(1)
        period, kind = column.period, column.kind
        value = p.value
        if (
            value is None
            and dash_zero
            and kind == "period"
            and _BARE_DASH.fullmatch(row.texts[j].strip())
        ):
            value = Decimal(0)
        if column.yoy_percent is not None and unit == "percent":
            period, kind = column.yoy_percent, "yoy"
        if row_year is not None and (
            on_year := _on_row_year(column, label, unit, row_year, years)
        ):
            period, kind = on_year
        if kind == "other" and not period.found and row_period is not None:
            # A transposed table: the periods are the rows ("Jun 30, 2009").
            period, kind = row_period, "period"
        out.append(
            TableCell(
                table_index=grid.index,
                table_title=grid.title,
                row_index=row.index,
                row_label=amount_label if is_amount else label,
                row_path=" > ".join(path),
                column_index=j,
                column_header=column.header,
                column_kind=kind,
                period_end=period.period_end,
                period_months=period.months,
                fiscal_label=period.fiscal_label,
                raw_text=row.texts[j],
                value=value,
                unit=unit,
                currency=currency,
                scale=scale,
                footnote=p.footnote or row.footnote,
            )
        )
    return out
