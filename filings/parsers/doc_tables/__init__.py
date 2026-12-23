"""Numeric cells of the tables in an untagged document.

Earnings releases, shareholder letters, CFO commentary and IR workbooks print
their KPIs and non-GAAP measures in tables that carry no XBRL. This package
turns each table into one :class:`TableCell` per numeric cell, with the
column's period as the header prints it, the row's label and the section
above it, and the scale and unit the table and row state.

Nothing here knows about KPIs: mapping a row to a KPI and a column to a
fiscal period is the refresh's job (``filings/kpis/stages``). The
parser is a pure function of the document's bytes, so its output can be
rebuilt from the blob store at any time.

Front ends build a :class:`Grid` (a table as rows of cell strings, spans
expanded) from HTML, a workbook, a plain-text exhibit or a PDF; :func:`grid_cells`
reads one grid.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import date
from decimal import Decimal
from typing import Optional

#: Bump when a change to the parser changes its output, so stored cells are
#: re-extracted (``make documents-extract`` compares it per document).
#: 46: slides' amount and share pairs, two-period tables checked by their
#: changes, headers of days, short rows skipped, hidden rows the HTML lacks.
#: 47: a span line over a header of measures or bases heads its columns, and
#: the rows of a reconciliation that name its two years date them
#: (``cells._under_span_line``, ``cells._year_rows``; issue 663).
#: 48: change columns the parser had left undated: a footnote mark inside
#: the basis ("% Change (Constant Currency ⁽¹⁾)"), "2023 to 2024 % Change",
#: a header row set short of its figures placed over them, "Inc./(Dec.)",
#: a change after each later year and two changes under one pair of years,
#: a "YoY" change under a title naming the year ("2005 results"), and a
#: share of sales dated by the amounts before it.
PARSER_VERSION = 48


@dataclass(frozen=True)
class Grid:
    """One table: rows of cell texts with column spans expanded.

    ``title`` is the nearest heading or caption above the table (an HTML
    document) or the sheet name (a workbook). ``context`` is text just above
    the table, where scale words such as "(in millions)" often sit.
    """

    index: int
    rows: list[list[str]]
    title: str = ""
    context: str = ""
    #: Raw numbers for a workbook cell, parallel to ``rows``; None in HTML.
    numbers: Optional[list[list[Optional[Decimal]]]] = None
    #: Indent level of each row's label cell, where the source shows it.
    indents: list[int] = field(default_factory=list)
    #: Nothing but page furniture printed between this table and the one
    #: before it: a page number, a repeated scale or "(Unaudited)" line.
    follows: bool = False
    #: The line right above the table when it is nothing but a period ("Q4
    #: 2025", "2025"): the period of a table whose columns name none.
    period_line: str = ""
    #: The day the document's tables are dated by, where their titles name
    #: one (``cells.document_day``): a header of a span and a year ("Three
    #: Months | 2025") under a title that names no day ends on it.
    document_day: str = ""
    #: The one span every dated title of the document names, where they
    #: name one (``cells.document_months``): a first quarter's release dates
    #: every table "Three months ended March 31, 2026 and 2025", and its
    #: reconciliations head bare years under titles that name no period.
    document_months: Optional[int] = None


@dataclass(frozen=True)
class TableCell:
    """One numeric cell, with what its row and column say about it.

    A sentence of prose read as cells (counts listed by place,
    ``filings.documents.place_counts``) has a negative ``table_index``, and
    its ``table_title`` is the sentence, which is what quotes it.
    """

    table_index: int
    table_title: str
    row_index: int
    #: The row's label, whitespace collapsed and footnote marks removed.
    row_label: str
    #: Labels of the section rows above, outermost first, joined by " > ".
    row_path: str
    column_index: int
    #: Every header row's text over this column, joined by " | ".
    column_header: str
    #: ``period`` for a period's value; ``yoy`` for a change over the year to
    #: the period the header names ("Change from Q4 2014 to Q4 2015 (YoY)"),
    #: which carries that period; ``change`` for any other growth, variance
    #: or "% change" column; ``forecast`` for one period's forecast ("Q4'21
    #: Forecast", "Q1 FY2023 Outlook"), which carries that period; ``other``
    #: for anything else (constant currency adjustments, guidance ranges,
    #: notes).
    column_kind: str
    #: The period end the header prints, when it prints a date or a year
    #: with a month (e.g. "Three Months Ended September 30, 2026").
    period_end: Optional[date]
    #: 3, 6, 9 or 12 for "Three/Six/Nine/Twelve Months Ended", 12 for "Year
    #: Ended", weeks converted to the nearest month count (12/16/24/36/52
    #: weeks -> 3/4/6/9/12); 0 for "As of"/"At" balances; None when unknown.
    period_months: Optional[int]
    #: A fiscal period the header names without a date: "Q3 2026",
    #: "Q3'26", "3Q26", "FY2026", "FY26 Q1", "2026" (a bare year). Normalized
    #: to "Q<n> <yyyy>" or "FY <yyyy>". None when the header has a date.
    fiscal_label: Optional[str]
    raw_text: str
    #: The number as printed, sign applied (parentheses or a minus are
    #: negative); not multiplied by ``scale``. None for "—", "n/a", "NM".
    value: Optional[Decimal]
    #: ``currency``, ``per_share``, ``percent``, ``bps``, ``count``,
    #: ``ratio`` or ``unknown``: what the cell, row label and table say.
    unit: str
    #: ISO code in lowercase ("usd", "eur", "twd") when a currency is shown.
    currency: Optional[str]
    #: Multiplier the table or row states ("in millions" = 1e6). 1 for per
    #: share amounts, percentages and ratios, which scale words exclude.
    scale: Decimal
    #: A footnote mark printed beside the value or label, if any.
    footnote: Optional[str]


def html_grids(html: str | bytes) -> list[Grid]:
    """Every table of an HTML document as a grid."""
    from .html import html_grids as _impl

    return _impl(html)


def xlsx_grids(data: bytes) -> list[Grid]:
    """Every sheet of an XLSX workbook as a grid."""
    from .xlsx import xlsx_grids as _impl

    return _impl(data)


def text_grids(data: str | bytes) -> list[Grid]:
    """Every space-aligned table of a plain-text exhibit as a grid."""
    from .text import text_grids as _impl

    return _impl(data)


def pdf_grids(data: bytes) -> list[Grid]:
    """Every table of a PDF's pages as a grid."""
    from .pdf import pdf_grids as _impl

    return _impl(data)


def slide_grids(html: str | bytes, start: int = 0) -> list[Grid]:
    """Every table of a slide deck's hidden text layer as a grid."""
    from .slides import slide_grids as _impl

    return _impl(html, start)


def grid_cells(grid: Grid) -> list[TableCell]:
    """The numeric cells of one grid."""
    from .cells import grid_cells as _impl

    return _impl(grid)


def continued(
    cells: list[TableCell], previous: list[TableCell], follows: bool = False
) -> list[TableCell]:
    """``cells`` with the column headers of the table they continue.

    A statement that runs over a page break is filed as two tables, and the
    second has no header rows (NVIDIA's non-GAAP reconciliation, whose free
    cash flow sits on its second page). A table with no header at all, under
    the same title as the table before it and using only that table's
    columns, takes each column's header, kind and period from it.

    So does one that ``follows`` the table before it, with nothing but a page
    number and the page's repeated scale line between them, whatever title
    it was given: Meta's 2012-2017 releases name their reconciliation in its
    own first row, and its second page took the heading over the section
    above, so its free cash flow and non-GAAP tax rate had no period. Such a
    table uses every column of the one it continues, which has headers to
    give, and takes its title too: an outlook printed right after the
    reconciliation (NVIDIA's "Q2 FY2021 Outlook", two columns under five)
    is a table of its own.
    """
    if not cells or not previous or any(c.column_header for c in cells):
        return cells
    heads: dict[int, TableCell] = {}
    for cell in previous:
        heads.setdefault(cell.column_index, cell)
    columns = {c.column_index for c in cells}
    if cells[0].table_title != previous[0].table_title and not (
        follows and columns == set(heads) and any(c.column_header for c in previous)
    ):
        return cells
    if not columns <= set(heads):
        return cells
    return [
        replace(
            cell,
            table_title=previous[0].table_title,
            column_header=heads[cell.column_index].column_header,
            column_kind=heads[cell.column_index].column_kind,
            period_end=heads[cell.column_index].period_end,
            period_months=heads[cell.column_index].period_months,
            fiscal_label=heads[cell.column_index].fiscal_label,
        )
        for cell in cells
    ]


def grid_cells_after(grid: Grid, previous: list[TableCell]) -> list[TableCell]:
    """The cells of ``grid``, continuing ``previous``, the last table's cells
    that held any, where the grid continues it."""
    # A table follows only the one right before it, not one further up past
    # a table of text.
    follows = (
        grid.follows and bool(previous) and previous[0].table_index == grid.index - 1
    )
    return with_periods_of(continued(grid_cells(grid), previous, follows), previous)


def _words(header: str) -> set[str]:
    return {w for w in re.split(r"[\s|]+", header.lower()) if w}


#: A word of a date or a period: a month, a year, a quarter.
_DATED_WORD = re.compile(
    r"\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?"
    r"|aug(?:ust)?|sept?(?:ember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?"
    r"|(?:19|20)\d\d|q[1-4]|[1-4]q)\b",
    re.I,
)


def with_periods_of(
    cells: list[TableCell], previous: list[TableCell]
) -> list[TableCell]:
    """``cells`` with the periods of the table before, whose headers they
    repeat without them (parser 41).

    A data sheet prints its segments under "Q4'06 Actual | CPU Units K |
    Rev M$" and, as a table of its own under the same title, its products
    under "Units K | Rev M$" alone, in the same columns. Where a table names
    no period, every one of its columns is one of the table before's, and
    each column's header holds no word the header above it lacks (a period
    column read as ``other``, a change column as the same change), each
    period column takes the period and the period's words of the header
    above it. Only where the table repeats two periods' columns or more,
    and its own headers name no date ("September 30," over a balance)
    and no period: a single column under a scale line ("(in millions)")
    whose rows name their own years is no such table.
    """
    from .headers import read_period

    if not cells or not previous or cells[0].table_title != previous[0].table_title:
        return cells
    if any(c.period_end or c.period_months or c.fiscal_label for c in cells):
        return cells
    heads: dict[int, TableCell] = {}
    for cell in previous:
        heads.setdefault(cell.column_index, cell)
    columns = {c.column_index: c for c in cells}
    if not set(columns) <= set(heads) or not any(
        heads[j].column_kind == "period" for j in columns
    ):
        return cells
    for j, cell in columns.items():
        head = heads[j]
        if not cell.column_header or not _words(cell.column_header) <= _words(
            head.column_header
        ):
            return cells
        # A period column's twin reads as no period, a dated change's as a
        # plain change: the dates are what the table leaves out.
        wanted = {"period": "other", "yoy": "change"}.get(
            head.column_kind, head.column_kind
        )
        if cell.column_kind != wanted or _DATED_WORD.search(cell.column_header):
            return cells
    periods = {
        (heads[j].period_end, heads[j].period_months, heads[j].fiscal_label)
        for j in columns
        if heads[j].column_kind == "period"
    }
    if len(periods) < 2:
        return cells
    out = []
    for cell in cells:
        head = heads[cell.column_index]
        if head.column_kind == "yoy":
            out.append(
                replace(
                    cell,
                    column_kind="yoy",
                    period_end=head.period_end,
                    period_months=head.period_months,
                    fiscal_label=head.fiscal_label,
                )
            )
            continue
        if head.column_kind != "period":
            out.append(cell)
            continue
        dated = [p for p in head.column_header.split(" | ") if read_period(p).found]
        out.append(
            replace(
                cell,
                column_header=" | ".join([*dated, cell.column_header]),
                column_kind=head.column_kind,
                period_end=head.period_end,
                period_months=head.period_months,
                fiscal_label=head.fiscal_label,
            )
        )
    return out


def document_grids(data: bytes, content_type: str) -> list[Grid]:
    """Every table of a document: ``html``, ``xlsx``, ``text`` or ``pdf``; in HTML
    whose own tables give no figures, the tables of its slides' hidden text.

    A ``text`` exhibit with ``<table>`` markup is read as HTML; one without
    is read as a plain-text exhibit whose tables are aligned with spaces.
    """
    if content_type == "xlsx":
        return xlsx_grids(data)
    if content_type == "pdf":
        return pdf_grids(data)
    if content_type == "text" and b"<table" not in data.lower():
        return text_grids(data)
    grids = html_grids(data)
    slides = slide_grids(data, start=len(grids))
    if not slides:
        return grids
    # A deck's slides, the rows its own tables do not give: TSMC's releases
    # print their tables and repeat them in a hidden layer, and Tesla's Q4
    # 2016 letter prints its key metrics in that layer alone.
    given = {
        abs(c.value).normalize()
        for g in grids
        for c in grid_cells(g)
        if c.value is not None
    }
    kept = [s for s in (_rows_not_given(s, given) for s in slides) if s is not None]
    return grids + [replace(s, index=len(grids) + k) for k, s in enumerate(kept)]


def _rows_not_given(grid: Grid, given: set[Decimal]) -> Optional[Grid]:
    """``grid`` without the rows whose figures, half of them or more, the
    document's own tables print; None where no row of figures is left."""
    if not given:
        return grid
    figures: dict[int, list[Decimal]] = {}
    for cell in grid_cells(grid):
        if cell.value is not None:
            figures.setdefault(cell.row_index, []).append(abs(cell.value).normalize())
    printed = {
        row
        for row, values in figures.items()
        if 2 * sum(v in given for v in values) >= len(values)
    }
    if not set(figures) - printed:
        return None
    if not printed:
        return grid
    return replace(grid, rows=[r for i, r in enumerate(grid.rows) if i not in printed])


def dated_spans(cells: list[TableCell]) -> list[TableCell]:
    """``cells`` with a table that prints a span and no date dated by the
    document's own headers of that span.

    A release heads its comparable sales table "16 Weeks" and "52 Weeks"
    under a lead-in that names the quarter and the year, and its income
    statement "16 Weeks Ended | August 30, 2026" (Costco's releases from
    2003): the span ended on the latest day the document prints for it,
    where that is the latest day the document prints at all. Only a table
    with no date, fiscal label or year anywhere in its headers or row
    labels is dated, and only where each span heads one column of it on
    each basis: a table that lost its years, or prints them in its rows, has two
    periods under one span (Microsoft's "Three Months Ended December 31,"
    over a 2011 and a 2012 row). A span the document dates nowhere else
    stays undated, so a retail month's "4 Weeks", or a 26-week period
    beside the 24-week half year, is never placed in a quarter. A change
    column is not dated.
    """
    from .headers import names_year, span_key

    ends: dict[str, date] = {}
    latest: Optional[date] = None
    for cell in cells:
        if cell.period_end is None:
            continue
        latest = max(latest or cell.period_end, cell.period_end)
        key = span_key(cell.column_header) if cell.period_months else None
        if key and (key not in ends or cell.period_end > ends[key]):
            ends[key] = cell.period_end
    ends = {key: end for key, end in ends.items() if end == latest}
    if not ends:
        return cells
    tables: dict[int, list[TableCell]] = {}
    for cell in cells:
        tables.setdefault(cell.table_index, []).append(cell)
    undated = set()
    for index, table in tables.items():
        if any(
            c.period_end
            or c.fiscal_label
            or names_year(c.column_header)
            or names_year(c.row_label)
            for c in table
        ):
            continue
        columns: dict[tuple[str, str], set[int]] = {}
        for c in table:
            key = span_key(c.column_header) if c.period_months else None
            if key and c.column_kind in ("period", "other"):
                columns.setdefault((key, c.column_kind), set()).add(c.column_index)
        if columns and all(len(v) == 1 for v in columns.values()):
            undated.add(index)
    out = []
    for cell in cells:
        key = span_key(cell.column_header) if cell.period_months else None
        if (
            cell.table_index in undated
            and key in ends
            and cell.column_kind in ("period", "other")
        ):
            cell = replace(cell, period_end=ends[key])
        out.append(cell)
    return out


def document_cells(data: bytes, content_type: str) -> list[TableCell]:
    """Every numeric cell of a document: ``html``, ``xlsx`` or ``text``."""
    from .cells import document_day, document_months

    out: list[TableCell] = []
    previous: list[TableCell] = []
    grids = document_grids(data, content_type)
    day = document_day(grids)
    months = document_months(grids) if day else None
    for grid in grids:
        if day:
            grid = replace(grid, document_day=day, document_months=months)
        cells = grid_cells_after(grid, previous)
        if cells:
            previous = cells
        out.extend(cells)
    return dated_spans(out)
