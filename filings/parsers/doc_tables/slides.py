"""Tables in a slide deck's hidden text layer.

EDGAR's copy of some decks and letters is one image per slide, each followed
by the slide's text in 1pt white type: Tesla's quarterly updates from Q3
2019, ASML's, TSMC's and Walmart's decks. The images hold the tables, so
``html_grids`` finds none, and the text layer prints each table as one run of
words: the column headers, then every row's label and figures::

    Q3-2023 Q4-2023 Q1-2024 Q2-2024 Q3-2024 YoY Model 3/Y production 416,800
    476,777 412,376 386,576 443,668 6% Other models production 13,688 ...

Only that shape is read, because nothing else tells a column apart: a header
of three or more distinct periods in order (quarters, years or days), then
the change columns it names ("YoY", "QoQ"), and rows that print one figure
for every period and at most one for each change column. Two periods are a
header only where a change column follows and each row's change follows
from its figures. A row that prints more figures ends the table, and so does
one that prints fewer, unless whole rows follow it inside the table: its
blank cell cannot be told from a filled one, and it is skipped. TSMC's
"3Q26 3Q26 2Q26 3Q25" and ASML's "2025 2026 2025 2026" repeat a period and
are left alone. Charts, whose figures come before their periods, are too.

Three more shapes are read where nothing can misplace a figure. An amount
beside its share of a total per period (TSMC's balance sheet slide, "Amount
% Amount % ...") is read for its amounts where the shares check against the
total row (``_pair_tables``). A summary of a
period's results beside its guidance (TSMC's "Selected Items" slide), whose
text prints the headers out of the columns' order, is read where each row's
changes follow from its figures (``_guidance_tables``). A pie chart under a
title that names one period and a measure split by a line ("2Q20 Revenue by
Platform Smartphone 47% Automotive 4% ...") is read where its shares add up
to 100 (``_share_charts``).

Hidden type is a style of a point or less or white, or a ``font`` whose
``color`` is white (TSMC's decks to 2019, a ``<font color="#FFFFFF">`` per
line). The hidden elements one after another, with no image, rule or
visible text between them, are one slide's text.
"""

from __future__ import annotations

import re
from typing import Iterator, Optional

from lxml import html as lxml_html
from lxml.etree import _Element

from . import Grid
from .encoding import decode
from .headers import Period, read_period

#: The style of a slide's text layer: type of a point or less, or white.
_HIDDEN = re.compile(
    r"font-size:\s*(?:0|1)(?:\.\d+)?pt|(?<![-\w])color:\s*(?:white|#fff(?:fff)?)\b",
    re.I,
)
#: One period in a header, in one token or two: "Q3-2023", "Q3 2023", "3Q26",
#: "1Q 16", "Q3 FY26", "FY2023", "2023".
_PERIOD = re.compile(
    r"(?:Q[1-4]|[1-4]Q)[-\s']?(?:FY\s?)?(?:19|20)?\d\d|FY\s?(?:19|20)?\d\d|(?:19|20)\d\d",
    re.I,
)
#: A change column a header names after its periods.
_CHANGE_HEADER = re.compile(r"(?:YoY|QoQ|Y/Y|Q/Q|Seq\.?)", re.I)
#: A word after one that makes it a row's label instead ("Y/Y Change",
#: "YoY growth").
_CHANGE_WORD = re.compile(
    r"(?:change|growth|chg\.?|increase|decrease|%|variance|var\.?)", re.I
)
#: A figure as the text layer prints it: "416,800", "(2,460)", "16.1%",
#: "$0.66", "-17%", "323bp", or a dash for none.
_FIGURE = re.compile(
    r"[(+\-–]?[$€£¥]?\(?\d[\d,]*(?:\.\d+)?[$€£¥]?(?:%|bps?|ppts?\.?|pts?)?\)?"
    r"(?:%|bps?|ppts?|pts?)?|[—–-]|(?-i:n/a|N/A|NA|NM)",
    re.I,
)
#: A unit printed as a token of its own after a figure: "323 bp", "39.9 %".
_UNIT_TOKEN = re.compile(r"%|bps?|ppts?|pts?", re.I)
#: A row label is at most this many tokens; a longer run of words is prose.
_LABEL_TOKENS = 16
#: A slide title in spaced capitals: "F I N A N C I A L  S U M M A R Y",
#: one space between letters and two or more between words.
_SPACED = re.compile(r"(?:\b[A-Z] ){3,}[A-Z]\b")
_SPACED_RUN = re.compile(r"(?:\b[A-Z] ){3,}[A-Z]\b(?:\s{2,}(?:[A-Z] )+[A-Z]\b)*")
#: A change figure: "160bp", "-2%", "+17.6%", "(5.5)ppts". One inside a
#: label is the change of a row whose figures the text left out.
_CHANGE_FIGURE = re.compile(
    r"[(+\-–]?\d[\d,]*(?:\.\d+)?\)?(?:%|bps?|ppts?|pts?)\)?", re.I
)
#: A page number or footnote mark after a table's last row.
_PAGE = re.compile(r"\d{1,3}")


def slide_grids(html: str | bytes, start: int = 0) -> list[Grid]:
    """The tables of every hidden text block, numbered from ``start``."""
    if isinstance(html, bytes):
        html = decode(html)
    if not (_HIDDEN.search(html) or _WHITE_FONT.search(html) or _PLACED.search(html)):
        return []
    html = re.sub(r"^\s*<\?xml[^>]*\?>", "", html)
    root = lxml_html.document_fromstring(html)
    grids: list[Grid] = []
    seen: set[str] = set()
    for text, titles in [*_hidden_texts(root), *_placed_texts(root)]:
        # A block printed twice (Visa's 2015 deck repeats its cash flow
        # slide's text) is read once.
        if text in seen:
            continue
        seen.add(text)
        tables = list(_tables(text, titles)) or list(_guidance_tables(text, titles))
        tables += list(_pair_tables(text, titles))
        tables += list(_share_charts(text))
        for title, context, rows in tables:
            grids.append(
                Grid(index=start + len(grids), rows=rows, title=title, context=context)
            )
    return grids


def _hidden_texts(root: _Element) -> Iterator[tuple[str, list[str]]]:
    """Each run of hidden text, spaced-capital titles closed up, and those
    titles ("OPERATIONAL SUMMARY").

    A run is the outermost hidden elements one after another with nothing
    visible between them: a slide's text in one element (Tesla's letters),
    or a line per element (TSMC's decks to 2019, ``<font color="#FFFFFF">``
    per line). An image, a rule or visible text ends it, so one slide's text
    never runs into the next's.
    """
    run: list[str] = []

    def flush() -> Iterator[tuple[str, list[str]]]:
        raw = " ".join(run)
        run.clear()
        titles = [
            " ".join(w.replace(" ", "") for w in re.split(r"\s{2,}", m.group(0)))
            for m in _SPACED_RUN.finditer(raw)
        ]
        # Two spaces or more part the words of a spaced title.
        chunks = [_close_up(c) for c in re.split(r"\s{2,}", raw)]
        text = re.sub(r"\s+", " ", " ".join(chunks)).strip()
        if text:
            yield text, titles

    def visible(text: Optional[str]) -> bool:
        return bool(text and text.strip())

    def walk(element: _Element) -> Iterator[tuple[str, list[str]]]:
        if _is_hidden(element):
            run.append("".join(str(t) for t in element.itertext()).replace("\xa0", " "))
            return
        if element.tag in _BREAKS or visible(element.text):
            yield from flush()
        for child in element:
            # A comment has no style, and its text is not shown.
            if isinstance(child.tag, str):
                yield from walk(child)
            if visible(child.tail):
                yield from flush()

    yield from walk(root)
    yield from flush()


#: Text set at a place on the page: a slide converted to HTML as one
#: absolutely placed element per piece of text (TSMC's October 2012 deck).
_PLACED = re.compile(r"position:\s*absolute;\s*left:\s*(\d+)px;\s*top:\s*(\d+)px", re.I)
#: Pieces whose tops lie this close are on one line.
_LINE_PX = 4


def _placed_texts(root: _Element) -> Iterator[tuple[str, list[str]]]:
    """The text of each slide whose pieces are placed on the page, read
    line by line from the top and each line from the left: the order the
    hidden text layer prints. The pieces of one slide share a parent; hidden
    ones are read with the hidden text."""
    # Keyed by the parent itself: an element's id() is its proxy's, which
    # another element may take once the proxy is gone.
    slides: dict[_Element, list[tuple[int, int, str]]] = {}
    for element in root.iter("div", "span", "p"):
        placed = _PLACED.search(element.get("style") or "")
        if not placed or _is_hidden(element):
            continue
        if any(
            _is_hidden(a) or _PLACED.search(a.get("style") or "")
            for a in element.iterancestors()
        ):
            # Read with its hidden ancestor's text, or as part of the placed
            # element it sits in: once, in one order.
            continue
        raw = "".join(str(t) for t in element.itertext()).replace("\xa0", " ")
        text = re.sub(r"\s+", " ", raw).strip()
        if not text:
            continue
        parent = element.getparent()
        if parent is None:
            continue
        slides.setdefault(parent, []).append(
            (int(placed.group(2)), int(placed.group(1)), text)
        )
    for pieces in slides.values():
        pieces.sort()
        lines: list[list[tuple[int, str]]] = []
        top: Optional[int] = None
        for y, x, text in pieces:
            if top is None or y - top > _LINE_PX:
                lines.append([])
                top = y
            lines[-1].append((x, text))
        joined = " ".join(" ".join(t for _, t in sorted(line)) for line in lines)
        if joined:
            yield _close_up(joined), []


#: Elements that part one slide's text from the next: its image, a rule.
_BREAKS = {"img", "hr"}
#: Text in white type set by the ``color`` attribute of a ``font``.
_WHITE_FONT = re.compile(
    r"<font\b[^>]*\bcolor\s*=\s*[\"']?(?:white|#fff(?:fff)?)\b", re.I
)


def _is_hidden(element: _Element) -> bool:
    if _HIDDEN.search(element.get("style") or ""):
        return True
    color = (element.get("color") or "").strip().lower()
    return element.tag == "font" and color in (
        "white",
        "#fff",
        "#ffffff",
        "fff",
        "ffffff",
    )


def _close_up(chunk: str) -> str:
    return _SPACED.sub(lambda m: m.group(0).replace(" ", ""), chunk.strip())


def _tokens(text: str) -> list[str]:
    """Words, with a unit printed apart joined to its figure ("323 bp")."""
    out: list[str] = []
    for token in (t for word in text.split(" ") for t in _GLUED.split(word) if t):
        if out and _UNIT_TOKEN.fullmatch(token) and _is_figure(out[-1]):
            out[-1] += token
        else:
            out.append(token)
    return out


#: Where a figure in parentheses is run into the word or figure before it
#: ("Expenses(27.18)(25.84)(21.22)" in TSMC's decks to 2019), or a
#: parenthetical into a period ("3Q24(In NT$ billions"). A footnote mark run
#: into a label ("deliveries(2)") stays part of it.
_GLUED = re.compile(
    r"(?<=[A-Za-z)])(?=\((?:\d[\d,]*\.\d+|\d{2,}|\d{1,3}(?:,\d{3})+)\))"
    r"|(?<=\d)(?=\(\d[\d,]*\.\d+\))"
    r"|(?<=\d)(?=\([A-Za-z])"
)


def _is_figure(token: str) -> bool:
    return bool(_FIGURE.fullmatch(token))


def _period_at(
    tokens: list[str], i: int, dates: bool = False
) -> Optional[tuple[str, Period, int]]:
    """The period starting at token ``i``, its text and how many tokens it
    takes, or None. With ``dates``, a day too ("dec 31, 2016")."""
    for width in (3, 2, 1) if dates else (2, 1):
        if i + width > len(tokens):
            continue
        text = " ".join(tokens[i : i + width])
        if width == 3:
            if _DATE.fullmatch(text):
                period = read_period(text)
                if period.period_end is not None:
                    return text, period, width
            continue
        if _PERIOD.fullmatch(text):
            period = read_period(text)
            if period.fiscal_label:
                return text, period, width
    return None


#: A day as a header prints it: "dec 31, 2016", "Sept. 30, 2016".
_DATE = re.compile(
    r"(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?\s\d{1,2},?\s(?:19|20)\d\d",
    re.I,
)
#: The span a block names before its dated header ("three months ended").
_SPAN = re.compile(
    r"\b(?:three|six|nine|twelve|3|6|9|12)[\s-]+months?\s+ended\b"
    r"|\b(?:quarter|year)\s+ended\b",
    re.I,
)


def _key(period: Period) -> str:
    """What makes two periods of a header one: its fiscal label or day."""
    return period.fiscal_label or str(period.period_end)


def _order(period: Period) -> tuple[int, int]:
    if period.period_end is not None:
        return period.period_end.year, period.period_end.toordinal()
    kind, year = (period.fiscal_label or "").split()
    return int(year), 0 if kind == "FY" else int(kind[1])


def _kind(period: Period) -> str:
    if period.period_end is not None:
        return "day"
    return "FY" if (period.fiscal_label or "")[:2] == "FY" else "Q"


def _header_at(tokens: list[str], i: int) -> Optional[tuple[list[str], list[str], int]]:
    """A header starting at token ``i``: its periods' texts, the change
    columns it names after them ("QoQ", "YoY"), and the token after it.

    Three periods or more, or two with a change column after them, whose
    rows' changes ``_tables`` checks."""
    texts: list[str] = []
    periods: list[Period] = []
    j = i
    while (found := _period_at(tokens, j, dates=True)) is not None:
        text, period, width = found
        texts.append(text)
        periods.append(period)
        j += width
    if len(periods) < 2:
        return None
    labels = [_key(p) for p in periods]
    if len(set(labels)) != len(labels):
        return None
    # All quarters, all years or all days, in order one way or the other.
    if len({_kind(p) for p in periods}) != 1:
        return None
    keys = [_order(p) for p in periods]
    if keys != sorted(keys) and keys != sorted(keys, reverse=True):
        return None
    changes: list[str] = []
    while (
        j < len(tokens)
        and _CHANGE_HEADER.fullmatch(tokens[j])
        and not (j + 1 < len(tokens) and _CHANGE_WORD.fullmatch(tokens[j + 1]))
    ):
        changes.append(tokens[j])
        j += 1
    if len(periods) == 2 and not changes:
        return None
    return texts, changes, j


def _tables(text: str, titles: list[str]) -> Iterator[tuple[str, str, list[list[str]]]]:
    """Each table of one block: its title (the slide's spaced title), the
    text before its header, and its rows, the header first.

    A scale in parentheses right after the header ("2025 2024 YoY (In NT$
    billions unless otherwise noted) Net Revenue ...") is the table's, not
    its first row's label. A header of days takes the span the text names
    before it ("three months ended ... dec 31, 2016 sep 30, 2016")."""
    tokens = _tokens(text)
    i = 0
    before_start = 0
    while i < len(tokens):
        header = _header_at(tokens, i)
        if header is None:
            i = _past_repeated_run(tokens, i)
            continue
        texts, changes, j = header
        scale_end = _past_scale(tokens, j)
        rows, end = _rows(tokens, scale_end, len(texts), len(changes))
        if len(texts) == 2:
            rows = _with_changes_that_follow(rows, texts)
        if rows:
            before = " ".join(tokens[before_start:i])
            context = " ".join([before, *tokens[j:scale_end]]).strip()[-300:]
            title = titles[0] if titles else ""
            if _period_at(tokens, i, dates=True) and not _period_at(tokens, i):
                spans = _SPAN.findall(before)
                if spans:
                    span = spans[-1]
                    texts = [f"{span[:1].upper()}{span[1:]} {t}" for t in texts]
            head = [""] + texts + changes
            yield title, context, [head] + rows
            before_start = end
            i = end
        else:
            i = j


def _past_scale(tokens: list[str], j: int) -> int:
    """The token after a scale in parentheses at token ``j`` ("(In NT$
    billions)"), or ``j`` where none opens there."""
    if j >= len(tokens) or not tokens[j].lower().startswith("(in"):
        return j
    for k in range(j, min(j + 12, len(tokens))):
        if tokens[k].endswith(")") and not _is_figure(tokens[k]):
            return k + 1
    return j


def _with_changes_that_follow(
    rows: list[list[str]], texts: list[str]
) -> list[list[str]]:
    """The rows of a two-period table whose change follows from their two
    figures, within rounding (``_change_fits``); none where fewer than two
    do. Two figures and a change fit any columns that print as many, so a
    row whose change cannot be told (none printed, NM, a dollar change) is
    left out too: Mastercard's 2011 deck prints "Net revenue $ 1,438 $
    1,299 10.7%", whose "$" the text sets apart."""
    later = 0 if _order(read_period(texts[0])) > _order(read_period(texts[1])) else 1
    kept: list[list[str]] = []
    for row in rows:
        if len(row) < 4 or not (row[1] or row[2]):
            kept.append(row)  # a heading row
        elif _change_fits(row[1 + later], row[2 - later], row[3]):
            kept.append(row)
    while kept and not any(kept[-1][1:]):
        kept.pop()  # a heading over rows left out
    if sum(bool(any(r[1:])) for r in kept) < 2:
        return []
    return kept


def _past_repeated_run(tokens: list[str], i: int) -> int:
    """Where to look for a header after token ``i``: past the whole run of
    periods starting there when the run repeats one, since its tail is no
    header either (TSMC's "3Q26 3Q26 2Q26 3Q25": "3Q26 2Q26 3Q25" would put
    the figures of the first three columns under the last three)."""
    labels: list[str] = []
    j = i
    while (found := _period_at(tokens, j, dates=True)) is not None:
        labels.append(_key(found[1]))
        j += found[2]
    return j if len(set(labels)) < len(labels) else i + 1


def _rows(
    tokens: list[str], i: int, periods: int, changes: int
) -> tuple[list[list[str]], int]:
    """The rows from token ``i``: a label, then one figure per period and at
    most one per change column. The first token no row can take ends them."""
    rows: list[list[str]] = []
    while i < len(tokens):
        label: list[str] = []
        j = i
        while j < len(tokens) and not _run_at(tokens, j, periods):
            if (
                _is_figure(tokens[j])
                and j + 1 < len(tokens)
                and _is_figure(tokens[j + 1])
            ):
                # Figures inside a label: a row that left a column blank, or
                # a chart's labels. Neither can be placed. Inside a table,
                # where a whole row follows, the short row is skipped (Tesla's
                # Q3 2026 "Less: Total regulatory credit revenue recognized
                # 0.6% 0.4%" before the non-GAAP margins of every quarter).
                short = _figures_from(tokens, j)
                if (
                    rows
                    and short < periods
                    and not _names_period(label)
                    and _row_follows(tokens, j + short, periods)
                ):
                    label = []
                    j += short
                    continue
                return rows, i
            if _CHANGE_FIGURE.fullmatch(tokens[j]):
                # A row whose figures the text left out, printing only its
                # change (Tesla's Q3 2026 margins: "Total GAAP gross margin
                # 160 bp"): its words are no part of the next row's label.
                label = []
                j += 1
                continue
            label.append(tokens[j])
            j += 1
            if len(label) > _LABEL_TOKENS:
                return rows, i
        if j >= len(tokens) or not label or not re.search(r"[A-Za-z]", " ".join(label)):
            return rows, i
        if _header_at(tokens, j) is not None:
            # The header again, under a label of its own: the next table's
            # (ASML's "Year ended December 31 (€, in millions) 2018 2019
            # 2020" read as a row of three figures).
            return rows, i
        while (
            _FOOTNOTE.fullmatch(tokens[j])
            and _figures_from(tokens, j) > periods + changes
        ):
            # A footnote mark after the label reads as a negative figure, one
            # more than the columns take: Tesla's "Net income attributable to
            # common stockholders (GAAP) (1) 2,128 409 1,172 1,373 840" gave
            # each quarter the figure before it.
            j += 1
        values = tokens[j : j + periods]
        j += periods
        extra: list[str] = []
        while len(extra) < changes and j < len(tokens) and _is_figure(tokens[j]):
            extra.append(tokens[j])
            j += 1
        heading, name = _heading_of(" ".join(label))
        if heading:
            rows.append([heading] + [""] * (periods + changes))
        basic = _BASIC.match(rows[-1][0]) if rows else None
        if basic and name.casefold() == "diluted":
            name = basic.group(1) + name
        row = [name] + values + extra + [""] * (changes - len(extra))
        if (
            j + 1 < len(tokens)
            and _MARK.fullmatch(tokens[j])
            and not _is_figure(tokens[j + 1])
            and _mark_explained(tokens, j, periods)
        ):
            # A footnote mark before the next row's label, which the slide
            # prints again after a label or before the note's own text
            # (TSMC's "Ending Balance 541.25 463.97 562.69 (1) Free Cash Flow
            # 72.68 22.63 60.15 (1) Free cash flow = ..."). A negative
            # figure of a column more than the header names is no mark, nor
            # is one the slide prints again only as a figure ("Other (1) 2
            # 3").
            rows.append(row)
            i = j + 1
            continue
        if j < len(tokens) and _is_figure(tokens[j]):
            if (
                _PAGE.fullmatch(tokens[j])
                and not _PAGE.fullmatch(row[-1] or values[-1])
                and (j + 1 == len(tokens) or not _is_figure(tokens[j + 1]))
            ):
                # The slide's page number after its last row ends the table.
                # After a bare figure of three digits or fewer it may be that
                # figure's last digits, set apart in the text (ASML's 2009
                # "Net Sales 696 494 184 277 55 5" for 555), and the row is
                # not read.
                rows.append(row)
                return rows, j + 1
            # More figures than columns: an "Amount | %" pair or a column
            # the header does not name.
            return rows, i
        rows.append(row)
        i = j
    return rows, i


#: The header of a period's pair of columns, an amount and its share of the
#: total: "Amount %", in one token or two.
_AMOUNT = re.compile(r"amount", re.I)
#: A share as such a column prints it: "21.5%", "-61%", "(1)%".
_SHARE_FIGURE = re.compile(r"[+\-–]?\(?\d{1,3}(?:\.\d+)?\)?%")
#: Most words between a header's periods and its pairs ("(In NT billions
#: excepted otherwise noted)", "Balance Sheet").
_PAIR_GAP = 8


def _pairs_at(tokens: list[str], i: int) -> int:
    """How many "Amount %" pairs start at token ``i``."""
    n = 0
    while i < len(tokens):
        if tokens[i].lower() == "amount%":
            i += 1
        elif (
            _AMOUNT.fullmatch(tokens[i])
            and i + 1 < len(tokens)
            and tokens[i + 1] == "%"
        ):
            i += 2
        else:
            break
        n += 1
    return n


def _period_runs(tokens: list[str]) -> list[tuple[int, int, list[str]]]:
    """Each run of distinct periods of one kind, in order: its first token,
    the token after it, and the periods' texts."""
    runs: list[tuple[int, int, list[str]]] = []
    i = 0
    while i < len(tokens):
        texts: list[str] = []
        periods: list[Period] = []
        j = i
        while (found := _period_at(tokens, j)) is not None:
            texts.append(found[0])
            periods.append(found[1])
            j += found[2]
        keys = [_order(p) for p in periods]
        if (
            periods
            and len({_key(p) for p in periods}) == len(periods)
            and len({_kind(p) for p in periods}) == 1
            and (keys == sorted(keys) or keys == sorted(keys, reverse=True))
        ):
            runs.append((i, j, texts))
        i = max(j, i + 1)
    return runs


def _pair_tables(
    text: str, titles: list[str]
) -> Iterator[tuple[str, str, list[list[str]]]]:
    """A table that prints each period's amount beside its share of a total
    ("3Q14 2Q14 3Q13 (In NT$ billions) Amount % Amount % Amount % Cash &
    Marketable Securities 290.34 21.5% 314.59 23.4% 218.16 18.5% ...",
    TSMC's balance sheet slide), read for its amounts.

    The periods are the run of as many periods as the header has pairs,
    right before it, or, where the text printed none there, the first such
    run after the table's rows (the text of TSMC's decks from 2023 sets
    "1Q23 4Q22 1Q22" after them). Each row prints an amount and a share
    for every period. One row is the total, every share 100%, and a row is
    read where each share is its amount's share of the total's, within the
    rounding of the figures; the table is read where two rows besides the
    total are, so figures the text crossed or a share of another total do
    not pass.
    """
    tokens = _tokens(text)
    runs = _period_runs(tokens)
    i = 0
    while i < len(tokens):
        pairs = _pairs_at(tokens, i)
        if pairs < 2 or (i > 0 and _pairs_at(tokens, i - 1)):
            i += 1
            continue
        j = i
        while j < len(tokens) and (
            tokens[j].lower() == "amount%"
            or _AMOUNT.fullmatch(tokens[j])
            or tokens[j] == "%"
        ):
            j += 1
        rows, end = _pair_rows(tokens, j, pairs)
        before = [
            r
            for r in runs
            if len(r[2]) == pairs
            and r[1] <= i
            and i - r[1] <= _PAIR_GAP
            and not any(_is_figure(t) for t in tokens[r[1] : i])
        ]
        later = next(
            (k for k in range(end, len(tokens)) if _pairs_at(tokens, k) >= 2),
            len(tokens),
        )
        after = [r for r in runs if len(r[2]) == pairs and end <= r[0] < later]
        run = before[-1] if before else (after[0] if after else None)
        kept = _shares_follow(rows) if run else []
        if run and kept:
            # The text before the header, with the scale between its periods
            # and its pairs.
            lead = run[0] if before else i
            words = tokens[max(0, lead - 40) : lead] + tokens[run[1] : i] * bool(before)
            context = " ".join(words)[-300:]
            yield (titles[0] if titles else ""), context, [[""] + run[2]] + kept
        i = max(end, i + 1)


def _pair_rows(tokens: list[str], i: int, pairs: int) -> tuple[list[list[str]], int]:
    """The rows from token ``i``: a label, then an amount and a share for
    each of ``pairs`` periods; the first token no row can take ends them."""
    rows: list[list[str]] = []
    while i < len(tokens):
        j = i
        while j < len(tokens) and (
            not _is_figure(tokens[j])
            # A dash between words ("Accounts Receivable — Trade").
            or (
                _DASH.fullmatch(tokens[j])
                and j + 1 < len(tokens)
                and not _is_figure(tokens[j + 1])
            )
        ):
            j += 1
        label = tokens[i:j]
        figures = tokens[j : j + 2 * pairs]
        if (
            not label
            or len(label) > _LABEL_TOKENS
            or not re.search(r"[A-Za-z]", " ".join(label))
            or len(figures) < 2 * pairs
            or not all(
                _is_figure(f)
                and (_SHARE_FIGURE.fullmatch(f) if k % 2 else not f.endswith("%"))
                for k, f in enumerate(figures)
            )
        ):
            break
        rows.append([" ".join(label), *figures])
        i = j + 2 * pairs
    return rows, i


def _share(token: str) -> Optional[float]:
    m = re.fullmatch(r"([+\-–]?)(\()?(\d{1,3}(?:\.\d+)?)\)?%", token)
    if not m:
        return None
    value = float(m.group(3))
    return -value if m.group(1) in ("-", "–") or m.group(2) else value


def _shares_follow(rows: list[list[str]]) -> list[list[str]]:
    """The rows whose shares are their amounts' shares of the total row's,
    each as a row of amounts; none where no row is the total or fewer than
    two others follow."""
    totals = [r for r in rows if all(_share(s) == 100 for s in r[2::2])]
    if not totals:
        return []
    total = totals[0]
    kept: list[list[str]] = []
    fits = 0
    for row in rows:
        ok = True
        for k in range(1, len(row), 2):
            amount, whole = _amount(row[k]), _amount(total[k])
            share = _share(row[k + 1])
            if amount is None or whole is None or share is None or whole == 0:
                ok = False
                break
            # A unit of the share's last digit: TSMC's 1Q23 slide prints cash
            # as 31.6% of total assets, 1,589.19 of 5,045.84 (31.49%).
            error = (
                2 * _half_unit(row[k + 1])
                + 100 * _half_unit(row[k]) / abs(whole)
                + 100 * abs(amount) * _half_unit(total[k]) / whole**2
                + 0.05
            )
            if abs(100 * amount / whole - share) > error:
                ok = False
                break
        if ok:
            fits += row is not total
            kept.append([row[0], *row[1::2]])
    return kept if fits >= 2 else []


#: The word that heads a column of guidance beside a period's results.
_GUIDANCE = re.compile(r"guidance|outlook|forecast", re.I)
#: A word that heads a change column: "3Q23 Over 2Q23", "YoY".
_CHANGE_WORD_HEADER = re.compile(r"over|vs\.?|yoy|qoq|y/y|q/q", re.I)
#: A range as one token: "255-258", "51.5%-53.5%", "16.7-17.5".
_RANGE = re.compile(
    r"(?P<a>\d[\d,]*(?:\.\d+)?)(?P<pa>%?)\s?[-–—]\s?(?P<b>\d[\d,]*(?:\.\d+)?)(?P<pb>%?)"
)
_BARE = re.compile(r"\d[\d,]*(?:\.\d+)?%?")
_DASH = re.compile(r"[-–—]")


def _is_range(token: str) -> bool:
    m = _RANGE.fullmatch(token)
    return bool(
        m
        and m.group("pa") == m.group("pb")
        and _number(m.group("a")) < _number(m.group("b"))
    )


def _with_ranges(tokens: list[str]) -> list[str]:
    """``tokens`` with a range printed over two or three tokens as one:
    "126 - 128", "217— 220", "47% - 49%"."""
    out: list[str] = []
    i = 0
    while i < len(tokens):
        for width in (3, 2):
            joined = "".join(tokens[i : i + width])
            if (
                i + width <= len(tokens)
                and _BARE.match(tokens[i])
                and _is_range(joined)
                and (width == 2 or _DASH.fullmatch(tokens[i + 1]))
            ):
                out.append(joined)
                i += width
                break
        else:
            out.append(tokens[i])
            i += 1
    return out


def _number(text: str) -> float:
    return float(text.replace(",", ""))


def _amount(token: str) -> Optional[float]:
    """A plain figure's amount, negative in parentheses; None for a range,
    a dash or a word."""
    m = re.fullmatch(r"(\()?[$€£¥]?(\d[\d,]*(?:\.\d+)?)(%?)(\))?", token)
    if not m or bool(m.group(1)) != bool(m.group(4)):
        return None
    value = _number(m.group(2))
    return -value if m.group(1) else value


def _half_unit(token: str) -> float:
    """Half a unit of the last digit a figure prints."""
    digits = re.search(r"\.(\d+)", token)
    places = len(digits.group(1)) if digits else 0
    return 0.5 / 10.0**places


def _change_fits(actual: str, before: str, change: str) -> Optional[bool]:
    """Whether a printed change follows from the two figures it compares,
    within their rounding: a percentage between amounts, points between
    percentages. None where it cannot be told (NM, a zero, no figure)."""
    a, b = _amount(actual), _amount(before)
    m = re.fullmatch(r"([+\-–]?)(\d+(?:\.\d+)?)\s?(%|ppts?\.?|pts?)", change)
    if a is None or b is None or not m or b == 0:
        return None
    printed = float(m.group(2)) * (-1 if m.group(1) in ("-", "–") else 1)
    slack = _half_unit(m.group(2)) + 0.05
    if actual.endswith("%") and before.endswith("%"):
        if m.group(3) == "%":
            return None
        return abs((a - b) - printed) <= slack + _half_unit(actual) + _half_unit(before)
    if m.group(3) != "%" or actual.endswith("%") or before.endswith("%"):
        return None
    ratio = a / b
    error = (
        100
        * abs(ratio)
        * (_half_unit(actual) / abs(a or 1) + _half_unit(before) / abs(b))
    )
    return abs(100 * (ratio - 1) - printed) <= slack + error


def _guidance_tables(
    text: str, titles: list[str]
) -> Iterator[tuple[str, str, list[list[str]]]]:
    """A summary of a period's results beside the guidance for it, the
    periods before it and the changes from them, whose text layer prints the
    headers out of the columns' order (TSMC's decks: "3Q23 2Q23 3Q22 3Q23
    Over 2Q23 3Q23 Over 3Q22" after the rows, and "3Q23 ... Guidance" above
    them).

    Read where the slide names its guidance once, prints three distinct
    periods or more, latest first (each row's figures then run the latest
    period, its guidance, the earlier periods, the changes from the latest
    to each, in the order the change headers name them), and where each row
    prints a figure for every period and change, the guidance's being
    optional. A row whose changes do not follow from its figures is left
    out, and the table is read only where at least two rows' do, so a
    column set in the wrong place does not pass.
    """
    tokens = _with_ranges(_tokens(text))
    if sum(bool(_GUIDANCE.fullmatch(t)) for t in tokens) != 1:
        return
    units = _units(tokens)
    labels = [t for label, _, _ in units for t in label]
    seen: list[Period] = []
    i = 0
    while i < len(labels):
        found = _period_at(labels, i)
        if found is None:
            i += 1
            continue
        if found[1].fiscal_label not in [p.fiscal_label for p in seen]:
            seen.append(found[1])
        i += found[2]
    changes = sum(bool(_CHANGE_WORD_HEADER.fullmatch(t)) for t in labels)
    if len(seen) < 3 or not changes:
        return
    if len({(p.fiscal_label or "")[:2] == "FY" for p in seen}) != 1:
        return
    keys = [_order(p) for p in seen]
    if keys != sorted(keys, reverse=True) or len(set(keys)) != len(keys):
        return
    width = len(seen) + changes
    run: list[int] = []
    best: list[int] = []
    for k, (_, figures, _) in enumerate(units):
        if len(figures) in (width, width + 1):
            run.append(k)
        else:
            run = []
        if len(run) > len(best):
            best = list(run)
    if len(best) < 3 or not any(len(units[k][1]) == width + 1 for k in best):
        return
    fits = 0
    rows: list[list[str]] = []
    for n, k in enumerate(best):
        label, figures, _ = units[k]
        if n == 0:
            label = label[_header_end(label) :]
        if (
            not label
            or len(label) > _LABEL_TOKENS
            or not re.search(r"[A-Za-z]", " ".join(label))
        ):
            # A row the text broke ("Gross Margin 43.0% 43. 0% -45.0%"),
            # whose figures the run counted: it is not read.
            continue
        guidance = figures[1] if len(figures) == width + 1 else ""
        values = [figures[0]] + figures[
            len(figures) - width + 1 : len(figures) - changes
        ]
        checks = [
            _change_fits(values[0], values[1 + c], figures[len(figures) - changes + c])
            for c in range(changes)
        ]
        if False in checks:
            continue
        fits += True in checks
        rows.append([" ".join(label), values[0], guidance, *values[1:]])
    if fits < 2:
        return
    texts = [p.fiscal_label or "" for p in seen]
    printed = _printed_periods(labels)
    head = [""] + [printed.get(t, t) for t in texts]
    head.insert(2, f"{head[1]} Guidance")
    start = units[best[0]][2]
    context = " ".join(
        tokens[:start] + units[best[0]][0][: _header_end(units[best[0]][0])]
    )
    yield (titles[0] if titles else ""), context[-300:], [head] + rows


def _printed_periods(labels: list[str]) -> dict[str, str]:
    """Each period's fiscal label, and how the text prints it first."""
    out: dict[str, str] = {}
    for i in range(len(labels)):
        found = _period_at(labels, i)
        if found and found[1].fiscal_label:
            out.setdefault(found[1].fiscal_label, found[0])
    return out


def _header_end(label: list[str]) -> int:
    """Where the first row's label starts in the words before its figures:
    after the last period, change or guidance word, or scale in
    parentheses, of the header before it."""
    end = 0
    depth = 0
    for i, token in enumerate(label):
        depth += token.count("(") - token.count(")")
        if (
            _period_at(label, i)
            or _GUIDANCE.fullmatch(token)
            or _CHANGE_WORD_HEADER.fullmatch(token)
            or (token.endswith(")") and depth <= 0 and _in_scale(label, i))
        ):
            end = i + 1
    return end


def _in_scale(label: list[str], i: int) -> bool:
    """Whether token ``i`` closes a parenthetical that opens with "In"
    ("(In NT$ billions unless otherwise noted)")."""
    for j in range(i, -1, -1):
        if label[j].startswith("("):
            return label[j].lower().startswith("(in")
    return False


def _units(tokens: list[str]) -> list[tuple[list[str], list[str], int]]:
    """The text as runs of words, each followed by the figures after it,
    with the token each run starts at."""
    out: list[tuple[list[str], list[str], int]] = []
    i = 0
    while i < len(tokens):
        start = i
        label: list[str] = []
        while i < len(tokens) and not _is_cell(tokens[i]):
            label.append(tokens[i])
            i += 1
        figures: list[str] = []
        while i < len(tokens) and _is_cell(tokens[i]):
            figures.append(tokens[i])
            i += 1
        out.append((label, figures, start))
    return out


def _is_cell(token: str) -> bool:
    return (_is_figure(token) and not _DASH.fullmatch(token)) or _is_range(token)


#: A chart's measure split by a line: "Revenue by Platform", "Net sales by
#: segment", "Revenue mix".
_SHARE_TITLE = re.compile(
    r"(?:net\s+)?(?:revenues?|sales|net\s+sales)\s+(?:by\s+[A-Za-z][\w/&-]*|mix)",
    re.I,
)
#: A share as a pie chart's label prints it: "47%", "0.5%"; no sign.
_SHARE = re.compile(r"\d{1,3}(?:\.\d)?%")
#: The chart's measure, which no label names ("7nm and Below Revenue 16nm
#: 18%" is 16nm's share after a heading).
_MEASURE = re.compile(r"revenues?|sales", re.I)
#: Most words a share's label takes: "0.25um and above".
_SHARE_LABEL = 4


def _share_charts(text: str) -> Iterator[tuple[str, str, list[list[str]]]]:
    """Each pie chart of one block: a title that names one period and a
    measure split by a line ("2Q20 Revenue by Platform"), then each share
    after its label ("Smartphone 47% Automotive 4% HPC 33% ..."), the
    shares adding up to 100 within their rounding.

    The text layer may print the chart's legend before the shares
    ("Smartphone Automotive Others HPC IoT DCE HPC 43%") and another chart's
    growth rates before them ("-14% -27% ... Growth Rate by Platform (QoQ)
    Smartphone 34%"); both are left out of the labels. A share with no
    label of its own ("Computer 7% 16% Communication 57%", where the text
    lost the order of the slide) ends the chart unread, and so do shares
    that do not add up: a chart whose labels the text has crossed cannot be
    read.
    """
    tokens = _tokens(text)
    for i in range(1, len(tokens)):
        found = _title_at(tokens, i)
        if found is None:
            continue
        period, end = found
        chart = _shares(tokens, end)
        if chart is None:
            continue
        title = " ".join(tokens[i - period[2] : end])
        yield title, "", [["", period[0]]] + [[label, share] for label, share in chart]


def _title_at(
    tokens: list[str], i: int
) -> Optional[tuple[tuple[str, Period, int], int]]:
    """A share chart's title starting with its measure at token ``i``, the
    period before it, and the token after it."""
    for width in (4, 3, 2):
        if not _SHARE_TITLE.fullmatch(" ".join(tokens[i : i + width])):
            continue
        for back in (2, 1):
            found = _period_at(tokens, i - back) if i - back >= 0 else None
            if found and found[2] == back:
                return found, i + width
    return None


def _shares(tokens: list[str], i: int) -> Optional[list[tuple[str, str]]]:
    """The labelled shares from token ``i``, or None where they are no chart."""
    pairs: list[tuple[list[str], str]] = []
    words: list[str] = []
    while i < len(tokens):
        token = tokens[i]
        if not pairs and not words and _is_figure(token):
            i += 1  # another chart's figures before this one's shares
            continue
        if _SHARE.fullmatch(token):
            if not words:
                return None
            pairs.append((words, token))
            words = []
        elif (
            _is_figure(token)
            or _period_at(tokens, i)
            or (pairs and _SHARE_TITLE.match(" ".join(tokens[i : i + 3])))
        ):
            break
        else:
            words.append(token)
        i += 1
    if len(pairs) < 3:
        return None
    own = {w[-1].casefold() for w, _ in pairs}
    out: list[tuple[str, str]] = []
    for n, (words, share) in enumerate(pairs):
        start = 0
        if n == 0 and len(words) > 1 and all(w[:1].isupper() for w in words):
            # The words before the chart run into its first label (the
            # slide's "TSMC Property Industrial/Standard 22%").
            start = len(words) - 1
        for k, word in enumerate(words[:-1]):
            if (
                word.casefold() in own
                or word.endswith((")", ":"))
                or _MEASURE.fullmatch(word)
            ):
                start = k + 1
        label = words[start:]
        if (
            len(label) > _SHARE_LABEL
            or not re.search(r"[A-Za-z]", " ".join(label))
            # A share run into a label ("2%90nm"): one share is lost.
            or "%" in " ".join(label)
        ):
            return None
        out.append((" ".join(label), share))
    if len({label.casefold() for label, _ in out}) != len(out):
        return None
    total = sum(float(share[:-1]) for _, share in out)
    whole = all("." not in share for _, share in out)
    if abs(total - 100) > (2 if whole else 0.5):
        return None
    return out


#: A section heading run into the first row under it: words in capitals
#: before a capitalised word ("REVENUES Automotive sales", "CASH FLOWS FROM
#: OPERATING ACTIVITIES Net income"), or a lead-in before a colon
#: ("Adjustments to reconcile net income ...: Depreciation ...").
_CAPS_HEAD = re.compile(r"^((?:[A-Z][A-Z&,.'’()–-]+\s+)+)(?=[A-Z][a-z])")
_COLON_HEAD = re.compile(r"^(.{8,}?):\s+(?=[A-Z])")


#: Capitals that are part of a line's name, not a heading over it: "EBITDA
#: Margin", "GAAP Net income", AMD's "TTM GAAP Net Income".
_ACRONYM = re.compile(
    r"(?:NON-)?GAAP|EBITDA?|EPS|TTM|LTM|FCF|ROIC?|ROE|ARR|ARPU|IFRS|R&D|SG&A|FX|"
    r"OPEX|CAPEX|U\.?S\.?|[A-Z]{1,3}"
)
#: A label that ends in the basic figure of a per-share or share-count line,
#: whose words name the diluted row after it too ("Net income per share of
#: common stock attributable to common stockholders Basic 0.08 ... Diluted
#: 0.07"): a heading row would head every row after them.
_BASIC = re.compile(r"^(.{8,}?\s)Basic$", re.I)


def _heading_of(label: str) -> tuple[str, str]:
    """The section heading a row's label starts with, if any, and the rest."""
    caps = _CAPS_HEAD.match(label)
    if (
        caps
        and re.search(r"[A-Z]{2}", caps.group(1))
        and not all(_ACRONYM.fullmatch(w.strip(",.")) for w in caps.group(1).split())
    ):
        return caps.group(1).strip(), label[caps.end() :]
    colon = _COLON_HEAD.match(label)
    if colon:
        return colon.group(1).strip(), label[colon.end() :]
    return "", label


_FOOTNOTE = re.compile(r"\(\d{1,2}\)")
_MARK = re.compile(r"\(\d\)")


def _mark_explained(tokens: list[str], j: int, periods: int) -> bool:
    """Whether the mark at token ``j`` is one: it, or the same mark printed
    elsewhere, heads the footnote's own text, words that no row of figures
    follows as a label's would ("(1) Free cash flow = Cash from operating
    activities - Capital expenditures © 2017 TSMC"); or the slide prints it
    run into a label ("deliveries(1)"), or after a label with a full row of
    figures after it ("Free Cash Flow (1) 72.68 22.63 60.15")."""
    mark = tokens[j]
    for k, token in enumerate(tokens):
        if not token.endswith(mark):
            continue
        if token != mark:
            if re.search(r"[A-Za-z]", token[: -len(mark)]):
                return True
            continue
        if (
            k != j
            and k > 0
            and not _is_figure(tokens[k - 1])
            and re.search(r"[A-Za-z]", tokens[k - 1])
            and _figures_from(tokens, k + 1) >= periods
        ):
            return True
        words = 0
        while k + 1 + words < len(tokens) and not _is_figure(tokens[k + 1 + words]):
            words += 1
        if words and (
            words > _LABEL_TOKENS or _figures_from(tokens, k + 1 + words) < periods
        ):
            return True
    return False


def _figures_from(tokens: list[str], j: int) -> int:
    """How many figures run from token ``j``."""
    n = 0
    while j + n < len(tokens) and _is_figure(tokens[j + n]):
        n += 1
    return n


def _names_period(label: list[str]) -> bool:
    """Whether a row's label is a period: a chart's series by quarter under
    a header of years (ASML's "Q3 533 958 934 697 555" before Q4's), whose
    blank columns are no row's left out."""
    return bool(_PERIOD_LABEL.fullmatch(" ".join(label)))


#: A period as a row's label prints it, its year too or not: "Q3", "Q3 14",
#: "2Q", "H1", "FY2014", "2014".
_PERIOD_LABEL = re.compile(
    r"(?:Q[1-4]|[1-4]Q|H[12])(?:[-\s']?(?:FY\s?)?(?:19|20)?\d\d)?"
    r"|FY\s?(?:19|20)?\d\d|(?:19|20)\d\d",
    re.I,
)


def _row_follows(tokens: list[str], j: int, periods: int) -> bool:
    """Whether a whole row starts at token ``j``: a label of words, then a
    figure for every period."""
    k = j
    while k < len(tokens) and not _is_figure(tokens[k]):
        k += 1
    words = tokens[j:k]
    return (
        0 < len(words) <= _LABEL_TOKENS
        and bool(re.search(r"[A-Za-z]", " ".join(words)))
        and _header_at(tokens, j) is None
        and _run_at(tokens, k, periods)
    )


def _run_at(tokens: list[str], j: int, n: int) -> bool:
    """Whether ``n`` figures start at token ``j``."""
    return j + n <= len(tokens) and all(_is_figure(t) for t in tokens[j : j + n])
