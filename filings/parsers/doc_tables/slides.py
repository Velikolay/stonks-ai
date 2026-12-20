"""Tables in a slide deck's hidden text layer.

EDGAR's copy of some decks and letters is one image per slide, each followed
by the slide's text in 1pt white type: Tesla's quarterly updates from Q3
2019, ASML's, TSMC's and Walmart's decks. The images hold the tables, so
``html_grids`` finds none, and the text layer prints each table as one run of
words: the column headers, then every row's label and figures::

    Q3-2023 Q4-2023 Q1-2024 Q2-2024 Q3-2024 YoY Model 3/Y production 416,800
    476,777 412,376 386,576 443,668 6% Other models production 13,688 ...

Only that shape is read, because nothing else tells a column apart: a header
of three or more distinct periods in order, then the change columns it names
("YoY", "QoQ"), and rows that print one figure for every period and at most
one for each change column. A row that prints more or fewer figures than
that ends the table, since a blank cell cannot be told from a filled one, and
neither can a guidance column or an "Amount | %" pair: TSMC's
"3Q26 3Q26 2Q26 3Q25" and ASML's "2025 2026 2025 2026" repeat a period and
are left alone. Charts, whose figures come before their periods, are too.
"""

from __future__ import annotations

import re
from typing import Iterator, Optional

from lxml import etree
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
    r"[(+\-–]?[$€£¥]?\(?\d[\d,]*(?:\.\d+)?[$€£¥]?(?:%|bps?|ppts?|pts?)?\)?"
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
    if not _HIDDEN.search(html):
        return []
    html = re.sub(r"^\s*<\?xml[^>]*\?>", "", html)
    root = lxml_html.document_fromstring(html)
    grids: list[Grid] = []
    seen: set[str] = set()
    for text, titles in _hidden_texts(root):
        # A block printed twice (Visa's 2015 deck repeats its cash flow
        # slide's text) is read once.
        if text in seen:
            continue
        seen.add(text)
        for title, context, rows in _tables(text, titles):
            grids.append(
                Grid(index=start + len(grids), rows=rows, title=title, context=context)
            )
    return grids


def _hidden_texts(root: _Element) -> Iterator[tuple[str, list[str]]]:
    """Each outermost hidden block's text, spaced-capital titles closed up,
    and those titles ("OPERATIONAL SUMMARY")."""
    # Elements only: a comment has no style.
    for element in root.iter(etree.Element):
        if not _HIDDEN.search(element.get("style") or ""):
            continue
        if any(_HIDDEN.search(a.get("style") or "") for a in element.iterancestors()):
            continue
        raw = "".join(str(t) for t in element.itertext()).replace("\xa0", " ")
        titles = [
            " ".join(w.replace(" ", "") for w in re.split(r"\s{2,}", m.group(0)))
            for m in _SPACED_RUN.finditer(raw)
        ]
        # Two spaces or more part the words of a spaced title.
        chunks = [_close_up(c) for c in re.split(r"\s{2,}", raw)]
        text = re.sub(r"\s+", " ", " ".join(chunks)).strip()
        if text:
            yield text, titles


def _close_up(chunk: str) -> str:
    return _SPACED.sub(lambda m: m.group(0).replace(" ", ""), chunk.strip())


def _tokens(text: str) -> list[str]:
    """Words, with a unit printed apart joined to its figure ("323 bp")."""
    out: list[str] = []
    for token in text.split(" "):
        if out and _UNIT_TOKEN.fullmatch(token) and _is_figure(out[-1]):
            out[-1] += token
        else:
            out.append(token)
    return out


def _is_figure(token: str) -> bool:
    return bool(_FIGURE.fullmatch(token))


def _period_at(tokens: list[str], i: int) -> Optional[tuple[str, Period, int]]:
    """The period starting at token ``i``, its text and how many tokens it
    takes, or None."""
    for width in (2, 1):
        if i + width > len(tokens):
            continue
        text = " ".join(tokens[i : i + width])
        if _PERIOD.fullmatch(text):
            period = read_period(text)
            if period.fiscal_label:
                return text, period, width
    return None


def _order(period: Period) -> tuple[int, int]:
    kind, year = (period.fiscal_label or "").split()
    return int(year), 0 if kind == "FY" else int(kind[1])


def _header_at(tokens: list[str], i: int) -> Optional[tuple[list[str], list[str], int]]:
    """A header starting at token ``i``: its periods' texts, the change
    columns it names after them ("QoQ", "YoY"), and the token after it."""
    texts: list[str] = []
    periods: list[Period] = []
    j = i
    while (found := _period_at(tokens, j)) is not None:
        text, period, width = found
        texts.append(text)
        periods.append(period)
        j += width
    if len(periods) < 3:
        return None
    labels = [p.fiscal_label for p in periods]
    if len(set(labels)) != len(labels):
        return None
    # All quarters or all years, in order one way or the other.
    if len({(p.fiscal_label or "")[:2] == "FY" for p in periods}) != 1:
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
    return texts, changes, j


def _tables(text: str, titles: list[str]) -> Iterator[tuple[str, str, list[list[str]]]]:
    """Each table of one block: its title (the slide's spaced title), the
    text before its header, and its rows, the header first."""
    tokens = _tokens(text)
    i = 0
    before_start = 0
    while i < len(tokens):
        header = _header_at(tokens, i)
        if header is None:
            i = _past_repeated_run(tokens, i)
            continue
        texts, changes, j = header
        rows, end = _rows(tokens, j, len(texts), len(changes))
        if rows:
            context = " ".join(tokens[before_start:i])[-300:]
            title = titles[0] if titles else ""
            head = [""] + texts + changes
            yield title, context, [head] + rows
            before_start = end
            i = end
        else:
            i = j


def _past_repeated_run(tokens: list[str], i: int) -> int:
    """Where to look for a header after token ``i``: past the whole run of
    periods starting there when the run repeats one, since its tail is no
    header either (TSMC's "3Q26 3Q26 2Q26 3Q25": "3Q26 2Q26 3Q25" would put
    the figures of the first three columns under the last three)."""
    labels: list[str] = []
    j = i
    while (found := _period_at(tokens, j)) is not None:
        labels.append(found[1].fiscal_label or "")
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
                # a chart's labels. Neither can be placed.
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


def _figures_from(tokens: list[str], j: int) -> int:
    """How many figures run from token ``j``."""
    n = 0
    while j + n < len(tokens) and _is_figure(tokens[j + n]):
        n += 1
    return n


def _run_at(tokens: list[str], j: int, n: int) -> bool:
    """Whether ``n`` figures start at token ``j``."""
    return j + n <= len(tokens) and all(_is_figure(t) for t in tokens[j : j + n])
