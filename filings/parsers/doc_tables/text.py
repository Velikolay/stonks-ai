"""Plain-text exhibits to grids.

Before about 2008 many exhibits were filed as plain text, their tables laid
out with spaces (Moody's and ASML releases to 2007, S&P Global's to 2005):

                                 Three Months Ended  Nine Months Ended
                                   September 30,       September 30,
                                 ------------------  -----------------
                                   2007      2006      2007     2006
    Amounts in millions, except per
     share amounts
    Revenue                           $ 525.0  $ 495.5   $1,754.1 $1,447.1
     Operating, selling, general and
      administrative expenses           262.9    216.9      804.2    622.4

Text extraction reads that as one run of words and numbers, so this module
rebuilds the grid :mod:`.cells` reads, as :mod:`.html` does for HTML:

1. A line is split into chunks at runs of two or more spaces. A chunk whose
   words are all printed numbers ("$1,754.1 $1,447.1") is one value each.
2. A table is a run of lines with values, with no paragraph of prose inside
   it; the lines above it up to a blank gap are its header and title.
3. Numbers are aligned, so the spans of the values overlap down a column:
   merged, they are the table's columns. A header chunk belongs to every
   column it overlaps ("Three Months Ended" over 2007 and 2006).
4. A header line that starts left of the columns is the title or the text
   above the table ("Amounts in millions, except per share amounts"), where
   :mod:`.cells` finds the scale.
5. A label wrapped over two lines continues on a line indented further,
   which carries the values; a label line that is not continued is a
   section ("Expenses").
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional

from . import Grid
from .encoding import decode
from .headers import has_period_words

#: One printed number, as a word of a chunk: "$1,754.1", "(9.0)", "41.3%",
#: "-", "n/a". "$" or "(" alone joins the word after it.
_VALUE = re.compile(
    r"^(?:\(?(?:US\$|NT\$|\$|€|EUR|£)?\(?-?\d[\d,]*(?:\.\d+)?\)?%?\)?(?:pts?|bps)?"
    r"|\$?(?:-{1,2}|—|–)|n/?a|n/?m)$",
    re.I,
)
_YEAR = re.compile(r"^(?:19|20)\d\d$")


def is_printed_value(word: str) -> bool:
    """One printed number: "$1,754.1", "(9.0)", "41.3%", "-", "n/a"."""
    return bool(_VALUE.match(word))


_SEPARATOR = re.compile(r"^[\s\-=_*]+$")
#: A run of words with single spaces: a gap of two or more ends it.
_PIECE = re.compile(r"\S+(?: \S+)*")
_WORD = re.compile(r"\S+")
#: An SGML tag on a line of its own: "<PAGE>", "</TEXT>".
_SGML_TAG = re.compile(r"^\s*</?[A-Z]+>")
_SCALE_LINE = re.compile(r"\b(?:millions|thousands|billions)\b|\bper share\b", re.I)
#: A line of a paragraph: long, and no run of spaces inside it.
PROSE_CHARS = 60
#: Lines without values a table may hold between two lines with values.
MAX_GAP = 12
#: Lines above a table read for its header and title.
MAX_HEAD = 12


@dataclass(frozen=True)
class _Chunk:
    start: int
    end: int
    text: str
    value: bool


@dataclass
class _Line:
    text: str
    indent: int
    chunks: list[_Chunk]

    @property
    def blank(self) -> bool:
        return not self.text.strip()

    @property
    def separator(self) -> bool:
        return not self.blank and bool(_SEPARATOR.match(self.text))

    @property
    def values(self) -> list[_Chunk]:
        return [c for c in self.chunks if c.value]

    @property
    def years_only(self) -> bool:
        """A header of years: "2007  2006  2007  2006"."""
        return bool(self.values) and all(_YEAR.match(c.text) for c in self.chunks)

    @property
    def body(self) -> bool:
        """Values to the right of a label, or of nothing; not a header."""
        if not self.values or self.years_only:
            return False
        first = self.chunks.index(self.values[0])
        # Text after the first value is prose with a number in it.
        return all(c.value for c in self.chunks[first:])

    @property
    def prose(self) -> bool:
        stripped = self.text.strip()
        return (
            len(stripped) >= PROSE_CHARS
            and "  " not in stripped
            and not self.separator
            and len(re.findall(r"[A-Za-z]{2,}", stripped)) >= 6
        )


def _words(text: str, start: int) -> list[tuple[int, int, str]]:
    return [
        (start + m.start(), start + m.end(), m.group()) for m in _WORD.finditer(text)
    ]


#: A currency sign or parenthesis printed apart from its number: "$   357.9".
_LEADS = ("$", "(", "($", "US$", "NT$", "€")


def _pieces(text: str) -> list[tuple[int, int, str]]:
    """Runs of words with single spaces, a lone currency sign joined to the next."""
    out: list[tuple[int, int, str]] = []
    for m in _PIECE.finditer(text):
        if out and out[-1][2] in _LEADS:
            s, _, lead = out.pop()
            out.append((s, m.end(), f"{lead} {m.group()}"))
        else:
            out.append((m.start(), m.end(), m.group()))
    return out


def _chunks(text: str) -> list[_Chunk]:
    out: list[_Chunk] = []
    for start, end, piece in _pieces(text):
        words = _words(piece, start)
        merged: list[tuple[int, int, str]] = []
        for s, e, w in words:
            if merged and merged[-1][2] in _LEADS:
                ps, _, pw = merged.pop()
                merged.append((ps, e, pw + w))
            else:
                merged.append((s, e, w))
        if merged and all(_VALUE.match(w) for _, _, w in merged):
            out.extend(_Chunk(s, e, w, True) for s, e, w in merged)
        else:
            out.append(_Chunk(start, end, piece, False))
    return out


#: An amount printed against its label: "Education(a)$1,005,353".
_GLUED = re.compile(r"(?<=[A-Za-z)])(?=\$\(?\d)")
_AMOUNT = re.compile(r"^\(?\$?\(?\d[\d,]*(?:\.\d+)?\)?%?\)?$")


def _unglued(chunks: list[_Chunk]) -> list[_Chunk]:
    """A label set one space from its first value, in a line of values.

    "Information and Media Services 187,759   176,130": the label's last
    words are the first column's value. Only amounts with digits are taken,
    and only when other values follow, so a label ending in a year or a
    number stays whole unless the line goes on with values.
    """
    values = [k for k, c in enumerate(chunks) if c.value]
    if not values or values[0] == 0:
        return chunks
    k = values[0] - 1
    label = chunks[k]
    words = _words(label.text, label.start)
    if len(words) == 1 and not _GLUED.search(label.text):
        return chunks
    s, e, last = words[-1]
    glued = _GLUED.search(last)
    if glued:
        head, tail = last[: glued.start()], last[glued.start() :]
        words = words[:-1] + [(s, s + len(head), head), (s + len(head), e, tail)]
    peeled: list[tuple[int, int, str]] = []
    while len(words) > 1 and _AMOUNT.match(words[-1][2]):
        peeled.insert(0, words.pop())
    if not peeled:
        return chunks
    rest = _Chunk(words[0][0], words[-1][1], " ".join(w for _, _, w in words), False)
    split = [rest] + [_Chunk(s, e, w, True) for s, e, w in peeled]
    return chunks[:k] + split + chunks[k + 1 :]


def _line(raw: str) -> _Line:
    text = raw.expandtabs(8).rstrip()
    indent = len(text) - len(text.lstrip())
    return _Line(text, indent, _unglued(_chunks(text)))


def _columns(lines: list[_Line]) -> list[tuple[int, int]]:
    """The value columns: the spans of the values, merged where they overlap."""
    spans = sorted((c.start, c.end) for line in lines for c in line.values)
    merged: list[list[int]] = []
    for s, e in spans:
        if merged and s < merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], e)
        else:
            merged.append([s, e])
    return [(s, e) for s, e in merged]


def _over(chunk: _Chunk, columns: list[tuple[int, int]]) -> list[int]:
    """The columns a header chunk sits over, or the nearest one."""
    hit = [k for k, (s, e) in enumerate(columns) if chunk.start < e and s < chunk.end]
    if hit:
        return hit
    middle = (chunk.start + chunk.end) / 2
    return [min(range(len(columns)), key=lambda k: abs(sum(columns[k]) / 2 - middle))]


def _rule_below(lines: list[_Line], i: int, first: int, left: int) -> Optional[_Line]:
    """The rule of dashes under line ``i``, across the header lines over the
    columns right below it: Moody's "Three Months Ended" over "December 31,
    2005" over the rule. A note left of the columns ends the search."""
    for line in lines[i + 1 : first]:
        if line.separator:
            return line
        if line.blank or any(c.start < left for c in line.chunks):
            return None
    return None


def _ruled(chunk: _Chunk, rule: Optional[_Line], line: list[_Chunk]) -> _Chunk:
    """A header chunk as wide as the rule of dashes right under it, where
    one dash run holds it and no other chunk of its line: McGraw-Hill's 2004
    releases center "Three Months" over a rule across the year columns, its
    words over the second alone. Moody's "Three Months" and "Six Months"
    over one rule keep their own columns."""
    if rule is None:
        return chunk
    # Each run of dashes alone: "---------- ----------" rules two columns.
    for run in _WORD.finditer(rule.text):
        if run.start() <= chunk.start and chunk.end <= run.end():
            if any(
                c is not chunk and run.start() < c.end and c.start < run.end()
                for c in line
            ):
                return chunk
            return _Chunk(run.start(), run.end(), chunk.text, chunk.value)
    return chunk


def _place(line: _Line, columns: list[tuple[int, int]]) -> list[str]:
    cells = [""] * len(columns)
    for chunk in line.values:
        for k in _over(chunk, columns)[:1]:
            cells[k] = (cells[k] + " " + chunk.text).strip()
    return cells


def _label(line: _Line) -> str:
    texts = []
    for chunk in line.chunks:
        if chunk.value:
            break
        texts.append(chunk.text)
    return " ".join(texts)


def _tables(lines: list[_Line]) -> list[tuple[int, int]]:
    """(first, last) line of each run of body lines a table holds."""
    out: list[tuple[int, int]] = []
    start: Optional[int] = None
    last = 0  # set with ``start``, before either is read
    for i, line in enumerate(lines):
        if line.body:
            if start is None:
                start = i
            elif i - last > MAX_GAP or any(ln.prose for ln in lines[last + 1 : i]):
                out.append((start, last))
                start = i
            last = i
    if start is not None:
        out.append((start, last))
    # A single line of values is a sentence's figures, not a table.
    return [(a, b) for a, b in out if sum(lines[k].body for k in range(a, b + 1)) >= 2]


def _head(lines: list[_Line], first: int, floor: int) -> int:
    """The first line of the header and title above a table's first body line."""
    k = first
    blanks = 0
    while k - 1 > floor and first - (k - 1) <= MAX_HEAD:
        line = lines[k - 1]
        if line.prose or line.body:
            break
        blanks = blanks + 1 if line.blank else 0
        if blanks >= 3:
            break
        k -= 1
    return k


def _joined(parts: list[str]) -> str:
    """A label's lines as one: "non-" and "operating" make "non-operating"."""
    out = ""
    for part in (p.strip() for p in parts):
        if not part:
            continue
        out = f"{out}{part}" if out.endswith("-") else f"{out} {part}".strip()
    return out


def text_grids(data: str | bytes) -> list[Grid]:
    """Every space-aligned table of a plain-text document as a grid."""
    if isinstance(data, bytes):
        data = decode(data)
    raw = ["" if _SGML_TAG.match(ln) else ln for ln in data.splitlines()]
    lines = [_line(ln) for ln in raw]
    grids: list[Grid] = []
    floor = -1
    for first, last in _tables(lines):
        top = _head(lines, first, floor)
        floor = last
        block = lines[first : last + 1]
        columns = _columns(
            [ln for ln in block if ln.body]
            + [ln for ln in lines[top:first] if ln.years_only]
        )
        if len(columns) < 1:
            continue
        left = columns[0][0] - 2
        rows: list[list[str]] = []
        indents: list[int] = []
        above: list[str] = []
        head = [ln for ln in lines[top:first] if not (ln.blank or ln.separator)]
        # A line of years heads one column a year, whatever rule is under it.
        below = {
            id(ln): None if ln.years_only else _rule_below(lines, i, first, left)
            for i, ln in enumerate(lines[top:first], start=top)
        }
        # Lines above the first that names a period are the title, however
        # they are centered: "Moody's Corporation" over the columns.
        dated = next(
            (
                k
                for k, ln in enumerate(head)
                if ln.years_only or has_period_words(ln.text)
            ),
            len(head),
        )
        for k, line in enumerate(head):
            # A note left of the columns goes above, the rest of its line
            # stays a header: "(unaudited)   Three Months   Nine Months".
            words = [c for c in line.chunks if not _SEPARATOR.match(c.text)]
            over = [c for c in words if c.start >= left or line.years_only]
            spans = [_over(_ruled(c, below[id(line)], over), columns) for c in over]
            # One chunk across most columns that names several years is a
            # centered title line: "Periods ended September 30, 2004 and
            # 2003". A span over every column names one ("Twelve Months
            # Ended" over As Reported, Adjustments and Non-GAAP).
            centered = (
                len(over) == 1
                and len(columns) > 2
                and len(spans[0]) > len(columns) / 2
                and len(re.findall(r"\b(?:19|20)\d\d\b", over[0].text)) >= 2
            )
            # "(in thousands, except per share data)" is a note, whatever
            # it is centered over.
            centered = centered or (
                len(over) == 1
                and bool(_SCALE_LINE.search(over[0].text))
                and not has_period_words(over[0].text)
            )
            aside = [c.text for c in words if c not in over]
            if k >= dated and not over and aside and has_period_words(aside[0]):
                # "Three Months   ---------  -------": the span of every column.
                rows.append([""] + [" ".join(aside)] * len(columns))
                indents.append(0)
                continue
            if k < dated or not over or centered:
                above.append(line.text.strip())
                continue
            if aside:
                above.append(" ".join(aside))
            cells = [""] * len(columns)
            for chunk, hit in zip(over, spans):
                for j in hit:
                    cells[j] = (cells[j] + " " + chunk.text).strip()
            rows.append([""] + cells)
            indents.append(0)
        pending: list[_Line] = []

        def flush() -> None:
            if pending:
                rows.append([_joined([ln.text for ln in pending])])
                indents.append(pending[0].indent)
                pending.clear()

        def continues(i: int) -> bool:
            """Line ``i`` goes on with the label above it, indented further.

            Not when the line after it is a sibling row at its indent: "Basic"
            and "Diluted" under "Earnings per share" are two rows of one
            section.
            """
            if not (
                pending
                and lines[i - 1] is pending[-1]
                and lines[i].indent > pending[0].indent
            ):
                return False
            after = next((ln for ln in lines[i + 1 : i + 3] if not ln.blank), None)
            sibling = (
                lines[i].body
                and after is not None
                and after.body
                and after.indent == lines[i].indent
                and len(_label(lines[i]).split()) <= 2
            )
            return not sibling

        for i in range(first, last + 1):
            line = lines[i]
            if line.blank or line.separator:
                flush()
                continue
            if line.years_only:
                flush()
                rows.append([""] + _place(line, columns))
                indents.append(0)
                continue
            if not line.body:
                if not continues(i):
                    flush()
                pending.append(line)
                continue
            label = _label(line)
            indent = line.indent
            if continues(i):
                # "Operating, selling," / "general and" / "administrative
                # expenses  151.8": one label over three lines.
                label = _joined([ln.text for ln in pending] + [label])
                indent = pending[0].indent
                pending.clear()
            else:
                flush()
            rows.append([label] + _place(line, columns))
            indents.append(indent)
        flush()
        title = next(
            (
                t
                for t in reversed(above)
                if t[:1].isupper() and not _SCALE_LINE.search(t)
            ),
            above[-1] if above else "",
        )
        levels = sorted(set(indents))
        grids.append(
            Grid(
                index=len(grids),
                rows=rows,
                title=title,
                context=" ".join(above),
                indents=[levels.index(n) for n in indents],
            )
        )
    return grids
