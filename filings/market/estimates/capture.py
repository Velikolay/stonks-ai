"""The provider's responses kept as files, outside the database
(docs/estimates.md, section 18).

A day's consensus cannot be fetched again, and most companies a capture
covers are not onboarded yet, so their responses cannot go into
``raw.estimate_*``, which names a ``core.tickers`` row. They are kept as
files instead, under a root of their own (``ESTIMATES_CAPTURE_DIR``,
default ``~/.edgar/_capture``), and imported into the tables when the
company is onboarded, as if the live ingest had run on those days.

Layout, one folder per source, kind and day in New York::

    <root>/README.md                       what this module writes, for a reader without it
    <root>/<source>/<kind>/<yyyy>/<yyyy-mm-dd>/<run>-<host>-<nnn>.jsonl.gz
    <root>/<source>/<kind>/<yyyy>/<yyyy-mm-dd>/<run>-<host>-<nnn>.json    the part's manifest

- **One line per fetch** (:class:`Line`), the symbol first, so a reader
  can pick a listing's lines by their first bytes (:func:`prefix`)
  without parsing the others. ``body`` is the response in the live
  ingest's canonical JSON (:func:`~.yahoo.canonical`), so its gzipped
  bytes are the blob the live ingest would have stored. A failure is a
  line too, with ``error`` and no body, so a day records what was asked.
- **Sealed parts.** A part is written whole, to ``.partial``, flushed to
  disk and renamed, then its manifest beside it. A sealed file is never
  written again, and a run after it writes parts of its own. A reader
  ignores ``.partial`` files, and takes per listing and day the last
  ``ok`` line, as a second live run on a day replaces the first.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import zlib
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Optional, Sequence

from filings.models.estimates import QUOTE_SUMMARY

from .yahoo import canonical

#: The files' format; a reader checks it before reading a part.
FORMAT = 1

#: What a line holds: a listing's quoteSummary, a batch quote of many
#: listings, a listing's quarterly record.
QUOTE_BATCH = "quote_batch"
RECORD = "record"
KINDS = (QUOTE_SUMMARY, QUOTE_BATCH, RECORD)

#: A line's status: an answer, a symbol the provider does not know, a
#: failure.
OK = "ok"
UNKNOWN = "unknown_symbol"
ERROR = "error"
STATUSES = (OK, UNKNOWN, ERROR)

#: Lines a part holds before it is sealed, so a crash loses at most these.
PART_LINES = 100

DEFAULT_ROOT = Path.home() / ".edgar" / "_capture"

#: A part's name: the run's start in UTC, the host, the part's number.
_PART = re.compile(
    r"^(?P<run>\d{8}T\d{6}Z)-(?P<host>[a-z0-9-]+)-(?P<n>\d{3})\.jsonl\.gz$"
)


def default_root() -> Path:
    """``ESTIMATES_CAPTURE_DIR`` when set, else ``~/.edgar/_capture``."""
    configured = os.getenv("ESTIMATES_CAPTURE_DIR")
    return Path(configured).expanduser() if configured else DEFAULT_ROOT


def host_name(name: str) -> str:
    """A host as part names spell it: lower case, letters, digits and
    dashes ("Nikolays-MacBook-Pro.local" is "nikolays-macbook-pro-local")."""
    cleaned = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    return cleaned or "host"


def sha256_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass(frozen=True)
class Line:
    """One fetch, as a part keeps it."""

    symbol: str
    as_of: date
    fetched_at: datetime
    kind: str
    status: str
    url: Optional[str] = None
    cik: Optional[int] = None
    host: Optional[str] = None
    #: What was asked beside the symbol: the quoteSummary's modules, a
    #: batch quote's symbols.
    modules: tuple[str, ...] = ()
    symbols: tuple[str, ...] = ()
    #: Marks the capture gives a line (``extras``: the monthly modules).
    tags: tuple[str, ...] = ()
    error: Optional[str] = None
    #: The response, canonical JSON; None for a failure.
    body: Optional[bytes] = None

    @property
    def sha256(self) -> Optional[str]:
        return None if self.body is None else sha256_of(self.body)

    def json(self) -> Any:
        """The response, parsed."""
        return None if self.body is None else json.loads(self.body)


def encode(line: Line) -> bytes:
    """A line as a part stores it: JSON, the symbol first, the body last."""
    head: dict[str, Any] = {
        "symbol": line.symbol,
        "as_of": line.as_of.isoformat(),
        "fetched_at": _utc(line.fetched_at),
        "kind": line.kind,
        "status": line.status,
    }
    for key, value in (
        ("url", line.url),
        ("cik", line.cik),
        ("host", line.host),
        ("modules", list(line.modules)),
        ("symbols", list(line.symbols)),
        ("tags", list(line.tags)),
        ("error", line.error),
    ):
        if value:
            head[key] = value
    text = json.dumps(head, separators=(",", ":"))
    if line.body is not None:
        text = f'{text[:-1]},"body":{line.body.decode()}}}'
    return text.encode() + b"\n"


def decode(raw: bytes) -> Line:
    """A stored line read back; its body in canonical JSON again."""
    entry = json.loads(raw)
    body = entry.get("body")
    return Line(
        symbol=entry["symbol"],
        as_of=date.fromisoformat(entry["as_of"]),
        fetched_at=datetime.strptime(
            entry["fetched_at"], "%Y-%m-%dT%H:%M:%S.%fZ"
        ).replace(tzinfo=timezone.utc),
        kind=entry["kind"],
        status=entry["status"],
        url=entry.get("url"),
        cik=entry.get("cik"),
        host=entry.get("host"),
        modules=tuple(entry.get("modules") or ()),
        symbols=tuple(entry.get("symbols") or ()),
        tags=tuple(entry.get("tags") or ()),
        error=entry.get("error"),
        body=None if body is None else canonical(body),
    )


def prefix(symbol: str) -> bytes:
    """The first bytes of every line of ``symbol``."""
    return json.dumps({"symbol": symbol}, separators=(",", ":"))[:-1].encode() + b","


def folder(root: Path, source: str, kind: str, day: date) -> Path:
    return root / source / kind / f"{day:%Y}" / day.isoformat()


def write_new(path: Path, data: bytes) -> None:
    """``data`` at ``path``, whole or not at all, and never over a file."""
    if path.exists():
        raise FileExistsError(f"{path} exists; a sealed file is never rewritten")
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    with open(partial, "wb") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())
    os.replace(partial, path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


@dataclass
class PartWriter:
    """Seals one kind's lines of one run into parts, a day's apart from
    another's (a run that goes past midnight in New York)."""

    root: Path
    source: str
    kind: str
    #: The run's start in UTC, ``20270101T023000Z``.
    run: str
    host: str
    commit: Optional[str] = None
    part_lines: int = PART_LINES
    clock: Callable[[], datetime] = _now
    sealed: list[Path] = field(default_factory=list)
    _open: dict[date, list[Line]] = field(default_factory=dict)
    _numbers: dict[date, int] = field(default_factory=dict)

    def add(self, line: Line) -> None:
        if line.kind != self.kind:
            raise ValueError(f"a {line.kind} line in a {self.kind} part")
        lines = self._open.setdefault(line.as_of, [])
        lines.append(line)
        if len(lines) >= self.part_lines:
            self._seal(line.as_of)

    def seal(self) -> None:
        """Seal every line not sealed yet."""
        for day in sorted(self._open):
            self._seal(day)

    def _seal(self, day: date) -> None:
        lines = self._open.pop(day, [])
        if not lines:
            return
        number = self._numbers.get(day, 0) + 1
        self._numbers[day] = number
        name = f"{self.run}-{self.host}-{number:03d}"
        where = folder(self.root, self.source, self.kind, day)
        data = gzip.compress(b"".join(encode(x) for x in lines), 9, mtime=0)
        path = where / f"{name}.jsonl.gz"
        write_new(path, data)
        manifest = {
            "format": FORMAT,
            "source": self.source,
            "kind": self.kind,
            "as_of": day.isoformat(),
            "run": self.run,
            "host": self.host,
            "part": number,
            "commit": self.commit,
            "file": path.name,
            "sha256": sha256_of(data),
            "bytes": len(data),
            "written_at": _utc(self.clock()),
            "lines": [
                {
                    "symbol": x.symbol,
                    "status": x.status,
                    "sha256": x.sha256,
                    **({"symbols": list(x.symbols)} if x.symbols else {}),
                    **({"tags": list(x.tags)} if x.tags else {}),
                }
                for x in lines
            ],
        }
        write_new(
            where / f"{name}.json",
            json.dumps(manifest, indent=1).encode() + b"\n",
        )
        self.sealed.append(path)


@dataclass(frozen=True)
class Part:
    """A sealed part and its manifest (None where it is missing)."""

    path: Path
    as_of: date
    run: str
    host: str
    number: int
    manifest: Optional[dict[str, Any]]

    @property
    def manifest_path(self) -> Path:
        return self.path.with_name(self.path.name[: -len(".jsonl.gz")] + ".json")


def parts(
    root: Path,
    source: str,
    kind: str,
    start: Optional[date] = None,
    end: Optional[date] = None,
) -> list[Part]:
    """The sealed parts of one kind whose day is from ``start`` to ``end``
    (both included), by day, then run, host and number."""
    base = root / source / kind
    found: list[Part] = []
    if not base.is_dir():
        return found
    for year in sorted(p for p in base.iterdir() if p.is_dir()):
        if (start and int(year.name) < start.year) or (
            end and int(year.name) > end.year
        ):
            continue
        for day_dir in sorted(p for p in year.iterdir() if p.is_dir()):
            day = date.fromisoformat(day_dir.name)
            if (start and day < start) or (end and day > end):
                continue
            for path in sorted(day_dir.glob("*.jsonl.gz")):
                match = _PART.match(path.name)
                if not match:
                    continue
                manifest_path = path.with_name(path.name[: -len(".jsonl.gz")] + ".json")
                manifest = (
                    json.loads(manifest_path.read_bytes())
                    if manifest_path.exists()
                    else None
                )
                found.append(
                    Part(
                        path,
                        day,
                        match["run"],
                        match["host"],
                        int(match["n"]),
                        manifest,
                    )
                )
    return found


def lines(part: Part, symbols: Optional[Iterable[str]] = None) -> Iterator[Line]:
    """A part's lines, in the order written; only those of ``symbols``
    where given, picked by their first bytes."""
    wanted = tuple(prefix(s) for s in symbols) if symbols is not None else None
    with gzip.open(part.path, "rb") as stream:
        for raw in stream:
            if wanted is not None and not raw.startswith(wanted):
                continue
            yield decode(raw)


def entries(part: Part) -> list[dict[str, Any]]:
    """What the part's manifest says of each line, else the lines' own."""
    if part.manifest is not None:
        return list(part.manifest.get("lines") or [])
    return [
        {
            "symbol": x.symbol,
            "status": x.status,
            "sha256": x.sha256,
            "symbols": list(x.symbols),
            "tags": list(x.tags),
        }
        for x in lines(part)
    ]


def answered(
    root: Path,
    source: str,
    kind: str,
    start: Optional[date],
    end: Optional[date] = None,
    tag: Optional[str] = None,
    without: Optional[str] = None,
) -> set[str]:
    """The symbols with an ``ok`` line of ``kind`` from ``start`` to ``end``
    (``start`` alone by default; None for every day), with ``tag`` and
    not ``without`` where given; a batch line answers for each of its
    symbols."""
    found: set[str] = set()
    for part in parts(
        root, source, kind, start, end if start is None else end or start
    ):
        for entry in entries(part):
            tags = entry.get("tags") or ()
            if (
                entry.get("status") == OK
                and (tag is None or tag in tags)
                and (without is None or without not in tags)
            ):
                found |= set(entry.get("symbols") or ()) or {entry["symbol"]}
    return found


def latest(found: Iterable[Line]) -> dict[tuple[str, date], Line]:
    """Per symbol and day, the last ``ok`` line fetched."""
    best: dict[tuple[str, date], Line] = {}
    for line in found:
        if line.status != OK:
            continue
        key = (line.symbol, line.as_of)
        if key not in best or line.fetched_at >= best[key].fetched_at:
            best[key] = line
    return best


# --- What a night asks -----------------------------------------------------


def monthly_day(symbol: str) -> int:
    """The day of the month (1 to 28) a listing's monthly fetches fall on,
    the same for every month, so a thirtieth of the listings a day."""
    return zlib.crc32(symbol.encode()) % 28 + 1


def due_monthly(symbol: str, day: date, done: Iterable[str]) -> bool:
    """A monthly fetch is due on the listing's day or the first run after
    it in the month, unless one was made this month (``done``)."""
    return day.day >= monthly_day(symbol) and symbol not in set(done)


@dataclass(frozen=True)
class Plan:
    """What a run fetches: the listings the batch quote asks for, each
    quoteSummary with whether its monthly extras are due, and each record."""

    batch: tuple[str, ...]
    summaries: tuple[tuple[str, bool], ...]
    records: tuple[str, ...]


def plan(
    symbols: Sequence[str],
    day: date,
    *,
    answered_today: Iterable[str],
    extras_this_month: Iterable[str],
    records_ever: Iterable[str],
    records_this_month: Iterable[str],
    batched_today: Iterable[str],
    record_cap: int,
) -> Plan:
    """The fetches a run on ``day`` owes, in the order of ``symbols``:

    - a quoteSummary of each listing not answered today, with the monthly
      extras where they are due (:func:`due_monthly`);
    - a record of each listing never recorded (the first nights' sweep),
      or due this month, at most ``record_cap`` a run;
    - the batch quote of each listing no batch of today answered for.
    """
    today = set(answered_today)
    extras = set(extras_this_month)
    ever = set(records_ever)
    month = set(records_this_month)
    summaries = tuple(
        (s, due_monthly(s, day, extras)) for s in symbols if s not in today
    )
    records = [s for s in symbols if s not in ever or due_monthly(s, day, month)]
    batched = set(batched_today)
    return Plan(
        tuple(s for s in symbols if s not in batched),
        summaries,
        tuple(records[: max(0, record_cap)]),
    )


README = """# Estimates capture (format {format})

Raw responses of the analyst-consensus provider, kept day by day by
`make estimates-capture` (stonks-ai, docs/estimates.md section 18). No
data file here is ever rewritten or deleted: each run adds sealed parts,
and each update of the listings adds files of its own. Only this README
is rewritten, when its description changes.

    <source>/<kind>/<yyyy>/<yyyy-mm-dd>/<run>-<host>-<nnn>.jsonl.gz   the lines
    <source>/<kind>/<yyyy>/<yyyy-mm-dd>/<run>-<host>-<nnn>.json       its manifest
    universe/members/<run>-<host>.csv          the listings asked for, after each weekly update that changed them (the latest counts)
    universe/changes/<run>-<host>.json         what that update changed and its evidence
    universe/sec-tickers/<run>-<host>.json.gz  the SEC's tickers file each update read
    universe/asked/<run>-<host>.csv            the listings a capture asked, each time they changed
    universe/2027-01-01.csv                    the same, for the first night, before it took the host

- `<run>` is the run's start in UTC (`20270103T020000Z`); `<yyyy-mm-dd>`
  is the day in New York when the line was fetched.
- Kinds: `quote_summary` (one listing's consensus: Yahoo's
  `v10/finance/quoteSummary`, the modules in the line), `quote_batch`
  (Yahoo's `v7/finance/quote` for up to 100 listings; tagged `universe`
  for the weekly update's quotes of every US-listed company), `record`
  (Yahoo's `v1/finance/visualization` earnings record,
  `{{"pages": [...]}}`).
- A part is gzipped JSON lines, one per fetch:
  `{{"symbol", "as_of", "fetched_at" (UTC), "kind", "status" (ok,
  unknown_symbol, error), "url" (no crumb), "cik", "host", "modules",
  "symbols", "tags", "error", "body"}}`; the body is the response as
  received, with its keys sorted.
- The manifest names the part's SHA-256 and size and each line's symbol,
  status and body SHA-256. `make estimates-capture-verify` checks them.
- A `.partial` file is a part being written, or one a crash left: not data.
- Per listing and day, the last `ok` line is the one that counts.
- A company's lines carry its SEC CIK, which joins the symbols it traded
  under.
"""


def write_readme(root: Path) -> None:
    """The root's README, where it is missing or describes another format."""
    path = root / "README.md"
    text = README.format(format=FORMAT).encode()
    if path.exists() and path.read_bytes() == text:
        return
    root.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    partial.write_bytes(text)
    os.replace(partial, path)
