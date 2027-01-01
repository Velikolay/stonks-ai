"""Keep the provider's analyst consensus for every listing of the capture's
universe, day by day, as files: ``make estimates-capture``,
``estimates-capture-verify`` and ``estimates-universe`` (docs/estimates.md,
section 18).

    python -m filings.scripts.estimate_capture capture              # tonight's fetches
    python -m filings.scripts.estimate_capture capture --symbols AAPL,KO --root /tmp/c
    python -m filings.scripts.estimate_capture verify --days 30     # integrity and coverage
    python -m filings.scripts.estimate_capture universe             # the first build (EDGAR_IDENTITY)

Nothing here reads or writes the database: the capture runs on a host that
has none, and ``make estimates-import`` reads the files into it later.

A capture holds ``<root>/.lock`` for its run; one that finds it held stops
at once with exit status 0. It asks, in order, the batch quote of every
listing no batch answered today, the quoteSummary of every listing not
answered today (with the monthly extras on its day of the month, and the
S&P 500's trend once a night), then the records due, at most
``--record-cap`` a run. After ``--max-failures`` failures in a row, or a
refused crumb, it seals what it has and stops: the provider is throttling,
and the next scheduled run resumes.

Exit status: 0 when every listing was answered today (or the provider does
not know it), 1 when some were not, 3 when the run stopped throttled, 2
when the arguments or the environment are wrong.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import signal
import socket
import subprocess
import sys
import time
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import FrameType
from typing import Any, Callable, Iterator, Optional, Sequence

import requests
from dotenv import load_dotenv

from filings.company_ids import first_tickers
from filings.market.estimates import capture, universe
from filings.market.estimates.listings import (
    SecListings,
    Submissions,
    parse_tickers,
    sec_client,
)
from filings.market.estimates.provider import CrumbRefused, ProviderError, UnknownSymbol
from filings.market.estimates.yahoo import (
    INDEX_TREND,
    MODULES,
    MONTHLY_MODULES,
    NAME,
    QUOTE_BATCH,
    RECORD_URLS,
    SUMMARY_DETAIL,
    YahooEstimates,
    canonical,
)
from filings.market.http import Client

logger = logging.getLogger(__name__)

#: Seconds between the provider's requests; the probe of 2027-01-01 asked
#: 200 listings at this pace without a refusal.
INTERVAL = 1.2
#: Records a run asks for at most: the first nights' sweep spreads over
#: three nights of runs.
RECORD_CAP = 300
#: Failures in a row, past the client's own retries, that stop a run.
MAX_FAILURES = 20

#: The extras' tags in a line and its manifest.
EXTRAS = "extras"
INDEX = "index"

THROTTLED = 3


class CaptureError(Exception):
    """Bad arguments or environment (exit status 2)."""


# --- The capture -----------------------------------------------------------


def _modules(extras: bool, index: bool) -> str:
    names = [MODULES, SUMMARY_DETAIL]
    if extras:
        names += MONTHLY_MODULES
    if index:
        names.append(INDEX_TREND)
    return ",".join(names)


def _summary_error(body: Any) -> Optional[str]:
    """Why a quoteSummary answer holds no listing, else None."""
    summary = (body or {}).get("quoteSummary") or {}
    if summary.get("error") or not summary.get("result"):
        error = summary.get("error") or {}
        return str(error.get("description") or error or "no result")
    return None


@dataclass
class Tally:
    """A run's counts, and its failures in a row."""

    counts: Counter[tuple[str, str]] = field(default_factory=Counter)
    in_a_row: int = 0
    throttled: Optional[str] = None


@dataclass
class Capture:
    """One run: the writers of each kind, the provider, the tally."""

    root: Path
    provider: YahooEstimates
    run: str
    host: str
    commit: Optional[str]
    max_failures: int = MAX_FAILURES
    ciks: dict[str, int] = field(default_factory=dict)
    tally: Tally = field(default_factory=Tally)
    stop_requested: bool = False
    writers: dict[str, capture.PartWriter] = field(default_factory=dict)

    def writer(self, kind: str) -> capture.PartWriter:
        if kind not in self.writers:
            self.writers[kind] = capture.PartWriter(
                self.root, NAME, kind, self.run, self.host, self.commit
            )
        return self.writers[kind]

    def seal(self) -> None:
        for writer in self.writers.values():
            writer.seal()

    @property
    def stopped(self) -> bool:
        return self.stop_requested or self.tally.throttled is not None

    def _keep(self, line: capture.Line) -> None:
        self.writer(line.kind).add(line)
        self.tally.counts[(line.kind, line.status)] += 1

    def fetch(
        self,
        kind: str,
        symbol: str,
        ask: Callable[[], tuple[Any, str]],
        *,
        modules: Sequence[str] = (),
        symbols: Sequence[str] = (),
        tags: Sequence[str] = (),
        url: Optional[str] = None,
        check: Callable[[Any], Optional[str]] = lambda body: None,
    ) -> Optional[Any]:
        """Ask once and keep the answer as a line, whatever it is; the
        body where it was an answer."""
        as_of = self.provider.today()
        base = capture.Line(
            symbol=symbol,
            as_of=as_of,
            fetched_at=self.provider.clock(),
            kind=kind,
            status=capture.OK,
            url=url,
            cik=self.ciks.get(symbol),
            host=self.host,
            modules=tuple(modules),
            symbols=tuple(symbols),
            tags=tuple(tags),
        )
        try:
            body, served = ask()
        except UnknownSymbol as exc:
            self._keep(replace(base, status=capture.UNKNOWN, error=str(exc)))
            return None
        except CrumbRefused as exc:
            self._keep(replace(base, status=capture.ERROR, error=str(exc)))
            self.tally.throttled = str(exc)
            return None
        except (ProviderError, requests.RequestException, ValueError) as exc:
            self._keep(replace(base, status=capture.ERROR, error=str(exc)))
            self.tally.in_a_row += 1
            if self.tally.in_a_row >= self.max_failures:
                self.tally.throttled = f"{self.tally.in_a_row} failures in a row: {exc}"
            return None
        self.tally.in_a_row = 0
        problem = check(body)
        self._keep(
            replace(
                base,
                url=served,
                status=capture.OK if problem is None else capture.ERROR,
                error=problem,
                body=canonical(body),
            )
        )
        return body


def _chunks(items: Sequence[str], size: int) -> Iterator[Sequence[str]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def capture_night(
    job: Capture,
    members: Sequence[universe.Member],
    record_cap: int = RECORD_CAP,
) -> capture.Plan:
    """Fetch what tonight owes for ``members``; return the plan it ran."""
    day = job.provider.today()
    month = day.replace(day=1)
    symbols = [m.symbol for m in members]
    job.ciks.update({m.symbol: m.cik for m in members})
    root = job.root
    summaries_today = capture.answered(root, NAME, capture.QUOTE_SUMMARY, day)
    index_today = capture.answered(root, NAME, capture.QUOTE_SUMMARY, day, tag=INDEX)
    todo = capture.plan(
        symbols,
        day,
        answered_today=summaries_today,
        extras_this_month=capture.answered(
            root, NAME, capture.QUOTE_SUMMARY, month, day, tag=EXTRAS
        ),
        records_ever=capture.answered(root, NAME, capture.RECORD, None),
        records_this_month=capture.answered(root, NAME, capture.RECORD, month, day),
        batched_today=capture.answered(root, NAME, capture.QUOTE_BATCH, day),
        record_cap=record_cap,
    )
    logger.info(
        "%s: %d listings; batch %d, summaries %d (%d with extras), records %d",
        day,
        len(symbols),
        len(todo.batch),
        len(todo.summaries),
        sum(1 for _, extras in todo.summaries if extras),
        len(todo.records),
    )
    provider = job.provider
    for chunk in _chunks(todo.batch, QUOTE_BATCH):
        if job.stopped:
            break
        asked = [provider.symbol_for(s) for s in chunk]
        job.fetch(
            capture.QUOTE_BATCH,
            "",
            lambda: provider.batch_quote(asked),
            symbols=chunk,
        )
    index = not index_today
    for n, (symbol, extras) in enumerate(todo.summaries, start=1):
        if job.stopped:
            break
        modules = _modules(extras, index)
        tags = ([EXTRAS] if extras else []) + ([INDEX] if index else [])
        body = job.fetch(
            capture.QUOTE_SUMMARY,
            symbol,
            lambda: provider.summary(provider.symbol_for(symbol), modules),
            modules=modules.split(","),
            tags=tags,
            check=_summary_error,
        )
        if body is not None and index:
            index = False
        if n % 100 == 0:
            logger.info("%d of %d summaries asked", n, len(todo.summaries))
    for symbol in todo.records:
        if job.stopped:
            break

        def record(symbol: str = symbol) -> tuple[Any, str]:
            pages = provider.record_pages(provider.symbol_for(symbol))
            return {"pages": pages}, RECORD_URLS[0]

        job.fetch(capture.RECORD, symbol, record)
    return todo


def _git_commit() -> Optional[str]:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=Path(__file__).resolve().parent,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() or None


def _host() -> str:
    return capture.host_name(os.getenv("CAPTURE_HOST") or socket.gethostname())


def members_for(
    root: Path, day: date, seed_path: Path = universe.SEED_PATH
) -> list[universe.Member]:
    """The listings asked for on ``day``: the live membership the weekly
    update keeps under ``<root>/universe``, with the git file's pins and
    exclusions on top, else the git file."""
    if not seed_path.exists():
        raise CaptureError(f"{seed_path} is missing: make estimates-universe builds it")
    seed = universe.read(seed_path)
    live_path = root / "universe" / "members.csv"
    found = universe.read(live_path) if live_path.exists() else seed
    return universe.asked_on(universe.with_seed(found, seed), day)


def write_universe_snapshot(
    root: Path, members: Sequence[universe.Member], day: date
) -> None:
    """``<root>/universe/<day>.csv`` where the listings asked for differ
    from the last snapshot's."""
    folder = root / "universe"
    text = universe.render(members)
    earlier = sorted(folder.glob("[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9].csv"))
    if earlier and earlier[-1].read_text(encoding="utf-8") == text:
        return
    path = folder / f"{day.isoformat()}.csv"
    if path.exists():
        path = folder / f"{day.isoformat()}-{int(time.time())}.csv"
    capture.write_new(path, text.encode())


def _ping(url: Optional[str], suffix: str = "") -> None:
    """Tell the health check the run's outcome; a failure only warns."""
    if not url:
        return
    try:
        requests.get(url.rstrip("/") + suffix, timeout=10)
    except requests.RequestException as exc:
        logger.warning("health check ping failed: %s", exc)


@dataclass(frozen=True)
class Outcome:
    day: date
    asked: int
    answered: int
    unknown: int
    throttled: Optional[str]

    @property
    def missing(self) -> int:
        return self.asked - self.answered - self.unknown

    @property
    def status(self) -> int:
        if self.throttled:
            return THROTTLED
        return 0 if self.missing <= 0 else 1


def _outcome(job: Capture, members: Sequence[universe.Member], day: date) -> Outcome:
    asked = {m.symbol for m in members}
    ok = capture.answered(job.root, NAME, capture.QUOTE_SUMMARY, day) & asked
    unknown: set[str] = set()
    for part in capture.parts(job.root, NAME, capture.QUOTE_SUMMARY, day, day):
        for entry in capture.entries(part):
            if entry.get("status") == capture.UNKNOWN:
                unknown.add(entry["symbol"])
    return Outcome(
        day, len(asked), len(ok), len((unknown & asked) - ok), job.tally.throttled
    )


def run_capture(
    root: Path,
    *,
    symbols: Optional[Sequence[str]] = None,
    interval: float = INTERVAL,
    record_cap: int = RECORD_CAP,
    max_failures: int = MAX_FAILURES,
    provider: Optional[YahooEstimates] = None,
    seed_path: Path = universe.SEED_PATH,
    healthcheck: Optional[str] = None,
) -> int:
    """One run of the capture; returns its exit status."""
    root.mkdir(parents=True, exist_ok=True)
    with open(root / ".lock", "a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f"another capture holds {root / '.lock'}; this run stops")
            return 0
        provider = provider or YahooEstimates(Client(interval=interval))
        day = provider.today()
        members = members_for(root, day, seed_path)
        if symbols:
            wanted = {s.strip().upper() for s in symbols}
            members = [m for m in members if m.symbol in wanted] + [
                universe.Member(s, 0, s, "NYSE", universe.TEN_K, universe.PINNED, day)
                for s in sorted(wanted - {m.symbol for m in members})
            ]
        capture.write_readme(root)
        if not symbols:
            write_universe_snapshot(root, members, day)
        started = provider.clock()
        job = Capture(
            root=root,
            provider=provider,
            run=started.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
            host=_host(),
            commit=_git_commit(),
            max_failures=max_failures,
        )

        def stop(signum: int, frame: Optional[FrameType]) -> None:
            logger.warning("signal %d: sealing and stopping", signum)
            job.stop_requested = True

        previous = signal.signal(signal.SIGTERM, stop)
        try:
            capture_night(job, members, record_cap)
        finally:
            job.seal()
            signal.signal(signal.SIGTERM, previous)
        outcome = _outcome(job, members, day)
        elapsed = (provider.clock() - started).total_seconds()
        sealed = [p for w in job.writers.values() for p in w.sealed]
        size = sum(p.stat().st_size for p in sealed)
        print(
            f"{day}: {outcome.answered} of {outcome.asked} listings answered, "
            f"{outcome.unknown} unknown, {outcome.missing} missing; "
            f"{len(sealed)} parts, {size / 1e6:.1f} MB, {elapsed / 60:.1f} min"
        )
        for (kind, status), count in sorted(job.tally.counts.items()):
            print(f"  {kind:14} {status:15} {count}")
        if outcome.throttled:
            print(f"stopped: {outcome.throttled}")
            _ping(healthcheck, "/fail")
        elif outcome.asked and outcome.missing <= outcome.asked * 0.05:
            _ping(healthcheck)
        return outcome.status


# --- Verify ----------------------------------------------------------------


@dataclass
class Report:
    problems: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def verify_part(part: capture.Part) -> list[str]:
    """What is wrong with a sealed part against its manifest."""
    where = str(part.path)
    manifest = part.manifest
    if manifest is None:
        return [f"{where}: no manifest"]
    data = part.path.read_bytes()
    problems = []
    if manifest.get("format") != capture.FORMAT:
        problems.append(f"{where}: format {manifest.get('format')}")
    if manifest.get("sha256") != capture.sha256_of(data):
        problems.append(f"{where}: SHA-256 differs from its manifest's")
    if manifest.get("bytes") != len(data):
        problems.append(
            f"{where}: {len(data)} bytes, manifest says {manifest.get('bytes')}"
        )
    try:
        found = list(capture.lines(part))
    except (OSError, EOFError, ValueError, KeyError) as exc:
        return problems + [f"{where}: unreadable: {exc}"]
    listed = manifest.get("lines") or []
    if len(found) != len(listed):
        problems.append(f"{where}: {len(found)} lines, manifest lists {len(listed)}")
    for line, entry in zip(found, listed):
        if (line.symbol, line.status, line.sha256) != (
            entry.get("symbol"),
            entry.get("status"),
            entry.get("sha256"),
        ):
            problems.append(
                f"{where}: line of {line.symbol} differs from its manifest's"
            )
            break
        if line.as_of != part.as_of:
            problems.append(
                f"{where}: a line of {line.as_of} in the folder of {part.as_of}"
            )
            break
    return problems


def verify(
    root: Path,
    days: int,
    today: Optional[date] = None,
    seed_path: Path = universe.SEED_PATH,
) -> Report:
    """Every sealed part of the last ``days`` days checked, leftovers of
    crashed writes listed, and each day's coverage."""
    report = Report()
    today = today or datetime.now(timezone.utc).date()
    start = today - timedelta(days=days)
    for kind in capture.KINDS:
        for part in capture.parts(root, NAME, kind, start, today):
            report.problems += verify_part(part)
    for partial in (
        sorted((root / NAME).rglob("*.partial")) if (root / NAME).exists() else ()
    ):
        age = time.time() - partial.stat().st_mtime
        if age > 3600:
            report.notes.append(f"{partial}: left by a write that did not finish")
    try:
        members = members_for(root, today, seed_path)
    except (OSError, ValueError, CaptureError) as exc:
        report.problems.append(f"universe: {exc}")
        return report
    by_symbol = {m.symbol: m for m in members}
    seen: dict[date, dict[str, str]] = {}
    for part in capture.parts(root, NAME, capture.QUOTE_SUMMARY, start, today):
        statuses = seen.setdefault(part.as_of, {})
        for entry in capture.entries(part):
            symbol = entry["symbol"]
            if statuses.get(symbol) != capture.OK:
                statuses[symbol] = entry.get("status", capture.ERROR)
    report.notes.append("day         asked   ok  unknown  failed  not asked")
    for day in sorted(seen):
        asked = [m for m in members if m.asked_on(day)]
        statuses = seen[day]
        counts = Counter(statuses.get(m.symbol, "") for m in asked)
        report.notes.append(
            f"{day}  {len(asked):6} {counts[capture.OK]:5} {counts[capture.UNKNOWN]:8} "
            f"{counts[capture.ERROR]:7} {counts['']:10}"
        )
    if seen:
        latest = max(seen)
        tiers: Counter[str] = Counter()
        answered: Counter[str] = Counter()
        for m in members:
            if m.asked_on(latest):
                tiers[m.tier] += 1
                answered[m.tier] += seen[latest].get(m.symbol) == capture.OK
        report.notes.append(
            f"{latest} by tier: "
            + ", ".join(
                f"{t} {answered[t]}/{tiers[t]}" for t in universe.TIERS if tiers[t]
            )
        )
    recent = sorted(seen)[-3:]
    if len(recent) == 3:
        failing = sorted(
            s
            for s in by_symbol
            if all(seen[d].get(s) not in (capture.OK, None) for d in recent)
        )
        for symbol in failing:
            report.notes.append(
                f"{symbol}: not answered on {', '.join(map(str, recent))} "
                f"({seen[recent[-1]].get(symbol)}): a delisting or a new symbol?"
            )
    return report


# --- The first build -------------------------------------------------------


class Cache:
    """Responses of one build day kept as JSON files, so a build run again
    that day asks nothing it asked already."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder

    def path(self, name: str) -> Path:
        return self.folder / name

    def get(self, name: str) -> Optional[Any]:
        path = self.path(name)
        return json.loads(path.read_bytes()) if path.exists() else None

    def put(self, name: str, body: Any) -> None:
        path = self.path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(body))

    def fetch(self, name: str, ask: Callable[[], Any]) -> Any:
        found = self.get(name)
        if found is None:
            found = ask()
            self.put(name, found)
        return found


def _raw(value: Any) -> Optional[float]:
    if isinstance(value, dict):
        value = value.get("raw")
    return float(value) if isinstance(value, (int, float)) else None


def build_universe(
    day: date,
    cache: Cache,
    sec: SecListings,
    provider: YahooEstimates,
    onboarded: Sequence[str],
    small_checks: int = 600,
) -> tuple[universe.Selection, list[universe.Candidate]]:
    """Rank every listed company and select the first build's members."""
    listings = parse_tickers(
        cache.fetch("company_tickers_exchange.json", sec.tickers_body)
    )
    wanted = {s.replace(".", "-") for s in onboarded}
    listed = [
        x
        for x in listings
        if (
            x.exchange in universe.EXCHANGES
            and not universe.NOT_COMMON.search(x.ticker)
        )
        or x.ticker.replace(".", "-") in wanted
    ]
    logger.info("%d listed tickers of %d", len(listed), len(listings))
    quotes: dict[str, dict[str, Any]] = {}
    tickers = sorted({x.ticker for x in listed})
    for n, chunk in enumerate(_chunks(tickers, QUOTE_BATCH)):
        asked = [provider.symbol_for(t) for t in chunk]
        body = cache.fetch(
            f"quotes/{n:03d}.json", lambda: provider.batch_quote(asked)[0]
        )
        for row in ((body or {}).get("quoteResponse") or {}).get("result") or []:
            quotes[str(row.get("symbol"))] = row
    logger.info("%d quotes", len(quotes))
    # The SEC's submissions of every company big enough for a tier.
    ciks = sorted(
        {
            x.cik
            for x in listed
            if (
                _raw(quotes.get(provider.symbol_for(x.ticker), {}).get("marketCap"))
                or 0
            )
            >= universe.MIN_MARKET_CAP[universe.SMALL]
            or x.ticker.replace(".", "-") in wanted
        }
    )
    logger.info("%d companies to read submissions of", len(ciks))
    filed: dict[int, Optional[Submissions]] = {}
    for n, cik in enumerate(ciks, start=1):
        name = f"submissions/CIK{cik:010d}.json"
        body = cache.get(name)
        if body is None:
            body = sec.submissions_body(cik) or {}
            cache.put(name, body)
        filed[cik] = sec.submissions(cik, body) if body else None
        if n % 250 == 0:
            logger.info("%d of %d submissions read", n, len(ciks))
    candidates = []
    for x in listed:
        quote = quotes.get(provider.symbol_for(x.ticker))
        if quote is None:
            continue
        company = filed.get(x.cik)
        candidates.append(
            universe.Candidate(
                symbol=x.ticker.replace(".", "-"),
                cik=x.cik,
                name=x.name,
                exchange=x.exchange or "",
                filer=company.filer if company else None,
                sic=company.sic if company else None,
                quote_type=quote.get("quoteType"),
                market_cap=_raw(quote.get("marketCap")),
                price=_raw(quote.get("regularMarketPrice")),
                volume=_raw(quote.get("averageDailyVolume3Month")),
                forward_eps=_raw(quote.get("epsForward")),
            )
        )
    # Analysts of the small companies, most traded first, until the tier
    # is full (or ``small_checks`` were asked).
    small = sorted(
        (
            c
            for c in candidates
            if universe.is_common(c)
            and c.filer == universe.TEN_K
            and universe.MIN_MARKET_CAP[universe.SMALL]
            <= (c.market_cap or 0)
            < universe.MIN_MARKET_CAP[universe.MID]
        ),
        key=lambda c: -c.dollar_volume,
    )
    analysts: dict[str, int] = {}
    enough = 0
    for c in small[:small_checks]:
        if enough >= universe.SIZES[universe.SMALL]:
            break
        body = cache.fetch(
            f"analysts/{c.symbol}.json",
            lambda: _analysts_body(provider, c.symbol),
        )
        count = _raw(
            ((body or {}).get("financialData") or {}).get("numberOfAnalystOpinions")
        )
        analysts[c.symbol] = int(count or 0)
        enough += analysts[c.symbol] >= universe.MIN_ANALYSTS
    candidates = [
        replace(c, analysts=analysts[c.symbol]) if c.symbol in analysts else c
        for c in candidates
    ]
    return universe.select(candidates, day, onboarded), candidates


def _analysts_body(provider: YahooEstimates, symbol: str) -> Any:
    try:
        body, _ = provider.summary(provider.symbol_for(symbol), "financialData")
    except UnknownSymbol:
        return {}
    results = ((body or {}).get("quoteSummary") or {}).get("result") or [{}]
    return results[0] or {}


def run_universe(out: Path, cache_root: Path, force: bool, interval: float) -> int:
    identity = os.getenv("EDGAR_IDENTITY")
    if not identity:
        raise CaptureError("EDGAR_IDENTITY is not set (see AGENTS.md)")
    if out.exists() and not force:
        raise CaptureError(
            f"{out} exists; --force rebuilds it (its pins and exclusions stay)"
        )
    provider = YahooEstimates(Client(interval=interval))
    day = provider.today()
    cache = Cache(cache_root / day.isoformat())
    sec = SecListings(sec_client(identity))
    onboarded = list(first_tickers().values())
    selection, candidates = build_universe(day, cache, sec, provider, onboarded)
    members = list(selection.members)
    if out.exists():
        kept = [
            m
            for m in universe.read(out)
            if m.tier in (universe.PINNED, universe.EXCLUDED)
        ]
        members = universe.with_seed(members, kept) + [
            m for m in kept if m.tier == universe.EXCLUDED
        ]
    text = universe.render(members)
    problems = universe.errors(text, first_tickers(), str(out))
    out.write_text(text, encoding="utf-8")
    tiers = Counter(m.tier for m in members)
    print(
        f"{out}: {len(members)} listings; "
        + ", ".join(f"{t} {n}" for t, n in tiers.items())
    )
    for tier, floor in selection.floors.items():
        print(
            f"  {tier:8} floor: market cap {floor.market_cap / 1e9:.1f}B, "
            f"dollar volume {floor.dollar_volume / 1e6:.1f}M a day"
        )
    if selection.missing:
        print(f"  not listed: {', '.join(selection.missing)}")
    report = cache.folder / "candidates.csv"
    with open(report, "w", encoding="utf-8") as stream:
        stream.write(
            "symbol,cik,name,exchange,filer,sic,quote_type,market_cap,dollar_volume,analysts,tier\n"
        )
        for c in sorted(candidates, key=lambda c: -c.dollar_volume):
            name = c.name.replace('"', "'")
            stream.write(
                f'{c.symbol},{c.cik},"{name}",{c.exchange},{c.filer or ""},{c.sic or ""},'
                f'{c.quote_type or ""},{c.market_cap or ""},{c.dollar_volume:.0f},'
                f'{"" if c.analysts is None else c.analysts},'
                f'{(universe.tier_of(c) or "") if universe.is_common(c) else ""}\n'
            )
    print(f"  every candidate ranked: {report}")
    for problem in problems:
        print(f"  {problem}")
    return 1 if problems else 0


# --- Entry point -----------------------------------------------------------


def _parse_args(argv: Optional[Sequence[str]]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--root", type=Path, help="default ESTIMATES_CAPTURE_DIR")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("capture", help="Fetch tonight's responses")
    run.add_argument("--symbols", help="only these, comma-separated (a test)")
    run.add_argument(
        "--interval", type=float, help=f"seconds a request, default {INTERVAL}"
    )
    run.add_argument("--record-cap", type=int, default=RECORD_CAP)
    run.add_argument("--max-failures", type=int, default=MAX_FAILURES)
    check = commands.add_parser("verify", help="Check the files and the coverage")
    check.add_argument("--days", type=int, default=30)
    build = commands.add_parser("universe", help="The first build of the universe")
    build.add_argument("--out", type=Path, default=universe.SEED_PATH)
    build.add_argument("--cache", type=Path, default=Path("logs/estimates-universe"))
    build.add_argument("--force", action="store_true")
    build.add_argument(
        "--interval", type=float, help=f"seconds a request, default {INTERVAL}"
    )
    return parser.parse_args(argv)


def _interval(value: Optional[float]) -> float:
    if value is not None:
        return value
    configured = os.getenv("CAPTURE_INTERVAL")
    try:
        return float(configured) if configured else INTERVAL
    except ValueError as exc:
        raise CaptureError(f"CAPTURE_INTERVAL={configured!r} is not seconds") from exc


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Entry point. Returns a process exit code."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    load_dotenv()
    args = _parse_args(argv)
    root = (args.root or capture.default_root()).expanduser()
    try:
        if args.command == "capture":
            return run_capture(
                root,
                symbols=[s for s in (args.symbols or "").split(",") if s.strip()]
                or None,
                interval=_interval(args.interval),
                record_cap=args.record_cap,
                max_failures=args.max_failures,
                healthcheck=os.getenv("CAPTURE_HEALTHCHECK_URL"),
            )
        if args.command == "verify":
            report = verify(root, args.days)
            for note in report.notes:
                print(note)
            for problem in report.problems:
                print(f"PROBLEM {problem}")
            print(f"{len(report.problems)} problem(s)")
            return 1 if report.problems else 0
        if args.command == "universe":
            return run_universe(
                args.out, args.cache, args.force, _interval(args.interval)
            )
    except CaptureError as exc:
        print(exc, file=sys.stderr)
        return 2
    return 2


if __name__ == "__main__":
    sys.exit(main())
