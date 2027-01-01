"""The capture's files and its nightly run (docs/estimates.md, section 18):
sealed parts and their manifests, what a night owes, the circuit breaker,
and a run with no database."""

from __future__ import annotations

import fcntl
import gzip
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, List, Optional, Sequence

import pytest
import requests

from filings.market.estimates import capture, universe
from filings.market.estimates.ingest import gzipped
from filings.market.estimates.provider import CrumbRefused, UnknownSymbol
from filings.market.estimates.yahoo import NAME, canonical
from filings.scripts import estimate_capture

FIXTURES = Path(__file__).parent / "fixtures"
DAY = date(2027, 1, 4)
MOMENT = datetime(2027, 1, 5, 2, 30, tzinfo=timezone.utc)  # 21:30 in New York


def _line(symbol: str, status: str = capture.OK, **kwargs: Any) -> capture.Line:
    body = kwargs.pop("body", {"symbol": symbol} if status == capture.OK else None)
    return capture.Line(
        symbol=symbol,
        as_of=kwargs.pop("as_of", DAY),
        fetched_at=kwargs.pop("fetched_at", MOMENT),
        kind=kwargs.pop("kind", capture.QUOTE_SUMMARY),
        status=status,
        body=None if body is None else canonical(body),
        **kwargs,
    )


def _writer(root: Path, **kwargs: Any) -> capture.PartWriter:
    kwargs.setdefault("kind", capture.QUOTE_SUMMARY)
    return capture.PartWriter(
        root, NAME, run="20270105T023000Z", host="test-host", **kwargs
    )


# --- Lines and parts --------------------------------------------------------


def test_a_line_keeps_the_body_as_the_live_ingest_stores_it():
    body = json.loads((FIXTURES / "yahoo_estimates_aapl.json").read_bytes())
    line = _line("AAPL", body=body, url="https://x/AAPL?modules=a", cik=320193)
    raw = capture.encode(line)
    assert raw.startswith(capture.prefix("AAPL")) and raw.endswith(b"\n")
    again = capture.decode(raw)
    assert again == line
    # The gzipped body is the live ingest's payload, byte for byte.
    assert gzipped(again.body) == gzipped(canonical(body))
    assert again.json() == body


def test_a_failure_is_a_line_with_no_body():
    line = _line("ZZZZ", capture.UNKNOWN, error="ZZZZ")
    again = capture.decode(capture.encode(line))
    assert (again.status, again.body, again.error, again.sha256) == (
        capture.UNKNOWN,
        None,
        "ZZZZ",
        None,
    )


def test_parts_are_sealed_every_hundred_lines_with_a_manifest(tmp_path):
    writer = _writer(tmp_path, part_lines=2)
    for symbol in ("AAPL", "KO", "MSFT"):
        writer.add(_line(symbol))
    assert len(writer.sealed) == 1
    writer.seal()
    assert [p.name for p in writer.sealed] == [
        "20270105T023000Z-test-host-001.jsonl.gz",
        "20270105T023000Z-test-host-002.jsonl.gz",
    ]
    (first, second) = capture.parts(tmp_path, NAME, capture.QUOTE_SUMMARY)
    assert (
        first.path.parent == tmp_path / NAME / "quote_summary" / "2027" / "2027-01-04"
    )
    manifest = first.manifest
    assert manifest is not None
    assert manifest["sha256"] == capture.sha256_of(first.path.read_bytes())
    assert [e["symbol"] for e in manifest["lines"]] == ["AAPL", "KO"]
    assert [x.symbol for x in capture.lines(second)] == ["MSFT"]
    assert estimate_capture.verify_part(first) == []


def test_a_sealed_file_is_never_written_again(tmp_path):
    _writer(tmp_path).add(_line("AAPL"))
    writer = _writer(tmp_path)
    writer.add(_line("AAPL"))
    writer.seal()
    with pytest.raises(FileExistsError):
        again = _writer(tmp_path)
        again.add(_line("KO"))
        again.seal()


def test_a_run_past_midnight_seals_each_day_apart(tmp_path):
    writer = _writer(tmp_path)
    writer.add(_line("AAPL"))
    writer.add(_line("KO", as_of=DAY + timedelta(days=1)))
    writer.seal()
    days = [p.as_of for p in capture.parts(tmp_path, NAME, capture.QUOTE_SUMMARY)]
    assert days == [DAY, DAY + timedelta(days=1)]


def test_a_partial_file_is_no_data_and_a_tampered_part_is_found(tmp_path):
    writer = _writer(tmp_path)
    writer.add(_line("AAPL"))
    writer.seal()
    (part,) = capture.parts(tmp_path, NAME, capture.QUOTE_SUMMARY)
    (part.path.parent / "20270105T030000Z-test-host-001.jsonl.gz.partial").write_bytes(
        b"half"
    )
    assert len(capture.parts(tmp_path, NAME, capture.QUOTE_SUMMARY)) == 1
    part.path.write_bytes(gzip.compress(capture.encode(_line("KO")), mtime=0))
    problems = estimate_capture.verify_part(part)
    assert any("SHA-256" in p for p in problems)
    assert any("differs from its manifest" in p for p in problems)


def test_the_last_ok_line_of_a_day_counts_and_the_prefix_picks_a_listing(tmp_path):
    early = _line("AAPL", body={"n": 1})
    late = _line("AAPL", body={"n": 2}, fetched_at=MOMENT + timedelta(hours=1))
    failed = _line("AAPL", capture.ERROR, fetched_at=MOMENT + timedelta(hours=2))
    writer = _writer(tmp_path)
    for line in (early, _line("AAPLX"), late, failed):
        writer.add(line)
    writer.seal()
    (part,) = capture.parts(tmp_path, NAME, capture.QUOTE_SUMMARY)
    mine = list(capture.lines(part, ["AAPL"]))
    assert [x.symbol for x in mine] == ["AAPL"] * 3
    assert capture.latest(mine)[("AAPL", DAY)].json() == {"n": 2}


def test_a_batch_line_answers_for_each_of_its_symbols(tmp_path):
    writer = _writer(tmp_path, kind=capture.QUOTE_BATCH)
    writer.add(_line("", kind=capture.QUOTE_BATCH, symbols=("AAPL", "KO")))
    writer.seal()
    assert capture.answered(tmp_path, NAME, capture.QUOTE_BATCH, DAY) == {"AAPL", "KO"}


# --- What a night owes --------------------------------------------------------


def _plan(day: date = DAY, **kwargs: Any) -> capture.Plan:
    values: dict[str, Any] = dict(
        answered_today=(),
        extras_this_month=(),
        records_ever=(),
        records_this_month=(),
        batched_today=(),
        record_cap=300,
    )
    values.update(kwargs)
    return capture.plan(["AAPL", "KO", "MSFT"], day, **values)


def test_a_night_asks_only_what_today_lacks():
    todo = _plan(answered_today={"KO"}, batched_today={"AAPL"})
    assert [s for s, _ in todo.summaries] == ["AAPL", "MSFT"]
    assert todo.batch == ("KO", "MSFT")


def test_the_monthly_extras_fall_on_a_listings_day_or_the_first_run_after():
    symbol = "AAPL"
    own = capture.monthly_day(symbol)
    assert 1 <= own <= 28
    on_day = DAY.replace(day=own)
    assert capture.due_monthly(symbol, on_day, ())
    assert capture.due_monthly(symbol, on_day + timedelta(days=2), ())
    assert not capture.due_monthly(symbol, on_day + timedelta(days=2), {symbol})
    if own > 1:
        assert not capture.due_monthly(symbol, on_day - timedelta(days=1), ())


def test_records_are_swept_at_most_a_cap_a_run_then_asked_monthly():
    assert _plan(record_cap=2).records == ("AAPL", "KO")
    late = date(2027, 1, 28)
    swept = _plan(late, records_ever={"AAPL", "KO", "MSFT"})
    assert set(swept.records) == {"AAPL", "KO", "MSFT"}
    done = _plan(late, records_ever={"AAPL", "KO", "MSFT"}, records_this_month={"KO"})
    assert "KO" not in done.records


# --- The nightly run ----------------------------------------------------------


class _Yahoo:
    """The adapter's calls the capture makes, answered from a script."""

    def __init__(self, answers: Optional[dict[str, List[Any]]] = None):
        self.answers = answers or {}
        self.asked: List[tuple] = []
        self.moment = MOMENT

    def clock(self) -> datetime:
        self.moment += timedelta(seconds=1)
        return self.moment

    def today(self) -> date:
        return DAY

    def symbol_for(self, ticker: str) -> str:
        return ticker.replace(".", "-")

    def _answer(self, symbol: str, default: Any) -> Any:
        queue = self.answers.get(symbol)
        answer = queue.pop(0) if queue else default
        if isinstance(answer, Exception):
            raise answer
        return answer

    def summary(self, symbol: str, modules: str) -> tuple[Any, str]:
        self.asked.append(("summary", symbol, modules))
        body = {
            "quoteSummary": {"result": [{"price": {"symbol": symbol}}], "error": None}
        }
        return self._answer(symbol, body), f"https://y/{symbol}?modules={modules}"

    def batch_quote(self, symbols: Sequence[str]) -> tuple[Any, str]:
        self.asked.append(("batch", tuple(symbols)))
        rows = [{"symbol": s} for s in symbols]
        return {"quoteResponse": {"result": rows, "error": None}}, "https://y/quote"

    def record_pages(self, symbol: str) -> List[Any]:
        self.asked.append(("record", symbol))
        return [{"finance": {"result": [{"total": 0, "documents": []}]}}]


def _members(*symbols: str) -> List[universe.Member]:
    return [
        universe.Member(s, n + 1, s, "NYSE", universe.TEN_K, universe.LARGE, DAY)
        for n, s in enumerate(symbols)
    ]


def _job(root: Path, yahoo: _Yahoo, **kwargs: Any) -> estimate_capture.Capture:
    return estimate_capture.Capture(
        root=root,
        provider=yahoo,  # type: ignore[arg-type]
        run="20270105T023000Z",
        host="test-host",
        commit="abc1234",
        **kwargs,
    )


def test_a_night_keeps_every_answer_and_the_next_run_asks_nothing(tmp_path):
    yahoo = _Yahoo({"ZZZZ": [UnknownSymbol("ZZZZ")]})
    job = _job(tmp_path, yahoo)
    estimate_capture.capture_night(job, _members("AAPL", "BRK.B", "ZZZZ"))
    job.seal()
    summaries = [a for a in yahoo.asked if a[0] == "summary"]
    assert [a[1] for a in summaries] == ["AAPL", "BRK-B", "ZZZZ"]
    # The S&P 500's trend once a night, with the first answer.
    assert "indexTrend" in summaries[0][2] and "indexTrend" not in summaries[1][2]
    assert all("summaryDetail" in a[2] for a in summaries)
    found = {
        x.symbol: x
        for p in capture.parts(tmp_path, NAME, capture.QUOTE_SUMMARY)
        for x in capture.lines(p)
    }
    assert found["AAPL"].cik == 1 and found["AAPL"].tags[-1] == estimate_capture.INDEX
    assert found["ZZZZ"].status == capture.UNKNOWN
    assert [a for a in yahoo.asked if a[0] == "batch"] == [
        ("batch", ("AAPL", "BRK-B", "ZZZZ"))
    ]
    assert len([a for a in yahoo.asked if a[0] == "record"]) == 3
    again = _Yahoo()
    second = _job(tmp_path, again)
    estimate_capture.capture_night(second, _members("AAPL", "BRK.B", "ZZZZ"))
    # Only the unknown listing is asked again; no batch, no record.
    assert again.asked[0][:2] == ("summary", "ZZZZ")
    assert all(a[0] == "summary" for a in again.asked)
    assert "indexTrend" not in again.asked[0][2]


def test_a_response_with_no_result_is_kept_as_an_error(tmp_path):
    empty = {"quoteSummary": {"result": None, "error": {"description": "Not Found"}}}
    job = _job(tmp_path, _Yahoo({"AAPL": [empty]}))
    estimate_capture.capture_night(job, _members("AAPL"), record_cap=0)
    job.seal()
    (part,) = capture.parts(tmp_path, NAME, capture.QUOTE_SUMMARY)
    (line,) = capture.lines(part)
    assert (line.status, line.error, line.json()) == (capture.ERROR, "Not Found", empty)


def test_failures_in_a_row_stop_the_run_and_the_next_one_resumes(tmp_path):
    throttled = requests.HTTPError("429 for https://y")
    symbols = [f"S{n}" for n in range(10)]
    yahoo = _Yahoo({s: [throttled] for s in symbols[2:]})
    job = _job(tmp_path, yahoo, max_failures=3)
    estimate_capture.capture_night(job, _members(*symbols), record_cap=0)
    job.seal()
    assert job.tally.throttled and "3 failures in a row" in job.tally.throttled
    assert [a[1] for a in yahoo.asked if a[0] == "summary"] == symbols[:5]
    resumed = _Yahoo()
    estimate_capture.capture_night(_job(tmp_path, resumed), _members(*symbols), 0)
    assert [a[1] for a in resumed.asked if a[0] == "summary"] == symbols[2:]


def test_a_refused_crumb_stops_the_run_at_once(tmp_path):
    yahoo = _Yahoo({"AAPL": [CrumbRefused("no crumb")]})
    job = _job(tmp_path, yahoo)
    estimate_capture.capture_night(job, _members("AAPL", "KO"), record_cap=0)
    assert job.tally.throttled == "no crumb"
    assert [a[1] for a in yahoo.asked if a[0] == "summary"] == ["AAPL"]


def _seed(path: Path, *symbols: str) -> Path:
    members = _members(*symbols)
    path.write_text(universe.render(members))
    return path


def test_a_run_needs_no_database_and_reports_its_day(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    root = tmp_path / "capture"
    seed = _seed(tmp_path / "universe.csv", "AAPL", "KO")
    status = estimate_capture.run_capture(
        root, provider=_Yahoo(), seed_path=seed  # type: ignore[arg-type]
    )
    assert status == 0
    assert "2 of 2 listings answered" in capsys.readouterr().out
    assert (root / "README.md").exists()
    (snapshot,) = (root / "universe" / "asked").glob("*.csv")
    assert snapshot.name.startswith("20270105T023001Z-")
    # Another run with the same list writes no snapshot.
    estimate_capture.run_capture(root, provider=_Yahoo(), seed_path=seed)  # type: ignore[arg-type]
    assert len(list((root / "universe" / "asked").glob("*.csv"))) == 1
    report = estimate_capture.verify(root, days=3, today=DAY, seed_path=seed)
    assert report.problems == []


def test_a_held_lock_stops_a_second_run(tmp_path):
    root = tmp_path / "capture"
    root.mkdir()
    seed = _seed(tmp_path / "universe.csv", "AAPL")
    yahoo = _Yahoo()
    with open(root / ".lock", "a+") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        status = estimate_capture.run_capture(
            root, provider=yahoo, seed_path=seed  # type: ignore[arg-type]
        )
    assert status == 0 and yahoo.asked == []


def test_a_throttled_run_exits_three(tmp_path):
    seed = _seed(tmp_path / "universe.csv", "AAPL", "KO")
    yahoo = _Yahoo({"AAPL": [CrumbRefused("refused")]})
    status = estimate_capture.run_capture(
        tmp_path / "c", provider=yahoo, seed_path=seed  # type: ignore[arg-type]
    )
    assert status == estimate_capture.THROTTLED


def test_a_run_with_no_universe_says_how_to_build_one(tmp_path):
    with pytest.raises(estimate_capture.CaptureError, match="make estimates-universe"):
        estimate_capture.run_capture(
            tmp_path / "c",
            provider=_Yahoo(),  # type: ignore[arg-type]
            seed_path=tmp_path / "none.csv",
        )
