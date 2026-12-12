"""Command line: ``python -m filings.refresh [--companies 1,2] [--stages ...]``."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from collections import defaultdict
from pathlib import Path
from typing import Optional, Sequence

from .pipeline import (
    STAGE_NAMES,
    RefreshReport,
    StageResult,
    all_company_ids,
    refresh_companies,
)


def _summary(results: Sequence[StageResult]) -> None:
    seconds: dict[str, float] = defaultdict(float)
    rows: dict[str, int] = defaultdict(int)
    for r in results:
        seconds[r.stage] += r.seconds
        rows[r.stage] += r.rows
    for stage in STAGE_NAMES:
        if stage in seconds:
            print(f"{stage:<28} {rows[stage]:>9} rows {seconds[stage]:>8.2f}s compute")


def _failures(report: RefreshReport) -> None:
    if report.failures:
        print(
            f"\n{len(report.failures)} failed; their tables keep the rows they had:",
            file=sys.stderr,
        )
        for failure in report.failures:
            print(f"  {failure}", file=sys.stderr)


async def _main(args: argparse.Namespace) -> int:
    ids = (
        [int(i) for i in args.companies.split(",")]
        if args.companies
        else await all_company_ids()
    )
    report = await refresh_companies(
        ids,
        stages=args.stages.split(",") if args.stages else None,
        jobs=args.jobs,
        dump_dir=args.dump_dir,
        shuffle_seed=args.shuffle_inputs,
    )
    _summary(report.results)
    _failures(report)
    return 0 if report.ok else 1


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(
        description="Recompute the derived financial tables."
    )
    parser.add_argument("--companies", help="Comma-separated company ids (default all)")
    parser.add_argument(
        "--stages", help=f"Comma-separated subset of: {','.join(STAGE_NAMES)}"
    )
    parser.add_argument(
        "--jobs", type=int, default=4, help="Companies refreshed at once"
    )
    parser.add_argument(
        "--dump-dir",
        type=Path,
        help="Write each stage's output and traced intermediates as Parquet here",
    )
    parser.add_argument(
        "--shuffle-inputs",
        type=int,
        metavar="SEED",
        help=(
            "Shuffle every table a stage reads with SEED; refresh with two "
            "seeds and compare snapshots to find results that depend on row order"
        ),
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING, format="%(message)s"
    )
    sys.exit(asyncio.run(_main(args)))


if __name__ == "__main__":
    main()
