"""The frames one company's refresh reads, and the outputs it has produced.

Stages are pure functions of a :class:`CompanyData`. The pipeline fills it
from the database, or a test fills it from hand-written frames, and a stage
asks for tables by name without knowing which.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import AbstractSet, Callable, Mapping, Optional

import polars as pl

from filings.core.schemas import TABLES, Table


@dataclass
class Trace:
    """Named intermediate frames a stage chose to expose, for debugging.

    Disabled by default; ``--dump-dir`` turns it on and writes each frame to
    ``<dump-dir>/<company>/<stage>.<name>.parquet``.
    """

    enabled: bool = False
    frames: dict[str, pl.DataFrame] = field(default_factory=dict)

    def keep(self, name: str, frame: pl.DataFrame) -> pl.DataFrame:
        if self.enabled:
            self.frames[name] = frame
        return frame

    def write(self, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        for name, frame in self.frames.items():
            frame.write_parquet(directory / f"{name}.parquet")


@dataclass(frozen=True)
class View:
    """A frame a pipeline publishes, built from its tables and stored
    nowhere: its name, the tables it is built from, in the order
    :attr:`build` takes them, and its columns."""

    name: str
    sources: tuple[str, ...]
    build: Callable[..., pl.DataFrame]
    schema: pl.Schema


@dataclass
class CompanyData:
    """Everything a stage can read for one company.

    ``tables`` holds the company's rows of raw and derived tables, and the
    full override tables, which are shared by every company.
    """

    company_id: int
    tables: dict[str, pl.DataFrame] = field(default_factory=dict)
    trace: Trace = field(default_factory=Trace)
    stage: Optional[str] = None
    #: The tables the running stage declared it reads, set by the pipeline.
    #: Reading another raises: run on its own, the stage would get an empty
    #: frame for it, where in a full refresh an earlier stage had loaded it.
    readable: Optional[AbstractSet[str]] = None
    #: Shuffle every frame put here with this seed (``--shuffle-inputs``):
    #: two seeds that give different tables show a result that depends on
    #: the order of rows, not on their values.
    shuffle_seed: Optional[int] = None
    #: The published frames a stage may read by name, built from ``tables``
    #: when first read: the pipeline passes the frames the pipelines publish.
    views: Mapping[str, View] = field(default_factory=dict)

    def __contains__(self, name: str) -> bool:
        return name in self.tables

    def table(self, name: str) -> pl.DataFrame:
        """A table's frame; an absent table reads as empty, like an empty table.

        A published frame (:attr:`views`) is built from its tables the
        first time it is read, and again after one of them changes.
        """
        if self.readable is not None and name not in self.readable:
            raise KeyError(
                f"stage {self.stage} reads {name}, which it does not declare: "
                "neither its Stage.reads nor its pipeline's config lists it"
            )
        frame = self.tables.get(name)
        if frame is not None:
            return frame
        view = self.views.get(name)
        if view is None:
            if name not in TABLES:
                raise KeyError(
                    f"{name} is neither a table nor a published frame this "
                    "CompanyData was given (views=)"
                )
            return TABLES[name].empty()
        built = view.build(
            *[
                self.tables.get(source, TABLES[source].empty())
                for source in view.sources
            ]
        )
        self.tables[name] = self._shuffled(built)
        return self.tables[name]

    def put(self, table: Table | str, frame: pl.DataFrame) -> None:
        name = table if isinstance(table, str) else table.name
        self.tables[name] = self._shuffled(frame)
        # A published frame built from the table before this is stale.
        for view in self.views.values():
            if name in view.sources:
                self.tables.pop(view.name, None)

    def _shuffled(self, frame: pl.DataFrame) -> pl.DataFrame:
        if self.shuffle_seed is None:
            return frame
        return frame.sample(fraction=1.0, shuffle=True, seed=self.shuffle_seed)

    def keep(self, name: str, frame: pl.DataFrame) -> pl.DataFrame:
        """Expose an intermediate frame under ``<stage>.<name>`` when tracing."""
        prefix = f"{self.stage}." if self.stage else ""
        return self.trace.keep(prefix + name, frame)
