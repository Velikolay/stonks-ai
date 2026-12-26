"""What a pipeline is: its stages, the config it reads, what it publishes.

Each pipeline declares its record in its own package (the statements in
``filings.refresh.stages``, the KPIs in ``filings.kpis.stages``, the splits
in ``filings.splits.stages``, the prices in ``filings.market.prices.stages``,
the ratios in ``filings.ratios.stages``); ``filings.refresh.pipeline`` runs
them in order. A record says everything the refresh needs to load and
isolate a pipeline, so a new one is one more record.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Callable

import polars as pl

from .inputs import CompanyData
from .schemas import Table


@dataclass(frozen=True)
class Stage:
    """One step of a pipeline: reads company tables, returns one table."""

    name: str
    output: Table
    #: The tables and published frames the stage reads, besides its
    #: pipeline's config. Reading another raises: run alone, the stage
    #: would read that table as empty.
    reads: tuple[str, ...]
    run: Callable[[CompanyData], pl.DataFrame]
    #: The pipeline the stage belongs to, set by :class:`Pipeline`.
    group: str = ""


@dataclass(frozen=True)
class Pipeline:
    """A pipeline's stages in the order they run, and what it shares.

    ``name`` is the group ``--stages`` selects and a failure reports; its
    stages' tables are written in one transaction per company.
    """

    name: str
    stages: tuple[Stage, ...]
    #: The config tables its stages read, loaded whole once per run: every
    #: company reads the global rows. A run loads only the selected
    #: pipelines' config, and a stage may read only its own pipeline's.
    config: tuple[Table, ...]
    #: Its tables another pipeline may read: stage outputs, and the frames
    #: built from them that a ``published`` module serves.
    publishes: tuple[str, ...] = ()
    #: A failure of an isolated pipeline leaves its tables as they were and
    #: the other pipelines' tables written. One that is not isolated is
    #: read by the others, so its failure writes nothing for the company.
    isolated: bool = True
    #: The pipelines it derives from that bring it along: a refresh that
    #: selects any stage of one of them runs every stage of this one too,
    #: after them, so its tables never lag what they are computed from
    #: (``STAGES=kpi`` runs the ratios as well). Each must be a pipeline
    #: whose published tables its stages read.
    follows: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "stages",
            tuple(replace(stage, group=self.name) for stage in self.stages),
        )

    @property
    def config_names(self) -> frozenset[str]:
        return frozenset(table.name for table in self.config)
