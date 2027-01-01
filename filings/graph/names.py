"""Every name a node goes by (``derived.graph_names``).

A document names a company or a segment its own way ("Facebook", "MIS"),
and the graph resolves such a name to a node by the names here, all read
from what the filings declare:

- a company: the name it is pinned under (``company-ids.csv``), and every
  name each of its registry numbers filed under, from EDGAR's submissions
  file. A registrant's current name holds from the first filing of that
  number, or from the end of its last former name where that is later
  (S&P Global Inc. from 2016-05-03, McGraw Hill Financial before), to
  its last filing (Google Inc.'s to the quarter before Alphabet),
  open-ended for the number of the company's latest filing; a current
  name taken after the company's last filing under the number is none
  of its names. A former name holds over the days EDGAR gives it (Meta's
  "Facebook Inc" to 2021-10-27).
- a segment, product line, region or reconciling item: its name, each
  label as filed that the statements show under it (``member_renames``:
  Moody's "MIS" and "MA"), without a footnote mark, and the halves of a
  name that ends in its short name (Netflix's "UCAN";
  :mod:`filings.graph.naming`).

A name is kept once per node, case aside, from the first source that
gives it: a registrant (it has days), a former name, the pinned name, the
member's own name, a label as filed, a short name. Of two spellings from
one source (Amazon's labels "Retail products" and "Retail Products"), the
first by ``naming.text_key`` is kept.
"""

from __future__ import annotations

from datetime import date
from typing import Optional

import polars as pl

from filings.core.schemas import GRAPH_NAMES

from .naming import other_names, short_names, text_key, without_mark
from .nodes import ACTIVITY, COMPANY, CUT_KINDS, ENTITY, member_node_id
from .resolve import split_ticker

REGISTRANT = "registrant"
FORMER_NAME = "former_name"
PINNED = "company"
FILED_LABEL = "filed_label"
SHORT_NAME = "short_name"
#: An entity's or activity's name, and a name a document printed for it.
ENTITY_NAME = "entity"
PRINTED = "printed"
#: Which source's row a name keeps, first first.
PRIORITY = (
    REGISTRANT,
    FORMER_NAME,
    PINNED,
    "statements",
    "kpis",
    FILED_LABEL,
    SHORT_NAME,
    ENTITY_NAME,
    PRINTED,
)
#: The sources of a member's own name, which always means its node.
OWN_NAMES = ("statements", "kpis")


def _company_names(
    company_id: int,
    node_id: int,
    companies: pl.DataFrame,
    filings: pl.DataFrame,
    filing_entities: pl.DataFrame,
    registrant_names: pl.DataFrame,
) -> list[dict]:
    rows = [
        dict(node_id=node_id, name=n, source=PINNED, valid_from=None, valid_to=None)
        for n in companies.filter(pl.col("id") == company_id)["name"].to_list()
    ]
    own = filings.filter(pl.col("company_id") == company_id)
    latest_entity = (
        own.sort(["filing_date", "id"], descending=True)["filing_entity_id"][0]
        if own.height
        else None
    )
    for entity in filing_entities.filter(pl.col("company_id") == company_id).iter_rows(
        named=True
    ):
        days = own.filter(pl.col("filing_entity_id") == entity["id"])["filing_date"]
        filed: list[date] = days.to_list()
        first = min(filed) if filed else None
        last = max(filed) if filed and entity["id"] != latest_entity else None
        names = registrant_names.filter(
            (pl.col("registry") == entity["registry"])
            & (pl.col("number") == entity["number"])
        )
        # The current name holds from the day the number's last former name
        # ended, where that is after its first filing: S&P Global's number
        # filed as McGraw Hill Financial to 2016-05-03.
        ends: list[date] = (
            names.filter(~pl.col("is_current"))["to_date"].drop_nulls().to_list()
        )
        known: list[date] = [d for d in (first, *ends) if d is not None]
        start: Optional[date] = max(known) if known else None
        for r in names.sort("is_current", "from_date", "name").iter_rows(named=True):
            if r["is_current"]:
                if last is not None and start is not None and start > last:
                    # Taken after the company's last filing under the
                    # number (Broadcom Pte. Ltd., the name 1649338 took
                    # after Broadcom moved to 1730168): never the company's.
                    continue
                rows.append(
                    dict(
                        node_id=node_id,
                        name=r["name"],
                        source=REGISTRANT,
                        valid_from=start,
                        valid_to=last,
                    )
                )
            else:
                rows.append(
                    dict(
                        node_id=node_id,
                        name=r["name"],
                        source=FORMER_NAME,
                        valid_from=r["from_date"],
                        valid_to=r["to_date"],
                    )
                )
    return rows


def _name(node: int, name: str, source: str) -> dict:
    return dict(node_id=node, name=name, source=source, valid_from=None, valid_to=None)


def _member_names(
    company_id: int, nodes: pl.DataFrame, member_renames: pl.DataFrame
) -> list[dict]:
    members = nodes.filter(pl.col("kind").is_in(CUT_KINDS))
    rows = []
    for r in members.iter_rows(named=True):
        rows.append(_name(r["id"], r["name"], r["source"]))
        rows += [_name(r["id"], n, SHORT_NAME) for n in other_names(r["name"])]
    ids = set(members["id"].to_list())
    for r in member_renames.iter_rows(named=True):
        node = member_node_id(company_id, r["member"])
        if node in ids:
            filed = without_mark(r["filed_label"])
            rows.append(_name(node, filed, FILED_LABEL))
            rows += [_name(node, n, SHORT_NAME) for n in short_names(filed)]
    return rows


def _mentioned_names(nodes: pl.DataFrame, mentions: pl.DataFrame) -> list[dict]:
    """An entity's or activity's name, and each name a document printed
    for an entity ("Cisco" and "Cisco Systems, Inc. (CSCO)" without the
    ticker)."""
    ids = {
        r["ref"]: r["id"]
        for r in nodes.iter_rows(named=True)
        if r["kind"] in (ENTITY, ACTIVITY)
    }
    rows = [
        _name(r["id"], r["name"], ENTITY_NAME)
        for r in nodes.iter_rows(named=True)
        if r["kind"] in (ENTITY, ACTIVITY)
    ]
    for m in mentions.iter_rows(named=True):
        node = ids.get(m["entity"])
        if node is not None and m["predicate"] != "engaged_in":
            rows.append(_name(node, split_ticker(m["object"])[0], PRINTED))
    return rows


def names(
    company_id: int,
    nodes: pl.DataFrame,
    companies: pl.DataFrame,
    filings: pl.DataFrame,
    filing_entities: pl.DataFrame,
    registrant_names: pl.DataFrame,
    member_renames: pl.DataFrame,
    mentions: Optional[pl.DataFrame] = None,
) -> pl.DataFrame:
    """Every name of the company's nodes, one per node and name."""
    company = nodes.filter(pl.col("kind") == COMPANY)["id"].to_list()
    rows = _member_names(company_id, nodes, member_renames)
    if mentions is not None:
        rows += _mentioned_names(nodes, mentions)
    if company:
        rows += _company_names(
            company_id,
            company[0],
            companies,
            filings,
            filing_entities,
            registrant_names,
        )
    if not rows:
        return GRAPH_NAMES.empty()
    rank = {source: n for n, source in enumerate(PRIORITY)}
    frame = (
        pl.DataFrame(
            [{**r, "company_id": company_id} for r in rows],
            schema={**GRAPH_NAMES.schema},
        )
        .with_columns(
            pl.col("source").replace_strict(rank, default=len(rank)).alias("_rank"),
            pl.col("name").str.to_lowercase().alias("_key"),
            pl.col("name")
            .map_elements(text_key, return_dtype=pl.String)
            .alias("_order"),
        )
        # Two labels as filed that differ in case alone (Amazon's "Retail
        # products" and "Retail Products") keep the first by text_key.
        .sort("node_id", "_key", "_rank", "valid_from", "_order", nulls_last=True)
        .unique(["node_id", "_key"], keep="first", maintain_order=True)
    )
    return GRAPH_NAMES.conform(frame).sort("node_id", "name", "source")
