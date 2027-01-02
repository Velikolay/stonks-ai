"""The edges of one company's graph (``derived.graph_edges``).

- The company to each of its member nodes: ``has_segment``,
  ``has_product`` or ``operates_in`` by the node's kind, over the years it
  has revenue (a KPI node's, the years its series runs), and
  ``has_reconciling_item`` to each reconciling node, over the years a line
  is reported on it. A reconciling item is part of no line and cuts none,
  so it has no other edge but the metrics that measure it.
- A member to the member a revenue breakdown adds it up to: ``part_of``
  (Apple's iPhone to Products from fiscal 2019, Mac desktops to Mac in
  fiscal 2008-2012), over the years the breakdown held.
- A nested split's path (:mod:`filings.graph.naming`) cuts the lines its
  steps name: a product line in a segment is ``part_of`` it, and a
  segment in a region ``operates_in`` it (Moody's "Non-U.S. - MA - Data
  and Information": Data and Information is part of Moody's Analytics,
  which operates outside the U.S.), over the years the path has revenue.
  A step names a node by any name the node goes by (``graph_names``).
- A metric to what it measures: ``measures`` the member node its cut
  names, by any of its names or as the total of it, or the company where
  its cut is none or no node's (a class of stock, a whole of lines).

Each edge says in ``basis`` what shows it.
"""

from __future__ import annotations

from typing import Callable, Optional

import polars as pl

from filings.core.ids import positive_hash
from filings.core.schemas import GRAPH_EDGE_EVIDENCE, GRAPH_EDGES
from filings.refresh.published import MEMBER_AXES

from .mentions import BENCHMARKS_AGAINST, COMPETES_WITH, ENGAGED_IN
from .names import OWN_NAMES
from .naming import PATH, name_index, resolve, steps, text_key
from .nodes import (
    COMPANY,
    CUT_KINDS,
    MEMBER_KINDS,
    MENTIONS,
    METRIC,
    PRODUCT,
    RECONCILING,
    REGION,
    SEGMENT,
    STATEMENTS,
    activity_node_id,
    company_node_id,
    entity_node_id,
    member_node_id,
)
from .resolve import NONE

HAS_SEGMENT = "has_segment"
HAS_PRODUCT = "has_product"
OPERATES_IN = "operates_in"
PART_OF = "part_of"
MEASURES = "measures"
HAS_RECONCILING_ITEM = "has_reconciling_item"
#: The company's edge to a member node, by the node's kind.
OWNS = {
    SEGMENT: HAS_SEGMENT,
    PRODUCT: HAS_PRODUCT,
    REGION: OPERATES_IN,
    RECONCILING: HAS_RECONCILING_ITEM,
}


def edge_id(subject: int, predicate: str, object_: int) -> int:
    return positive_hash(f"graph-edge|{subject}|{predicate}|{object_}")


def _years(first: Optional[int], last: Optional[int]) -> str:
    if first is None:
        return ""
    return f", FY{first}" if first == last else f", FY{first}-FY{last}"


def _merged(pick: Callable[[list[int]], int], *years: Optional[int]) -> Optional[int]:
    """``pick`` (min or max) of the years that are known."""
    known = [y for y in years if y is not None]
    return pick(known) if known else None


def _edge(
    company_id: int,
    subject: int,
    predicate: str,
    object_: int,
    first: Optional[int],
    last: Optional[int],
    source: str,
    basis: str,
) -> dict:
    return dict(
        id=edge_id(subject, predicate, object_),
        company_id=company_id,
        subject_id=subject,
        predicate=predicate,
        object_id=object_,
        first_year=first,
        last_year=last,
        source=source,
        basis=basis,
    )


def _owns(company_id: int, node: dict) -> dict:
    if node["source"] == STATEMENTS and node["kind"] == RECONCILING:
        basis = f"reported on {node['axis']} reconciling item {node['member']}"
    elif node["source"] == STATEMENTS:
        what = "reporting segment" if node["is_reporting_segment"] else "member"
        basis = f"revenue on {node['axis']} {what} {node['member']}"
    else:
        basis = f"KPI series on {node['axis']} member {node['member']}"
    return _edge(
        company_id,
        company_node_id(company_id),
        OWNS[node["kind"]],
        node["id"],
        node["first_year"],
        node["last_year"],
        node["source"],
        basis + _years(node["first_year"], node["last_year"]),
    )


def _parts(
    company_id: int, ids: set[int], revenue_breakdowns: pl.DataFrame
) -> list[dict]:
    """``part_of`` from each breakdown of a member: its years merged over
    the breakdowns that hold the pair, its basis the earliest one's (by its
    first and last year, then its members' names)."""
    pairs: dict[tuple[int, int], dict] = {}
    breakdowns = sorted(
        revenue_breakdowns.filter(pl.col("parent_member") != "").iter_rows(named=True),
        key=lambda b: (
            b["axis"],
            text_key(b["parent_member"]),
            b["first_year"] is None,
            b["first_year"] or 0,
            b["last_year"] is None,
            b["last_year"] or 0,
            [text_key(m) for m in b["members"]],
        ),
    )
    for b in breakdowns:
        parent = member_node_id(company_id, b["parent_member"])
        if parent not in ids:
            continue
        for member in b["members"]:
            part = member_node_id(company_id, member)
            if part not in ids or part == parent:
                continue
            found = pairs.get((part, parent))
            if found is None:
                pairs[(part, parent)] = dict(
                    first=b["first_year"],
                    last=b["last_year"],
                    basis=(
                        f"{', '.join(b['members'])} add up to {b['parent_member']} "
                        f"on {b['axis']}"
                    ),
                )
            else:
                found["first"] = _merged(min, found["first"], b["first_year"])
                found["last"] = _merged(max, found["last"], b["last_year"])
    return [
        _edge(
            company_id,
            part,
            PART_OF,
            parent,
            p["first"],
            p["last"],
            STATEMENTS,
            p["basis"] + _years(p["first"], p["last"]),
        )
        for (part, parent), p in pairs.items()
    ]


def member_names(nodes: pl.DataFrame, graph_names: pl.DataFrame) -> dict[str, int]:
    """Every name of the member and reconciling nodes, to its node
    (:func:`filings.graph.naming.name_index`)."""
    ids = nodes.filter(pl.col("kind").is_in(CUT_KINDS))["id"]
    rows = graph_names.filter(pl.col("node_id").is_in(ids.implode()))
    own = rows.filter(pl.col("source").is_in(OWN_NAMES))
    others = rows.filter(~pl.col("source").is_in(OWN_NAMES))
    return name_index(
        own.select("name", "node_id").iter_rows(),
        others.select("name", "node_id").iter_rows(),
    )


def _cross_cuts(
    company_id: int,
    members: dict[int, dict],
    index: dict[str, int],
    segment_members: pl.DataFrame,
) -> list[dict]:
    """The edges the nested splits' paths show between the lines they cut:
    a segment ``operates_in`` each region a path cuts it by, and a product
    line (Moody's Corporate Finance (CFG), on its segment axis) is
    ``part_of`` a segment where every path that names it names that one. A
    line cut by two segments is a kind of revenue across them (Moody's
    recurring and transaction revenue, of both MIS and MA), part of
    neither. The years are merged over the paths, the basis is the first
    path's."""
    paths = segment_members.filter(
        pl.col("axis").is_in(MEMBER_AXES)
        & pl.col("member").str.contains(PATH, literal=True)
        & (pl.col("revenue_rows") > 0)
    ).sort("axis", "member")
    found: dict[tuple[int, str, int], dict] = {}
    containers_of: dict[int, set[int]] = {}
    for r in paths.iter_rows(named=True):
        cut: list[int] = []
        for step in steps(r["member"]):
            node = resolve(index, step)
            if node is not None and node not in cut:
                cut.append(node)
        segments = [n for n in cut if members[n]["kind"] == SEGMENT]
        lines = [n for n in cut if members[n]["kind"] == PRODUCT]
        regions = [n for n in cut if members[n]["kind"] == REGION]
        for node in lines:
            containers_of.setdefault(node, set()).update(segments)
        keys = [(n, PART_OF, s) for s in segments for n in lines]
        keys += [(s, OPERATES_IN, n) for s in segments for n in regions]
        first, last = r["first_revenue_year"], r["last_revenue_year"]
        for key in keys:
            edge = found.get(key)
            if edge is None:
                found[key] = dict(
                    first=first,
                    last=last,
                    basis=f"revenue on {r['axis']} {r['member']}",
                )
            else:
                edge["first"] = _merged(min, edge["first"], first)
                edge["last"] = _merged(max, edge["last"], last)
    return [
        _edge(
            company_id,
            subject,
            predicate,
            object_,
            e["first"],
            e["last"],
            STATEMENTS,
            e["basis"] + _years(e["first"], e["last"]),
        )
        for (subject, predicate, object_), e in found.items()
        if predicate != PART_OF or len(containers_of[subject]) == 1
    ]


def _measures(company_id: int, metric: dict, index: dict[str, int]) -> dict:
    target = company_node_id(company_id)
    cut = ""
    if metric["member"]:
        member = resolve(index, metric["member"])
        if member is not None:
            target = member
        cut = f" on {metric['axis']} member {metric['member']}"
    return _edge(
        company_id,
        metric["id"],
        MEASURES,
        target,
        metric["first_year"],
        metric["last_year"],
        metric["source"],
        f"KPI series {metric['metric']}{cut}"
        + _years(metric["first_year"], metric["last_year"]),
    )


#: What each relation a mention states says, for an edge's basis.
RELATION_BASIS = {
    COMPETES_WITH: "named as a competitor",
    BENCHMARKS_AGAINST: "in the compensation peer group",
    ENGAGED_IN: "described as its business",
}


def _documents(count: int) -> str:
    return f"{count} document" + ("" if count == 1 else "s")


def relations(
    company_id: int,
    mentions: pl.DataFrame,
    nodes: pl.DataFrame,
    graph_names: pl.DataFrame,
) -> tuple[list[dict], list[dict]]:
    """The edges the company's accepted mentions state, and the evidence of
    each: one edge per subject, predicate and object, in the fiscal years
    of its documents.

    A mention whose name resolves to no entity, to ``none``, or to the
    company itself is no edge; nor is one whose subject names no line of
    the company (a line renamed since it was proposed), which keeps no
    evidence row, so diagnostic 23 lists it.
    """
    if mentions.is_empty():
        return [], []
    index = member_names(nodes, graph_names)
    grouped: dict[tuple[int, str, int], list[dict]] = {}
    for m in mentions.sort("mention_key").iter_rows(named=True):
        entity = m["entity"]
        if not entity or entity == NONE:
            continue
        if m["predicate"] == ENGAGED_IN:
            object_ = activity_node_id(entity)
        elif m["entity_company_id"] == company_id:
            continue
        elif m["entity_member"] and m["entity_company_id"] is not None:
            # A line of another onboarded company: its node in that
            # company's graph (Costco's "Sam's Club", Walmart's segment).
            object_ = member_node_id(m["entity_company_id"], m["entity_member"])
        else:
            object_ = entity_node_id(entity, m["entity_company_id"])
        subject = (
            company_node_id(company_id)
            if not m["subject"]
            else resolve(index, m["subject"])
        )
        if subject is None:
            continue
        grouped.setdefault((subject, m["predicate"], object_), []).append(m)
    edge_rows, evidence = [], []
    for (subject, predicate, object_), group in grouped.items():
        years = [g["fiscal_year"] for g in group if g["fiscal_year"] is not None]
        first = min(years) if years else None
        last = max(years) if years else None
        documents = len({g["source_url"] for g in group})
        edge = _edge(
            company_id,
            subject,
            predicate,
            object_,
            first,
            last,
            MENTIONS,
            f"{RELATION_BASIS[predicate]} in {_documents(documents)}"
            + _years(first, last),
        )
        edge_rows.append(edge)
        evidence += [
            {
                "company_id": company_id,
                "edge_id": edge["id"],
                **{c: g[c] for c in GRAPH_EDGE_EVIDENCE.columns if c in g},
            }
            for g in group
        ]
    return edge_rows, evidence


def edge_evidence(
    company_id: int,
    mentions: pl.DataFrame,
    nodes: pl.DataFrame,
    graph_names: pl.DataFrame,
) -> pl.DataFrame:
    """The accepted mentions behind each edge they state."""
    _, rows = relations(company_id, mentions, nodes, graph_names)
    if not rows:
        return GRAPH_EDGE_EVIDENCE.empty()
    frame = pl.DataFrame(rows, schema=GRAPH_EDGE_EVIDENCE.schema)
    return GRAPH_EDGE_EVIDENCE.conform(frame).sort("edge_id", "mention_key")


def edges(
    company_id: int,
    nodes: pl.DataFrame,
    graph_names: pl.DataFrame,
    segment_members: pl.DataFrame,
    revenue_breakdowns: pl.DataFrame,
    mentions: Optional[pl.DataFrame] = None,
) -> pl.DataFrame:
    """Every edge of the company's graph, in id order."""
    members = [r for r in nodes.iter_rows(named=True) if r["kind"] in OWNS]
    # A breakdown's reconciling item (Moody's eliminations) is part of no
    # line.
    lines = {r["id"] for r in members if r["kind"] in MEMBER_KINDS}
    index = member_names(nodes, graph_names)
    rows = [_owns(company_id, r) for r in members]
    rows += _parts(company_id, lines, revenue_breakdowns)
    rows += _cross_cuts(
        company_id, {r["id"]: r for r in members}, index, segment_members
    )
    if nodes.filter(pl.col("kind") == COMPANY).height:
        rows += [
            _measures(company_id, r, index)
            for r in nodes.iter_rows(named=True)
            if r["kind"] == METRIC
        ]
    if mentions is not None:
        rows += relations(company_id, mentions, nodes, graph_names)[0]
    if not rows:
        return GRAPH_EDGES.empty()
    frame = pl.DataFrame(rows, schema=GRAPH_EDGES.schema)
    # A cross cut and a breakdown can show one edge: the breakdown's first.
    return GRAPH_EDGES.conform(
        frame.unique("id", keep="first", maintain_order=True)
    ).sort("id")
