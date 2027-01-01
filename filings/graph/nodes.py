"""The nodes of one company's graph (``derived.graph_nodes``).

- The company itself, with the SIC code of the registry number its latest
  filing was filed under (``core.registrants``, from EDGAR's submissions
  file) and the fiscal years it filed for.
- A member of revenue's cuts (``segment_members``) is a node where it is a
  line of the business: a member of a stored revenue breakdown on its
  axis, or the parent one adds up to (``revenue_breakdowns``: Apple's
  iPhone, Mac, Products), a reporting segment with revenue (operating
  income or a segment note's measure is reported on it), or a member with
  revenue in two fiscal years or more (Costco's Fresh Foods, Moody's
  Corporate Finance (CFG) on its segment axis, which no breakdown holds).
  A member of one year in no breakdown is no line: Apple's one-off revenue
  adjustments on its product axis. A bookkeeping member
  (``published.is_bookkeeping``) is no line.
- A bookkeeping member that reconciles the lines to the whole (corporate,
  eliminations, hedging, unallocated and reconciling items: Microsoft's
  Corporate and Other, Alphabet's Hedging gains (losses), Moody's
  Eliminations) is a ``reconciling`` node where revenue, operating income
  or a segment note's measure is reported on it, dated by the years any
  line is (S&P Global's equity in income of unconsolidated subsidiaries
  reports operating income alone). A whole of lines (a total, the whole of
  the segments: :data:`filings.graph.naming.WHOLE`) is none: it is the
  company, or the line it totals.
- A member label of a nested split names a path of lines ("Americas -
  MA"), and is no node (:mod:`filings.graph.naming`); the edges read it.
- A member a KPI series alone names, on a segment, product or region
  axis, is a node too (Visa's credit and debit, Microsoft's fiscal
  2003-2009 divisions): the lines a company reports figures for, and a
  reconciling node where it is bookkeeping and no whole (Uber's
  "Corporate G&A and Platform R&D", which its Adjusted EBITDA is split
  by). A KPI member that is another name of a node is that node: a label
  as filed the statements show under another name, a half of a short
  name (Netflix's letters' "UCAN" is its statements' "United States and
  Canada (UCAN)", Moody's "Corporate Finance" its "Corporate finance
  (CFG)"), or a total of the line (Walmart's "Total U.S." comparable
  sales, its statements' "U.S." region). A whole of lines that names no
  node is none.
- Each KPI series, by key and cut, except the notes' figures only the
  ratio inputs read (category ``input``).

A member node is one per name in the company, on whichever axis holds it:
reporting segments sit on revenue's axis (Amazon's North America,
International and AWS on Product), so the kind comes first from whether
it is a reporting segment or a part of a breakdown of the whole line on
the segment axis (SoFi's Lending, Technology Platform and Financial
Services, which report no operating income), then from its axis
(:data:`LINE_KINDS`; a KPI
member's by :data:`AXIS_KINDS`, since the documents name the segments a
KPI table splits by: Microsoft's fiscal 2003-2009 divisions). Of a name on two axes, the
reporting one, then the one with more years of revenue, names the node.
"""

from __future__ import annotations

from typing import Iterable, Optional

import polars as pl

from filings.core.ids import positive_hash
from filings.core.schemas import GRAPH_MENTIONS, GRAPH_NODES
from filings.refresh.published import MEMBER_AXES, is_bookkeeping

from .mentions import ENGAGED_IN
from .naming import is_path, is_whole, name_index, other_names, resolve, text_key
from .resolve import NONE

COMPANY = "company"
SEGMENT = "segment"
PRODUCT = "product"
REGION = "region"
RECONCILING = "reconciling"
METRIC = "metric"
#: A counterparty a mention names: a competitor, a peer.
ENTITY = "entity"
#: An activity of ``activities.csv`` a line's business is tagged with.
ACTIVITY = "activity"
#: The kind of a member that is no reporting segment, by its axis.
AXIS_KINDS = {"Business Segment": SEGMENT, "Product": PRODUCT, "Geographical": REGION}
#: The statements' segment axis.
SEGMENT_AXIS = "Business Segment"
#: The kind of a statement member that is no segment: a member of the
#: segment axis that is no reporting segment, nor a part of a breakdown of
#: the whole line, is a line of one (Moody's Corporate Finance (CFG), of
#: Moody's Investors Service).
LINE_KINDS = {**AXIS_KINDS, SEGMENT_AXIS: PRODUCT}
#: The kinds of a line of the business, which comp sets and breakdowns
#: read.
MEMBER_KINDS = (SEGMENT, PRODUCT, REGION)
#: The kinds of node a member of a cut is: a line, or a reconciling item.
CUT_KINDS = (*MEMBER_KINDS, RECONCILING)
#: The fiscal years of revenue that make a member in no breakdown a line.
LINE_YEARS = 2
#: KPI categories that are no metric of the business: a note's figure only
#: a ratio input reads.
NOT_METRICS = ("input",)

FILINGS = "filings"
STATEMENTS = "statements"
KPIS = "kpis"
MENTIONS = "mentions"


def node_id(*parts: object) -> int:
    """A node's id, hashed from its identity."""
    return positive_hash("graph-node|" + "|".join(str(p) for p in parts))


def company_node_id(company_id: int) -> int:
    return node_id(COMPANY, company_id)


def member_node_id(company_id: int, member: str) -> int:
    """A member node's id: one per name in the company, case aside."""
    return node_id("member", company_id, member.casefold())


def metric_node_id(company_id: int, kpi: str, axis: str, member: str) -> int:
    return node_id(METRIC, company_id, kpi, axis, member)


def entity_node_id(entity: str, company_id: Optional[int] = None) -> int:
    """The node of an entity a mention names: an onboarded company's own
    node, else one node per entity, the same in every company's graph."""
    if company_id is not None:
        return company_node_id(company_id)
    return node_id(ENTITY, entity)


def activity_node_id(key: str) -> int:
    return node_id(ACTIVITY, key)


def _row(company_id: int, **values: object) -> dict:
    """A row of ``graph_nodes``, its unnamed columns null or empty."""
    row: dict = {c: None for c in GRAPH_NODES.columns}
    row.update(
        company_id=company_id,
        axis="",
        member="",
        is_reporting_segment=False,
        ref="",
    )
    row.update(values)
    return row


def company_node(
    company_id: int,
    companies: pl.DataFrame,
    filings: pl.DataFrame,
    filing_entities: pl.DataFrame,
    registrants: pl.DataFrame,
) -> dict:
    """The company's node: its name, the SIC code of the registry number of
    its latest filing, and the fiscal years it filed for."""
    names = companies.filter(pl.col("id") == company_id)["name"].to_list()
    own = filings.filter(pl.col("company_id") == company_id)
    sic = sic_description = None
    if own.height:
        latest = own.sort(["filing_date", "id"], descending=True).row(0, named=True)
        entity = filing_entities.filter(pl.col("id") == latest["filing_entity_id"])
        if entity.height:
            registry, number = entity["registry"][0], entity["number"][0]
            found = registrants.filter(
                (pl.col("registry") == registry) & (pl.col("number") == number)
            )
            if found.height:
                sic = found["sic"][0]
                sic_description = found["sic_description"][0]
    years = own["fiscal_year"].drop_nulls()
    return _row(
        company_id,
        id=company_node_id(company_id),
        kind=COMPANY,
        name=names[0] if names else str(company_id),
        sic=sic,
        sic_description=sic_description,
        first_year=years.min() if years.len() else None,
        last_year=years.max() if years.len() else None,
        source=FILINGS,
    )


def _breakdown_members(
    revenue_breakdowns: pl.DataFrame, whole_only: bool = False
) -> set[tuple[str, str]]:
    """Every ``(axis, member)`` a revenue breakdown names, part or parent;
    with ``whole_only``, the parts of breakdowns of the whole line."""
    named: set[tuple[str, str]] = set()
    for axis, parent, members in revenue_breakdowns.select(
        "axis", "parent_member", "members"
    ).iter_rows():
        if parent and whole_only:
            continue
        if parent:
            named.add((axis, parent))
        named.update((axis, m) for m in members)
    return named


def is_reconciling(member: str) -> bool:
    """Whether a member is bookkeeping that reconciles the lines to the
    whole: bookkeeping, and no whole of lines."""
    return is_bookkeeping(member) and not is_whole(member)


def _axis_rank(axis: str) -> int:
    return MEMBER_AXES.index(axis) if axis in MEMBER_AXES else len(MEMBER_AXES)


def statement_member_nodes(
    company_id: int, segment_members: pl.DataFrame, revenue_breakdowns: pl.DataFrame
) -> list[dict]:
    """The members of revenue's cuts that are lines of the business, and
    the reconciling items reported beside them."""
    in_breakdown = _breakdown_members(revenue_breakdowns)
    of_whole = _breakdown_members(revenue_breakdowns, whole_only=True)
    lines = []
    for r in segment_members.iter_rows(named=True):
        axis, member = r["axis"], r["member"]
        if axis not in MEMBER_AXES or not member or is_path(member):
            continue
        reporting = bool(r["has_operating_income"] or r["reports_segment_measure"])
        years = r["revenue_rows"] or 0
        revenue = years > 0
        if is_bookkeeping(member):
            if is_reconciling(member) and (revenue or reporting):
                lines.append({**r, "reporting": False, "reconciling": True})
            continue
        if (
            (axis, member) in in_breakdown
            or (reporting and revenue)
            or years >= LINE_YEARS
        ):
            lines.append(
                {**r, "reporting": reporting and revenue, "reconciling": False}
            )
    by_name: dict[str, list[dict]] = {}
    for r in lines:
        by_name.setdefault(r["member"].casefold(), []).append(r)
    nodes = []
    for group in by_name.values():
        group.sort(
            key=lambda r: (
                not r["reporting"],
                -(r["revenue_rows"] or 0),
                _axis_rank(r["axis"]),
                r["member"],
            )
        )
        head = group[0]
        reporting = any(r["reporting"] for r in group)
        segment = reporting or any(
            r["axis"] == SEGMENT_AXIS and (r["axis"], r["member"]) in of_whole
            for r in group
        )
        if head["reconciling"]:
            # Dated by any line reported on it, since a corporate member may
            # report operating income alone.
            kind = RECONCILING
            firsts = [r["first_year"] for r in group if r["first_year"]]
            lasts = [r["last_year"] for r in group if r["last_year"]]
        else:
            kind = SEGMENT if segment else LINE_KINDS[head["axis"]]
            firsts = [r["first_revenue_year"] for r in group if r["first_revenue_year"]]
            lasts = [r["last_revenue_year"] for r in group if r["last_revenue_year"]]
        nodes.append(
            _row(
                company_id,
                id=member_node_id(company_id, head["member"]),
                kind=kind,
                name=head["member"],
                axis=head["axis"],
                member=head["member"],
                is_reporting_segment=reporting,
                first_year=min(firsts) if firsts else None,
                last_year=max(lasts) if lasts else None,
                source=STATEMENTS,
            )
        )
    return nodes


def kpi_series(*tables: pl.DataFrame) -> pl.DataFrame:
    """The KPI series of the period tables: one row per key and cut, with
    the label, category and unit of its latest row and its years."""
    columns = ["kpi", "label", "category", "unit", "axis", "member", "fiscal_year"]
    rows = (
        pl.concat(
            [t.select(columns) for t in tables if t.height], how="vertical_relaxed"
        )
        if any(t.height for t in tables)
        else pl.DataFrame(
            schema={c: (pl.Int64 if c == "fiscal_year" else pl.String) for c in columns}
        )
    )
    rows = rows.with_columns(
        pl.col("axis").fill_null(""), pl.col("member").fill_null("")
    ).filter(~pl.col("category").is_in(NOT_METRICS))
    return (
        rows.sort("fiscal_year", "label", "category", "unit")
        .group_by("kpi", "axis", "member", maintain_order=True)
        .agg(
            pl.col("label").last(),
            pl.col("category").last(),
            pl.col("unit").last(),
            pl.col("fiscal_year").min().alias("first_year"),
            pl.col("fiscal_year").max().alias("last_year"),
            pl.len().alias("rows"),
        )
        .sort("kpi", "axis", "member")
    )


def member_index(
    members: Iterable[dict], member_renames: pl.DataFrame
) -> dict[str, int]:
    """The names of member nodes (:func:`filings.graph.naming.name_index`):
    each node's own name, and the names it stands for, with the labels as
    filed the statements show under it."""
    members = list(members)
    by_name = {m["name"].casefold(): m["id"] for m in members}
    others = [(n, m["id"]) for m in members for n in other_names(m["name"])]
    for filed, member in member_renames.select("filed_label", "member").iter_rows():
        node = by_name.get(member.casefold())
        if node is not None:
            others += [(n, node) for n in (filed, *other_names(filed))]
    return name_index(((m["name"], m["id"]) for m in members), others)


def kpi_member_nodes(
    company_id: int, series: pl.DataFrame, index: dict[str, int]
) -> list[dict]:
    """The members KPI series name on a segment, product or region axis
    that name no node of ``index``, which gains each node made; the member
    of more rows first. A whole of lines that names no node is none, and a
    reconciling member is a reconciling node."""
    by_name: dict[str, list[dict]] = {}
    for r in series.iter_rows(named=True):
        axis, member = r["axis"], r["member"]
        if axis not in MEMBER_AXES or not member or is_path(member):
            continue
        by_name.setdefault(member.casefold(), []).append(r)
    groups = []
    for group in by_name.values():
        group.sort(key=lambda r: (-r["rows"], _axis_rank(r["axis"]), r["member"]))
        groups.append(group)
    groups.sort(key=lambda g: (-sum(r["rows"] for r in g), g[0]["member"]))
    nodes = []
    for group in groups:
        head = group[0]
        if resolve(index, head["member"]) is not None or is_whole(head["member"]):
            continue
        node = member_node_id(company_id, head["member"])
        for name in (head["member"], *other_names(head["member"])):
            index.setdefault(name.casefold(), node)
        nodes.append(
            _row(
                company_id,
                id=node,
                kind=(
                    RECONCILING
                    if is_reconciling(head["member"])
                    else AXIS_KINDS[head["axis"]]
                ),
                name=head["member"],
                axis=head["axis"],
                member=head["member"],
                first_year=min(r["first_year"] for r in group),
                last_year=max(r["last_year"] for r in group),
                source=KPIS,
            )
        )
    return nodes


def metric_nodes(company_id: int, series: pl.DataFrame) -> list[dict]:
    """A node per KPI series: its key, cut, label, unit and category."""
    return [
        _row(
            company_id,
            id=metric_node_id(company_id, r["kpi"], r["axis"], r["member"]),
            kind=METRIC,
            name=f"{r['label']}: {r['member']}" if r["member"] else r["label"],
            axis=r["axis"],
            member=r["member"],
            metric=r["kpi"],
            unit=r["unit"],
            category=r["category"],
            first_year=r["first_year"],
            last_year=r["last_year"],
            source=KPIS,
        )
        for r in series.iter_rows(named=True)
    ]


def mentioned_nodes(company_id: int, mentions: pl.DataFrame) -> list[dict]:
    """A node for each entity and activity the company's accepted mentions
    name, in the fiscal years they name it, but an onboarded company's,
    whose node is its own graph's."""
    if mentions.is_empty():
        return []
    named = mentions.filter(
        (pl.col("entity") != "")
        & (pl.col("entity") != NONE)
        & pl.col("entity_company_id").is_null()
    )
    rows = []
    for (entity, predicate_kind), group in named.group_by(
        pl.col("entity"),
        pl.col("predicate") == ENGAGED_IN,
        maintain_order=True,
    ):
        activity = bool(predicate_kind)
        # The name shown is the entity's; of two, the order of text.
        shown = sorted(group["entity_name"].unique().to_list(), key=text_key)[0]
        years = group["fiscal_year"].drop_nulls()
        rows.append(
            _row(
                company_id,
                id=(
                    activity_node_id(str(entity))
                    if activity
                    else entity_node_id(str(entity))
                ),
                kind=ACTIVITY if activity else ENTITY,
                name=shown,
                first_year=years.min() if years.len() else None,
                last_year=years.max() if years.len() else None,
                source=MENTIONS,
                ref=str(entity),
            )
        )
    return rows


def nodes(
    company_id: int,
    companies: pl.DataFrame,
    filings: pl.DataFrame,
    filing_entities: pl.DataFrame,
    registrants: pl.DataFrame,
    segment_members: pl.DataFrame,
    revenue_breakdowns: pl.DataFrame,
    member_renames: pl.DataFrame,
    series: pl.DataFrame,
    mentions: Optional[pl.DataFrame] = None,
) -> pl.DataFrame:
    """Every node of the company's graph, in id order."""
    members = statement_member_nodes(company_id, segment_members, revenue_breakdowns)
    index = member_index(members, member_renames)
    rows = [
        company_node(company_id, companies, filings, filing_entities, registrants),
        *members,
        *kpi_member_nodes(company_id, series, index),
        *metric_nodes(company_id, series),
        *mentioned_nodes(
            company_id, GRAPH_MENTIONS.empty() if mentions is None else mentions
        ),
    ]
    return GRAPH_NODES.conform(pl.DataFrame(rows, schema=GRAPH_NODES.schema)).sort("id")
