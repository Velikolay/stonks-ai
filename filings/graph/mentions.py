"""The accepted mentions of one company, each with what its name means.

A mention is a relation one document states, as ``make graph-propose``
read it (``raw.relationship_mentions``): a competitor a 10-K names, a
company of the proxy's compensation peer group, an activity of one of the
company's lines. The refresh reads the accepted ones only, and resolves
each object here, at every refresh, so an alias added to
``entity-aliases.csv`` takes effect without asking anything again:

- ``competes_with`` and ``benchmarks_against`` name an entity
  (:mod:`filings.graph.resolve`), or a line of an onboarded company where
  an alias says so (Costco's "Sam's Club", Walmart's segment);
- ``engaged_in`` names an activity of ``activities.csv`` by its key.

A name no rule resolves keeps an empty ``entity``: diagnostic 23 lists
it, and it is no edge until an alias or an entity says what it is.
"""

from __future__ import annotations

import polars as pl

from filings.core.schemas import GRAPH_MENTIONS

from . import resolve

COMPETES_WITH = "competes_with"
BENCHMARKS_AGAINST = "benchmarks_against"
ENGAGED_IN = "engaged_in"
#: Predicates whose object is an entity.
ENTITY_PREDICATES = (COMPETES_WITH, BENCHMARKS_AGAINST)
#: Every predicate a mention states.
PREDICATES = (*ENTITY_PREDICATES, ENGAGED_IN)
#: How an activity mention resolves.
ACTIVITY = "activity"


def graph_mentions(
    company_id: int,
    mentions: pl.DataFrame,
    identifiers: pl.DataFrame,
    entities: pl.DataFrame,
    aliases: pl.DataFrame,
    activities: pl.DataFrame,
) -> pl.DataFrame:
    """Every accepted mention of the company, resolved, by key."""
    own = mentions.filter(pl.col("company_id") == company_id)
    if own.is_empty():
        return GRAPH_MENTIONS.empty()
    idx = resolve.index(identifiers, entities, aliases)
    named = {r["key"]: r["name"] for r in activities.iter_rows(named=True)}
    rows = []
    for m in own.iter_rows(named=True):
        entity, rule, shown, company, member = "", "", "", None, ""
        if m["predicate"] == ENGAGED_IN:
            if m["object"] in named:
                entity, rule, shown = m["object"], ACTIVITY, named[m["object"]]
        else:
            entity, rule = resolve.resolve(
                idx, company_id, m["object"], m["ticker"], m["fiscal_year"]
            )
            if entity and entity != resolve.NONE:
                company = idx.company_of.get(entity)
                shown = idx.display.get(entity) or resolve.split_ticker(m["object"])[0]
                if rule == "alias" and company is not None:
                    member = resolve.line_of(
                        idx, company_id, m["object"], m["fiscal_year"]
                    )
                    if member:
                        shown = f"{member} ({shown})"
        rows.append(
            {
                **{c: m[c] for c in GRAPH_MENTIONS.columns if c in m},
                "entity": entity,
                "resolved_by": rule,
                "entity_name": shown,
                "entity_company_id": company,
                "entity_member": member,
            }
        )
    frame = pl.DataFrame(rows, schema=GRAPH_MENTIONS.schema)
    return GRAPH_MENTIONS.conform(frame).sort("mention_key")
