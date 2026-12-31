"""The entity graph: companies, their segments, product lines, regions and
metrics, and the relations between them.

A pipeline (:data:`filings.graph.stages.GRAPH`), run per company after the
statements and the KPIs, whose published frames and tables it reads:

- :mod:`.nodes`: the company, each member of revenue's cuts that is a line
  of the business (in a revenue breakdown, or a reporting segment with
  revenue), each such member a KPI series alone names, and each KPI series;
- :mod:`.names`: every name a node goes by, for resolving a name a
  document prints to a node;
- :mod:`.edges`: what holds between them, each edge with the fiscal years
  it held and what shows it.

Nothing here is typed in: every node and edge is read from what the
filings and documents show. The comp sets, metric matching and money flows
built on it are docs/entity-graph.md's later phases.
"""
