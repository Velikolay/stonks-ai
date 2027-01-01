"""The entity graph: companies, their segments, product lines, regions and
metrics, and the relations between them.

A pipeline (:data:`filings.graph.stages.GRAPH`), run per company after the
statements and the KPIs, whose published frames and tables it reads:

- :mod:`.mentions`: the relations its documents state that a rule or a
  reader accepted (a competitor, a peer, an activity), each with the
  entity or activity its name resolves to (:mod:`.resolve`);
- :mod:`.nodes`: the company, each member of revenue's cuts that is a line
  of the business (in a revenue breakdown, or a reporting segment with
  revenue), each such member a KPI series alone names, each KPI series,
  and each entity and activity its mentions name;
- :mod:`.names`: every name a node goes by, for resolving a name a
  document prints to a node;
- :mod:`.edges`: what holds between them, each edge with the fiscal years
  it held and what shows it, and the mentions behind each relation.

Nothing here is typed in: every node and edge is read from what the
filings and documents show, or from a mention a rule or a reader
accepted. The readers that write the mentions are composed in
``filings.scripts.graph_propose``. The comp sets, metric matching and
money flows built on it are docs/entity-graph.md's later phases.
"""
