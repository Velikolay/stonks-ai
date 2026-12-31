# Entity graph: companies, segments, products and metrics

Status (2026-12-31): phase 1 is built. It covers the registrants (each
registry number's SIC code and every name it filed under, from EDGAR's
submissions file) and the `graph` refresh group. That group builds each
company's nodes (the company, its segments, product lines, regions and
KPI series), every name each node goes by, and the edges between them
(`has_segment`, `has_product`, `operates_in`, `part_of`, `measures`).
It also adds `GET /graph/` and diagnostic `23`. Phases 2 to 8 (section 9)
add the counterparties, the comp sets, metric matching, customers and
suppliers, and investors.

## 1. Context

The pipeline holds 21 companies' statements, segments, KPIs, prices,
estimates and ratios, each company on its own. Nothing says how two
companies, two segments or two metrics relate. The goal is one core
dataset, a graph whose edges are sourced and dated, that several uses
read:

1. Comp sets, company to company and segment to segment (the first slice).
2. Matching segment metrics and KPIs across companies for comp tables.
3. Customers, suppliers and investors, with contract and investment
   volumes: a money flow graph.

## 2. Decisions

Taken by the owner (2026-12-31):

| Question | Decision |
| --- | --- |
| Nodes | The onboarded companies are full nodes. Any named counterparty (a private company, a foreign firm, a fund, a person, a government) is a light node: name, identifiers and kind, no financials |
| Investors | All four kinds: strategic stakes, institutional holders (13F), 5% holders and insiders (13D/G, the proxy, Forms 3/4/5), and private funding rounds |
| Sources | EDGAR filings and exhibits, plus what companies publish themselves (releases, IR pages, transcripts). No news or third-party pages. Every edge keeps its URL, date and quote |
| First slice | Comp sets |
| Comp method | Scored from independent, sourced signals. The model proposes, and a rule or a person accepts |
| Metric matching | Two tiers: `same`, and `comparable`, which states the difference |
| History | Dated edges, with full history back to the first stored filing |
| Products | The lines a company reports figures for (statement and KPI members), not product names it never reports a figure for |

## 3. The design in one page

| Question | Decision |
| --- | --- |
| Store | Postgres tables, not a graph database. An edge is a row, a traversal is a recursive CTE, and the API exports nodes and edges as JSON |
| Raw stays raw | A relationship read from a document is an append-only mention (phase 2). A wrong mention is rejected, never edited, as with prose KPI facts |
| What makes an edge | A tagged fact, a structured filing (13F, Form 4) or an accepted mention. A comp score is computed, never typed in |
| Sources | Every edge says what shows it: in phase 1 the `basis` text (the breakdown or the path it was read from), from phase 2 evidence rows with the document's URL, date and quote |
| Order | Deterministic sources first (XBRL axes, structured ownership forms, tables), prose after |
| Pipeline | `graph`, in [filings/graph/](../filings/graph/), a `Pipeline` record. It reads the statements only through published frames and follows the statements and the KPIs |
| Cross-company | Comp scores need every company at once, so a composition step (`make comps-build`, phase 3) reads every company's graph after the per-company refresh |

```mermaid
flowchart TD
    sub["EDGAR submissions file (make entities-ingest, make ingest)"] --> reg["core.registrants + registrant_names"]
    pub["published: segment_members, revenue_breakdowns, member_renames"] --> nodes["derived.graph_nodes"]
    kpis["quarterly / half-yearly / yearly KPIs"] --> nodes
    reg --> nodes
    nodes --> names["derived.graph_names"]
    reg --> names
    pub --> names
    names --> edges["derived.graph_edges"]
    nodes --> edges
    pub --> edges
    edges --> api["GET /graph/"]
    edges -.->|phase 2-6| later["mentions, comps, metric matches, flows"]
```

## 4. Registrants

A company's filings name their filer by registry and number
(`core.filing_entities`: Alphabet's own CIK and Google Inc.'s). EDGAR's
submissions file for each number
(`https://data.sec.gov/submissions/CIK##########.json`) gives the
filer's profile, which nothing stored before:

- `core.registrants`: one row per registry and number: name, entity
  type, SIC code and its title, state of incorporation, fiscal year end
  (MMDD) and filer category, with the day it was fetched.
- `core.registrant_names`: every name the number filed under, the
  current one and each former name with the days EDGAR gives it (Meta's
  "Facebook Inc" to 2021-10-27).

[filings/entities/submissions.py](../filings/entities/submissions.py)
reads the file, and [filings/db/registrants.py](../filings/db/registrants.py)
stores a profile, replacing a number's names whole. A store that changes
nothing reports no change. `make ingest` stores the profiles of the
companies it loads after their filings, and then refreshes the graph of
those whose profile changed and that its own refresh did not cover. A
failed request is logged and the ingest goes on. `make entities-ingest`
(all companies, or `COMPANY_IDS=`) stores them for companies already
ingested, then refreshes the `graph` group of those whose profile changed
(`NO_REFRESH=1` skips that). The table has no key to `filing_entities`,
since a counterparty that files with the SEC (a fund, a supplier) gets a
profile too from phase 2.

The 21 companies' SIC codes as EDGAR gives them on 2026-12-31 (section
7) put Visa, Mastercard and Uber in 7389 (business services, not
elsewhere classified), and Moody's and S&P Global in 7320 (consumer
credit reporting). Walmart and Costco share 5331, and NVIDIA, AMD,
Broadcom and TSMC share 3674. The SIC code is one signal of a comp, never
the comp set: Netflix's 7841 is video tape rental.

## 5. Nodes

`derived.graph_nodes`, built by
[filings/graph/nodes.py](../filings/graph/nodes.py). A node's id is
hashed from what it is, so a refresh gives it the same id every time.

| Kind | One per | Comes from |
| --- | --- | --- |
| `company` | company | `core.companies`, with the SIC code of the registry number of its latest filing and the fiscal years it filed for |
| `segment` | name in the company | a member of revenue's cuts that is a reporting segment with revenue, or a part of a breakdown of the whole line on the segment axis |
| `product` | name in the company | a member of the product axis, or of the segment axis that is no segment, that is a line of the business (below) |
| `region` | name in the company | a member of the geographic axis that is a line of the business |
| `metric` | KPI series (key and cut) | the KPI period tables, without the category `input`, the notes' figures that only the ratio inputs read |

**A member is a line of the business** where it is in a stored revenue
breakdown on its axis, part or parent (the published `revenue_breakdowns`
frame: Apple's iPhone, Mac and Products), or a reporting segment with
revenue (operating income or a segment note's measure is reported on
it), or a member with revenue in two fiscal years or more
(`LINE_YEARS`): Costco's Fresh Foods, and Moody's Corporate Finance (CFG)
on its segment axis, which no breakdown holds. A member with one year of
revenue and in no breakdown is not a line: Apple's one-off revenue
adjustments on its product axis. Bookkeeping members (corporate,
eliminations, reconciling items, hedging, the whole of the segments)
never are lines (`published.is_bookkeeping`, the rule the KPI segment
list reads too).

**One node per name.** A reporting segment sits on revenue's axis (Amazon's
North America, International and AWS are on Product), so a member is one
node per name in the company, on whichever axis holds it. Of a name on
two axes, the reporting one names the node, then the one with more years
of revenue. The kind comes first from whether the member is a segment
(reporting, or a part of a breakdown of the whole line on the segment
axis: SoFi's Lending, Technology Platform and Financial Services report
no operating income), then from its axis (`LINE_KINDS`). A member of
the segment axis that is no segment is a product line: Moody's Corporate
Finance (CFG), a line of Moody's Investors Service.

**Paths are no nodes.** A member label of a nested split names a path of
lines, a step per axis ("Relationship Revenue - MIS - Corporate finance
(CFG)", "Non-U.S. - MA - Data and Information"), as the KPI vocabulary
reads it. It is a cut of several lines, so the edges read it instead
(section 6).

**KPI members.** A member that only a KPI series names, on a segment,
product or region axis, is a node too (Visa's credit and debit,
Microsoft's fiscal 2003-2009 divisions): it is a line the company reports
figures for. A KPI member that is another name of a node is that node
(below), and its kind is its axis's (`AXIS_KINDS`).

**Names a member goes by** ([naming.py](../filings/graph/naming.py)):

- its own name, which always means its node;
- each label as filed that the statements show under it (the published
  `member_renames`: Moody's "MIS" and "MA");
- a label without its footnote mark ("Online stores (1)"), the
  statements' own rule;
- either half of a name that ends in its short name, in parentheses and
  maybe in quotes: Netflix's "United States and Canada (UCAN)", Uber's
  'Asia Pacific ("APAC")'. A short name is two to eight letters or "&",
  two of them capitals, so Microsoft's "Devices and Consumer
  (FY2013-FY2015)" has none.

A name other than a node's own means it only where no other node goes by
it: a name two nodes go by means neither.

**Metrics.** A node per KPI series: its key, cut, label, unit, category
and years. Ratios and the statement lines are not metric nodes yet:
phase 4 adds the ones metric matching needs.

## 6. Names and edges

`derived.graph_names` ([names.py](../filings/graph/names.py)) holds every
name a node goes by, once per node with case aside, from the first source
that gives it, in this order:

| Source | Names |
| --- | --- |
| `registrant` | each registry number's current name, from the first to the last filing of that number, and open-ended for the number of the company's latest filing (Google Inc.'s holds until the quarter before Alphabet) |
| `former_name` | a former name, over the days EDGAR gives it |
| `company` | the name the company is pinned under |
| `statements`, `kpis` | a member node's own name |
| `filed_label` | a label as filed that the statements show under the node's name, without its footnote mark |
| `short_name` | a half of a name that ends in its short name |

Of two spellings from one source, which differ in case alone (Amazon's
labels as filed "Retail products" and "Retail Products"), the first in the
statements' text order is kept: case aside first, then lowercase before
uppercase (`naming.text_key`, a copy of `refresh/rules/ordering.text_key`,
which the graph may not import).

`derived.graph_edges` ([edges.py](../filings/graph/edges.py)) holds the
relations, each with its fiscal years and a `basis` that says what shows
it:

| Predicate | Subject to object | Shown by |
| --- | --- | --- |
| `has_segment`, `has_product`, `operates_in` | company to its member node, by the node's kind | the years the member has revenue (a KPI member's, the years its series runs) |
| `part_of` | member to the member a revenue breakdown adds it up to | Apple's iPhone to Products from fiscal 2019, Mac desktops to Mac in fiscal 2008-2012, over the years the breakdown held |
| `part_of`, `operates_in` | product line to segment, segment to region, read from a nested split's path | Moody's "Non-U.S. - MA - Data and Information": Data and Information is part of Moody's Analytics, which operates outside the U.S., over the years the path has revenue |
| `measures` | metric to the member node its cut names (by any of the node's names), else to the company | the KPI series' years. A cut that names no node (a class of stock) measures the company |

A path's step names a node by any name the node goes by. A product line
is `part_of` a segment only where every path that names it names that
one segment: Moody's recurring and transaction revenue are cut by both
MIS and MA, so each is a kind of revenue across them and part of
neither. A pair two breakdowns show takes the basis of the earliest, by
its first and last year, then its members' names (Tesla's automotive
revenues add up with and without regulatory credits). Where a breakdown
and a path show one edge, the breakdown's basis is kept.

## 7. Coverage

Built in memory from the live database for every company on 2026-12-31,
with nothing written:

| Company | SIC | Segments | Products | Regions | Metrics | Names | `part_of` | Cross cuts |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apple | 3571 Electronic Computers | 6 | 15 | 4 | 63 | 35 | 8 | 0 |
| Alphabet | 7370 Computer Programming, Data Processing | 5 | 9 | 6 | 104 | 39 | 6 | 0 |
| Amazon | 5961 Catalog & Mail-Order | 3 | 10 | 5 | 55 | 29 | 0 | 0 |
| Microsoft | 7372 Prepackaged Software | 20 | 29 | 2 | 123 | 60 | 4 | 0 |
| Tesla | 3711 Motor Vehicles | 2 | 16 | 8 | 56 | 37 | 5 | 0 |
| Uber | 7389 Business Services, NEC | 3 | 5 | 8 | 72 | 31 | 0 | 0 |
| Netflix | 7841 Video Tape Rental | 5 | 2 | 5 | 107 | 22 | 0 | 0 |
| NVIDIA | 3674 Semiconductors | 7 | 10 | 7 | 68 | 35 | 2 | 0 |
| Meta | 7370 Computer Programming, Data Processing | 2 | 3 | 6 | 46 | 15 | 2 | 0 |
| AMD | 3674 Semiconductors | 10 | 8 | 7 | 87 | 35 | 2 | 0 |
| Visa | 7389 Business Services, NEC | 0 | 12 | 8 | 76 | 27 | 0 | 0 |
| Mastercard | 7389 Business Services, NEC | 0 | 9 | 11 | 157 | 24 | 0 | 0 |
| S&P Global | 7320 Consumer Credit Reporting | 14 | 6 | 4 | 110 | 44 | 4 | 0 |
| Broadcom | 3674 Semiconductors | 7 | 3 | 11 | 51 | 27 | 3 | 0 |
| Walmart | 5331 Variety Stores | 3 | 2 | 2 | 83 | 17 | 0 | 0 |
| Moody's | 7320 Consumer Credit Reporting | 3 | 29 | 6 | 108 | 69 | 17 | 10 |
| Costco | 5331 Variety Stores | 3 | 8 | 14 | 65 | 34 | 2 | 0 |
| Palantir | 7372 Prepackaged Software | 2 | 0 | 4 | 48 | 13 | 0 | 0 |
| TSMC | 3674 Semiconductors | 0 | 2 | 11 | 48 | 16 | 0 | 0 |
| ASML | 3559 Special Industry Machinery | 0 | 13 | 9 | 48 | 37 | 11 | 0 |
| SoFi | 6199 Finance Services | 3 | 14 | 2 | 80 | 22 | 0 | 0 |
| **All** | | **98** | **205** | **140** | **1,655** | **668** | **66** | **10** |

Cross cuts are the `operates_in` edges from a segment to a region that a
path shows. Moody's are its only ones, since only Moody's statements cut
revenue by nested splits. Microsoft's 20 segments are each segment it has
reported since fiscal 2003, its fiscal 2003-2009 divisions among them.
Visa, Mastercard, TSMC and ASML report one segment and get no segment
node.

## 8. Reading it

```bash
make entities-ingest                       # every company's registrants, then the graph of those that changed
make entities-ingest COMPANY_IDS=7 NO_REFRESH=1
make refresh COMPANY_IDS=7 STAGES=graph    # the graph alone, from what is stored
make diagnose COMPANY_IDS=7 FILES=23
curl 'localhost:8000/graph/?ticker=MCO&kinds=company,segment,product,region'
```

- A plain `make refresh` runs the group last. `STAGES=` naming any
  statement stage or the KPI group runs it after them (`follows`), and a
  failure leaves its tables as they were and the other groups written.
- `GET /graph/?ticker=&kinds=` serves one company's nodes, each with its
  names, and the edges, each with its years and basis. `kinds` keeps the
  nodes of those kinds and the edges between them. Ids are strings: they
  are hashes up to 2^63, past what a JavaScript number holds exactly.

Diagnostic `23` ([23_graph.sql](../sql/diagnostics/23_graph.sql)) lists:

1. **Companies with filings and no graph, or no SIC code.** No company
   node means the group has not run since the company was ingested
   (`make refresh COMPANY_IDS=<id>`). No SIC code means its registrants
   are not stored (`make entities-ingest COMPANY_IDS=<id>`), or EDGAR
   gives the number of its latest filing none.
2. **Revenue members that are no node.** A member with revenue on a
   segment, product or region cut that no node goes by. Most rows are
   expected: bookkeeping ("Corporate and Other", "Hedging gains
   (losses)", "Reportable Segment", "Total revenues from sales and
   services"), or a member with one fiscal year in no breakdown (Apple's
   revenue adjustments, Netflix's Non-US of 2017, Broadcom's Taiwan of
   2025, TSMC's Foundry of 2015, Costco's Topic 606 columns). Any other
   row is a line the graph lacks.
3. **KPI lines beside a statement line whose name holds theirs.** A
   KPI-only node of the same kind as a statement node, where one name
   holds the other as whole words. Either one line goes by two names
   that the naming rules do not join, or they are two lines. Seen
   2026-12-31 and explained: Microsoft's Devices and Consumer beside its
   own "Devices and Consumer (FY2013-FY2015)" (two segments, kept apart
   on purpose); Mastercard's Asia Pacific and Europe beside "Asia
   Pacific, Europe, Middle East and Africa" (a split of that region);
   Moody's Public Finance beside "Public finance / sovereign"; TSMC's
   Asia Pacific beside Asia and its Europe beside "Europe, the Middle
   East and Africa". TSMC's releases' "EMEA" is joined by none of the
   rules. An alias joins such a pair in phase 2.
4. **KPI series on a cut that measure the company.** A series split by a
   member that names no node, so its `measures` edge goes to the
   company: a bookkeeping member (Uber's "Corporate G&A and Platform
   R&D", Walmart's "Total U.S." comparable sales), or a line under a name
   the rules do not read as that line's.

## 9. Phases

Each phase is one PR from a worktree branch, and ends with its docs, its
tests and its diagnostic clean or explained for all 21 companies. Every
other pipeline's snapshot stays equal.

1. **Design doc and skeleton** (built). This document; migration `0014`;
   the registrants; the `graph` group with its nodes, names and
   structural edges from the published frames; `GET /graph/`; `23`. No
   model.
2. **Comp evidence sources.** Store 10-K Item 1 and 20-F Item 4 as
   `business` documents, and the proxy's compensation peer group. `make
   graph-propose` proposes `competes_with`, `benchmarks_against` and
   activity tags: code picks the candidate sentences, the model answers
   by sentence number, then the checks and the verifier run, as for the
   KPIs. Counterparty entities (`core.entities`, `entity_identifiers`)
   and `entities.csv` and `entity-aliases.csv` start here, with the
   first edge that names one. A review endpoint and page, a golden set
   and `make graph-eval`. Each model run is estimated and approved first.
3. **Comp sets (the first slice).** `entity_profiles`, `make
   comps-build`, `comp_scores`, `comp_sets` and `comp-overrides.csv` (pin
   or veto a pair, with a reason). `GET /comps?ticker=&level=&as_of=`
   returns each pair with the signals behind it, and `24_comps.sql`
   lists a company with no comp, a one-sided pair, a segment with no
   activity, and a pinned pair with no evidence.
4. **Metric matching.** `metric-concepts.csv`, seeded from the KPI keys
   two companies or more share; links for the keys one company holds,
   proposed by the model from the catalog's descriptions and quotes, and
   reviewed; `metric_matches`; `GET /comps/table`, a comp set's matched
   metrics per period with each column's tier and difference.
5. **Customers and suppliers.** Tagged facts first (`MajorCustomersAxis`,
   and the concentration and RPO members of the stored instance
   documents), then concentration sentences, 8-K Item 1.01 agreements
   and releases. An unnamed customer ("Customer A, 13%") stays an
   anonymous node of the company until a later document names it.
   `graph_edge_amounts`; `GET /graph/flows`.
6. **Investors.** Strategic stakes (equity-method and investment axes,
   the notes, 8-Ks, either party's release, Form D); 13D/G, the proxy's
   ownership table and Forms 3/4/5 from EDGAR's structured XML; 13F
   holdings of tracked issuers only, by CUSIP, each quarter (`make
   holdings-ingest`).
7. **UI, skills and AGENTS.md.** In stonks-ui: a comps page, a comp table
   and a flow graph. Two skills: `fix-graph` (the triage of `23` and
   `24`, aliases, pins and vetoes) and `review-relationship-proposals`.
8. **History and scale.** Phases 2 to 6 run on the latest three years
   first; this phase backfills every stored year, and measures the cost
   per company of onboarding the next ones.

Left out of phase 1 on purpose: counterparty entities and their CSVs
(phase 2, where the first edge needs one), evidence and amount tables
(phases 2 and 5), and ratios as metric nodes (phase 4).

## 10. Assumptions to confirm

- A private company's own announcement (OpenAI's or Anthropic's
  newsroom) counts as a company document. Funding rounds then come from
  either party's release, the public investor's filings and Form D, and
  a round that none of those states is not in the graph.
- 13F covers positions in tracked issuers only. Whole portfolios (a fund
  to every holding) would be a later, much larger ingest.
- Activities are a small taxonomy of our own, with the SIC code beside
  it. GICS is proprietary and is not used.
- The CUSIPs of the 21 issuers come from the SEC's official list of 13F
  securities, matched by issuer name and checked by hand once.

## 11. Tests and verification

- [tests/filings/graph/](../tests/filings/graph/): the naming rules, the
  nodes (Costco's two-year line, SoFi's segments from a whole-line
  breakdown, Moody's CFG as a product line), the names and the edges
  (Moody's cross cuts: Data and Information part of MA in 2021-2024,
  Corporate Finance (CFG) part of MIS in 2019-2024, MA in Non-U.S. in
  2022-2024, and recurring revenue part of neither).
- [tests/filings/db/test_registrants.py](../tests/filings/db/test_registrants.py):
  a store that changes nothing reports no change, a failed request does
  not stop the others, and the graph refresh reads the stored profile.
- [tests/test_graph_endpoints.py](../tests/test_graph_endpoints.py): the
  API's shape, the `kinds` filter and the unknown ticker.
- The architecture test holds the `graph` pipeline's layer and reads,
  with no entry added to `ALLOWED`.

Measured on rag_db on 2026-12-31, after migration `0014` and `make
entities-ingest` (24 registry numbers, every one with a SIC code, 45
names, 21 of them former):

- A full refresh on main's code and one on this branch compare equal in
  all 24 tables that existed before, row for row; the scorecard grew only
  by `23`'s rows, as listed in section 8.
- A shuffled refresh (`SHUFFLE=7`) compares equal to a plain one in those
  24 tables. In the graph it first moved 10 names and 8 bases, which
  rested on the order of their input rows; with the two tie-breaks above
  (tests `..._whichever_comes_first`), the graph group compares equal
  under seeds 7 and 13.
