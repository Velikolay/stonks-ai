# Entity graph: companies, segments, products and metrics

Status (2026-12-31): phase 1 is built. It covers the registrants (each
registry number's SIC code and every name it filed under, from EDGAR's
submissions file) and the `graph` refresh group. That group builds each
company's nodes (the company, its segments, product lines, regions,
reconciling items and KPI series), every name each node goes by, and the
edges between them (`has_segment`, `has_product`, `operates_in`,
`has_reconciling_item`, `part_of`, `measures`).
It also adds `GET /graph/` and diagnostic `23`. Phases 2 to 8 (section 9)
add the counterparties, the comp sets, metric matching, customers and
suppliers, and investors; section 10 designs them.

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
| Reference data (2027-01-01) | GLEIF's LEI records may identify an entity and match its names: its legal name, other names, LEI, and its direct and ultimate parents as GLEIF records them. They are reference data only, never the evidence for an edge: a `subsidiary_of` edge still needs Exhibit 21 or a company's own document, and GLEIF's parent record only helps find and match it |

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
ingested, then rebuilds the graph of every company it covers, whether its
profile changed or not (`NO_REFRESH=1` skips that). A rebuild that failed
after its profile was stored, or that `NO_REFRESH=1` or a failed refresh
of `make ingest` left undone, is so made by the next run, with nothing
stored to say which graphs are behind. The graph alone takes about a
tenth of a second a company (2 seconds for the 21), a minute or two at
1,000 companies, beside the profiles' download that every run makes
anyway. The table has no key to `filing_entities`,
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
| `reconciling` | name in the company | a bookkeeping member that reconciles the lines to the whole, where revenue, operating income or a segment note's measure is reported on it, or a KPI series is cut by it (below) |
| `metric` | KPI series (key and cut) | the KPI period tables, without the category `input`, the notes' figures that only the ratio inputs read |

**A member is a line of the business** where it is in a stored revenue
breakdown on its axis, part or parent (the published `revenue_breakdowns`
frame: Apple's iPhone, Mac and Products), or a reporting segment with
revenue (operating income or a segment note's measure is reported on
it), or a member with revenue in two fiscal years or more
(`LINE_YEARS`): Costco's Fresh Foods, and Moody's Corporate Finance (CFG)
on its segment axis, which no breakdown holds. A member with one year of
revenue and in no breakdown is not a line: Apple's one-off revenue
adjustments on its product axis. A bookkeeping member
(`published.is_bookkeeping`, the rule the KPI segment list reads too) is
never a line.

**Reconciling items.** Of the bookkeeping members, those that reconcile
the lines to the whole (corporate, eliminations, hedging, unallocated and
reconciling items) are nodes of their own kind, `reconciling`, where
revenue, operating income or a segment note's measure is reported on
them: Microsoft's Corporate and Other, Alphabet's Hedging gains (losses),
Moody's Eliminations, Walmart's Corporate and support. A segment's
figures and the reconciling items beside it add up to the company's, so
a segment comp table and the money flow graph can say where the rest
went. A reconciling node is dated by the years any line is reported on
it, since one may report operating income alone (S&P Global's equity in
income of unconsolidated subsidiaries), and it is no reporting segment
though a segment note's measure is reported on it (Walmart's). It is
part of no line, cuts none, and never enters a comp set. The rest of the
bookkeeping members are a whole of lines (`naming.WHOLE`: a total,
Netflix's "Reportable Segment", Alphabet's 2011-2013 "Operating
Segments"), which is no node: it is the company, or the line it totals.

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
figures for, and its kind is its axis's (`AXIS_KINDS`). A bookkeeping
member that reconciles is a reconciling node (Uber's "Corporate G&A and
Platform R&D", which its Adjusted EBITDA is split by beside its
segments'). A KPI member that is another name of a node is that node
(below), and so is a total of a node's line: Walmart's releases split
comparable sales by Walmart U.S., Sam's Club and "Total U.S.", the two
together, which is its statements' "U.S." region. A whole that totals no
node is no node, and its series measures the company.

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
| `registrant` | each registry number's current name, from the first filing of that number (or the end of its last former name, where later: S&P Global Inc. from 2016-05-03) to its last filing, and open-ended for the number of the company's latest filing (Google Inc.'s holds until the quarter before Alphabet); a name the number took after the company's last filing under it is none of the company's (Broadcom Pte. Ltd.) |
| `former_name` | a former name, over the days EDGAR gives it |
| `company` | the name the company is pinned under |
| `statements`, `kpis` | a member or reconciling node's own name |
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
| `has_reconciling_item` | company to its reconciling node | the years any line is reported on it (a KPI member's, the years its series runs). A reconciling item has no `part_of` and is cut by no path |
| `part_of` | member to the member a revenue breakdown adds it up to | Apple's iPhone to Products from fiscal 2019, Mac desktops to Mac in fiscal 2008-2012, over the years the breakdown held |
| `part_of`, `operates_in` | product line to segment, segment to region, read from a nested split's path | Moody's "Non-U.S. - MA - Data and Information": Data and Information is part of Moody's Analytics, which operates outside the U.S., over the years the path has revenue |
| `measures` | metric to the member or reconciling node its cut names (by any of the node's names, or as the total of it), else to the company | the KPI series' years. A cut that names no node (a class of stock, a whole that totals none) measures the company |

A path's step names a node by any name the node goes by. A product line
is `part_of` a segment only where every path that names it names that
one segment: Moody's recurring and transaction revenue are cut by both
MIS and MA, so each is a kind of revenue across them and part of
neither. A pair two breakdowns show takes the basis of the earliest, by
its first and last year, then its members' names (Tesla's automotive
revenues add up with and without regulatory credits). Where a breakdown
and a path show one edge, the breakdown's basis is kept.

## 7. Coverage

Built on rag_db for every company on 2026-12-31:

| Company | SIC | Segments | Products | Regions | Reconciling | Metrics | Names | `part_of` | Cross cuts |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apple | 3571 Electronic Computers | 6 | 15 | 4 | 1 | 63 | 36 | 8 | 0 |
| Alphabet | 7370 Computer Programming, Data Processing | 5 | 9 | 6 | 2 | 104 | 42 | 6 | 0 |
| Amazon | 5961 Catalog & Mail-Order | 3 | 10 | 5 | 0 | 55 | 29 | 0 | 0 |
| Microsoft | 7372 Prepackaged Software | 20 | 29 | 2 | 2 | 123 | 62 | 4 | 0 |
| Tesla | 3711 Motor Vehicles | 2 | 16 | 8 | 0 | 56 | 37 | 5 | 0 |
| Uber | 7389 Business Services, NEC | 3 | 5 | 8 | 1 | 72 | 32 | 0 | 0 |
| Netflix | 7841 Video Tape Rental | 5 | 2 | 5 | 0 | 107 | 22 | 0 | 0 |
| NVIDIA | 3674 Semiconductors | 7 | 10 | 7 | 1 | 68 | 36 | 2 | 0 |
| Meta | 7370 Computer Programming, Data Processing | 2 | 3 | 6 | 0 | 46 | 15 | 2 | 0 |
| AMD | 3674 Semiconductors | 10 | 8 | 7 | 1 | 87 | 36 | 2 | 0 |
| Visa | 7389 Business Services, NEC | 0 | 12 | 8 | 0 | 76 | 27 | 0 | 0 |
| Mastercard | 7389 Business Services, NEC | 0 | 9 | 11 | 0 | 157 | 24 | 0 | 0 |
| S&P Global | 7320 Consumer Credit Reporting | 14 | 6 | 4 | 3 | 110 | 52 | 4 | 0 |
| Broadcom | 3674 Semiconductors | 7 | 3 | 11 | 1 | 51 | 27 | 3 | 0 |
| Walmart | 5331 Variety Stores | 3 | 2 | 2 | 1 | 83 | 20 | 0 | 0 |
| Moody's | 7320 Consumer Credit Reporting | 3 | 29 | 6 | 1 | 108 | 70 | 17 | 10 |
| Costco | 5331 Variety Stores | 3 | 8 | 14 | 0 | 65 | 34 | 2 | 0 |
| Palantir | 7372 Prepackaged Software | 2 | 0 | 4 | 0 | 48 | 13 | 0 | 0 |
| TSMC | 3674 Semiconductors | 0 | 2 | 11 | 0 | 48 | 16 | 0 | 0 |
| ASML | 3559 Special Industry Machinery | 0 | 13 | 9 | 0 | 48 | 37 | 11 | 0 |
| SoFi | 6199 Finance Services | 3 | 14 | 2 | 1 | 80 | 26 | 0 | 0 |
| **All** | | **98** | **205** | **140** | **15** | **1,655** | **693** | **66** | **10** |

Cross cuts are the `operates_in` edges from a segment to a region that a
path shows. Moody's are its only ones, since only Moody's statements cut
revenue by nested splits. Microsoft's 20 segments are each segment it has
reported since fiscal 2003, its fiscal 2003-2009 divisions among them.
Visa, Mastercard, TSMC and ASML report one segment and get no segment
node. The 15 reconciling items, at 11 companies, are 14 of the
statements' corporate, elimination, hedging and unallocated members at
10 (S&P Global's three: Corporate, Intersegment Elimination and its
equity in income of unconsolidated subsidiaries), and Uber's corporate
G&A and platform R&D, which only its KPI series cut by. Their 11 names beyond
their own are labels as filed the statements show under them (S&P
Global's "General corporate expense" under Corporate).

## 8. Reading it

```bash
make entities-ingest                       # every company's registrants, then every company's graph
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

1. **Companies with filings and no graph, or a graph off their
   profile.** No company node means the group has not run since the
   company was ingested (`make refresh COMPANY_IDS=<id>`). No SIC code
   means its registrants are not stored (`make entities-ingest
   COMPANY_IDS=<id>`), or EDGAR gives the number of its latest filing
   none. A SIC code, or a current name of that number, that the graph
   does not hold means the profile was stored and the graph not rebuilt
   since; `make entities-ingest COMPANY_IDS=<id>` rebuilds it. The latest
   filing is the company node's, by filing date and then id, of the
   filings the refresh reads.
2. **Revenue members that are no node.** A member with revenue on a
   segment, product or region cut that the node rule counts as a line
   (two fiscal years of revenue or more, a breakdown, or operating
   income) or as a reconciling item (any bookkeeping member with
   revenue), and that no node goes by. The section leaves out what the
   rule leaves out: a whole of lines (`naming.WHOLE`), and a member of
   one fiscal year in no breakdown (Apple's revenue adjustments,
   Netflix's Non-US of 2017, Broadcom's Taiwan of 2025, TSMC's Foundry of
   2015, Costco's Topic 606 columns). It reads both patterns as the rule
   does (`naming.WHOLE`, `published.BOOKKEEPING`; a test holds the SQL to
   them). Every row is a line or a reconciling item the graph lacks; on
   2026-12-31 it has none.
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
   company: a whole that totals no node ("Total International" beside a
   node named "Walmart International"), or a line under a name the rules
   do not read as that line's. A whole that is the company's own line
   ("Total revenues") is right there. On 2026-12-31 it has none: Uber's
   two series on its corporate G&A and platform R&D measure that
   reconciling item, and Walmart's two "Total U.S." comparable sales
   series its U.S. region.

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
   and `make graph-eval`. Each model run is estimated and approved first
   (a batch of $0.20 or more is asked for).
3. **Comp sets (the first slice).** `entity_profiles`, `make
   comps-build`, `comp_scores`, `comp_sets` and `comp-overrides.csv` (pin
   or veto a pair, with a reason). `GET /comps?ticker=&level=&as_of=`
   returns each pair with the signals behind it, and `24_comps.sql`
   lists a company with no comp, a one-sided pair, a segment with no
   activity, and a pinned pair with no evidence.
4. **Metric matching.** `metric-concepts.csv`, seeded from the 72 KPI
   keys two companies or more share; links for the 203 keys one company
   holds, proposed by the model from the catalog's descriptions and
   quotes, and reviewed; `metric_matches`; `GET /comps/table`, a comp set's matched
   metrics per period with each column's tier and difference.
5. **Customers and suppliers.** Tagged facts first (`MajorCustomersAxis`,
   and the concentration and RPO members of the stored instance
   documents), then concentration sentences from the `business` and
   `risk_factors` documents and the MD&A, 8-K Item 1.01 agreements and
   releases. An unnamed customer ("Customer A, 13%") stays an
   anonymous node of the company until a later document names it.
   `graph_edge_amounts`; `GET /graph/flows`.
6. **Investors.** (a) Strategic stakes: the equity-method and investment
   axes, the notes' sentences, 8-Ks, either party's release, and Form D
   for a round's size. (b) 13D/G, the proxy's ownership table and Forms
   3/4/5, from EDGAR's structured XML. (c) 13F: the holdings of tracked
   issuers only, by CUSIP, each quarter, so the store holds who owns the
   onboarded companies, not whole portfolios (`make holdings-ingest`,
   scheduled quarterly).
7. **UI, skills and AGENTS.md.** In stonks-ui: a comps page, a comp table
   and a flow graph. Two skills: `fix-graph` (the triage of `23` and
   `24`, aliases, pins and vetoes) and `review-relationship-proposals`.
   AGENTS.md gains the later stages and tables, and the guardrails that
   `raw.relationship_mentions` and `raw.holdings` are never edited.
8. **History and scale.** Phases 2 to 6 run on the latest three years
   first; this phase backfills every stored year, and measures the cost
   per company of onboarding the next ones.

Left out of phase 1 on purpose: counterparty entities and their CSVs
(phase 2, where the first edge needs one), evidence and amount tables
(phases 2 and 5), and ratios as metric nodes (phase 4).

## 10. Design of the later phases

What phases 2 to 6 build on, and the shape they fill in. Phase 1 holds
to it: its nodes, names and edges are the structural part of the same
tables.

### What it builds on

- Segment and product members per company: the published
  `segment_members`, `member_renames`, `segment_lines` and
  `revenue_breakdowns` frames ([published.py](../filings/refresh/published.py)),
  and the segment vocabulary and bookkeeping rule
  ([kpis/segments.py](../filings/kpis/segments.py)).
- Metrics: the KPI catalog (72 keys two companies or more share, 203 one
  company holds), `standard_lines`, and the ratio catalog
  ([ratios/catalog.py](../filings/ratios/catalog.py)).
- Relationships already tagged in the stored `xbrl` instance documents
  ([xbrl_instance.py](../filings/documents/xbrl_instance.py)):
  `MajorCustomersAxis` (4 filers, Amazon's RPO by OpenAI among them), the
  equity-method investee axes (7 filers) and the related-party axes (7
  filers).
- Sections cut from 10-K and 20-F HTML: `mdna.bounds` and the headcount
  section ([employees.py](../filings/documents/employees.py)), with the
  memory of misses per `SECTION_VERSION`.
- The propose, check, verify and decide loop for prose:
  [llm.py](../filings/kpis/llm.py), [proposals.py](../filings/kpis/proposals.py)
  and [facts_store.py](../filings/kpis/facts_store.py) (`fact_key`,
  `raw.kpi_prose_facts` beside `review.kpi_fact_decisions`), the golden
  set and `make kpi-eval`.
- Pipeline records, per-company override CSVs, the architecture test and
  the numbered diagnostics.

Not stored before this work: 10-K Item 1 (business, competition,
customers), the risk factors, the notes' text, 8-K Item 1.01
agreements, Exhibit 21, DEF 14A, 13F, 13D/G, Forms 3/4/5, Form D, and
SIC codes (phase 1 adds the last).

### Nodes

| Node | Key | Comes from |
| --- | --- | --- |
| Entity | `entity_id`; `company_id` where the entity is onboarded | `core.entities`. An SEC registrant is registered by its CIK (phase 1's `core.registrants` holds its profile); an entity with no CIK (OpenAI, Foxconn) is pinned in `migrations/data/global/entities.csv` |
| Segment, product line, region | company and name, on the statements' axis and member | `segment_members`, the KPI members (built in phase 1) |
| Reconciling item | company and name | the corporate, elimination, hedging and unallocated members beside the lines (built in phase 1); never a comp |
| Metric | company, key (KPI, standard line or ratio), optional axis and member | the KPI catalog and tables (phase 1), `standard_lines` and the ratio catalog (phase 4) |
| Activity | a key of `activities.csv` (cloud infrastructure, card network, digital advertising, foundry, warehouse retail ...) | a small taxonomy of our own: what makes two segments comparable when no filing names the pair |
| Metric concept | a key of `metric-concepts.csv` (paid subscribers, payment volume, backlog, take rate ...) | the measure a company's metric is an instance of |

**Entity resolution.** `core.entity_identifiers` holds each entity's
identifiers by scheme (`cik`, `ticker`, `lei`, `cusip`, `ein`), with the
days each held. The CIK, the tickers and the EIN (the IRS's employer
number, for a US filer) come with EDGAR's submissions file, which phase 1
already reads; its LEI field is empty for the filers checked (Amazon,
Netflix). An LEI, and the legal and other names that go with it, come
from GLEIF's records as reference data (section 2): they match a name
printed in a filing to an entity, private companies and foreign firms
included, and say nothing on their own about who deals with whom. Each
identifier keeps where it came from and the day it was read. `config.entity_aliases`, from `entity-aliases.csv`, holds each
name as printed with its entity, optionally scoped to a company and to
years. A mention whose counterparty resolves to no entity is listed by
the diagnostic, and is no edge until an alias or an entity row exists.
The model may propose an alias, and a person accepts it into the CSV.
Phase 1's `graph_names` and the rules of
[naming.py](../filings/graph/naming.py) resolve names within one
company; aliases resolve them across companies.

### Edges

One table, `derived.graph_edges`: subject node, predicate, object node,
the fiscal years it held (as in phase 1), the days where the evidence
dates them (`valid_from`, `valid_to`), and a status.
`derived.graph_edge_evidence` holds what shows each edge, one row per
mention or fact: the document's URL, the quote, the day published, and
the period. `derived.graph_edge_amounts` holds the amounts: edge,
period, measure, value, unit, currency, and basis (`exact`, `floor`,
`share`).

| Predicate | Subject to object | Amount measures | Primary sources |
| --- | --- | --- | --- |
| `has_segment`, `has_product`, `operates_in`, `part_of` (phase 1) | company to segment, product line or region; a line to the one it is part of | revenue and operating income by period | the published frames |
| `measures` (phase 1) | metric to segment, line, region or company | none | the KPI catalog and tables |
| `engaged_in` | company or segment to activity | share of revenue | activity tags the model proposes from Item 1, reviewed; the SIC code for companies |
| `instance_of` | metric to metric concept, tier `same` or `comparable` with the difference | none | `metric-concept-links.csv`, model-proposed, reviewed |
| `competes_with` | company or segment to entity or segment, directed: who named whom | none | 10-K Item 1 (Competition), 20-F Item 4, the risk factors |
| `benchmarks_against` | company to entity | none | the DEF 14A's compensation peer group |
| `customer_of` / `supplies` | entity to company, one edge read both ways | revenue, share of revenue, share of receivables, RPO, contract value, purchase commitment | `MajorCustomersAxis` facts, concentration sentences, 8-K Item 1.01, releases, transcripts |
| `invests_in` | entity to entity | amount invested, carrying value, ownership %, round size | the equity-method axes and notes, 8-Ks, either party's own release, Form D |
| `holds` | fund or person to company | shares, value, % of class, by quarter | 13F, 13D/G, the proxy's ownership table, Forms 3/4/5 |
| `subsidiary_of`, `acquired` | entity to entity | purchase price | Exhibit 21, 8-K Item 2.01 |

### Tables

Phase 1's migration `0014` is the graph's own revision; the later phases
add their tables to it and align the live database by hand, as the other
domains do.

| Schema | Tables |
| --- | --- |
| `core` | `registrants`, `registrant_names` (phase 1); `entities`, `entity_identifiers` |
| `raw` | `relationship_mentions` (append-only, keyed by a `mention_key` built as `fact_key` is), `holdings` (13F rows of tracked issuers), `ownership_reports` (13D/G, Forms 3/4/5 and the proxy table's rows) |
| `docs` | new `source_documents` types: `business`, `risk_factors`, `agreement`, `proxy`, `subsidiaries` |
| `config` | `entities`, `entity_aliases`, `activities`, `activity_tags`, `metric_concepts`, `metric_concept_links`, `comp_overrides` (pin or veto a pair, with a reason), `graph_manual_edges` (URL and quote required) |
| `review` | `relationship_decisions` (accept or reject by `mention_key`, with a reason and `decided_by`), dumped by `make review-backup` |
| `derived` | `graph_nodes`, `graph_names`, `graph_edges` (phase 1); `graph_edge_evidence`, `graph_edge_amounts`, `entity_profiles`, `comp_scores`, `comp_sets`, `metric_matches` |

Every table is registered in [pg_schemas.py](../filings/pg_schemas.py)
and [core/schemas.py](../filings/core/schemas.py), and every CSV in
[override_files.py](../filings/core/override_files.py) and
[seed_overrides.py](../filings/scripts/seed_overrides.py), with the
id-block and per-company-folder rules of the other files.

### Code layout

```
filings/graph/                 pipeline layer `graph`
  stages.py                    GRAPH: nodes, names, edges (phase 1); amounts, entity_profiles
  naming.py nodes.py names.py edges.py   built in phase 1
  resolve.py                   a name to an entity (identifiers, aliases)
  mentions.py checks.py        candidate sentences and the deterministic checks, as kpis/llm.py and proposals.py
  comps.py                     the signals and the score
  metrics.py                   concept links to metric_matches
  mentions_store.py            storage layer, as kpis/facts_store.py
filings/entities/              sources layer: submissions.py (phase 1)
filings/documents/             sources layer
  business.py                  Item 1 and 20-F Item 4 (mdna.bounds, the headcount section's heading rule)
  agreements.py proxy.py ownership.py holdings.py subsidiaries.py
filings/scripts/               entities.py (phase 1); graph_propose.py graph_accept.py graph_eval.py comps_build.py holdings.py
api/                           graph.py (phase 1); comps.py graph_review.py
sql/diagnostics/               23_graph.sql (phase 1); 24_comps.sql
```

The refresh runs per company, and a comp score needs every company. So
the per-company `graph` group writes each company's nodes, its outgoing
edges and `entity_profiles` (its features), and a cross-company step,
`make comps-build` (composition, under a lock like `PRICES_LOCK`), reads
every profile and writes `comp_scores`, `comp_sets` and `metric_matches`.
A plain `make refresh` ends by running it for the companies it touched.
Still to decide when phase 3 builds it: whether
[pipeline.py](../filings/refresh/pipeline.py) gains a hook after the run
or the Makefile chains the two.

### Comp score

Per pair and level (company or segment), each signal is stored with its
evidence, so the UI can say why two are comparable:

| Signal | Reads |
| --- | --- |
| A named competitor, in either direction; a mutual one counts more | accepted `competes_with` |
| A proxy peer | `benchmarks_against` |
| Shared activities, weighted by their share of revenue | `engaged_in` |
| Shared metric concepts | `instance_of` |
| The same SIC code | `core.registrants` |
| Similar size and mix (revenue, margin, growth), as a tie-break only | `standard_lines`, `segment_lines` |

The weights are set on a golden set of comp pairs (`make graph-eval`),
not by hand per company. `comp_sets` are the pairs above the threshold or
pinned, less the vetoed ones, ranked, per fiscal year. A comp outside the
21 is a light node with its evidence and no metrics. A segment comp pairs
lines (`segment`, `product`, `region`) alone: a reconciling item is no
business, but a segment comp table shows each company's reconciling
items beside its segments, so the segments and the rest add up to the
company.

### Verification of the later phases

- Each phase takes snapshots before and after: the statement, KPI and
  ratio tables compare equal, and a `SHUFFLE=` refresh equals a plain
  one for the graph tables. `make overrides-check` passes for every new
  CSV, and `make diagnose FILES=23,24` is clean or explained for all 21.
- Known answers, as tests on the derived tables:
  - Visa and Mastercard, Moody's and S&P Global, and Walmart and Costco
    are mutual comps.
  - AWS, Intelligent Cloud (Azure) and Google Cloud are segment comps.
  - Netflix's paid memberships link to the subscribers concept.
  - Amazon's RPO shows a `customer_of` edge from OpenAI with its tagged
    amount.
  - TSMC's and NVIDIA's customers of 10% or more appear, year by year.
  - Microsoft's stake in OpenAI is an `invests_in` edge with a carrying
    value.
- `make graph-eval` reports the precision and recall of mentions on the
  dev and test golden documents, and the comp sets' precision at 5
  against the golden pairs, in this document each round.
- The API: `GET /comps`, `/comps/table` and `/graph/flows`, on a second
  API on port 8011, for three tickers, each edge's `source_link` opening
  on its quote.

## 11. Assumptions to confirm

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

## 12. Tests and verification

- [tests/filings/graph/](../tests/filings/graph/): the naming rules (a
  total names the line it totals), the nodes (Costco's two-year line,
  SoFi's segments from a whole-line breakdown, Moody's CFG as a product
  line, reconciling items from the statements and the KPIs, and no node
  for a whole), the names and the edges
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
- After review: a current name now starts where its number's last
  former name ended, and a name taken after the company left the number
  is dropped. On rag_db that moved 6 name rows (Apple, Tesla, Meta, S&P
  Global and Walmart start later; Broadcom loses "Broadcom Pte. Ltd.")
  and nothing else, and the graph group again compares equal under seeds
  7 and 13. A number EDGAR has no file for raises, so edgartools'
  placeholder never replaces a stored profile.
- Reconciling items and totals: with the check constraints of `0014`
  widened on rag_db by hand to the migration's, the graph gained 15
  reconciling nodes, their 15 `has_reconciling_item` edges and 26 names,
  and four `measures` edges moved off the company (Uber's Adjusted EBITDA
  and non-GAAP operating income on its corporate G&A and platform R&D,
  Walmart's two comparable sales series on "Total U.S."); no other node,
  edge or name changed. The graph group compares equal under seeds 7 and
  13, and `23` prints its section 3 alone. `segment_members` gained each
  member's first and last year of any line, which no other reader reads.
- `make entities-ingest` rebuilds every company's graph: on rag_db it
  ran in 7 seconds, found no profile changed, rebuilt all 21 graphs, and
  left the graph equal to the one before. A test stores a profile, lets
  its rebuild fail, and sees the next run rebuild it; another sees `23`
  list a graph off a renamed profile, and one off a new SIC code, until
  the graph is rebuilt.
