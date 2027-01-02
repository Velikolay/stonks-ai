# Entity graph: companies, segments, products and metrics

Status (2027-01-02): phases 1 and 2 are built, and phase 3's first step
and the risk factors as a second competitor source. Phase 1 covers the
registrants (each registry number's SIC code and every name it filed
under, from EDGAR's submissions file) and the `graph` refresh group. That
group builds each company's nodes (the company, its segments, product
lines, regions, reconciling items and KPI series), every name each node
goes by, and the edges between them (`has_segment`, `has_product`,
`operates_in`, `has_reconciling_item`, `part_of`, `measures`), with `GET
/graph/` and diagnostic `23`. Phase 2 (section 9) adds the first relations
read from documents: the competitors a 10-K names, the proxy's
compensation peer group and the activities of a business, as mentions a
rule or a reader accepts, the counterparties they name, a review API, a
golden set and `make graph-eval`. Phase 3 has begun with the entity
linker (section 10), which links the names no rule matched to an entity,
by the model's choice among filed candidates and a rule's or a reader's
decision. The risk factors (Item 1A, a 20-F's Item 3) are read for
competitors beside the business section (section 9). Phases 3 to 8 (section 11) add the comp sets, metric matching,
customers and suppliers, and investors; section 12 designs them.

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
| Description similarity (2027-01-01) | Two businesses described alike are a comp signal, scored by the method of Hoberg and Phillips' text-based industry classification (TNIC) on the business sections this database stores. Their published file is not used: it is keyed by Compustat's gvkey, covers US-listed firms only and ends in 2023. A trial on one fiscal year of every 10-K filer's Item 1 measures whether the score can propose comps outside the onboarded companies, before any decision on more years |
| Description similarity's universe (2027-01-02) | Each fiscal year's large accelerated 10-K filers, as their covers declare, with the onboarded companies and the estimates capture's 10-K filers whatever their status. Fiscal 2023 to 2025 first, then back a year at a time to 2009, and forward each quarter; the 20-F filers once their sections are read (section 12, Description similarity) |

## 3. The design in one page

| Question | Decision |
| --- | --- |
| Store | Postgres tables, not a graph database. An edge is a row, a traversal is a recursive CTE, and the API exports nodes and edges as JSON |
| Raw stays raw | A relationship read from a document is an append-only mention (`raw.relationship_mentions`, phase 2). A wrong mention is rejected, never edited, as with prose KPI facts |
| What makes an edge | A tagged fact, a structured filing (13F, Form 4) or an accepted mention. A comp score is computed, never typed in |
| Sources | Every edge says what shows it: a structural edge the `basis` text (the breakdown or the path it was read from), a relation read from documents evidence rows with each document's URL, date and quote (`derived.graph_edge_evidence`) |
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
    men["accepted mentions (section 9)"] --> nodes
    men --> edges
    edges -.->|phase 3-6| later["comps, metric matches, flows"]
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
   rules. Phase 2's aliases name counterparties, not a company's own
   lines, so such a pair is joined where the KPI series is cut: the
   member label of TSMC's mapping (the `fix-kpis` skill).
4. **KPI series on a cut that measure the company.** A series split by a
   member that names no node, so its `measures` edge goes to the
   company: a whole that totals no node ("Total International" beside a
   node named "Walmart International"), or a line under a name the rules
   do not read as that line's. A whole that is the company's own line
   ("Total revenues") is right there. On 2026-12-31 it has none: Uber's
   two series on its corporate G&A and platform R&D measure that
   reconciling item, and Walmart's two "Total U.S." comparable sales
   series its U.S. region.
5. **Accepted mentions whose name is no entity.** An accepted competitor
   or peer that no rule resolves, so it is no edge. Give the name an
   alias where the entity exists, pin the counterparty in `entities.csv`,
   or alias it to `none` where it is no one entity ("regional banks"). A
   name two entities share lands here too, and an `engaged_in` mention
   whose key `activities.csv` no longer holds.
6. **Accepted mentions that state no edge.** A mention that resolves, to
   another entity than the company, and that no edge cites: its subject
   names no line of the company's graph, as a segment renamed since the
   mention was proposed.
7. **Mentions awaiting review.** Per company, predicate and document type,
   the mentions no decision accepts or rejects yet, for
   `/admin/graph-review`.

## 9. Relations: competitors, peers and activities

Phase 2 adds the first relations read from documents: the competitors a
10-K's business section names (`competes_with`), and from phase 3 its
risk factors too, the companies a proxy
sets its executives' pay against (`benchmarks_against`), and the
activities a business section describes a company's or a segment's
business as (`engaged_in`). Each is a mention first, and an edge only once
a rule or a reader accepts it.

```mermaid
flowchart TD
    tenk["10-K Item 1, 20-F Item 4 (make documents-ingest SOURCES=mdna)"] --> biz["docs: business"]
    tenk1a["10-K Item 1A, 20-F Item 3 (the same download)"] --> risk["docs: risk_factors"]
    def14a["DEF 14A (SOURCES=proxy)"] --> prx["docs: proxy"]
    prx -->|"peer group rule, no model"| raw["raw.relationship_mentions"]
    biz -->|"make graph-propose: candidates, model, checks, verifier"| raw
    risk -->|"the same, competitors only"| raw
    raw --> dec["review.relationship_decisions (rule or reader)"]
    ids["core.entity_identifiers (make entities-ingest)"] --> gm["derived.graph_mentions"]
    csv["entities.csv, entity-aliases.csv, activities.csv"] --> gm
    raw --> gm
    dec --> gm
    gm --> nodes["entity and activity nodes"]
    gm --> edges["competes_with, benchmarks_against, engaged_in"]
    gm --> ev["derived.graph_edge_evidence"]
```

### Documents

| Type | What | Stored by |
| --- | --- | --- |
| `business` | A 10-K's Item 1 or a 20-F's Item 4, up to the next item, found as the MD&A is (`mdna.bounds`: the heading followed by the longest stretch, which skips the table of contents) ([business.py](../filings/documents/business.py)) | `make documents-ingest SOURCES=mdna`, from the same download as the filing's MD&A and headcount sections |
| `proxy` | A DEF 14A's Compensation Discussion and Analysis, up to the committee's report or the compensation tables ([proxy.py](../filings/documents/proxy.py)) | `make documents-ingest SOURCES=proxy` |
| `risk_factors` | A 10-K's Item 1A, up to Item 1B, 1C or 2, or a 20-F's whole Item 3 (Key Information) up to Item 4, each heading on a line of its own ([risk_factors.py](../filings/documents/risk_factors.py)) | `make documents-ingest SOURCES=mdna`, from the same download as the business section |

A cut of 3,000 characters or fewer is a stub and is not stored (ASML's
integrated annual reports print a cross-reference for every item from
about 2020). A filing read and found to have no section is remembered
per `SECTION_VERSION`, as the MD&A and headcount sections are. None of
the three types is a table source: `make documents-extract` leaves them out
(`UNEXTRACTED` in [documents.py](../filings/scripts/documents.py)), so the
KPI tables are the same with them stored or not, and `17` does not list
them as documents not extracted. TSMC and ASML file no proxy.

A 20-F's risk factors are Item 3.D, whose subheading is not set apart
the same way in every filing, so the whole of Item 3 is stored: TSMC's
holds its selected data and capitalization notes beside the risks, a
few pages more. Its heading must be a line of its own, since TSMC prints
"Information on The Company – Environmental ..." as a broken line inside
Item 3, which as a heading would end the section at once. ASML's
integrated reports print a cross-reference index, not Item 3, and give
none. A filing stored before the type existed is read again by the next
`make documents-ingest SOURCES=mdna` (it lacks the type), once.

### Entities

There is no entity table. An entity is a key: `cik:<number>` for an SEC
registrant, or the key `entities.csv` pins for a counterparty with no CIK
(`huawei`). `core.entity_identifiers` holds every name, ticker and number
an entity goes by, with the source that gives it and the days it held
([identifiers.py](../filings/entities/identifiers.py)):

| Source | Gives | Read by |
| --- | --- | --- |
| `sec_tickers` | each listed issuer's CIK, name and tickers, from the SEC's `company_tickers_exchange.json` (9,390 issuers on 2027-01-01) | `make entities-ingest`, one request, replaced whole |
| `registrant` | a stored registrant's CIK, names now and before with EDGAR's days, EIN and tickers | `make entities-ingest` and `make ingest`, with the profile |
| `gleif` | the LEI, legal name and other names of each LEI `entities.csv` pins | `make entities-ingest`; reference data only (section 2), and only a pinned LEI is read, since GLEIF's search by name is a loose text match |

`company_id` is set on an onboarded company's identifiers, so a name that
resolves to one of its numbers is that company. Two CSVs are checked and
loaded as the other override files are (`make overrides-load`, tables
`entities` and `entity_aliases`):

- `entities.csv` (`company_id,key,name,kind,country,lei,note`), global
  rows only: a counterparty no SEC number names, one entity for every
  company; `kind` is `company`, `fund`, `person`, `government` or
  `organization`.
- `entity-aliases.csv` (`company_id,name,entity,from_year,to_year,note`),
  global or in a company's folder: a name as printed and the entity it
  means (`cik:<number>`, a key of `entities.csv`, or `none` for a name
  that is no one entity), for every company or the folder's alone, in
  some fiscal years or all.

Both start empty. A name resolves by the first rule that gives one
entity ([resolve.py](../filings/graph/resolve.py)):

1. an alias: the company's own for the document's year, then the global
   ones;
2. a ticker printed beside the name;
3. the name's key, where one entity goes by a name of that key. The key
   leaves out case, punctuation, a leading "The", corporate suffixes with
   the "and" of "& Co." ("Merck & Co., Inc." is `merck`), generic last
   words such as "Holdings" or "Technologies", and the state of
   incorporation EDGAR sets after a registrant's name ("QUALCOMM INC/DE",
   "COSTCO WHOLESALE CORP /NEW"). A name printed with its legal form is
   matched on its legal key first, the generic words kept, so "Target
   Corporation" is TARGET CORP, where a bare "Target" is Target Group
   Inc.'s short name too and resolves to neither. A registrant's former
   name holds only in the fiscal years EDGAR dates it to and the year
   after, since a proxy filed early in a year still prints it (NVIDIA's
   2018 "Tesla Motors, Inc."); so Moody's 2014 "Dun & Bradstreet Corp." is
   the Dun & Bradstreet of 2000, not Moody's, which filed under that name
   from 1998 to 2000. No name of a registrant holds before its first name
   begins, so AMD's 2011 "Broadcom" is not Broadcom Inc., first filed in
   2018;
4. a name in capitals, two to five letters, alone or with a legal form
   alone after it ("IBM Corporation"), as a ticker.

A former name the document notes after the name ("Meta Platforms, Inc.
(previously Facebook, Inc.)", "Block, Inc. (fka Square)") is read past. A
name two entities share resolves to neither, and nothing is guessed from
size or likeness. Resolution runs at every refresh, so an alias takes
effect without asking anything again.

### Mentions and decisions

`raw.relationship_mentions` holds what a document says, written once and
never edited: the company, the predicate, the subject (a segment's name,
or blank for the company), the object as printed (a name, or an
activity's key), a ticker printed beside it, the document's URL, type,
day and fiscal year, the quote, and the method (`rule:peer-group`, or
`llm:<model>:<prompt version>`). `review.relationship_decisions` holds
whether it is used: `accepted` or `rejected`, by a rule or a reader, with
the reason for a rejection (`not a competitor`, `not an entity`,
`another activity`, `subject`, `not read`, `other`). Both are keyed by `mention_key`,
a hash of the company, predicate, subject, object, ticker and document,
so a mention read again from the same document keeps its decision,
whatever its quote ([mentions_store.py](../filings/graph/mentions_store.py)).
A mention with no decision is proposed, and the graph reads the accepted
ones only. A rule decides again only what it decided itself: after a
change to its reader, a mention it accepted and no longer reads from its
document (a heading, half of a wrapped name) is rejected by the rule as
`not read`, and accepted again if a later reader reads it again
(`settle_by_rule`); a reader's decision is never changed, and the raw row
stays. `make review-backup` dumps both tables with the prose facts,
and `make review-restore` loads them back.

### The readers

`make graph-propose COMPANY_IDS=<ids>`
([graph_propose.py](../filings/scripts/graph_propose.py)) runs two:

- **The peer group rule**, no model. [peer_groups.py](../filings/documents/peer_groups.py)
  reads each list the proxy's discussion prints after a line that names
  its peer group (a heading, a sentence, or the last sentence of a
  paragraph that ends on a colon, as Moody's prints it), one company per
  cell, item or line, or after a colon in the sentence itself.
  A list printed in a table keeps each cell's place (row and column) and
  ends with its table, so the percentile ranks printed after it are no
  names (Broadcom's), and a line repeated down the table is no page
  furniture (AMD's "Semiconductors"). A legal form set on the line after
  a comma is its name's ("The PNC Financial Services Group," over
  "Inc."), two names joined after a legal form are two ("FactSet Research
  Systems Inc. and MSCI Inc."), a block that ends on the word for the
  peers is a row's label ("Large Peers", "Equivalent-Sized" over
  "Peers", Visa's 2009-2015 tables), and a name may open in lower case
  ("eBay Inc.", "salesforce.com").
  [peers.py](../filings/graph/peers.py) matches the names to entities. Two
  lines of a cell, or a cell and the one below it in its column, are one
  name where the first ends unfinished ("Johnson &"), the second is a
  legal form alone, or the two joined match an entity and the two alone
  do not both match one ("International Business" over "Machines
  Corporation"). A table's rows before its first row that names an
  entity are its headings or its title ("Direct Peers | Related Industry
  Peers", "Retail Industry Survey"), and in a table whose matched names
  all sit in one column, another column that names none and repeats a
  value is each company's attribute (AMD's 2011-2013 GICS
  sub-industries). A list is the peer group where it holds four names or
  more and at least 40% of them match an entity: measured on every stored
  proxy, a list of criteria, percentile ranks or marks matches 27% at
  most, and a peer group of years whose companies were since bought or
  renamed 45% or more. Each name is a `benchmarks_against` mention,
  accepted by the rule as it is written: the proxy prints the list as
  the company's own. Amazon and Tesla print no peer group.
- **The model**, unless `RULES_ONLY=1`, on the business sections and
  risk factors of the company's latest three fiscal years (`YEARS=`;
  `SECTIONS=business` or `SECTIONS=risk_factors` reads one kind)
  ([propose.py](../filings/graph/propose.py)). Code picks the sentences
  that can name a competitor (they say compete, competitor or
  competition, or sit under such a heading) or describe an activity
  (they match the activity's `pattern`), numbers them, and the model
  answers by sentence number: a competitor's name as printed or an
  activity's key, and the segment it is about. The quote is the sentence
  itself. A sentence that opens on an example ("For example", "For
  instance", "Similarly", "In particular", "Specifically", "Likewise"),
  in a paragraph whose earlier sentence names competitors, is a
  candidate too, shown and verified after that sentence ("[7] (after
  “...”) ..."): AMD's fiscal 2025 names Intel and Nvidia only in "For
  example, Intel Corporation (Intel) uses its microprocessor market
  position ..." and "Similarly, Nvidia ...", after "Our competitors
  ...". Over the latest three years of every stored section that adds
  27 sentences; any later sentence of a paragraph that says compete
  would have added 1,114. The checks then hold that a competitor's name
  is printed in its sentence and is neither the company nor one of its
  segments, that an activity is in the catalog and its pattern matches
  the sentence, and that a segment is one the company reports that
  year. A name printed with a parenthesis after it ("Alphabet (Waymo)",
  "Amazon (Zoox)") is the company outside it, and a name may open on a
  small letter where the rest of its first word has a capital ("iFood",
  "eBay"). A risk factor's competitor keeps its segment only where the
  sentence, the one it continues or its heading names it, by one of the
  segment's names or the words of an activity the segment is tagged
  with, else it is the company's (`on_named_segment`,
  `NAMED_SEGMENT_SECTIONS`): Meta's TikTok, Apple and Google had been
  filed on Family of Apps. Measured on the decided mentions, the rule
  kept all 61 accepted risk factor mentions on their segments and moved
  12 of the 13 rejected as `subject` to the company. The business
  sections are laid out by segment, and no reader rejected their
  segment answers; the same rule would have moved 19 accepted ones
  (Costco's "U.S.", Uber's autonomous vehicles), so it reads the risk
  factors alone. The verifier then
  asks one question per competitor (does the sentence say the two
  compete?) and one per activity and segment (does the sentence make it
  the company's own business, what it makes, sells or operates for its
  customers?); an activity it turns down is asked again at the next
  sentence the model gave for it. An activity's words match many a
  sentence about something else: Palantir's "delivery of new features",
  Visa's "embedded finance", the video games and jewelry Walmart stocks,
  Apple's online store, a co-branded card a bank issues. A full stop after
  an initial that follows another ends no sentence ("C.H. Robinson",
  "J.P. Morgan"). The prompts' version is in each mention's method
  (`llm:<model>:3`; 2 added the activity questions, 3 the sentences
that give an example of the one before). A mention's key holds no
version, so a new version keeps the decisions of the mentions it
proposes again. What survives stays
  proposed until a reader decides it. The model is the KPI tier's (`KPI_LLM_*`, reasoning
  off), its answers cached as that tier's are. `DRY_RUN=1` asks nothing
  and writes nothing: it counts the peer group mentions and the model's
  requests with their prompt characters, for an estimate before a run is
  approved. `REPLACE=1` first deletes the company's undecided model
  mentions.

  The risk factors are asked about competitors only, with the same
  prompt as the business section, which names the section it reads
  (`SECTIONS` in [propose.py](../filings/graph/propose.py)), so a
  business prompt is unchanged and its cached answers hold. Activities
  are read from the business section alone: the risk factors describe
  what could go wrong, and an activity named there is as often a
  customer's or a rival's. The risk factors name fewer competitors than
  Item 1 but some Item 1 does not (measured on each company's latest
  10-K or 20-F, 2027-01-02): Meta's TikTok and Apple's and Google's
  integrated products, Netflix's Amazon ("the retail side of Amazon
  competes with us"), AMD's Intel and Nvidia at company level, and
  Visa's Alipay, WeChat Pay and UnionPay beside American Express and
  Discover. Alphabet's, Microsoft's, NVIDIA's, Moody's and SoFi's name
  kinds of competitors only, and Uber's repeat its Item 1 list.

`activities.csv` (`company_id,key,name,parent,description,pattern,naics`)
is the activity taxonomy: 43 activities in a tree (semiconductors, then AI
and data center accelerators, PC and gaming processors, networking
chips ...), each with the pattern its candidate sentences match and the
closest NAICS 2022 code for a standard label (`make overrides-load`,
table `activities`). It holds global rows only, so two companies' lines
are tagged from one list, and it is a draft of our own for the owner to
review.

### In the graph

The `graph` group gains two stages and reads the mentions, the
identifiers and the three CSVs:

- `graph_mentions` ([mentions.py](../filings/graph/mentions.py)): each
  accepted mention of the company with the entity or activity it names,
  the rule that resolved it (`alias`, `ticker`, `name`, `activity`), the
  name its node shows, and the onboarded company it is, if any. A name no
  rule resolves keeps an empty entity.
- `graph_nodes` gains a node for each entity (kind `entity`) and activity
  (kind `activity`) the mentions name, over the fiscal years they name
  it, with `ref` holding the entity or activity key. An onboarded
  company has no entity node: an edge to it points at its own company
  node, which its own graph holds.
- `graph_edges` gains one edge per subject, predicate and object, over
  the fiscal years of its documents, with a basis such as "named as a
  competitor in 3 documents, FY2024-FY2026". A mention that resolves to
  `none` or to the company itself is no edge.
- `graph_edge_evidence`: each mention behind each edge, with its URL,
  type, day, fiscal year, quote and method.

`GET /graph/?ticker=` now serves each edge with its evidence (the quote,
and a `source_link` that scrolls to it), and the nodes of other companies
its edges name; `incoming=true` adds the edges other companies' graphs
point at the company, with their subjects.

### Review

`/admin/graph-review` ([graph_review.py](../api/graph_review.py)):

- `GET /admin/graph-review/?ticker=&status=&predicate=`: the company's
  mentions with their status (`proposed`, `accepted`, `rejected` or
  `all`), each with its quote, URL, `source_link` and decision;
- `POST /admin/graph-review/decide?ticker=` with `{ids, status, reason}`:
  accept, reject (with a reason of the list above) or reopen them
  (`proposed`), one company's mentions only;
- `POST /admin/graph-review/apply?ticker=`: rebuild the company's graph,
  so the edges follow the decisions.

A reader's decision replaces the rule's. The review page in stonks-ui is
phase 7's.

### Golden set

[filings/graph/golden/](../filings/graph/golden/) holds documents
labelled by hand from the document alone ([evaluation.py](../filings/graph/evaluation.py)):
`documents.csv` lists each with its set, split and the predicates it is
scored on, and `mentions.csv` every mention it states for them, a row
`optional` where either answer is right (a company-level copy of a
segment's activity, an activity's parent). A found mention is right where
a golden row of its document has the same predicate, subject and object,
a name compared by its key. Every error is named by the layer that fixes
it: `not stored` (documents-ingest), `not shown` (no candidate sentence or
peer list held it), `missed`, `wrong segment` and `not golden` (the
prompt, the checks, or the label).

| Set | Split | Documents | Rows |
| --- | --- | --- | --- |
| `peer-groups` | dev | the latest proxies of Apple, Alphabet, Amazon, Microsoft, Tesla, Netflix, NVIDIA, Mastercard, Walmart and Moody's | the names of each peer group (Amazon's and Tesla's none) |
| `peer-groups` | test | Uber, Meta, AMD, Visa, S&P Global, Broadcom, Costco, Palantir, SoFi | the same (Uber's none) |
| `business-2025` | dev | the fiscal 2025 10-Ks of NVIDIA, Netflix, Moody's and Mastercard | competitors and activities |
| `business-2025` | test | AMD, Costco and Uber | competitors by segment and activities |
| `risk-factors` | dev | the latest 10-K risk factors of Alphabet, Microsoft, Netflix, NVIDIA and Moody's | competitors (Netflix's Amazon; the others none) |
| `risk-factors` | test | Uber, Meta, AMD, Visa and SoFi | competitors, a segment where the sentence names one (SoFi's none) |
| `risk-factors-2` | dev | Apple's fiscal 2026, Uber's, Meta's and AMD's FY2024 and ASML's FY2016 risk factors | competitors (Apple's platforms all optional) |
| `risk-factors-2` | test | Microsoft's fiscal 2025, Netflix's FY2024, Visa's fiscal 2025, Mastercard's and Palantir's FY2025 | competitors (Microsoft's, Mastercard's and Palantir's none) |

No company is in both splits of a set. `make graph-eval SPLIT=dev`
scores a split; `RULES_ONLY=1` scores the proxies alone and asks the
model nothing; `OUT=run.json` and `BASE=earlier.json` list what a change
fixed and broke. Nothing is written to the database.

### Measured

Stored on rag_db (2027-01-01): 414 business sections at the 21
companies, and 265 proxies at the 19 that file one (TSMC and ASML do
not). `make documents-ingest SOURCES=proxy` asks EDGAR again each run for
Walmart's one 10-K before its XBRL filings whose document answers 404.

The peer group rule, first on the 19 golden proxies as cut before they
were stored: 258 names right, 5 wrong and 10 missed (dev all right; on
test, Meta's list of 15 stopped after 5, and Visa's table read 5 of its
column headings as names). Those errors and the others found by reading
every stored proxy again were then fixed (the table rules, the labels,
the joins across rows, the 40% share, the resolver's dated names and
legal keys above), and the rule now reads the golden proxies without an
error: dev 132 names right, test 136, none wrong or missed. The test
split is no longer unseen for the rule, since the fixes came from
reading all stored proxies, the test documents' among them; an unseen
measure needs proxies labelled afresh, of companies not yet onboarded.

On all 265 stored proxies the rule accepts 3,522 mentions from 178
proxies of 17 companies, and rejected 91 it had accepted under the first
reader as `not read` (headings, fragments, percentile ranks, "Became a
private company in February 2019."). Of the 3,522, 2,935 resolve to an
entity (2,783 by name, 152 by ticker; 548 are onboarded companies), which
gives 581 `benchmarks_against` edges. 587 mentions of 198 names resolve
to none, which `23` lists: mostly companies since bought or delisted
(Yahoo!, EMC, Discover, Time Warner, VMware, LinkedIn), names EDGAR
conforms inverted ("SCHWAB CHARLES CORP", "PRICE T ROWE GROUP INC"),
short names ("Disney", "Wal-Mart", "JP Morgan Chase"), and Exxon Mobil,
whose listed issuer is now its holding company. Each needs an alias or a
pinned entity.

The rule reads no list from 61 proxies of companies that print one:
a list run into a sentence with no colon (Netflix's 2009-2018,
"…Century Fox, Twitter, Viacom, Walt Disney and Workday"; AMD's
2014-2022), and peers drawn in a chart alone (Apple's 2022 and 2023
primary peers). Microsoft's FY2026 10-K names no competitor, and ASML's
20-F gives no business section.

The model (DeepSeek V4.1 Flash, reasoning off), on the golden business
sections, the activities verified:

| Split | Competitors right / wrong / missed | Precision, recall | Activities right / wrong / missed | Precision, recall |
| --- | --- | --- | --- | --- |
| dev (4) | 23 / 0 / 1 | 100%, 95.8% | 7 / 7 / 0 | 50.0%, 100% |
| test (3) | 37 / 2 / 4 | 94.9%, 90.2% | 8 / 6 / 0 | 57.1%, 100% |

Without the activity question dev's activities were 6 right and 15 wrong
(28.6%), 13 of the wrong at Mastercard. The test split was scored once,
after the change, and is still unseen. Its errors are mostly the segment:
AMD's 2025 10-K splits Client and Gaming, which its earlier filings
reported as one, and Uber's autonomous vehicle developers, labelled under
the company, were put under Mobility ("Alphabet (Waymo)", parenthetical
included). The dev activities still wrong are mostly Mastercard's smaller
lines (open banking, cybersecurity ratings, its 2025 Commerce Media
network), left as labelled.

On the 21 companies' latest three business sections (2027-01-01), 622
requests, then 606 with the activity questions, $0.10 in all, no
reasoning tokens: 361 competitor mentions (188 pairs, at 9 companies)
and 576 activity mentions (250 pairs, at 21). Twelve companies give no competitor, each checked in its
latest section: its Item 1 names kinds of competitors only (Apple,
Alphabet, Amazon, Tesla, Meta, Moody's, Palantir, SoFi; TSMC's "other
foundry service providers"; ASML's FY2016 20-F, the factors it competes on), holds no competition section (Netflix's),
or refers elsewhere: Alphabet to its risk factors, S&P Global to its
MD&A's segment review. Those are
the sources to read next for `competes_with`; the risk factors are
read from phase 3 (Documents and The readers, above). ASML's latest business section is its FY2016
20-F's, since its integrated annual reports print no Item 4 heading, and
TSMC's stored section opens inside Item 3, at the risk factor that
refers to Item 4.

All 937 were decided by a reader through `/admin/graph-review` on
2027-01-01, each against its sentence and the activity's description:

- All 361 competitor mentions were accepted. Each is a name the
  10-K's own competition sentence lists, filed under the segment that
  sentence names. On rag_db they give 106 `competes_with` edges at 8
  companies. 139 accepted mentions (71 names) resolve to no entity, and
  `23` lists them. Some are counterparties with no CIK (OpenAI,
  Anthropic, Databricks, Bolt, Deliveroo, JCB, UnionPay), some were
  bought or taken private (Splunk, New Relic, Discover, Microsemi), and
  some are short forms of a listed issuer's name. Walmart's "Costco" is
  short for "COSTCO WHOLESALE CORP", and Costco's "Target" is also
  Target Group's and Target Hospitality's name. Each needs an alias.
  Costco's "Sam's Club" is a segment of Walmart, which the resolver does
  not read yet.
- 421 of the 576 activity mentions were accepted (73%) and 155
  rejected: 149 as `another activity`, 3 as `subject`, 3 as `other`.
  They give 176 `engaged_in` edges at all 21 companies. The rejections
  fall into a few kinds:
  - a chip tagged as the product it goes into: AMD's and NVIDIA's PC
    and console processors as personal computers and consoles,
    Broadcom's connectivity chips as phones and wearables;
  - a channel for the company's own goods tagged as a business of its
    own: Apple's and Microsoft's online stores as online retail, and
    Walmart's pickup and delivery as `delivery`, whose businesses
    deliver for other merchants;
  - what a company uses and does not sell: Google's TPUs and Azure
    Maia as accelerators, Tesla's inference chips, AI used in its own
    products, and free software that enables a company's chips (CUDA,
    ROCm, drivers);
  - the payment networks' and the financial data companies' products,
    read as the activities their words match: ACH and open banking as
    digital banking, gateways as online retail, tools for lenders as
    lending, Capital IQ and Moody's Analytics as data and AI platforms.
    Visa kept 3 of 19 and Mastercard 6 of 20.

  Some lines fit no activity in the catalog: S&P Global's Mobility
  (automotive data), Broadcom's Fibre Channel switches (networking
  equipment), and the card networks' security and fraud products.
  Mastercard has no `payment_networks` tag: the one sentence the model
  gave for it describes ACH. These are the next round of the activity
  questions and the catalog, measured on the golden set.

The risk factors were stored and read on 2027-01-02. `make
documents-ingest SOURCES=mdna` stored 372 sections from the annual
reports already stored, one download each; the reports with none are
the 10-Ks for fiscal years before 2006, when Item 1A was first required,
Broadcom's FY2012 10-K and ASML's integrated reports from FY2017. A full
refresh before and after compared equal in all 30 tables and the
diagnostics. The model read the latest three years of each company's
risk factors: 67 requests and the verifier's, 150 in all, $0.01, no
reasoning tokens. It proposed 127 competitor mentions (58 pairs) at 7
companies. Besides Uber's lists, which repeat its Item 1, they give names
no business section gave: ASML's Nikon, Canon and KLA-Tencor (its FY2014
to FY2016 20-Fs), Meta's TikTok, Apple and Google, Netflix's Amazon,
Visa's Alipay, WeChat Pay and UnionPay, AMD's Intel and Nvidia in
fiscal 2023 and 2024, and Uber's autonomous vehicle developers of 2023
and 2024 (Cruise, Motional, Nuro, Avride, Aptiv). Apple's are the
platforms it competes with for developers (Windows, Xbox, PlayStation,
Nintendo), products rather than companies but for Nintendo.

| Split | Right | Wrong | Missed | Precision | Recall |
| --- | --- | --- | --- | --- | --- |
| dev (5 documents) | 1 | 0 | 0 | 100% | 100% |
| test (5 documents, not tuned on) | 23 | 5 | 7 | 82.1% | 76.7% |

The test errors name three fixes, each to be measured on new dev
documents, since the test documents have now been read:

- Meta's three competitors were filed under Family of Apps, though the
  sentence names no segment (6 of the errors). The checks hold that a
  segment is one the company reports, not that the sentence names it,
  as the KPI tier's `segment_unnamed` does.
- Uber's "Alphabet (Waymo)" and "Amazon (Zoox)" were kept as printed.
  The resolver reads the outer name, so the edge is right, but the
  mention is not the golden one.
- AMD's fiscal 2025 names Intel and Nvidia in sentences that do not say
  compete themselves ("For example, Intel Corporation (Intel) uses its
  microprocessor market position to price its products aggressively"),
  after one that does, so no candidate sentence held them. A risk
  factor's heading is a sentence in bold, which `heading_before` does
  not read as a competition heading.

All three were fixed on 2027-01-02 (the reader's rules above), with
a fourth the new dev documents showed: Uber's FY2024 "iFood" failed the
capital check. They were measured on a new set, `risk-factors-2`,
labelled from the documents before the fixed reader ran on them:

| Set | Split | Before | After |
| --- | --- | --- | --- |
| `risk-factors-2` | dev (5 documents) | 32 right, 3 wrong, 4 missed (91.4%, 88.9%) | 36, 0, 0 (100%, 100%) |
| `risk-factors-2` | test (5, scored once, after) | | 5, 0, 1 (100%, 83.3%) |
| `risk-factors` | test (seen) | 23, 5, 7 (82.1%, 76.7%) | 30, 0, 0 (100%, 100%) |
| `business-2025` | test | 45, 8, 4 | 45, 6, 4: Uber's "Alphabet (Waymo)" and "Amazon (Zoox)" under Mobility, wrong before, now Alphabet and Amazon |

The other sets (`risk-factors` dev, `business-2025` dev, `peer-groups`)
scored as before, and no right answer was lost. The test's one miss is
Visa's UnionPay, named in "regulatory barriers shield UnionPay from
competition in China", which the model did not give. A fix known and
left: AMD's FY2024 risk factor titled "Nvidia's dominance ... compete"
is no candidate, since its only capital is its first word and
`heading_before` reads it as no heading. The runs cost under a cent.
The mentions on rag_db are as the reader of before proposed them; a
new `graph-propose` of the risk factors would propose Meta's
competitors at company level, AMD's fiscal 2025 Intel and Nvidia and
Uber's iFood, as new mentions for review.

All 127 were decided by a reader through `/admin/graph-review` on
2027-01-02, each against its sentence. 114 were accepted and 13
rejected as `subject`, each filed under a segment its sentence does not
name: Meta's nine under Family of Apps, and four of AMD's fiscal 2023
under Client and Gaming, Data Center and Xilinx. The sentence said the
market ("the PC market", "the AI market", FPGAs), not the segment.
Apple's Windows, Xbox, PlayStation and Nintendo were accepted: the
sentence names each as a competitor's platform ("compared to
competitors' platforms, such as ... Windows for personal computers"),
and the linker, not the reader, says whose it is. The accepted mentions
give 10 new `competes_with` edges, each with the risk factors as its
only evidence: Uber to Alphabet, Amazon, Apple, Aptiv and Tesla (the
autonomous vehicle developers, at company level), Netflix to Amazon, AMD
to Intel and Nvidia at company level, and ASML to Canon and KLA. The
rest add evidence to edges the business sections already gave. 21
accepted names resolve to no entity yet, for the linker: Apple's four
platforms, Uber's Waymo, Zoox, Cruise Automation, Motional, Avride,
Nuro, Gopuff, Instacart, Rappi, NEXT Trucking, Total Quality Logistics,
Coyote and Bolt, Visa's Alipay, WeChat Pay and UnionPay, and ASML's
Nikon. Meta's competitors come back at company level once the checks
require a segment its sentence names.
The same run's peer group rule, which every `graph-propose` runs, read
four more names of Mastercard's 2009 peer table (Affiliated Computer
Services, Convergys, Kellogg, Shell Oil), since the linker's aliases now
match more of its rows; it rejected none it had read. Both shuffled
refreshes gave the same graph, and `23` lists 41 accepted names that no
entity holds (25 before) and no mention or link awaiting review.

The linker then ran on those names on 2027-01-02 (13 requests, under a
cent; the 16 no candidate held were not asked). The rule accepted
Mastercard's three 2009 peers: Affiliated Computer Services, Kellogg
(now Kellanova, the same filer) and Shell Oil Co. A reader decided the
other 10. Nintendo (Nintendo Co., Ltd., not its ADR program), Avride
(AVRide B.V.), Motional (Motional AD LLC) and Nikon (Nikon Corporation)
were accepted as the model chose, and Windows as Microsoft's Windows
line. Xbox was given Microsoft's Xbox line and WeChat Pay Tencent, whose
LEI `entities.csv` pins, where the model had chosen none and Tenpay
Global Europe B.V. Uber's Waymo was given Alphabet, since GLEIF holds no
Waymo LLC. Nuro and Alipay were rejected as another entity: GLEIF holds
neither Nuro, Inc. nor Ant Group's Chinese company. Exported as 8
aliases and 3 `entities.csv` rows, loaded and refreshed, the graph
gained 7 nodes and 9 edges (2,981 to 2,988 and 3,281 to 3,290): Apple
to Nintendo and to Microsoft's Windows and Xbox lines, Uber to Avride
and Motional, Visa to Tencent, Mastercard to Affiliated Computer
Services and Shell Oil, and ASML to Nikon. Uber's edge to Alphabet now
starts in FY2023 and Mastercard's to Kellogg in FY2009. `23` lists 30
accepted names no entity holds: the 21 no candidate held (Apple's
PlayStation, Uber's Zoox and Cruise Automation beside the 18 of before)
and 9 rejected.

## 10. Entity linking

Phase 3's first step, built on 2027-01-01. Detecting a counterparty's
name is done: the peer group rule reads it from the proxy's list and the
model from the sentence. What failed was linking it to one entity: 298
names the accepted mentions print matched none after phase 2, of the
six kinds (no SEC number, bought or renamed, a short or
spaced form, a parent with its subsidiary in parentheses, another
company's segment, a name several filers share). A general recognizer
links to Wikipedia or Wikidata, which the sources rule out, knows no CIK
and gives no result a refresh can reproduce. So the linker proposes, a
rule or a reader decides, and the resolver reads only the CSV rows the
decisions become.

### The resolver

[resolve.py](../filings/graph/resolve.py) gains three rules on filed
data, after those of section 9:

- keys compared with their spaces left out ("Service Now" is
  ServiceNow, "UI Path" UiPath);
- a name followed by another in parentheses is the outer name
  ("Alphabet (Waymo)" is Alphabet), unless the parentheses hold a
  ticker;
- an alias may name a line of an onboarded company (the `member` column
  of `entity-aliases.csv`, on a `cik:` entity), and the mention's edge
  then points at that company's node for the line: Costco's "Sam's
  Club" is Walmart's segment, which a segment comp reads.

Built otherwise than designed: a name that opens one entity's key, and
EDGAR's full list of filer names, are candidates for the model, not
matches. Alone they would have made "Tencent" Tencent Music, the only
Tencent that files, and "Discover" a Sears card trust. The three rules
resolve 15 more names (35 mention-years) on rag_db and unresolve none.

### Candidates

For each name still unmatched, at its latest mention, `candidates` in
[link.py](../filings/graph/link.py) gathers, in order:

1. the entities of the company's resolver index, and the filers of
   EDGAR's full list of names (`cik-lookup-data.txt`, every name each
   CIK filed under, [sec_names.py](../filings/entities/sec_names.py),
   kept a week in the document store), whose legal key, key or key
   without spaces is the name's, and beside them those whose legal key is
   the name's with one word moved to the front, as EDGAR files a company
   named after a person ("SCHWAB CHARLES CORP", "PRICE T ROWE GROUP
   INC"). In the run below these were read only where nothing else
   matched, and the funds filed under the printed words kept Schwab and
   T. Rowe Price out of their own candidates;
2. where the index holds none of the name's own keys, its entities
   whose key ends in the name, two words at most before it ("Disney" is
   Walt Disney Co);
3. where nothing matched exactly, the filers whose key the name opens,
   up to 30 looked up ("Capital One" opens CAPITAL ONE FINANCIAL CORP),
   and the name without a possessive ("Tiffany's");
4. the onboarded companies' lines of the name (`graph_names`);
5. GLEIF's search: always for a competitor, whose private rivals share
   names with filers (Uber's "Bolt" is no BOLT INC), else only where
   nothing matched exactly. Funds are left out, and records that share
   no word with the name but a legal form (a search for "Qorvo, Inc."
   also returns "TAXHAWK, INC"), and those whose legal key is an SEC
   candidate's. A record whose legal name is a filer's is that filer,
   so its LEI never makes a second node of a company the SEC numbers
   (GLEIF's "WARNER BROS. DISCOVERY, INC." for Apple's "Bros.
   Discovery").

A filer is a candidate where its submissions file gives a SIC code, or
none and the entity type `operating` (Altaba, Yahoo! renamed); blank
checks (6770) and asset-backed trusts (6189) never are. Each shows its
number, SIC code, state and former names with their years. A filer found
by a name its submissions date to other years than the mention's, a year
either side allowed, is marked so: Fidelity Southern filed as Fidelity
National Corp. until 2003, and Visa's 2009 "Fidelity National" is FIS.
At most 8 filers and 6 GLEIF records are shown. The mentioning company's
own entities are never its counterparty. A name whose lookups failed is
not asked about, so no proposal rests on part of its candidates.

### Proposals and decisions

The model is shown the mention's sentence, the mentioning company, the
fiscal year and the numbered candidates, and answers a number, or 0
where none is the company meant (a namesake, another company of its
group, a fund named after it; a parent is not its subsidiary), and
whether the printed name is a company at all (a heading or a part of
another name is not: Apple's peer table breaks "Warner" and "Bros.
Discovery" over two lines). It never names an entity the candidates do
not hold. Each answer is a proposal in `raw.entity_link_proposals`,
append-only, keyed by the company, the name, the entity and the line,
with the sentence, the candidates as shown and the method
(`llm:<model>:<prompt version>`).

`review.entity_link_decisions` holds each proposal's accept or reject.
The rule `rule:one-candidate` accepts where there was one candidate, the
model chose it, it is a filer or an entity the index holds, and it held
the name that year; a choice among several, a line, a GLEIF record and a
none wait for a reader. `GET /admin/graph-review/links?ticker=` lists
them, and `POST /admin/graph-review/links/decide` records a reader's
accept or reject with a reason (`another entity`, `not a company`,
`other`); a rule never overrides a reader. Where the model chose wrongly
and the right entity is known, `POST /admin/graph-review/links/choose`
records the reader's own choice: a candidate the model passed over, a
line, a `cik:` or `lei:` entity outside the candidates (with the name it
goes by), or `none`. It writes a proposal of method `reader`, the
candidates shown plus the reader's, accepts it, rejects the model's
("another entity", or "not a company" for none) and every other accepted
link of the name in that company, so a name has one link.

`make graph-links-export` writes each accepted link as a row: an alias
in `entity-aliases.csv`, every company's where the name had one
candidate and names a company, the mentioning company's where it had
several, is a line or is no company (so Apple's "Warner" stops being
listed as unmatched); or, for an entity with no SEC number, an
`entities.csv` row with its LEI, named as printed, which resolves the
name with no alias. Another name for an LEI already pinned is an alias
to its key (Visa's "WeChat Pay" to Tencent). Its note names the
decision and the sentence. A row the files already hold is kept as it
is, and so is a name its pinned entity bears, so a second export adds
nothing: before that rule the export after the risk factors' review
added 22 aliases repeating the names of the entity rows the first one
had written, which were dropped. Then
`make overrides-load` and `make refresh` put the links in the graph. A
load of some companies checks their aliases' entities against the global
`entities.csv`, read as lookup data as the KPI catalog is for their
mappings, since that file holds global rows alone.

```bash
make graph-link COMPANY_IDS=1,2 DRY_RUN=1   # the names, their candidates and the prompt's size; no request
make graph-link COMPANY_IDS=1,2             # ask, store the proposals, the rule decides what it may
make graph-eval LINKS=1                     # the golden links: accuracy and the rule's accepts
make graph-links-export COMPANY_IDS=1,2     # accepted links into the CSVs
```

`REPLACE=1` deletes the company's undecided proposals first; a name
already asked is not asked again. `NO_GLEIF=1` leaves GLEIF out.

### Golden set and measured candidates

`golden/links.csv` labels every one of the 298 names unmatched on
2027-01-01 from filed data: the entity each is (`cik:`, `lei:`, an
`entities.csv` key for an entity no candidate source holds, or `none`),
split by company, 174 names of 10 companies in dev and 124 of 9 in
test. Where two entities are right, both are listed (OpenAI Group PBC
and OpenAI Global; a company's number and its LEI).

Before any model run, the right entity is among the candidates for 253
of the 287 names that are an entity. Of the 34 others: 13 are private
companies no filer and no GLEIF record carries under the printed name
(Uber's Bolt, Ola, Glovo, Rappi, Gopuff, Coyote, Total Quality
Logistics, NEXT Trucking and Deliveroo; JCB, UnionPay, Huawei,
Amlogic), 7 are misprinted (Booking, Procter & Gamble, Walgreens,
NASDAQ "QMX", "El DuPont", Cognizant "Tech"), 3 need a number the
candidates miss (FIS for "Fidelity National", H.J. Heinz, whose EDGAR
name joins no initials, Samsung Electronics), and the rest are
fragments or brands whose company the candidates lack (Kleenex, MTV
Networks, "Morgan Chase"). A reader gives those an `entities.csv` row or
an alias. The questions hold about 73,000 tokens of prompt for 283
names.

Measured on rag_db on 2027-01-01, DeepSeek V4.1 Flash without
reasoning: `make graph-link` for all 21 companies asked about 280 names
(78,000 prompt tokens, 5,000 written, $0.01), stored 280 proposals, and
the rule accepted 132 of them; 148 waited for a reader. `make graph-eval
LINKS=1` read the same answers from the cache, and read them again after
the surname-first candidates were read beside the others (eight new
requests). The eval looks names up in filed data alone (`name_index(...,
curated=False)`), as when the golden set was labelled, so the links the
review exported do not answer its questions:

| Split | Right | Accuracy | No right candidate | Right where one was shown | Rule accepts, right / wrong |
| --- | --- | --- | --- | --- | --- |
| dev (10 companies) | 154 of 174 | 88.5% | 14 | 154 of 160 | 84 / 0 |
| test (9 companies) | 104 of 124 | 83.9% | 19 | 104 of 105 | 56 / 0 |

The first reading was 154 and 83 / 0 on dev, 103 of 124 (20 with no
right candidate) and 49 / 0 on test.

Where the right entity was shown, the model chose wrongly seven times,
all waiting for a reader: three fragments of Microsoft's peer table
given a company ("Foods", "JP", "United"), Apple's "DIRECTV" given the
DIRECTV Group of before 2009 and Mastercard's "Marshall & Ilsley" the
M&I of before the 2007 Metavante split, and EMC (Apple's 2017 peer) and
"X (fka Twitter)" (SoFi's) left with none. Where none was shown it
mostly chose none, but gave Uber's Bolt, Glovo and Deliveroo a GLEIF
namesake or subsidiary (Bolt Studios OÜ, TCA Glovo SL, Deliveroo
Limited), which a reader rejects. No GLEIF choice is the rule's.

The review of the 148, on 2027-01-01: 114 accepted as the model chose,
27 given the right entity (`links/choose`): the fragments "Foods", "JP"
and "United" none; Apple's "DIRECTV" the DIRECTV of after 2009 and
Mastercard's "Marshall & Ilsley" the M&I of after the Metavante split;
Visa's "Fidelity National" FIS; Schwab and T. Rowe Price, in eight
names at four companies, their own filers; names the model left with
none though their filer was shown (EMC, BMC, EDS, Samsung Electronics,
H.J. Heinz, Nasdaq, Versa Networks, X); and DHL, Glovo, Ola and Huawei
their LEIs from a GLEIF search. 7 were rejected with no right entity to
give: JCB (Visa's and Mastercard's), UnionPay and China UnionPay, Bolt,
Coyote Logistics (no GLEIF record under those names), and Broadcom's
Sumitomo Corporation, whose only SEC number is its ADR program's
(SUMITOMO CORP/ADR) and whose own LEI the search did not return.
`make graph-links-export` wrote the 273
accepted links as 103 global aliases, 112 of 15 companies, and 24
`entities.csv` rows (OpenAI, Databricks, Huawei, Tencent, Deliveroo,
Glovo, Ola, DHL, Wesfarmers, Renesas and others); 34 names the files
already held. Loaded and refreshed, the graph gained 200 nodes and 208
edges (2,778 to 2,978 and 3,063 to 3,271), the same under two shuffled
refreshes, and the accepted mentions whose name is no entity fell from
298 names to 25: the 7 rejected, and 18 no candidate held (misprints
such as "Bookings Holdings", "The Proctor & Gamble Company" and
"Walgreen Boots Alliance", Uber's private rivals Gopuff, Rappi, Total
Quality Logistics and NEXT Trucking, brands such as Kleenex and MTV
Networks, and fragments such as "SAP and S&P Global"), each for a hand
row in `entity-aliases.csv` or `entities.csv`. Walmart and Costco are
now each other's proxy peer, Costco's U.S. business names Walmart and
Walmart's Sam's Club segment, and Walmart's Sam's Club names Costco.
Exxon Mobil, in Apple's and Walmart's peer tables, resolves to
ExxonMobil Holdings Corp, the holding company the SEC's list of listed
issuers now names, not the Exxon Mobil Corp that filed in those years; a
dated alias would settle it.

## 11. Phases

Each phase is one PR from a worktree branch, and ends with its docs, its
tests and its diagnostic clean or explained for all 21 companies. Every
other pipeline's snapshot stays equal.

1. **Design doc and skeleton** (built). This document; migration `0014`;
   the registrants; the `graph` group with its nodes, names and
   structural edges from the published frames; `GET /graph/`; `23`. No
   model.
2. **Comp evidence sources** (built, section 9). 10-K Item 1 and 20-F
   Item 4 stored as `business` documents, and the proxy's compensation
   discussion as `proxy`; the peer group rule; `make graph-propose` for
   `competes_with`, `benchmarks_against` and activity tags (code picks the
   candidate sentences, the model answers by sentence number, then the
   checks and the verifier run, as for the KPIs); the counterparties'
   identifiers, `entities.csv` and `entity-aliases.csv`; the review API;
   a golden set and `make graph-eval`. Each model run is estimated and
   approved first (a batch of $0.20 or more is asked for). Built
   otherwise than planned: an entity is a key, so there is no
   `core.entities` table; the model reads the latest three fiscal years
   (phase 8 backfills the rest); the review page waits for phase 7's UI;
   the SIC codes of counterparties wait for phase 3, where the comp score
   reads them.
3. **Comp sets (the first slice).** First the entity linker (built,
   section 10): deterministic matches on filed data, then the model
   choosing among the index's, EDGAR's and GLEIF's candidates for the
   names still unmatched, each link accepted by a rule or a reader and
   exported to `entity-aliases.csv` or `entities.csv`, measured on a
   golden set of links before the comp score reads the edges it adds.
   Then the risk factors as a second competitor source (built, section
   9). Then the similarity of business descriptions (section 12, Description
   similarity): each company's words per fiscal year, the score between
   the onboarded companies, and a trial on one fiscal year of every 10-K
   filer's Item 1, reported here before any decision on more years
   (run on fiscal 2025; the universe and history it led to are in
   section 12: each year's large accelerated filers, fiscal 2023 to
   2025 first). Then
   `entity_profiles`, `make comps-build`, `comp_scores`, `comp_sets` and `comp-overrides.csv` (pin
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
   scheduled quarterly). (d) `subsidiary_of`, from Exhibit 21, 8-K Item
   2.01 and the companies' own words ("Zoox (a subsidiary of Amazon)" in
   Uber's risk factors). When it is built, a competitor printed as a
   subsidiary moves onto a node of its own, with a `subsidiary_of` edge
   to its parent, in place of the parent (decided 2027-01-02): today
   Uber's "Waymo" is an alias of Alphabet, limited to Uber, and
   "Alphabet (Waymo)" and "Amazon (Zoox)" resolve to the company outside
   the parentheses, so Uber's edges read Uber to Alphabet and to Amazon,
   and its "Zoox" resolves to nothing and makes no edge. The mentions
   keep the name as printed and the sentence, which is what the move
   reads: the alias becomes an entity row, the parenthesised names are
   read as the subsidiary inside them, and the comp score rolls the
   subsidiary's edges up to the parent. Waymo is also a business of
   Alphabet's Other Bets segment, as Alphabet's 10-K says ("In Other
   Bets, our fully autonomous driving technology company, Waymo, ..."),
   so its node may belong to that segment as well.
7. **UI, skills and AGENTS.md.** In stonks-ui: a comps page, a comp table
   and a flow graph. Two skills: `fix-graph` (the triage of `23` and
   `24`, aliases, pins and vetoes) and `review-relationship-proposals`.
   AGENTS.md gains the later stages and tables, and the guardrails that
   `raw.relationship_mentions` and `raw.holdings` are never edited.
8. **History and scale.** Phases 2 to 6 run on the latest three years
   first; this phase backfills every stored year, and measures the cost
   per company of onboarding the next ones.

Left out of phase 1 on purpose, and since built in phase 2: counterparty
entities and their CSVs, and the evidence table. Still left out: the
amount table (phase 5) and ratios as metric nodes (phase 4).

## 12. Design of the later phases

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
| Entity | a key: `cik:<number>`, or an `entities.csv` key; `company_id` where the entity is onboarded | built in phase 2 (section 9): no table of its own, its names and numbers in `core.entity_identifiers`. An SEC registrant is keyed by its CIK (phase 1's `core.registrants` holds its profile); an entity with no CIK (OpenAI, Foxconn) is pinned in `entities.csv` |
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
Those rows are written by the linker below, not by hand.
Phase 1's `graph_names` and the rules of
[naming.py](../filings/graph/naming.py) resolve names within one
company; aliases resolve them across companies.

### Entity linking

Built: section 10.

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
| `core` | `registrants`, `registrant_names` (phase 1); `entity_identifiers` (phase 2; phase 3 adds the source `sec_names`) |
| `raw` | `relationship_mentions` (phase 2; append-only, keyed by a `mention_key` built as `fact_key` is), `entity_link_proposals` (phase 3; append-only), `holdings` (13F rows of tracked issuers), `ownership_reports` (13D/G, Forms 3/4/5 and the proxy table's rows) |
| `docs` | new `source_documents` types: `business` and `proxy` (phase 2), `risk_factors` (phase 3), `agreement`, `subsidiaries` |
| `config` | `entities`, `entity_aliases`, `activities` (phase 2), `activity_tags`, `metric_concepts`, `metric_concept_links`, `comp_overrides` (pin or veto a pair, with a reason), `graph_manual_edges` (URL and quote required) |
| `review` | `relationship_decisions` (phase 2; accept or reject by `mention_key`, with a reason and `decided_by`), `entity_link_decisions` (phase 3), both dumped by `make review-backup` |
| `derived` | `graph_nodes`, `graph_names`, `graph_edges` (phase 1); `graph_mentions`, `graph_edge_evidence` (phase 2); `graph_edge_amounts`, `entity_profiles`, `comp_scores`, `comp_sets`, `metric_matches` |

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
  resolve.py                   a name to an entity (identifiers, aliases; phase 3's deterministic matches)
  link.py                      phase 3: the candidates for an unmatched name, the model's question, the rule that accepts
  mentions.py checks.py        candidate sentences and the deterministic checks, as kpis/llm.py and proposals.py
  describe.py                  phase 3: the words of a business section, and the score of two
  comps.py                     the signals and the score
  metrics.py                   concept links to metric_matches
  mentions_store.py            storage layer, as kpis/facts_store.py
filings/entities/              sources layer: submissions.py (phase 1); sec_names.py (phase 3: EDGAR's filer names by CIK)
filings/documents/             sources layer
  business.py                  Item 1 and 20-F Item 4 (mdna.bounds, the headcount section's heading rule)
  agreements.py proxy.py ownership.py holdings.py subsidiaries.py
filings/scripts/               entities.py (phase 1); graph_propose.py graph_eval.py (phase 2); graph_link.py (phase 3, with graph-links-export) description_trial.py (phase 3: one fiscal year of every 10-K filer's Item 1) graph_accept.py comps_build.py holdings.py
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

### Description similarity

Hoberg and Phillips' text-based network industry classification (TNIC;
Journal of Political Economy, 2016) scores every pair of firms, year by
year, by the words of their 10-K business descriptions. A firm is the
set of nouns and proper nouns its Item 1 uses, less the common and the
geographic ones, as a vector of unit length, and a pair's score is the
cosine of the two. TNIC-3 calls a pair related above the threshold that
relates 2.05% of all pairs, the share that have a three-digit SIC code
in common (the data library's readme). A firm's peers are its own list
for the year and are not transitive. The paper's own cutoffs (a word
used by more than a quarter of the firms is common) were not read again
here: its PDF refused the fetch.

The method is adopted; the published file is not:

- it is keyed by Compustat's gvkey, and the library publishes no map to
  a CIK or a ticker (its readme points to WRDS);
- it covers US-listed firms with Compustat and CRSP data, so neither
  TSMC, ASML nor any private counterparty, and it ends in 2023;
- it is a third party's dataset, outside the sources decision, and its
  authors publish no code. The open projects found only download it.

What phase 3 builds, on the `business` documents phase 2 stores:

- **The words.** The `graph` stage writes each company's words per
  fiscal year into `entity_profiles`, from the year's `business`
  document (the largest where a year has two): every word that is no
  function word or place name, with its count.
- **The score.** `make comps-build` scores each pair of companies per
  fiscal year and stores it in `comp_scores` as one signal, its evidence
  the two documents and the words the pair has in common that weigh
  most (Visa and Mastercard: interchange, acquirers, debit). No table
  of its own.
- **The weights.** Binary vectors, as TNIC builds them, and counts
  weighted by rarity (TF-IDF) are both measured on the golden pairs,
  and the one that separates them better is kept.
- **Segments.** TNIC has no segment level, and a company of several
  businesses is described as none of them. The same score on a
  segment's own paragraphs is the segment signal (Segment level,
  below); AWS, Intelligent Cloud and Google Cloud are its known answer.
- **What it is not.** A score, never an edge: it states no
  `competes_with`, and it resolves no name.

Measured on a prototype (2027-01-01), the fiscal 2025 sections of 20
companies (ASML has none that year), 190 pairs, no dictionary of nouns.
The figure is the chance that a true pair outscores another pair (0.5
is chance):

| True pairs | Binary, as TNIC | TF-IDF | Same three-digit SIC |
| --- | --- | --- | --- |
| The 17 where one company names the other a competitor | 0.73 | 0.81 | 0.68 |
| The 48 that are proxy peers only, against every other pair (the named pairs counted as negatives, so low; the trial measures it otherwise, below) | 0.43 | 0.44 | not measured |

- The closest rivals lead: Visa and Mastercard are first of 190, NVIDIA
  and AMD third, Walmart and Costco fifth, AMD and Broadcom sixth.
- It is independent of the proxy's peers, which are peers in size and
  talent (Apple beside Walmart): a signal the graph does not hold yet.
- A company of several businesses scores low with everyone: Amazon and
  Microsoft are 102nd, Amazon and Costco 175th. That is the segment
  score's job.
- At TNIC-3's own cut, the 17 highest pairs (as many as share a
  three-digit SIC), the score holds 5 of the named pairs, 6 with
  TF-IDF, where the SIC code holds 7. The score ranks the whole list
  better and the top no better, because 20 firms are no universe: the
  common-word rule drops little, so SoFi's banking regulation and
  TSMC's section, which starts inside its risk factors, sit near seven
  companies each.

**Segment level.** The same prototype on each business segment's own
paragraphs: those under a heading that is the segment's name, and
elsewhere those naming one segment alone. Geographic segments are left
out (one business in several places), a company without business
segments is one unit, and pairs are scored across companies, 38 units
and 674 pairs.

- The text is there for 29 of the 40 business segments. Amazon's Item 1
  is organised by customer (consumers, sellers, developers) and names
  AWS in three paragraphs; NVIDIA's by market, not by its two segments;
  Palantir's by platform. Those three companies give no segment text,
  nor does Meta's Family of Apps. The segment note, which must describe
  what each segment sells, would be a second source; it is not stored.
- Where the text is there and its words are the business's own, the
  score finds the comp: Moody's Investors Service and S&P Global's
  Ratings are each other's nearest unit; Costco is the nearest to Sam's
  Club, and Walmart U.S. to Costco; NVIDIA is the nearest to AMD's Data
  Center, AMD's Embedded to Broadcom's Semiconductor Solutions.
- Intelligent Cloud and Google Cloud are each other's 10th and 7th: of
  the 67 words they have in common, 64 count as common among 20
  companies ("cloud" is used by 13 of them, "infrastructure" by 15) and
  are dropped. Keeping more common words does not help, since every
  word then weighs alike; the cloud pair cannot be judged before the
  trial gives word counts over all filers.
- A heading's reach needs the document's own heading levels: read from
  plain lines, SoFi's Financial Services ran on through its regulation
  text, 143 paragraphs.

So the trial, before more is built on it. One fiscal year, the latest
complete one (fiscal 2025): the Item 1 of every 10-K filed for it,
listed from EDGAR's form index and read by
[business.py](../filings/documents/business.py)'s rule, one request at
a time under `EDGAR_IDENTITY`. It keeps its bytes in the blob store and
its words in a local file by CIK: no table and no migration until the
owner decides on the results. It reports here:

1. the share of filers whose Item 1 the rule reads, and what the misses
   look like;
2. the onboarded companies' pairs scored with the universe's word
   counts, where the common-word rule and the 2.05% threshold mean what
   the paper means, beside the figures above;
3. candidate proposal: each onboarded company's nearest filers, how
   many of the entities its accepted competitors and proxy peers name
   are among them, and a reader's look at the names that are new;
4. the segment units scored again with the universe's word counts,
   the three cloud segments first;
5. the cost: requests, time, and bytes kept per filer.

The 20-F filers are left out of the trial, so TSMC and ASML are scored
against 10-K filers only. More years, the 20-F filers and any table for
the universe wait for the owner's decision on those results.

**The trial, fiscal 2025 (2027-01-02).** `python -m
filings.scripts.tnic_trial list`, then `fetch`, then `score`
([tnic_trial.py](../filings/scripts/tnic_trial.py), the score in
[similarity.py](../filings/graph/similarity.py)). The universe is every
10-K, not an amendment, whose period ends from June 2025 to May 2026
(Compustat's fiscal 2025), the latest per CIK, as EDGAR's Financial
Statement Data Sets list them (`sub.txt`, 2025q3 to 2026q3), less the
blank checks (SIC 6770, 257 filers) and the filings with no inline
instance: 5,202 filers. Its files are under `~/.edgar/_tnic_trial/fy2025`
(`filers.csv`, `sections.csv`, `words.jsonl`, `runs.jsonl`,
`report.json`), the sections in the blob store; nothing is in the
database.

1. **Coverage.** The rule reads 4,951 of the 5,202 (95.2%), by SIC
   division from 79.7% (mining, 222 filers) to 96.8% (manufacturing,
   1,941), and 99.4% of the 174 with no SIC code. Of 12 of the 251 misses drawn at random, five head the
   section "Items 1 and 2. Business and Properties" (oil and gas
   producers and pipelines: Antero, Ovintiv, Calumet, New Fortress,
   TransMontaigne), three "Item 1. Description of Business" (small
   filers), one "Item 1.Business." with no space, one "Item 1." with its
   title elsewhere (Synchrony), and two a plain heading the rule still
   misses (Arch Capital, Village Super Market). The first two are two
   more heading forms for business.py; none of the 21 companies prints
   them.
2. **Pairs, with the universe's word counts.** 124,539 words count: a
   word is common above 25% of the filers, 1,238 of them. The TNIC-3
   line is 0.252 binary and 0.128 TF-IDF. TSMC and ASML file 20-Fs, so
   19 companies, 171 pairs. The evidence is the accepted mentions of
   fiscal 2023 to 2025, 1,234 of the 4,019 (`EVIDENCE_YEARS`), so a
   proxy's peer group of 2010 is no peer of a 2025 section; and the
   proxy-only peers are measured against the pairs that are neither,
   since the named pairs, which score highest, are no negatives of
   theirs:

   | True pairs | Binary, as TNIC | TF-IDF | Same three-digit SIC |
   | --- | --- | --- | --- |
   | The 22 where one company names the other a competitor | 0.83 (0.73 in the prototype) | 0.86 (0.81) | 0.66 (0.68) |
   | The 39 that are proxy peers only, against the 110 pairs that are neither | 0.57 | 0.64 | 0.51 |

   - Above the TF-IDF line: 8 of the 171 pairs, 6 of them named
     competitors: Visa and Mastercard 0.378, NVIDIA and AMD 0.265,
     Walmart and Costco 0.178, NVIDIA and Broadcom, AMD and Broadcom,
     Microsoft and NVIDIA; and Microsoft and AMD, Mastercard and SoFi.
     Above the binary line, two, both named.
   - TNIC's own word rule, nouns and proper nouns only, measured with
     WordNet 3.0 (a word kept where it has a noun sense, or no sense at
     all, as a brand or a name has none): AUC 0.86 binary and 0.87
     TF-IDF, and fewer named competitors among the nearest filers (38
     of 94 in the nearest 20 against 40). Not adopted: it needs a
     dictionary the pipeline does not have, for no gain at the top.
   - Moody's and S&P Global stay apart: 0.052, S&P Global 238th among
     Moody's neighbours. Of the 356 words they share, 326 are common in
     the universe (credit, issuers, debt, analytics), and of the rest
     few are the business's own (ratings, issuer, opinions,
     creditworthiness). Each section describes four or five businesses;
     their rating segments find each other (4, below).
3. **Candidate proposal.** The named competitors that are 10-K filers
   of the universe, 94 at 12 companies: 23 are among their company's
   nearest 10 filers, 40 among the nearest 20, 54 among the nearest 50,
   40 above the line. The proxy-only peers, 280: 18, 30, 56, and 23.
   So the score proposes competitors far more than peers in pay (43%
   of the named in the nearest 20, 11% of the peers).
   - It misses the conglomerates: Amazon is 308th among Uber's
     neighbours, 399th among Netflix's and 483rd among NVIDIA's, Apple
     313th among Microsoft's. Matching them is the segment score's job.
   - The line is no candidate rule: Apple, Amazon, S&P Global and
     Moody's have no filer above it, SoFi 423, banks whose regulation
     text SoFi's section shares (1,199 of the universe are finance
     filers). A fixed number of nearest filers per company is.
   - A reader's look at each company's nearest 20 less its named
     competitors and peers, 189 names. Comps none of fiscal 2023 to
     2025's accepted mentions names:
     Tesla's Lucid, Rivian, Ford and General Motors; Uber's Lyft,
     DoorDash, Instacart (Maplebear) and Via; Alphabet's Pinterest,
     Reddit, Criteo and The Trade Desk; Meta's Snap, Reddit and
     Pinterest; Netflix's Paramount Skydance, Warner Bros. Discovery,
     Roku and Lionsgate; S&P Global's CME, MSCI, ICE, Morningstar,
     Nasdaq and Tradeweb; Palantir's C3.ai, Elastic, Snowflake, UiPath
     and Salesforce; Walmart's Dollar General, Dollar Tree, BJ's and
     PriceSmart; Costco's BJ's and PriceSmart.
   - Customers and partners as well as rivals: NVIDIA beside CoreWeave
     and Super Micro, Broadcom beside Arista. The score says two firms
     describe one market, not which side of it each is on.
   - Small filers whose short texts share the jargon: Inno Holdings and
     Socket Mobile beside Apple, SharonAI beside NVIDIA, Thunder Power
     beside Tesla. A floor on size would leave them out.
   - Words that are no business's: the names in Item 1's list of
     executive officers (Amazon and Walmart share "daniel"; Amazon and
     Direct Digital "keith" and "smith") and cities ("hsinchu",
     "kaohsiung"), which the place-name list leaves in.
   - TSMC and ASML, their latest stored sections scored against the
     universe's counts: TSMC's (fiscal 2025) nearest are NXP, Atomera,
     Ambiq, SkyWater and Entegris; ASML's (fiscal 2016, its latest)
     Onto Innovation, KLA, Veeco and Entegris.
4. **Segments, with the universe's word counts.** The units of the
   prototype, read from the trial's own fiscal 2025 sections: 36 units,
   602 pairs across companies, TF-IDF.
   - Intelligent Cloud and Google Cloud score 0.038, 102nd of 602, each
     other's 9th and 11th: no better than in the prototype. "cloud" is
     no longer common (1,086 filers, 21.9%), so the common-word rule
     was not what kept them apart; the two texts share generic words
     (workloads, deploying, machine, consumption, custom). AWS still
     has no unit (three paragraphs, 51 words).
   - Moody's Investors Service and S&P Global's Ratings are each
     other's nearest (0.055, 53rd), and Moody's Analytics is the
     nearest to Market Intelligence.
   - Walmart U.S. and Costco are each other's nearest (0.193, 3rd). Sam's
     Club's paragraphs of that year are too few (42 words) to score.
   - Broadcom's Semiconductor Solutions and AMD's Data Center are each
     other's second (9th), and NVIDIA, which has no segment text, is
     the nearest to AMD's Data Center.
   - Every unit scores under the company-level line, a few paragraphs
     being a short text: a segment is judged by its rank among the
     units, not by the line.
5. **Cost.** 5,202 requests, one at a time, in 34 minutes; 18.3 GB
   downloaded and not kept, 809 MB of sections kept (163 KB each), and
   the lists and words in a 113 MB folder. Scoring the universe takes 5 seconds.

So the score earns its place as a signal: it separates named
competitors better than a shared SIC code (0.86 against 0.66), and the
universe's counts lifted it from the prototype's 0.81. It proposes
candidates for the focused companies and not for the conglomerates,
whose match is the segment level's, and there the text is missing for
AWS, NVIDIA's two segments and Meta's Family of Apps, and too generic
for the cloud pair. Before a second year: the two heading forms in
business.py, the executive officers' names left out of the words, and
a floor on size for candidates.

**The universe and history (2027-01-02).** Measured on the trial's
fiscal 2025 words, TF-IDF: the AUC over the 171 pairs of the 19
companies, and where the 94 filers fiscal 2023 to 2025's accepted competitor mentions name
rank among their company's nearest filers. The random sample, the
capture's size, holds the 19 companies and draws the rest from all
filers.

| Candidates | Word counts from | Filers | AUC, named competitors | Named in the nearest 10 / 20 / 50 |
| --- | --- | --- | --- | --- |
| All 10-K filers | all | 4,951 | 0.86 | 23 / 40 / 54 |
| Large accelerated and accelerated | all | 2,615 | 0.86 | 29 / 43 / 58 |
| Large accelerated | all | 1,927 | 0.86 | 31 / 45 / 61 |
| Large accelerated | large accelerated | 1,927 | 0.86 | 31 / 44 / 60 |
| The estimates capture's listings | all | 808 | 0.86 | 31 / 45 / 62 |
| The estimates capture's listings | the listings | 808 | 0.84 | 32 / 46 / 61 |
| A random 808 | the 808 | 808 | 0.86 | 17 / 23 / 30 |

- A filer's status is what its 10-K's cover declares
  (`dei:EntityFilerCategory`, the data sets' `afs`): large accelerated
  is a public float of $700 million or more. Of the fiscal 2025 filers
  with a section, 1,927 are large accelerated, 688 accelerated and 2,336
  neither.
- The size cut is what helps, not the count: small filers' short texts
  share jargon and crowd the nearest lists (Inno Holdings beside Apple),
  and a random sample the capture's size does worse than all filers.
  The large filers' own word counts lose one named competitor in the
  nearest 20, so only their 10-Ks need downloading, 37% of the trial's.
- The status is filed and changes with each year's 10-K, so the
  universe keeps itself, and it keeps comps the capture's listings
  leave out (Morningstar, BJ's, PriceSmart). A company in its first year
  after listing is not yet large accelerated (CoreWeave's fiscal 2025
  10-K declares non-accelerated), so the onboarded companies and the
  capture's 10-K filers join whatever their status.
- 93 of the 94 named competitors are large accelerated filers, so the
  measure favours the large ones; those are the filers comp sets are
  for.

The plan:

1. **The universe of a fiscal year** (Compustat's, June to May): its
   large accelerated 10-K filers, the onboarded companies and the
   estimates capture's 10-K filers, less the blank checks; about 1,950.
2. **Fiscal 2023 to 2025 first**, the three years whose business
   sections and risk factors the competitor reader read, so each year's
   scores sit beside that year's named competitors, and three years
   show whether a pair stays close or met in one year only. Every
   10-K of those years carries an inline instance, the trial's way to
   its primary document. Scaled from the trial by count, not measured:
   about 15 minutes and 7 GB downloaded, not kept, a year, and about
   40 MB of words.
3. **Back a year at a time**: fiscal 2019 to 2022 with the same code,
   then 2009 to 2018 (the data sets begin with 2009's first quarter, as
   the statements do), whose primary documents each company's EDGAR
   submissions file names (`primaryDocument`), one request per company
   for all its years, not one per filing; `make entities-ingest`
   already reads that file. Two phase-ins bound what each year holds:
   - Inline XBRL was required for fiscal periods ending from June 15,
     2019 for large accelerated filers, 2020 for accelerated filers and
     2021 for the others, each from the filer's first 10-Q after that
     day (Apple's fiscal 2019 10-K carries its inline instance). So the
     trial's rule, which leaves out a 10-K with no inline instance,
     would drop a large accelerated filer's year to June, July or
     August 2019 and, for the smaller onboarded and capture filers, any
     10-K filed before their own first inline 10-Q, as late as fiscal
     2021: from fiscal 2019 to 2022 such a 10-K takes its primary
     document from the submissions file too.
   - The data sets list only the filings with XBRL, which was required
     from fiscal periods ending after June 15, 2009 for the filers of a
     public float above $5 billion and from June 15, 2010 for the other
     large accelerated filers, again from each one's first 10-Q after
     that day. So fiscal 2009 holds only the largest filers, fiscal 2010
     not the other large accelerated filers' years to June, July or
     August 2010, and fiscal 2011 is the first year with every large
     accelerated filer: 2009 and 2010 are narrower universes, whose
     common words and TNIC-3 line are not the later years'.
4. **Forward each quarter**: the quarter's data set adds the 10-Ks filed
   since, and a year's scores are rebuilt until the last 10-K of its
   window is filed.
5. **Wider, later**: the 20-F filers (about 1,100 a year) once
   business.py reads ASML's and TSMC's sections, and the accelerated
   filers if small caps need candidates.

Each filing's words are one row, keyed by its accession number, with its
fiscal year, declared status, SIC code, URL and the section's hash in the
blob store, written by the fetch and never edited: a change to the
reader or the word rule reads the stored sections again, not EDGAR. The
scores are derived from them per year and rebuilt in seconds. With the
universe's rule fixed per year, a wider universe recomputes that year's
scores, not its downloads, and the fetch skips a filing already stored,
so each extension is the same run with another year or a wider filter.
Before the first run: the two heading forms in business.py, and the
executive officers' names and the cities left out of the words.

### Comp score

Per pair and level (company or segment), each signal is stored with its
evidence, so the UI can say why two are comparable:

| Signal | Reads |
| --- | --- |
| A named competitor, in either direction; a mutual one counts more | accepted `competes_with` |
| A proxy peer | `benchmarks_against` |
| Shared activities, weighted by their share of revenue | `engaged_in` |
| Shared metric concepts | `instance_of` |
| Business descriptions alike (Description similarity, above) | `entity_profiles`: the words of the `business` documents |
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
    are mutual comps. Walmart and Costco need the linker: Walmart's 10-K
    names "Costco" and Costco's names "Sam's Club", neither matched
    today.
  - The linker's golden links: every link right, and on the names
    unmatched today at least the short forms, the parent names and the
    onboarded segments matched, the shared names ("Target") left to a
    reader.
  - AWS, Intelligent Cloud (Azure) and Google Cloud are segment comps.
  - By description similarity alone, Visa and Mastercard, NVIDIA and
    AMD, and Walmart and Costco are each among the other's three
    nearest onboarded companies.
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

## 13. Assumptions to confirm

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

## 14. Tests and verification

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
