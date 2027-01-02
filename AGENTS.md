# SEC filings data pipeline

How the pipeline ingests 10-K and 10-Q filings for many companies and
normalizes them until `yearly_financials` and `quarterly_financials` are
clean, continuous and comparable: its stages, rules, override files and
diagnostics. The procedures for working on the data (onboarding a company,
reviewing and fixing it) are skills in [.claude/skills/](.claude/skills/),
listed under [Skills](#skills).

For app setup and the API's endpoints, see [README.md](README.md).

## Pipeline at a glance

```mermaid
flowchart TD
    edgar[EDGAR via edgartools] --> loader[SECXBRLFilingsLoader]
    loader --> raw["financial_facts + filings + companies"]
    raw --> p1[facts_overridden]
    p1 --> p2[concept_normalization]
    p2 --> p3[hierarchy_normalization]
    p3 --> p4[dimension_normalization]
    p4 --> p5[facts_normalized]
    p5 --> p5b[dimension_breakdowns]
    raw --> fs[filing_splits]
    fs --> p6[quarterly_financials]
    p5 --> p6
    p5b --> p6
    p5 --> p7[yearly_financials]
    docsrc["EDGAR exhibits, MD&A, company facts, IR sites"] --> docs["source_documents + document_cells"]
    docs -->|"Q4 EPS a 10-K tagged"| p6
    docs --> kpi["KPI group: kpi_facts_normalized, quarterly/yearly_kpis, kpi_guidance"]
    p4 --> pub["published frames: standard_lines, segment_members, member_renames, revenue_breakdowns"]
    p5b --> pub
    p6 --> pub
    p7 --> pub
    pub --> kpi
    prose["kpi_prose_facts + review decisions"] --> kpi
    docs --> splits["splits group: document_splits, stock_splits"]
    fs --> splits
    pricesraw["raw price_bars + price_actions (make prices-ingest)"] --> prices["prices group: price_adjustments, period_prices"]
    raw --> prices
    estraw["raw estimate_snapshots + estimate_actuals + estimate_reports (make estimates-ingest)"] --> estimates["estimates group: consensus_estimates, estimate_surprises, forward_bases"]
    pricesraw --> estimates
    raw --> estimates
    kpi --> estimates
    p6 --> ratios["ratios group: ratio_inputs, period_ratios, valuation_bases"]
    p7 --> ratios
    kpi --> ratios
    splits --> ratios
    prices --> ratios
    estimates --> ratios
    subm["EDGAR submissions files, SEC tickers, GLEIF (make entities-ingest)"] --> registrants["core.registrants + entity_identifiers"]
    registrants --> graph["graph group: graph_mentions, graph_nodes, graph_names, graph_edges, graph_edge_evidence"]
    pub --> graph
    kpi --> graph
    docs -->|"business, risk factors, proxy sections"| mentions["raw.relationship_mentions + review decisions (make graph-propose)"]
    mentions --> graph
    csv["migrations/data/global + companies/&lt;ticker&gt;/*.csv"] --> overrides[config tables]
    overrides --> p1
    overrides --> p2
    overrides --> p3
    overrides --> p4
    overrides --> p5
    overrides --> p5b
    overrides --> fs
    overrides --> p6
    overrides --> p7
    overrides --> kpi
    overrides --> splits
    overrides --> ratios
```

Raw facts are never modified. Every correction is expressed as an override row
and applied by re-running the refresh, so the whole derived state is
reproducible from EDGAR plus the CSVs in `migrations/data/`. The statement
tables read one documents input: the fourth-quarter EPS a 10-K tagged, from
EDGAR's company facts (`make documents-ingest SOURCES=xbrl`), so a database
without those documents derives every Q4 EPS instead, and a restated
year's Q4 EPS loses the check against the next 10-K's tag of the quarter
(it then rests on the share counts alone, or stays as filed). The KPI tables read
the documents as well, and the prose facts a reader or a rule accepted,
which only the database holds: see the `review` schema below. The refresh is the Python package
[filings/refresh/](filings/refresh/); each stage above is one module.

## Setup

```bash
cp env.example .env          # set DATABASE_URL, and EDGAR_IDENTITY (see below)
make install
make docker-up               # or: make db-start
make db-init                 # alembic upgrade head, seeds the override CSVs
```

`EDGAR_IDENTITY` is required. SEC fair-access rules reject unidentified traffic,
and at hundreds of companies you will be throttled or blocked without it:

```bash
EDGAR_IDENTITY="Jane Doe jane@example.com"
```

`make refresh` and the other Python targets read `DATABASE_URL` from the
environment or `.env`, and so does `make diagnose COMPANY_IDS=...`. The
`psql`-based targets (plain `make diagnose`, `make psql`) read it from the
environment and otherwise default to
`postgresql://rag_user:rag_password@localhost:5432/rag_db`.

### Where tables live

One database, `rag_db`, holds both pipelines. Its tables are in a schema per
layer, listed in [filings/pg_schemas.py](filings/pg_schemas.py):

| Schema | Tables | Rule |
| --- | --- | --- |
| `core` | `companies`, `tickers`, `filing_entities`, `filings`, `usd_exchange_rates`, `registrants`, `registrant_names`, `entity_identifiers` | Reference data both pipelines share. `make ingest` downloads the rates for a foreign filer's period ends, and `make prices-ingest` the daily rates of each currency a priced listing needs, from one source per currency ([filings/market/](filings/market/)); `exchange_rates` converts the API's amounts by them, and the ratios a foreign listing's closes. `make ingest` and `make entities-ingest` store each registry number's profile from EDGAR's submissions file: its SIC code, and every name it filed under ([docs/entity-graph.md](docs/entity-graph.md)). `make entities-ingest` also stores every name, ticker and number an entity goes by, from the registrants, the SEC's list of listed issuers and, as reference data only, GLEIF's records of the LEIs `entities.csv` pins |
| `raw` | `financial_facts`, `financial_fact_dimensions`, `kpi_prose_facts`, `relationship_mentions`, `entity_link_proposals`, `price_series`, `price_bars`, `price_actions`, `estimate_series`, `estimate_snapshots`, `estimate_actuals`, `estimate_reports`, `estimate_payloads` | Facts as read from the sources, never edited: XBRL, the figures the model read from prose, the relations a rule or the model read from business sections and proxies (`make graph-propose`), the entity the model chose for a name no rule resolves (`make graph-link`), each priced listing's daily bars as traded with its splits and dividends, written by `make prices-ingest` alone ([docs/market-data.md](docs/market-data.md)), and the analysts' consensus as it stood each day, the provider's and, where its archive has none, other sites' archived pages, written by `make estimates-ingest` alone ([docs/estimates.md](docs/estimates.md)) |
| `docs` | `source_documents`, `document_cells`, `document_split_mentions` | Raw documents, their table cells and the sentences that state a stock split |
| `config` | the override tables, `financial_rewrites`, `kpi_definitions`, `kpi_mappings`, `kpi_manual_facts`, `manual_estimates`, `entities`, `entity_aliases`, `activities` | Replaced from the CSVs under `migrations/data/global/` and `migrations/data/companies/<ticker>/` by `make overrides-load`, whole or one company at a time |
| `derived` | every refresh stage's table, `quarterly_financials`, `yearly_financials`, the KPI tables, `price_adjustments`, `period_prices`, `consensus_estimates`, `estimate_surprises`, `forward_bases`, `ratio_inputs`, `period_ratios`, `graph_mentions`, `graph_nodes`, `graph_names`, `graph_edges`, `graph_edge_evidence` | Rebuilt by `make refresh`; never hand-edited |
| `review` | `kpi_fact_decisions`, `relationship_decisions`, `entity_link_decisions`, `data_issues` | What a person or a rule decided or reported: the accept or reject of each prose fact, each relationship mention and each entity link, and data issues against statements, segments and KPIs. Nothing rebuilds it: `make review-backup DEST=` dumps it with `raw.kpi_prose_facts`, `raw.relationship_mentions` and `raw.entity_link_proposals`, and `make db-reset` does so to `backups/` first; `make review-restore SRC=` loads such a dump back into an empty schema, in one transaction |

`public` keeps `alembic_version` and the extensions. Code and the diagnostics name tables with their schema
(`derived.yearly_financials`); the Python code goes through
`pg_schemas.qualified()` or reflects with `pg_schemas.reflect()`. No search
path is set, so a bare name fails instead of resolving by accident. For ad
hoc work in `psql`, `SET search_path = core, raw, docs, config, derived, review,
public;`. A new table gets its schema in `pg_schemas.py` and `schema=` in
its migration.

### Layers

The code under [filings/](filings/) is in five layers, and
[tests/test_architecture.py](tests/test_architecture.py) holds the imports
between them:

| Layer | Packages | May import |
| --- | --- | --- |
| core | `pg_schemas`, `fiscal_periods`, `company_ids`, `models`, `exchange_rates`, `fx`, `core` (the table registry, database helpers, `CompanyData`, row ids, the fiscal calendar from `filings` rows) | core |
| storage | `db`, the prose-fact store `kpis/facts_store` | core, storage |
| sources | `parsers`, `documents`, `sec_xbrl_filings_loader`, the split library `splits` (all but `splits/stages`), market data `market` (the USD rates `make ingest` stores for a foreign filer's period ends, the daily prices of `market/prices`, and the analyst consensus of `market/estimates`), the registrants' profiles `entities` (EDGAR's submissions file) | core, storage, sources; no cycle among source packages |
| pipelines | statements (`refresh/stages`, `refresh/rules`, `refresh/records`, `refresh/published`), KPIs (`kpis`, with its stages in `kpis/stages`), splits (`splits/stages`), prices (`market/prices/stages`), estimates (`market/estimates/stages`), ratios (`ratios`), the entity graph (`graph`) | core, sources, their own modules, and another pipeline only through its published module |
| composition | the package roots `filings` and `refresh`, `refresh/pipeline`, the CLI (`refresh/__main__`), `refresh/parity`, `scripts`, `api`, `app` | anything; the `kpi_*` scripts reach the statements only through `refresh/published` |

A new module takes the layer of its package, except directly under
`filings/` or `filings/refresh/`, where it has none until `LAYERS` gives it
one: the test fails, so a module is never composition by default. A
crossing the rules refuse fails the test unless `ALLOWED` lists that exact
pair of modules with the change that removes it, and a cycle among source
packages unless `ALLOWED_CYCLES` lists it. An entry nothing matches fails
too, so both lists only shrink.

Each pipeline declares itself in one record, a `Pipeline` of
[core/pipelines.py](filings/core/pipelines.py), in its own package:
`STATEMENTS` in [refresh/stages/](filings/refresh/stages/__init__.py),
`KPIS` in [kpis/stages/](filings/kpis/stages/__init__.py), `SPLITS` in
[splits/stages.py](filings/splits/stages.py), `PRICES` in
[market/prices/stages.py](filings/market/prices/stages.py), `ESTIMATES` in
[market/estimates/stages.py](filings/market/estimates/stages.py), `RATIOS` in
[ratios/stages.py](filings/ratios/stages.py), `GRAPH` in
[graph/stages.py](filings/graph/stages.py). A record lists the
pipeline's stages in order, the config tables they read, what it
publishes to the pipelines after it, whether its failure leaves the
others written, and the pipelines it `follows`: a refresh that selects
any stage of those runs it too, after them, so `STAGES=kpi` runs the KPI
stages and then the ratios. [pipeline.py](filings/refresh/pipeline.py) runs the
records in order and loads only the selected ones' config, so
`STAGES=kpi` loads no statement override. The same test holds what each
stage reads: source tables (`core`, `raw`, and `docs`, which the
statements read only for the tagged Q4 EPS), its own pipeline's earlier
tables, and what an earlier pipeline publishes. A new pipeline is one
more record.

## The loop

This is the operating procedure. Repeat until the stop condition holds.

```bash
# 1. Ingest the companies' full XBRL history (this is the default)
make ingest TICKERS=AAPL,MSFT FORMS=10-K,10-Q

# 2. Normalize (make ingest already refreshes; run this after editing overrides)
make refresh COMPANY_IDS=1,2

# 3. Diagnose the companies you just refreshed: every query, filtered to
#    them, without LIMIT, printing only sections that return rows
make diagnose COMPANY_IDS=1,2              # FILES=14,16 narrows to some files
make chart-audit TICKERS=AAPL,MSFT         # needs the API running

# 4. Fix: edit the company's CSVs in migrations/data/companies/<ticker>/, then
make overrides-check COMPANY_IDS=1,2   # validates, loads in a transaction, lists the change, rolls back
make overrides-load COMPANY_IDS=1,2    # replaces those companies' rows only
make refresh COMPANY_IDS=1,2   # no STAGES=: the KPI tables are rebuilt on the new statements

# 5. Back to step 3
```

Every fix is re-checked after it, for every company it could touch, and a
company is done when its stop condition holds. The stop condition, the
triage of each diagnostic to its fix, and the casebooks of past findings
are in the skills below.

## Skills

Each skill is a `SKILL.md` in [.claude/skills/](.claude/skills/). Claude
Code loads them by name. Any other agent reads the file directly before
starting that kind of task.

| Task | Skill |
| --- | --- |
| Add a company or a batch of tickers, end to end | [onboard-company](.claude/skills/onboard-company/SKILL.md) |
| Something looks wrong, or check a company or all of them; holds the stop condition; ratio inputs and ratios (`21`) | [review-company](.claude/skills/review-company/SKILL.md) |
| Statement lines, labels, tree, signs, Balance Sheet (`01`-`12`) | [fix-statements](.claude/skills/fix-statements/SKILL.md) |
| Segment, product and geographic splits and charts (`13`-`16`, chart-audit) | [fix-segments](.claude/skills/fix-segments/SKILL.md) |
| KPI mapping, gaps, completeness, anchors, manual facts (`17`, `19`) | [fix-kpis](.claude/skills/fix-kpis/SKILL.md) |
| Decide the model's proposed KPI facts, file their issues, fix their causes | [review-kpi-proposals](.claude/skills/review-kpi-proposals/SKILL.md) |
| The model tier's precision and recall (`kpi-eval`) | [improve-kpi-extraction](.claude/skills/improve-kpi-extraction/SKILL.md) |
| Parser and refresh code, when no override can express the fix | [debug-pipeline-code](.claude/skills/debug-pipeline-code/SKILL.md) |
| Analyst estimates past the provider's two years, the long-term growth rate, the provider's fallback (`22`'s due listings) | [source-consensus-estimates](.claude/skills/source-consensus-estimates/SKILL.md) |
| Record what a task taught in the right place | [update-pipeline-skills](.claude/skills/update-pipeline-skills/SKILL.md) |

This file says what the system does; the skills say how to work on it. A
change to a rule goes here, a new symptom and its fix goes in the skill's
casebook (see `update-pipeline-skills`).

### Ingest options

`make ingest` wraps [filings/scripts/ingest.py](filings/scripts/ingest.py):

| Variable | Meaning |
| --- | --- |
| `TICKERS` | Comma-separated, e.g. `AAPL,MSFT` |
| `TICKERS_FILE` | File with one ticker per line; `#` comments allowed |
| `FORMS` | Default `10-K,10-Q` |
| `LIMIT` | Max filings per ticker per form; `0`, the default, loads every available filing |

Company ids that the override CSVs use are pinned in
[migrations/data/company-ids.csv](migrations/data/company-ids.csv). Migration
0002 inserts those companies at those ids, and ingest uses the same file, so a
fresh database lands Apple on 1, Alphabet on 2, Amazon on 3, Microsoft on 4,
Tesla on 5, Uber on 6, Netflix on 7, and NVIDIA on 8. Company 0 stays the
global override owner. Add a row there before writing a company-specific
override for a new ticker. Ingest also attaches an earlier CIK when the
earliest 10-K lists that filer and that filer's own reports stop at or before
this company's first period. Alphabet picks up Google Inc., CIK 1288776, that
way, through the quarter before the October 2015 reorganization.

**Always load a company's complete XBRL history the first time you ingest it.**
That is what the default `LIMIT=0` does, and it is not optional: normalization
infers labels by chaining each period's comparative value back to the previous
period, so a partial history breaks the chains, invents disjoint series, and
produces gaps that look like normalization bugs but are really missing data. Do
not pass a `LIMIT` on a first run.

`LIMIT=N` is only for topping up a company you have already backfilled, and even
then it is rarely worth it. Re-running the default is nearly free: a filing that
is already stored is skipped before its XBRL is downloaded, and skipped filings
do not count against the limit, so a re-run costs one database lookup per filing
and ingests only what is new. Prefer plain `make ingest` for both cases.

A filing whose cover declares a shell company (`dei:EntityShellCompany` true)
is stored with `filings.is_shell` and never read by the refresh: a SPAC files
as a shell until its merger closes, and the operating company then reports
under the SPAC's CIK. SoFi's CIK 1818874 carries Social Capital Hedosophia
V's 10-Q for Q3 2020, its FY2020 10-K and 10-K/A, and its Q1 2021 10-Q, whose
Total Assets of $806 million are the trust account; SoFi's own history starts
with its Q2 2021 10-Q. Diagnostics skip those filings too, and `01` lists
them. A filing stored before the flag existed reads false, so re-ingest a
de-SPAC with `--override` once.

EDGAR only carries XBRL from roughly 2009 onward, so "everything available" means
everything tagged, not the company's entire filing history. Confirm what actually
landed with `sql/diagnostics/01_coverage.sql`, which lists filings per fiscal year
and flags missing 10-K years. The refresh adds the year before the first 10-K,
and the quarters before the first 10-Q where they add up, from those filings'
comparatives (see Prior periods under [Stage reference](#stage-reference)).

The script is sequential with a delay between loads, because edgartools performs
blocking HTTP calls. A failure on one ticker is logged and the run continues; the
summary at the end lists every ticker with its filing and fact counts, and the
process exits non-zero if anything failed. Pass `--override` (via
`python -m filings.scripts.ingest`) to re-download filings already stored, which
is what you need after fixing a parser bug.

After the filings, the ingest stores the profile of each registry number
its companies filed under, from EDGAR's submissions file
(`core.registrants`: the SIC code and every name filed under), and
refreshes the graph of each company whose profile changed. A failed
request is logged and fails nothing. `make entities-ingest` does the same
for companies already ingested, stores the SEC's list of listed issuers
and GLEIF's names of each LEI `entities.csv` pins (what a competitor or a
peer printed by name is matched against), and rebuilds the graph of
every company it covers whether its profile changed or not, so a rebuild
that failed is made by the next run (Entity graph, below).

A filing's fiscal year and quarter come from its cover, and after every load
[fiscal_periods.py](filings/fiscal_periods.py) checks them against the
company's year ends. The year ends are the period ends of its annual reports.
A quarter follows from how far the period end sits before the next year end.
The year follows from that year end and the company's convention, which is the
offset most of its covers use: the year a fiscal year ends in, or for some
retailers the year it starts in. A cover that disagrees is corrected and
logged, and the company is refreshed. Netflix's FY2012 10-K declares 2011,
NVIDIA's fiscal 2021 10-Qs declare 2020, and early covers that declare no
period fell back to calendar quarters. A period end that is no whole number of
quarters before a year end keeps its cover. A plain `make ingest` applies the
check to filings already stored.

A column a filing prints for another period is placed by its own date, in
the fiscal year and quarter the company's filing for that date declared,
within a week: `on_own_fiscal_period` in
[rules/periods.py](filings/refresh/rules/periods.py), for the quarterly,
yearly and breakdown rows. A 10-Q's balance at the last year end is that
year's fourth quarter. A date no filing of the company closed keeps its
filing's period shifted by whole years, since an estimate from the year ends
can be off where the year end moved. Before, such a row took the 10-Q's
quarter: Netflix's third-quarter 2012 10-Q put its December 2011 DVD
content assets in FY2011 Q3, and 95 rows at seven companies sat in the
wrong quarter, Netflix's Q4 2011 opening cash among them. `04` lists a
fiscal period whose rows carry two period ends, and a period end placed in
two fiscal periods.

### What a filing yields

The parser ([filings/parsers/sec_xbrl/](filings/parsers/sec_xbrl/)) stores the
five face statements, the income statement with its dimension rows, and
segment amounts from the notes. A segment amount is a dimension row of the
statement that holds its concept, so it splits that line the way segment
revenue splits the revenue line:

- Revenue members a note tags but the face leaves out join the face revenue
  line, under the face concept ([segments.py](filings/parsers/sec_xbrl/segments.py)).
- A segment amount whose concept is on a face statement joins that statement:
  goodwill and assets by segment on the Balance Sheet, depreciation and
  purchases of property on the Cash Flow Statement. The Income Statement wins
  when a concept is on several ([measures.py](filings/parsers/sec_xbrl/measures.py)).
- A segment measure on no face statement goes by its period. A balance on
  members the filing reports revenue on (long-lived assets by country) goes to
  the Balance Sheet. An amount for a period that its note reports beside
  segment revenue (the ASU 2023-07 segment expenses, segment capital spending,
  a filer's own segment profit measure) goes to the Income Statement, where it
  is a line with members and no undimensioned total.
- Only currency amounts cut by segment axes alone are kept. Percentages,
  counts, a segment further cut by debt instrument or plan, and roll-forwards
  whose note reports no revenue stay out.
- Two exceptions keep a note's revenue split on another axis
  ([segments.py](filings/parsers/sec_xbrl/segments.py)). Its members are kept
  when they add up exactly to the face revenue (`extension_revenue_members`),
  or to one segment, product or geographic member that each fact carries as
  its only other real coordinate and the note prints alone
  (`nested_revenue_members`): TSMC's 20-Fs from FY2019 cut wafer revenue by
  technology node on `MeasurementAxis`. A split that falls short of both
  stays out, which drops partial country lists and top customers.
- A member label loses the taxonomy's trailing " [member]", which edgartools
  prints for an IFRS member without a terse label ("10-nanometer [member]").
- An undimensioned row keeps the caption its filer gave it: the label role
  the presentation names, else the terse label, else the standard one
  (`with_own_labels` in [statement.py](filings/parsers/sec_xbrl/statement.py)).
  Where edgartools reaches the standard label it shows its own standardized
  caption instead, whatever `standard=` says, and the mapping behind it is
  wrong for many concepts: Walmart's 2008-2010 filings define only standard
  labels, and their short-term borrowings, other financing and capital
  leases all read "Net Cash from Financing Activities", their land,
  buildings and equipment "Property, Plant and Equipment", their interest
  paid "Interest Expense". A row whose caption is one of the filer's own is
  left as edgartools gave it. A filing stored before this keeps the
  standardized captions until it is re-ingested with `--override`.
- A row's calculation weight is its own role's, and for a concept that role
  does not hold, the first weight another role of the filing gives it, roles
  of the statement's kind first (`with_own_weights` in
  [statement.py](filings/parsers/sec_xbrl/statement.py)). edgartools 6
  reads only the statement's own role and left 8,487 rows across the 21
  companies with no weight, which broke chaining: Apple's cash line split
  in two. A note amount placed on a face line takes that line's weight
  ([measures.py](filings/parsers/sec_xbrl/measures.py)).
- A note's member row takes the label role of the undimensioned row it
  follows, so a roll-forward's segment opening balances (goodwill by
  segment) are stored as `periodStartLabel` and leave the slot to the
  closing ones (`with_label_roles(..., members=True)`).

Such a line links to revenue through its axis and member. Member labels are
inferred per line, so two lines normally agree because the filer labels a
member the same way everywhere; a `dimension-normalization-overrides.csv` row
applies on every statement and settles a disagreement. A footnote reference
after a member's name is not part of it (`without_footnote_mark` in
[rules/facts.py](filings/refresh/rules/facts.py)): NVIDIA's fiscal 2027
10-Qs print "Taiwan (3)" and "United States (2)", and as the latest label
they renamed every period of its regions and broke its declared
breakdowns. The stored fact keeps the label as filed.

Segment notes often tag a segment's amount twice over: `ConsolidationItemsAxis
= OperatingSegmentsMember` (the whole of the segments) beside the segment on
`StatementBusinessSegmentsAxis`. edgartools stores the first axis, with a
member such as "Operating Segments - Google Cloud". The refresh reads such a
fact on its real slice instead (`on_real_slice` in
[rules/facts.py](filings/refresh/rules/facts.py)): when the stored axis's
coordinate is an axis total and exactly one coordinate is a real slice on a
segment, geography or product axis, the fact takes that coordinate's axis,
qname member and label, the key a single-dimension fact on that segment has.
A fact whose filing also tags that slot alone with another value (a segment
total beside external revenue) keeps its stored axis. A fact that the same
filing also tags on its stored slot with fewer real coordinates is a finer cut
of that amount and is dropped (`without_finer_cuts`): Microsoft's fiscal 2016
first-quarter 10-Q tags Corporate and Other operating income as -1,274 and,
with `IncomeStatementLocationAxis` = impairment and restructuring, as 0, and
the two values used to drop the slot. A fact override still matches the fact
as filed, and its axis wins. A concept that later
appears on the face keeps its label and moves to the face statement's rows.
Notes other than segments (income tax, leases) are not stored.

## Stage reference

Run in this order; each stage reads the previous one.
[pipeline.py](filings/refresh/pipeline.py) chains the nine below per company,
then the KPI, split, price, estimate, ratio and graph stages, keeps
each stage's output in memory for the next, and writes the company's rows of
each group (the statements, `kpi`, `splits`, `prices`, `estimates`, `ratios`, `graph`) in one transaction. Several
companies run at once (`--jobs`, default 4). A company that fails keeps the
rows it had, and so does a failed `kpi`, `splits`, `prices`, `estimates`, `ratios` or `graph` group; the others are
written, and the run lists every failure last and exits non-zero. A stage
that reads a table a failed group of the run was to build is not run
either and is listed with the failures (`_unbuilt` in
[pipeline.py](filings/refresh/pipeline.py)): the ratios are never built on
the KPI tables of the run before. A stage
reads only the tables its `Stage.reads` declares, and its own pipeline's
config tables: reading another raises, since run alone it would read that
table as empty.

**What the statements publish.** Another pipeline never reads a statement
table. What the KPI, ratio and graph pipelines need of the statements they read
as seven frames with fixed columns, built by
[published.py](filings/refresh/published.py) from the statement tables and
stored nowhere:

- `standard_lines`: revenue, gross profit, operating income, net income,
  diluted EPS and operating cash flow by key and period, as first printed,
  with `calculated` and `reprint` flags, the concept and the filing; and
  the parts of the effective tax rate, the income tax provision (read by
  concept, `IncomeTaxExpenseBenefit`, since filers caption it their own
  way) and income before it, which decide no year read restated.
- `segment_lines`: revenue and operating income by reporting segment (a
  member operating income is reported on, on its axis, or a segment note's
  own measure: see below), read like `standard_lines`, as first printed.
- `segment_members`: each axis and member the yearly statements split a
  line by, its rows and last year of revenue, the first and last year of
  any line on it, whether operating income is reported on it, and
  whether a segment note's own measure is (the rule `segment_lines`
  reads, so the extractor lists the same segments).
- `member_renames`: each label as filed that the statements show under
  another name, on the axis they show the member on, where it names one
  member there and is no member's own name (Moody's MIS and MA). The KPI
  refresh renames a member by it, and the extractor reads the same rows as
  a segment's other names.
- `revenue_breakdowns`, for the graph: each set of members of an axis
  that adds up to revenue or to a member of that axis, as
  `dimension_breakdowns` stores it, with its first and last fiscal year
  (Apple's iPhone, iPad, Mac and Wearables to Products from fiscal 2019).
- `statement_lines`, for the ratios: every undimensioned line of the five
  statements by statement, concept and label, per quarter and year, with
  its unit, `value` as the tables show it and `original_value` as first
  printed, the two filings, and the `calculated` and `reprint` flags; and
  the lines of `standard_lines` by their key (`line`), read as that frame
  reads them.
- `year_to_date_lines`, for the ratios: every undimensioned line of the
  income and cash flow statements that each 10-Q, 10-K or 20-F prints for
  its own year to date, beside the same span a year before as that filing
  reprints it, by concept and, for the lines of `standard_lines`, by key.
  A daily ratio's trailing twelve months as known on a day is computed
  from it (the last year, plus this year to date, less last year's as
  the latest filing reprints it): S&P Global's 10-Q for the third quarter
  of 2013 prints nine months of revenue of 3,625 million beside 3,224 for
  2012's, without McGraw-Hill Education. Where a filing prints two
  concepts under one line, the one dedup kept is the line's (Tesla's
  total revenues beside a partial revenue line), and of one concept the
  row the filing printed, before a rollup the refresh made (Costco's
  operating cash flow, 13,335 million, not a synthetic 303).

A KPI stage declares a frame by name in `Stage.reads` and reads it with
`data.table(name)`; the pipeline loads the tables it is built from, so
`STAGES=kpi` still runs alone. A script reads one with `published.load`.
What a column of `quarterly_financials` means is known in that module
only: tests hold that no KPI stage declares a statement table, that KPI
code (the stages, [filings/kpis/](filings/kpis/), the `kpi_*` scripts)
imports no statement stage and names no statement table, and that the
seven frames keep their columns. The same holds for the ratios and the graph. A new reader of the statements gets a
frame there, not a query of its own.

**Statements first, then KPIs.** The KPIs depend on the statements and
never the other way round, so the order is always: ingest and refresh the
statements, then refresh the KPIs, then propose. Each step reads what the
one before it left:

- The KPI refresh reads the statement tables as they stand when it runs:
  the bound KPIs (revenue, margins, EPS, cash flow), the anchors that check
  the documents' prints and set the scale of tables that print none, and
  the segment members and their names.
- `make kpi-propose` reads the KPI tables and the published segments when
  it runs: which quarters a table already prints, the anchors' figures for
  `off_anchor`, and the segment list, line names and other names in its
  prompt and checks.

A plain refresh, `make refresh COMPANY_IDS=<ids>` and the one `make ingest`
runs, writes the groups in that order and keeps the two in step. A narrow
one does not:

- `STAGES=` naming statement stages leaves the KPI tables built from the
  old figures until the KPI group runs again;
- `STAGES=kpi` on statements not yet refreshed builds from the old
  figures.

The statements also read one documents input: the fourth-quarter EPS a
10-K tagged, from EDGAR's company facts (`make documents-ingest
SOURCES=xbrl`, then `make documents-extract`). So refresh without
`STAGES=` after ingesting or extracting documents too. `STAGES=kpi` would
leave the company's statements on the derived Q4 EPS, and the refresh
`make ingest` runs always does, since the company has no documents yet.

So after any change to the statements (an override load, a re-ingest, a
change to a parser or statement stage), refresh without `STAGES=`, or
follow a narrow refresh with `STAGES=kpi`, and read `17` with the other
diagnostics. Proposals already made need no new run, since they are
decided against their quotes, unless the change touched the company's
segments: a segment axis, a member or a member's name changes the segment
list the extractor is shown. Re-run `make kpi-propose COMPANY_IDS=<id>`
then, which is a model run, so ask first.

```bash
make refresh COMPANY_IDS=1,2                     # every stage: statements, then kpi, then splits
make refresh COMPANY_IDS=1 STAGES=quarterly_financials   # KPI tables stale until STAGES=kpi runs
python -m filings.refresh --companies 1 -v       # per-stage rows and timings
```

A stage run on its own reads its upstream tables from the database, so you can
rerun one stage after a code change without recomputing the rest.

| Stage | Module | Writes | What it does |
| --- | --- | --- | --- |
| `facts_overridden` | [facts_overridden.py](filings/refresh/stages/facts_overridden.py) | `financial_facts_overridden` | Applies `financial_facts_overrides` rules, rewriting a fact's concept, dimensions and weight |
| `concept_normalization` | [concept_normalization.py](filings/refresh/stages/concept_normalization.py) | `concept_normalization` | Infers a canonical label per concept, then applies concept overrides |
| `hierarchy_normalization` | [hierarchy_normalization.py](filings/refresh/stages/hierarchy_normalization.py) | `hierarchy_normalization` | Expands `parent_concept` edges from overrides across every concept in the same group |
| `dimension_normalization` | [dimension_normalization.py](filings/refresh/stages/dimension_normalization.py) | `dimension_normalization` | Infers canonical axis and member labels, then applies dimension overrides |
| `facts_normalized` | [facts_normalized/](filings/refresh/stages/facts_normalized/) | `financial_facts_normalized` | Joins all layers, resolves hierarchy, creates synthetic rows, rolls up, deduplicates |
| `dimension_breakdowns` | [dimension_breakdowns/](filings/refresh/stages/dimension_breakdowns/) | `dimension_breakdowns` | Infers which sets of members add up to another member or to the undimensioned line, then applies breakdown overrides |
| `filing_splits` | [splits.py](filings/refresh/stages/splits.py) | `filing_splits` | Stock splits the filings' reprints show, with the split overrides; the statements read only these (see Stock splits below) |
| `quarterly_financials` | [quarterly/](filings/refresh/stages/quarterly/) | `quarterly_financials` | Converts YTD to discrete quarters and derives missing quarters, restated and as filed |
| `yearly_financials` | [yearly.py](filings/refresh/stages/yearly.py) | `yearly_financials` | Annual presentation layer from 10-K facts, with the next annual report's reprint of each figure |

After them run the KPI stages (see [KPIs](#kpis-from-untagged-documents))
and the `splits` group ([splits/stages.py](filings/splits/stages.py)):
`document_splits`, the splits the releases' tables
and sentences show, and `stock_splits`, every source merged, which the KPI
charts read. Last runs the `prices` group
([market/prices/stages.py](filings/market/prices/stages.py)):
`price_adjustments`, each priced listing's split and total-return factors
per ex-date, from the bars and actions `make prices-ingest` stores, which
the price charts multiply a bar by ([docs/market-data.md](docs/market-data.md)),
then `period_prices`, each listing's close, average, high, low and volume
per closed fiscal quarter and year of the company's calendar (the period
ends the KPI tables use), which `GET /prices/periods` serves and
`GET /prices/events` places splits, dividends, releases and filings by;
`make prices-ingest` runs the group for the companies whose prices it
changed, and the ratios group only for those whose ratios read something
that moved (a listing, an action, a closed period's price: `ratio_reads`
in [db/prices.py](filings/db/prices.py)), since a day's new bar is read
by the daily query, not stored.
Then the `estimates` group
([market/estimates/stages.py](filings/market/estimates/stages.py),
[docs/estimates.md](docs/estimates.md)): `consensus_estimates`, each
stored consensus snapshot placed on the company's fiscal quarter or year
by its calendar, its per-share figures on today's share count by the
splits the filings show (the ratios' rule, below), with the day the
period's results came out,
and `estimate_surprises`, each quarter's final consensus against the
provider's actual, beside the company's own GAAP and non-GAAP diluted EPS
from the KPI tables, in the currency its `statement_lines` report in
(Analyst estimates, below), and `forward_bases`, what
each listing's forward ratios divide its close by on each day: the next
two fiscal years' EPS and revenue, a far year and a growth rate, as known
that day. It follows the KPIs and the splits, so `STAGES=kpi` and
`STAGES=splits` run it after them; `make
estimates-ingest` runs the group for the companies whose estimates it
changed, and the ratios group only for those whose ratios read a base
that moved (the base in effect on a closed period's close: `ratio_reads`
in [db/estimates.py](filings/db/estimates.py)), since a day's new
consensus is read by the daily query.
After it runs the `ratios` group ([ratios/stages.py](filings/ratios/stages.py),
[docs/ratios.md](docs/ratios.md)): `ratio_inputs`, each input a ratio is
computed from (revenue, cost of revenue, total debt, cash, share counts,
the period's closing price and market cap, the consensus at that close,
55 in [catalog.py](filings/ratios/catalog.py)) per company and fiscal quarter,
trailing twelve months and year, on both bases, read from
`statement_lines` and the KPI series by `ratio-input-sources.csv` (Ratio
inputs, below) and from `period_prices`, the actions and `forward_bases`, each with its
source and quote, the day its period was first published and the day its
figure was printed; then `period_ratios`, each of the catalog's ratios
per period on both bases, with the two figures it divides, which `GET
/ratios/periods` serves; then `valuation_bases`, each priced listing's
trailing figures and balances as known on each day they changed, which
the daily valuation ratios divide that day's close by (`GET /ratios/`,
`GET /ratios/latest`). It follows the statements, the KPIs, the splits
(a per-share figure is put on today's share count by `stock_splits`), the
prices and the estimates, so any refresh that selects a stage of any of
them runs it after them.
Last runs the `graph` group ([graph/stages.py](filings/graph/stages.py),
[docs/entity-graph.md](docs/entity-graph.md)): `graph_nodes`, the
company, each segment, product line and region it reports revenue on
(from `segment_members` and `revenue_breakdowns`) or a KPI series is
split by, each corporate, elimination, hedging or unallocated member
beside them as a reconciling item, and each KPI series; `graph_names`,
every name a node goes by (its registrants' names, current and former, a
label as filed, a short name); and `graph_edges`, the company's
segments, product lines, regions and reconciling items, a line that is
part of another, and the node each metric measures, each with its fiscal years and what shows it, which `GET
/graph/` serves. It also reads the relationship mentions a rule or a
reader accepted (`graph_mentions`: each with the entity or activity its
name resolves to), and adds a node for each entity and activity they
name, a `competes_with`, `benchmarks_against` or `engaged_in` edge for
each, and `graph_edge_evidence`, the mentions behind each edge. It follows the statements and the KPIs, so a refresh
that selects a stage of either runs it after them, and `make
entities-ingest` runs it for every company it covers.
A failing KPI, split, price, estimate, ratio or graph stage leaves its
group's tables as they were and never blocks the statements.
`STAGES=kpi`, `STAGES=splits`, `STAGES=prices`, `STAGES=estimates`,
`STAGES=ratios` or `STAGES=graph` runs a group (and `STAGES=kpi` the
estimates, the ratios and the graph after it, `STAGES=splits` the
estimates and the ratios, `STAGES=prices` or `STAGES=estimates` the
ratios).

Rules shared by several stages (override precedence, the two conflict rules,
rounding tolerances, unit canonicalisation, hashed row ids, sort order and
rounding) live in [filings/refresh/rules/](filings/refresh/rules/). Ties a
rule cannot break (two labels last reported in the same period) are broken
deterministically: text sorts ignoring case, then lowercase first, the same on
every machine, so a refresh gives the same result every time. Inputs load in
key order, and `make refresh SHUFFLE=<seed>` shuffles every input frame
instead: a snapshot taken after it must compare equal to one taken after a
plain refresh (`make refresh-snapshot`, `make refresh-compare`). Any
difference names a table and key whose winner depends on row order, which
is a missing tie-break; run it after a change to a stage that picks one row
of several.

Four behaviours are worth knowing before you debug anything:

**Precedence.** Everywhere, company-specific override beats global override beats
inferred value beats the raw filing label. Global rows are stored with
`company_id = 0` and `is_global = true`; the two must agree. A company-specific
row replaces the global row for that concept. Blank columns do not fall through
to the global values, so copy every global field you still want and change only
what differs.

**Inference.** `concept_normalization` derives labels without any override, from
two signals: *grouping*, where one concept reports different labels across
filings and the most recent label wins; and *chaining*, where one period's
comparative value matches another period's value, which detects a renamed
concept. The table only receives concepts that one of those signals selected. A
line with a single stable label has no row there, which is not a defect: a
global override is applied later, directly, in the `facts_normalized`
stage. You need an override when both signals
fail and the presentation label is still the raw filing label.

On the cash flow statement, two concepts one filing prints side by side
with different amounts never end on one label, or dedup would keep one
line and drop the other ([rules/coexisting.py](filings/refresh/rules/coexisting.py)).
On every other statement the same holds where the filing captions the two
apart and overrides name at most one of them: Moody's
comprehensive income prints the amortization of its pension losses beside
the year's net actuarial losses, which chaining gave one label, and dedup
dropped one of them in every period. An override names one line by every
concept it lists, so which of two it keeps is that row's choice:
Tesla prints total revenues beside its revenue from contracts, and both
stay Revenue.
A chain can join them transitively (Apple's commercial paper chained into
other financing activities, which a global override names), and a filer
can print one caption twice (Visa's "Client incentives" for the
amortization and for the change in the balance, which left operating cash
flow 1.4 to 17.7 billion short of its lines). `facts_normalized` decides
it per fact, after the labels resolve. The contenders are lines, an
inferred group each, split where its own members were printed apart. One
the company's own override names keeps the label; else one a global
override names (AMD prints operating cash flow beside its continuing
operations' from 2025, where six other filers tag the latter alone); else
one with no other caption to fall back on; else the one printed alone
under the label in more periods; else the one whose other caption is
oldest. The rest take the latest caption they were filed under that no
other line shows, note references aside ("Amortization of client
incentives"), with the concept's name beside the label where there is
none. That label beats a global override's.

A concept can change its meaning from one filing to the next, so a line
moves only where it was a line of its own: in the periods another concept
shares the label, and, when that is at least half its periods, also
before the others begin or after they end. Broadcom's `NetIncomeLoss` is
the cash flow's net income until 2016 and sits beside `ProfitLoss` only
in the 2017 second-quarter 10-Q, so only that quarter moves. Apple's
commercial paper sits beside other financing from 2019 and moves back to
2014. Netflix's 10-Ks tag option proceeds as
`ProceedsFromIssuanceOfCommonStock` from 2013, which the FY2011 and FY2012
10-Ks used for the public offering, so the concept with fewer periods
alone (the incentive-plan proceeds) moves in those two years and its
first quarter of 2013 stays in the series. A year to date runs back to
the start of its year, so the line's earlier quarters of that fiscal
year move with it, unless the other line printed a year to date between
them: S&P Global's 10-Ks print the legal settlements charge beside the
change in the accrual under one caption, and its 10-Qs the charge alone,
so the charge's quarters move with its 10-K figure, while Broadcom's
first-quarter fiscal 2016 dividends stay under the line that prints the
half year. A quarter the other line reprints as a comparative is part of
its series and stays too: Palantir's sales of marketable securities run to
the third quarter of 2022, and the combined sales and redemption line
after them reprints 2022's first two quarters. Two lines the company's own
overrides name alike stay as they are: the overrides disagree, and `03`
lists the pair. A concept that changes meaning between the 10-Qs and the
10-Ks of one year (NVIDIA's accrued and other liabilities, 2015-2020)
needs a fact override. The other statements repeat captions on purpose
(comprehensive income's "Income tax effect" per component), so two lines
there under one caption are not separated, except the statement of
equity's balances (Opening balances, below).

**Signs.** A filer now and then tags a cash flow line with the opposite
sign, and the next filing reprints it put right: Tesla's FY2021 10-K tags
the change in receivables as -130 and debt repayments as -14,167, both
with weight -1, which its FY2022 10-K reprints as 130 and 14,167, and its
Q1 2021 10-Q does the same. Which print is wrong is settled by the
filing that printed it ([rules/signs.py](filings/refresh/rules/signs.py)):
an amount another filing prints at exactly the opposite value, with the
same concept, cut, weight and period, is a candidate, and the candidates
under one parent flip when the parent does not equal its children's
weighted sum as filed and does, within 0.5%, with them flipped. The
comparative column is checked the same way, so a reprint that is the
inverted one flips instead (Tesla's Q1 2021 10-Q reprinting Q1 2020).
Every stage reads the corrected amounts (`with_fact_overrides`); where
neither reading adds up, the facts stay as filed.

A filer also changes a line's sign convention between filings, value and
weight together, so the line still adds up but the value shown changes
sign: Tesla tagged its finance lease payments as -2.8 to -180.8 with
weight +1 until 2018 and as 321 to 439 with weight -1 after, NVIDIA its
capital expenditure, Netflix its content additions. A line whose own
weights differ takes the weight most of its filings tag, the latest on a
tie, then +1, and a filing's facts on the other weight are negated onto it
(`with_usual_weights` in
[resolve.py](filings/refresh/stages/facts_normalized/resolve.py)). Value
times weight, which every rollup reads, does not change, and a quarter
derived from a 10-Q and a 10-K on two conventions now subtracts like from
like. The print sign is negated with the value, so the two still give the
figure printed. A weight set by an override is never moved, and a line
moves only in filings that put it under the parent line its usual weight
sits under, since a weight is relative to its parent: most income
statement lines with two weights were moved under another subtotal, and
keep theirs. A filing that tags one line with both weights printed two
lines under one caption and is left out: Moody's 2012 comprehensive
income prints "Net change" under hedges (+1) and under pensions (-1), and
the two tied, so which one moved changed from one refresh to the next.

**Opening balances.** A roll-forward presents one balance twice in a
column: the cash flow statement's cash at the start and at the end of the
period, the statement of equity's balances. edgartools puts the opening
amount (an instant a period earlier) under the column it opens and leaves
the presentation arc's role out of its table, so both arrived as one
concept at one date, and dedup kept the opening: Apple's FY2025 cash read
29,943 million instead of 35,934. The parser now stores each undimensioned
row's role as filed, `financial_facts.preferred_label`
(`with_label_roles` in [statement.py](filings/parsers/sec_xbrl/statement.py):
a concept's k-th row takes the k-th place the presentation tree shows it,
and no role where the counts differ). A filing stored before the column
existed reads no role, and its openings and closings collide again, so
re-ingest every company with `--override` once (the caption overrides
that kept Netflix's, Meta's and Uber's apart are gone). An opening and a
closing balance are never one slot in the conflict check
(`drop_conflicting`), whatever their captions. A fact presented as
`periodStartLabel` is left out of label inference, where it made the slot
disagree and named the concept after its own caption, and is named from
the label the same filing gives the concept's closing balance
(`with_opening_balances` in
[resolve.py](filings/refresh/stages/facts_normalized/resolve.py),
[rules/openings.py](filings/refresh/rules/openings.py)): the line's
period-end wording turned round ("Cash and cash equivalents, end of
period" opens as "..., beginning of period", "Ending Balance" as
"Beginning Balance"), else " at Beginning of Period" added. The closing
balance keeps the line, and grouping reads a filing's closing caption
where it prints the balance again under another (AMD's reconciliation
total), so "end of year" and "end of period" are one line. A concept some
filing presents as a closing balance on a roll-forward is named by the
latest caption it was presented under that way (elsewhere a period-end
role is a filer's slip: Walmart's fiscal 2011 noncontrolling interests on
comprehensive income): Broadcom's fiscal 2016 and 2017 10-Ks declare no
roles on their statement of equity and give its total equity the terse
label "Total liabilities and shareholders' equity", which as the latest
caption named every year. A 10-Q's opening balance is its year's, so a
quarter opens at its line's close the quarter before, Q4 included, the
line paired with its opening by the filings that print both; with no
quarter before, only a first quarter keeps the printed one
([quarterly/openings.py](filings/refresh/stages/quarterly/openings.py)).
An opening is the balance of its own concept, or, where its column holds
exactly one opening and one closing balance that the other leaves
unmatched, of that closing balance's concept (`with_opened_concept` in
[rules/openings.py](filings/refresh/rules/openings.py)): Uber's 10-Qs open
at cash including the disposal group held for sale and close at cash
excluding it, and its openings were a line of their own repeating the
year's opening every quarter. A year whose 10-K printed no opening opens
at its line's close the year before, as a calculated row
(`with_year_openings` in [yearly.py](filings/refresh/stages/yearly.py)):
Uber's FY2019-2023 10-Ks tag that opening under the other concept with no
role, so edgartools places it in the prior year's column and it is never
stored. Only where the year's filings printed the line's opening or no
opening on that statement at all: Meta's and AMD's cash and cash
equivalents stay in their cash flows after restricted cash joined the
balance, and their filings open that other line. A printed opening stays
as filed. The cash flow statement and the statement of equity
are the roll-forwards (`ROLL_FORWARDS`); a role printed in parentheses
(`negatedPeriodStartLabel`) counts the same. Before roles were stored, a
company's equity balances read under five to twenty-four captions; each
now has one opening and one closing line. A statement of equity captions
every balance "Ending balance", so where a filing prints two under it
(Uber's total equity beside its redeemable noncontrolling interests) the
closing balances are kept apart like cash flow lines (`BALANCES` in
[rules/coexisting.py](filings/refresh/rules/coexisting.py)), and each
opening follows its closing balance's label: Uber's mezzanine equity
reads "Mezzanine equity, ending balance", as its 10-Ks to FY2020 called
it, and its total equity closes at the balance sheet's 27,918 million.
The equity statement's total may include noncontrolling interests where
the balance sheet's does not (Tesla's 82,807 beside 82,137 and 670).

**Synthetic rows.** When an override names a `parent_concept` or
`abstract_concept` that is not a real fact in that filing, the refresh invents
a row whose id is a hash of statement, concept, filing and company. Its value is
the weighted rollup of its children. This is how subtotals that a company never
tagged get created.

**Breakdowns.** Summing every member of an axis over-counts, for two reasons.
An axis can hold a subtotal beside its parts (Apple's Products beside iPhone,
iPad, Mac and Wearables), and it can hold two splits of the same amount
(Amazon's product and service sales beside its seven product lines; regions
beside countries). A breakdown is a set of members on one axis that adds up
exactly to a parent, which is another member or the undimensioned line
(`parent_member = ''`), with the fiscal years where that held in the 10-K.
After dedup, the `dimension_breakdowns` stage keeps a set that adds up in at
least two 10-Ks (a year where one of its members could be swapped for another
member of equal value does not count, so a region and a country that coincide
never mix) and writes it into `dimension_breakdowns`; a set that only expands
another one (iPhone, iPad, Mac, Wearables and Services beside Products and
Services) is dropped. A year where the set falls short is not stored. Members
coarser than their parent, such as millions a later 10-K reprinted beside a
total in thousands, may miss it by half a unit each, up to 0.1%.
Diagnostic 14 finds those years by comparing the members to
`yearly_financials`: at least two members present, none negative, and short of
a positive parent. The shortfall is unallocated. Several breakdowns of one
parent are alternatives when they begin together. A set that stops before the
axis's latest year and began before a set reaching that year is an earlier
presentation of that set, even when it overlaps it for a year or two
(Alphabet's U.S., U.K. and rest of the world, reported beside its 2015 regions
through 2016). The API sends every set with its `fiscal_years`; the chart does
not offer an earlier presentation as a view but draws a period of a view on
the most recent of the view's earlier presentations that adds up when the view
does not, so the later split wins wherever both apply. The test is per view:
Microsoft's fiscal 2025 product lines continue its fiscal 2018-2021 and older
product lines, while product and service revenue, current since fiscal 2018,
takes only the sets that began before 2018. A stopped set that began with
every current set stays a view. Before a view's first period that adds up,
a period that lacks one of the view's members and that none of its earlier
presentations closes draws the metric bar alone, not the view's members that
happen to share a name with an older split: Microsoft's fiscal 2017 quarters
exist on product lines only as the ASC 606 restatement in the fiscal 2018
10-Qs, 7% above the revenue filed. With every member present and short, the
period is a partial disclosure and is drawn: Netflix's four streaming regions
before DVD ended, beside a gray sliver the size of DVD. `make chart-audit` prints each view's exact
periods for the key lines (`views` in the JSONL), since the best view can add
up everywhere while the one a reader picks does not. The API leaves out a set when fewer than two of its members exist
at the requested granularity, so a split reported only in the 10-K is absent
from a quarterly response. With `breakdowns=true`, the API returns
`breakdowns` once on the series: each
entry is an axis and its members. Show one at a time. For a
period, sum the members that have a value; a shortfall is unallocated and a
sum past the line means that split does not apply there. Members rounded no
finer than the line may miss it either way by half a rounding unit each, up to
0.1% (`roundingAllowance` in the UI's `dimension-stack.ts`): millions beside a
total in thousands, which is the rule the refresh stores a year by (S&P
Global's FY2009 segments, 5,951.0 beside 5,951.782), segments summing to 704
beside an operating income of 703, and a calculated Q4 that subtracts nine
months rounded member by member (S&P Global's Q4 2012, 1,226 beside 1,227).
Any overshoot up to 0.01% of the line is rounding as well (Tesla's Q4 2018
cost of revenue, a year and nine months rounded differently). That split still
applies and the bars stay at the filed values; the cap keeps any missing
member larger than 0.1% from passing. A view missing one of its own members
in a period draws that period on an earlier presentation that adds up, even
when other series would fill the view's gap: Microsoft's fiscal 2027 segments
shared the Devices and Consumer name with the segment its fiscal 2014 and
2015 filings reported, and
filling December 2014 with Commercial and Corporate and Other kept Commercial
from opening into its split. Both segments are tagged
`msft:DevicesAndConsumerMember`, so fact overrides 400142-400149 move the
facts those two years' filings tag on it, for fiscal 2012 to 2015 (on
`ConsolidationItemsAxis` and
`msft:AggregatedSegmentsAxis`, which the fiscal 2027 filings do not use) onto
a member of their own, "Devices and Consumer (FY2013-FY2015)": as one member
the KPI series joined two businesses across a 43-quarter hole. Drill down through a
member's own `breakdowns`. A member in no breakdown is not additive. A flat
axis wider than 16 members is skipped, and so are per-share amounts. A fact with several stored XBRL dimensions is not part of that flat list,
unless every extra dimension is the axis default or a member carried by every
cell of that axis, both of which mean the whole rather than a second cut.
The fact's breakdown is every sibling that shares the other dimensions and adds
up to the fact with exactly those dimensions; that set is not searched and is
not capped. A declared breakdown still matches members the flat list left out.
Breakdowns are inferred and declared from 10-K years, with one exception: a
flat set that the 10-Qs filed since the latest 10-K add up to, in the quarter
and the prior-year quarter they reprint on it, is stored with `source =
'interim'` until a 10-K prints it (Microsoft's fiscal 2027 first-quarter
10-Q moving to Agents and Infra and Devices and Consumer; `interim_rows` in
[rows.py](filings/refresh/stages/dimension_breakdowns/rows.py)). `14`'s
yearly check skips those. A split that older 10-Qs alone tag never draws, so
Microsoft's FY2013-2014 quarterly segment operating expenses stay unsplit.

**Dedup.** Rows are partitioned by company, statement, normalized label, axis,
member and period, then ranked: amendments first, then the period's own filing,
then the later filing, then a published quarter over the year-to-date total of
the same date, then the longest comparative-value chain, then lowest id. The
undimensioned line is only kept from the period's own filing, so its members
are too. A later filing fills members the period's own filing left out only
when it extends that split: if it prints any shared member at another value,
beyond rounding, it recast the period (NVIDIA's fiscal 2025 10-K carving
Singapore out of fiscal 2023 and 2024), and all of its members for that period
become duplicates, which only the Q4 calculation reads. One rounding unit is a
re-rounding, not a recast: Alphabet's 2017 first-quarter 10-Q reprinted the
2016 quarter with Google at 20,092 million against 20,091, and adds the Google
properties, Network and other revenues the 2016 10-Q never tagged. A later
filing that reprints the period on a complete new presentation, sharing no
changed member, stays beside the original as a second view; the chart draws
the later one (Microsoft's fiscal 2027 first-quarter 10-Q reprinting
September 2025 on new segments). The exception is a
restatement that fixes a split. A fiscal year moves onto a later filing's
members on one axis when four things hold:

- the year's 10-K split misses the line by more than 0.1%;
- a later 10-K's members, or two or more of them when the split carries a
  subtotal beside its parts, add up to the line as filed;
- that later 10-K keeps every member the original had;
- each quarter of the year with a split follows onto a later filing that
  recast it, adding up to the quarter's own line where one exists.

The earliest such filing wins. If any quarter cannot follow, the year stays
as filed, so a year is never half on one basis. Amazon's FY2015 10-K segment
operating income left out stock-based compensation (4,523 against 2,233);
its FY2016 10-K restated it to 1,425 + (699) + 1,507 = 2,233, and the 2016
10-Qs restated the quarters. The undimensioned line always stays as filed.
A row that rounds to the
winner's value, within 0.1%, beats it, so a later reprint in millions does not
replace the original's digits. A filing that prints a line twice in one statement (SoFi's FY2022 10-K
repeats Total assets, Total liabilities and five lines beside them in its
block of consolidated VIE amounts) gives the copies one key, and children
point at the last copy while dedup may keep another. After dedup a pointer at
a dropped twin (same filing, concept, cut, period and value) moves to the
kept one (`with_parents_on_kept_twins` in
[dedup.py](filings/refresh/stages/facts_normalized/dedup.py)). Losers get `is_duplicate = true`, and both `yearly_financials` and
`quarterly_financials` filter them out. If a value vanishes from the
presentation layer, this is usually why — check `financial_facts_normalized`
before assuming ingestion dropped it.

**Prior periods.** A company's first filings print the year before as
comparatives: the first 10-K the prior fiscal year on every statement, each
10-Q the same quarter a year back. A period before the company's first
filing, printed exactly a year back, gets a prior filing
([prior_periods.py](filings/refresh/rules/prior_periods.py)): id is the
source filing's id negated, fiscal year one before the source's, and its rows
are copies of the source's face rows carrying `comparative_value`, with the
tree copied, plus the source's own dimension columns for that period. Each
period has one source, the amendment first where it prints the period about
as fully as the filing it amends (90% of its facts), so Apple's FY2008 comes
from its restating FY2009 10-K/A while an amendment that reprints one
statement is no source for the others. A prior filing never closes a year:
the tagged Q4 EPS reads the year's own 10-K only. Copies keep their source's overrides, chain size and
tie-break, so a label clash keeps the same winner and no later period
changes. Yearly gains the first 10-K's prior year (Microsoft's FY2009, Uber's
2018). Quarterly is stricter, because a prior quarter was printed a year
after the quarters beside it and may be on another basis:

- A prior quarter is kept only when its year adds up: at every quarter
  printed beside its year to date, the earlier quarters, prior ones
  included, must total that YTD minus the quarter within rounding, or the
  prior ones are hidden. An earlier year to date stands for the quarters it
  covers: a third quarter checks a Q1 reprint against the six months filed
  beside the second, not against a second quarter alone (`on_own_basis` in
  [ytd.py](filings/refresh/stages/quarterly/ytd.py)). Amazon's Q1 2010
  10-Q reprinted 2009's operating expenses with cost of sales inside, 4,645
  against the 905 its Q2 2009 10-Q implies. A lone prior quarter that passes
  takes the exact difference, so a reprint in millions keeps the year's
  digits (Mastercard's Q1 2009 investment income, 17,401 not 17,000).
- Per-share amounts and share counts are hidden where the year's filings
  straddle a split in `filing_splits`, which puts the reprint on another
  share count than the quarters beside it, and kept as printed otherwise
  (Visa's fiscal 2009 first and second quarters, beside a third quarter
  filed on the same count).
- A year whose net income misses its checkpoint with every quarter there
  (`contradicted_years`) has its reprints on another basis. There a line
  keeps its prior quarters only when its own figures confirm them: a
  checkpoint adds up, or next year reprinted the amounts the year filed at
  the values filed (Apple's fiscal 2009 operating cash flow, nine months
  of 7,049 million either way). Otherwise it keeps none, and the quarter
  after them does not subtract them: per-share amounts (Apple's fiscal
  2010 10-Qs reprinted fiscal 2009's first quarter at 2.50 diluted,
  restated, where Apple filed 1.78) and year-to-date lines such as the
  cash flow statement's net income (Apple's fiscal 2009 nine months as
  filed, 4,039, less the half year restated, 3,875, gave a third quarter
  of 164 against the 1,229 filed) and depreciation (506 filed, 531
  reprinted). Net income counts as `NetIncomeLoss` or `ProfitLoss` only:
  income allocated to participating securities does not add up (Meta's
  2012). Share counts and balances keep their reprints. A line whose year
  moves onto next year's comparatives (below) shows them restated instead.
- A prior year whose 10-K source restated it (a 10-K and its 10-K/A print it
  differently) keeps no quarter printed before the restatement.
- Every quarter before the first filing must reach the series' first own
  quarter without a missing fiscal quarter (`attached_early_quarters`). So no
  series gains a gap. Each line is judged on its own: Amazon's Q1 2010
  10-Q, the only print of Q1 2009, has no gross profit line, so gross
  profit's 2008 quarters stand apart while revenue's run on, and their
  pointer at the missing subtotal is cleared. A Q2-first filer's prior year
  starts at Q3: no XBRL filing dates its Q1, so its Q2 cannot be checked
  against the nine months (Alphabet's 2008). Its balance sheet gains
  nothing, since no 10-Q prints the prior Q1. A Q1-first filer gains the
  whole year (Microsoft's fiscal 2009, Costco's).

A prior period is a reprint, never a figure as filed: no filing of its own
printed it. Its rows carry the figure in `value` and `restated_value`, the
source filing in `filing_id` and `restated_filing_id`, and no
`original_value` (`as_reprints` in
[prior_periods.py](filings/refresh/rules/prior_periods.py)), so
`basis=original` leaves the period out. A fourth quarter calculated from
three prior quarters is a reprint too. The KPI tables read lines as filed
but take a reprint where no document prints the slot, ranked after every
other print (source rank `reprint`), and quote it "as reprinted in" its
filing: Visa's fiscal 2008 diluted EPS of 0.96. The KPI periods are derived
from the prints as filed first, and a reprint only fills a quarter or year
they leave empty, so it never replaces a derived quarter or breaks a total
from a split, and a year from the prints as filed sums only quarters as
filed (Walmart's fiscal 2009 third quarter keeps the 98,642 million
its release printed, not the restated 98,345).

The API sends a breakdown's `fiscal_years` from the first annual report on
(`filed_years` in [dimension_breakdowns.py](filings/db/dimension_breakdowns.py)),
because the chart dates a split by its first year: Apple's regional
segments reach FY2008 through the FY2009 10-K's comparative while its U.S.,
China and other countries split starts in FY2009, and counting FY2008 made
the regions an earlier presentation drawn inside that view.

Only the comparative a filing stores is available: a face line the first
10-K prints for the prior year alone (AMD's 2009 GLOBALFOUNDRIES financing,
Tesla's 2010 `PaymentsToAcquireAssetsInvestingActivities`) is not stored,
so that prior year's parent misses it in `05`. A second year back would need
the parser to keep the first 10-K's third column on face rows.

**Quarterly derivation.** A `YTD` fact becomes a discrete quarter by subtracting
the previous quarter when that quarter ended 80 to 100 days earlier, or that
quarter's year-to-date total when it was published beside it. A statement
header on the same label is not that previous quarter. A dimension
column marked as a quarter is stored as that quarter, and so is the printed
quarter of every undimensioned Income Statement line; the year-to-date total
beside it is kept only so Q4 can subtract the nine-month figure. Subtraction
alone invents a false quarter when a 10-Q restated the previous one: S&P
Global's third-quarter 2026 10-Q took Mobility out of the half year, so
operating income came out at 1,813 against the 1,956 its segments add up
to. A printed quarter rolls up to its parent's printed quarter, never to the
year to date beside it, and a synthetic subtotal has one row for each. Q4 is
derived as annual minus Q1–Q3 and marked `source_type = 'calculated'`, but only
when all three earlier quarters already exist for that series (label + axis +
member). A YTD with no earlier quarter in the series is not a quarter and is
left out of the quarterly table, unless the next year's filing reports that
missing period as a comparative. That comparative is added as a
`comparative_backfill` prior period, so the opening YTD reduces to one
quarter, and the backfill row is filtered out of the result. On the cash
flow statement a line a 10-Q leaves out was zero in that year to date, so
an undimensioned line that opens its year at the second or third 10-Q is
that quarter: Apple's 10-Qs print no debt issuance until the third quarter
of fiscal 2023, whose nine months of 5,228 million are Q3, and Q4 is the
10-K less them, 0 (`CashFlowsFiled` in
[ytd.py](filings/refresh/stages/quarterly/ytd.py)). A line that opens its
year in the 10-K had nine months of zero, and its Q4 is the year
(`annual_openings`): Microsoft's fiscal 2015 10-Qs print no asset
impairments, and the 10-K's 7,498 million, the Nokia write-down, are the
fourth quarter's. Only where every earlier quarter of the year has a
stored 10-Q whose cash flow statement left the line out, by concept and
by label, duplicates included; whose total over the line adds up to its
stored lines within their rounding (Walmart's fiscal 2019 second-quarter
10-Q tags its 15,851 million bond issue and presents it only in its debt
note: its cash flow role, presentation and calculation alike, leaves the
concept out, so no statement row holds it);
and whose lines under that total all reappear in the later 10-Q or the
10-K, by concept or label (Moody's 2026 divestitures, 200 under one
caption in the second quarter and another in the third), but a line the
earlier 10-Q prints at zero, which held nothing to fold (Palantir's
assets held for sale, 0 in its second fiscal 2021 10-Q, which its 10-K
folded into other investing activities). The total is
found by its concept or its label, since filers retag it: Apple's first
fiscal 2014 10-Q tags its financing total
`NetCashProvidedByUsedInFinancingActivities` and the third
`...ContinuingOperations`, which prints the May 2014 bond issue, 11,960
million, as the third quarter's. And no later filing may reprint the
line, by concept or label, at an amount other than zero for one of those
earlier quarters: the 10-Qs then folded it into another line, and the
year to date is not the quarter's. Tesla's 2024 10-Qs print no loss on
digital assets and its 10-K 589 million, which its 2025 10-Qs reprint
partly in 2024's first nine months; 27 of the 92 10-K-only lines next
year's 10-Qs reprint were such folds. Where the lines it was folded into
moved onto those reprints by its amounts, it was carved out of them and
takes the reprints (below): Tesla's 2024 quarters read 335, -100 and 7
million, and Q4 347. Otherwise the YTD is dropped, and the
10-K line gets no Q4, as before. The quarters before such a line opens
stay empty, not zero rows, so `04` and `08` list its years. A continuing
operations line (`...ContinuingOperations`) that opens its year at a later
10-Q opens at the whole line's year to date in the 10-Q before, where the
earlier 10-Qs printed the whole line and not the continuing one, and
either the later 10-Q prints the whole as the continuing part, or the
earlier ones printed no flow of discontinued operations (a balance
"including" them is none) and the later one prints the same comparative
for both, so the business discontinued is new. AMD's 2025 operating cash
flow from continuing operations starts at the half year, 2,401 million,
beside a 2024 comparative of 1,114 for both, and its first 10-Q printed
the whole as 939, so the second quarter is 1,462, as AMD reported. A
business long held is reclassified for every period shown, so the 10-Qs
before say nothing: S&P Global's 2026 third-quarter 10-Q moved Mobility
out of the year to date (continuing 347 million, whole 734; 2025's -559
against -6), and its continuing line opens at nine months, dropped. A year's
undimensioned income statement line moves onto the next year's quarterly
comparatives when they still fit under its 10-K (the 10-K less them keeps its
sign), and either its own first three quarters overshoot the 10-K by more
than 5%, or the next year's 10-K reprinted the year unchanged while the next
year's 10-Qs reprinted the quarters otherwise. The 10-K then already stood on
the comparatives' basis, and the year less its own quarters would mix two:
Uber's Q4 2020 revenue came out at 2,226 (11,139 less nine months of
8,913) against the 3,165 it reported; Alphabet's Q4 2012 revenue and
Meta's Q4 2016 net income likewise. The comparatives
replace the three quarters and Q4 is the 10-K minus them. Its members
follow axis by axis: a moved quarter takes the members next year's 10-Q
reprinted for it when they, a stored breakdown of them, or a breakdown
plus members printed beside it that later years dropped (Uber's All Other
revenue beside Mobility, Delivery and Freight) add up to the restated
quarter, and Q4 is the 10-K's members less those three restated quarters,
never less the 10-Q's nine months on the old basis
(S&P Global's 2012 segments without McGraw-Hill Education, Netflix's 2018
costs by product; `with_restated_members` in
[restatement.py](filings/refresh/stages/quarterly/restatement.py)). A quarter
whose reprint does not add up keeps its filed members. A reprint that carves
members out of one the 10-K prints (Uber's 2021 10-Qs taking France and
Australia out of All other countries) leaves that member's Q4 wrong; a
`financial-rewrites.csv` row sets it. A cash flow line, whose 10-Qs
print years to date, is paired on its nine months against the three
quarters next year's 10-Qs reprinted (`ytd_years` in
[restatement.py](filings/refresh/stages/quarterly/restatement.py)) and
moves only when it can follow: the 10-K then stands on the comparatives'
basis. Where next year's 10-Qs left a line out and reprinted its
section's total unchanged, and the line's nine months, more than the
total's rounding, account for what the moved lines changed by, each by
its weight under the total, the line was folded into them (`in_whole_sections`, `dropped_years`), and the
year's 10-K says which basis it stood on. Where it printed the folded
line, the moved lines stay as filed: Meta's 2022 10-Qs folded 2021's
purchases of equity investments, 46 million in the nine months, into
other investing activities (160 filed, 206 reprinted), both 10-Ks print
the two lines apart (47 and 284), and other investing moved alone counted
the 46 million twice. Where it did not, the folded line follows them onto
nothing, its quarters restated at zero beside the figures filed:
Alphabet's 2024 10-Qs folded 2023's amortization of intangible assets
into depreciation and other items, 373 million net, which its 2023 10-K
prints no line for, so Q4 depreciation is 3,316 million, where the 10-K
less the nine months filed gave 1,936. The mirror is a line next year's
10-Qs carved out of others: the year's 10-K prints it, none of its 10-Qs
does, and next year's 10-Qs reprint each of its three quarters
(`carved_years`, `carved_following`). Where its section's total was
reprinted unchanged, and its reprinted nine months, more than the total's
rounding, account for what the moved lines lost, each by its weight under
the total, it takes those reprints as its restated quarters. As filed it
was inside the lines it came out of, zero in each 10-Q, so the 10-K's
figure is Q4's, and the lines add up to the same Q4 on either basis.
AMD's FY2024 10-K prints the amortization of acquisition-related
intangibles apart from depreciation and amortization (2,393 and 671
million), its 2024 10-Qs print the two as one, and its 2025 10-Qs reprint
2024's quarters of each (622, 603 and 585 of amortization): depreciation's
Q4 is 172 restated (-1,638 as filed) and amortization's 583 (2,393 as
filed), 755 either way, where the restated quarters had lacked 2.4
billion. Twelve line-years at nine companies were carved so (Mastercard's
2014 amortization of customer incentives, Walmart's fiscal 2012 deferred
income taxes). A total next year restated (S&P
Global's 2012 without McGraw-Hill Education) moves its year on its own
terms, and its lines with it, and so does a subtotal or a line whose
reprint only puts its sign right. Its facts are tagged with either sign, so
where the nine months and the reprint differ in sign it follows only a
reprint with the year's sign: AMD's 2013 10-Qs reprinted 2012's
receivables as 237 million against the -237 and -290 its 2012 10-Q and
10-K gave. EPS follows a year whose net income moved where each of its
three reprints is the restated net income over the quarter's own share
count, within 2 cents or 3%, which a split-adjusted reprint is not; its
Q4 is then checked like one as filed, by the next 10-K's tag of the
quarter (with no split between the two 10-Ks), else the restated net
income over Q4's count, backed out of the counts next year's 10-Qs
reprinted for Q1-Q3 (Meta's 2016 after ASU 2016-09: 1.21 as reported,
where the counts filed gave 1.19). Where neither agrees, or neither
exists, the year's EPS stays as filed: the subtraction alone is no Q4, and
a 10-K/A that printed no EPS leaves Q4 the original year less the reprints
([restated_eps.py](filings/refresh/stages/quarterly/restated_eps.py)).
Apple's fiscal 2009 shows 2.50, 1.79, 2.01 and 2.77 diluted, as its
fiscal 2010 10-K tagged them. Its members (EPS by class of stock) follow
with it onto the same 10-Qs' reprints, all three quarters or none, so
Meta's 2016 Class A and B diluted EPS read 0.60, 0.78, 0.90 and 1.21 like
the line; with the line back as filed, they go back too. Share counts stay
on the filed quarters.
Moving a year trades the
release's Q4 for one consistent with the restated quarters: Tesla's Q4 2024
net income is 2,128, the 10-K less the 2025 10-Qs' restated nine months,
where the release printed 2,317, which stays as its `original_value`. Q4 is
otherwise the annual
figure of that same member minus the nine-month YTD on the quarter before the
10-K, which closes 80 to 125 days before the year end
(`LAST_QUARTER_GAP_DAYS` in [rules/periods.py](filings/refresh/rules/periods.py)):
a year of 12, 12, 12 and 16 weeks closes 112 or 119 days after its third
quarter, and Costco's fiscal 2013-2016 dividends had no fourth quarter
(311 million in fiscal 2014, two payments of the 16 weeks). A 10-K/A that restated the year's income lines is not that annual
figure: the quarters were filed beside the original 10-K, so Q4 subtracts
them from the original (Apple's fiscal 2009, 9,870 as reported where the
amendment gave 16,238; `as_originally_filed` in
[rows.py](filings/refresh/stages/quarterly/rows.py)), and the year shows the
amendment. A later filing can recast the year under new members, so every member's
Q4 on one axis comes from the same 10-K, including rows dedup ranked lower: an
amendment, then the year's own 10-K unless a restatement replaced all its
members, then one on the quarters' split (its
members all have quarters and every member with quarters is in it), then the
first 10-K filed after the quarters (a backfilled comparative does not count),
then the latest before them. A member that 10-K leaves out comes from the next
one in that order. The year's own 10-K yields to a later one when it introduced a line its
quarters lack, no 10-Q prints the nine months on its split, and a later 10-K
pairs with a 10-Q whose nine months carry that line. Q4 then uses only that
later 10-K's members. Microsoft's fiscal 2023 10-K split Dynamics out of Office
and Other, so subtracting the old quarters gave Other a Q4 of -3,924. The nine months come from the 10-Q a year later when the
first 10-K after it prints the year as this 10-K did and all its members on that
axis are the 10-K's, and its comparative nine-month line equals the year's own
(Alphabet's 2013 10-Qs reprinted 2012 without Motorola's home business), unless
it prints every member within its rounding of the year's own 10-Q: NVIDIA's
fiscal 2016 10-Qs reprinted fiscal 2015's segments in millions, and the own
thousands keep them adding up to the line. Before
any later 10-K exists, a 10-K that reprinted an earlier year on the axis at
other values counts as that basis: Broadcom's fiscal 2025 10-K moved revenue
from subscriptions and services to products, and its fiscal 2026 third-quarter
10-Q reprinted the nine months on it, so Q4 is 4,793 rather than -898. That
holds unless
next year's comparatives already replaced that line's quarters: a 10-K that moved a line out of another (Tesla's fiscal
2021 10-K taking regulatory credits out of automotive sales) subtracts the
reprint on its own split. Otherwise they come from a 10-Q whose members are the
10-K's, the year's own first, so a 10-K on new members subtracts a 10-Q that
reprinted the nine months on them and not quarters filed on the old ones.
Without such a 10-Q, Q1–Q3 are subtracted. A member of the first-ranked
10-K gets Q4 from those nine months even when its Q1–Q3 are hidden as a recast
(Amazon's 2016 10-K introduced new categories, and only the 2017 10-Qs printed
2016's quarters on them). A later gap
in an existing series stays as its own quarter. Rows in
`financial-rewrites.csv` then delete, replace, or add one member for one
period. `granularity=quarterly` is applied while building
`quarterly_financials`, and `granularity=yearly` while building
`yearly_financials`. A quarterly row leaves the annual figure as filed.
Sparse series (e.g. a geo member tagged only in Q1 and
the 10-K) are left without a calculated Q4 rather than dumping the residual
into the year-end quarter. Balance Sheet and share-count lines are
point-in-time and come from the annual filing instead of being summed; a
weighted-average share count is known by its concept's local name
(`WeightedAverage...Share...`), so a filer's extension (Tesla's
`tsla:WeightedAverageNumberOfSharesOutstandingBasicAndDilutedOne`) gets no
Q4 either. A line is per-share by its unit or, as the
parser reads it, by its concept name (filers' EPS units include `shares` and
`unit16`); one per-share fact makes the whole line per-share, since S&P
Global's 10-Qs tag dividends per share in `usd` and its 10-Ks in
`usdPerShare`. A per-share line follows a restated year onto a later
10-Q's reprint only where the share counts check each quarter (above):
Tesla's 2022 quarters stay as filed, not split-adjusted.
A per-share Q4 (EPS) is the first of three that applies, each later one
the check on the one before:

1. the Q4 the year's own 10-K tagged, within 10 cents or 10% of the
   derived figure (10-Ks printed each quarter until fiscal 2021);
2. Q4 net income over Q4's weighted share count, backed out of the year's
   and the quarters' counts, within 2 cents or 3% of the subtraction;
3. the subtraction: the 10-K less the nine months, across stock splits.

Each replaces the figure as filed (`original_value`), and `value` with it
where `value` shows that figure. Rewrites apply after all three, so a
`financial-rewrites.csv` delete removes a tagged Q4 too. Against 154
printed fourth quarters, 82 matched to the cent with the subtraction alone,
121 with the share counts, and 145 with the 10-Ks' own figures (most of the
printed ones are those 10-K tags, so read the last as a consistency check);
against the 38 earnings releases printed, 21 and 35. In order from the
last:

The subtraction is the 10-K less the nine months the third-quarter 10-Q
printed, and less Q1–Q3 only where no 10-Q printed them. The nine months
divide by one share count, while each quarter divides by its own, so the
quarters miss the year whenever the count moved: Tesla's 2016 shares grew
17%, and −4.68 less the nine months' −3.94 is −0.74 (Tesla reported
−0.78), where less the quarters it was −0.60. Against the fourth quarters
releases printed, the nine months matched 31 of 65 to the cent where the
quarters matched 27, and came closer in 43 and further in 21, mostly by a
cent of rounding. Either is put on the 10-K's share count: each amount is
first put on the count before every split the statements apply
(`filing_splits`, below) that was effective when it was filed, then back on
the 10-K's ([rules/splits.py](filings/refresh/rules/splits.py)).
Tesla's 2022 10-Qs filed Q1 2.86 and Q2 1.95 before its August 3-for-1
split, so Q4 is 3.62 − (0.95 + 0.65 + 0.95) = 1.07, as Tesla reported (kept
to four places, 1.0667, before the nine months: their 1.07 is on the new
count already); the quarters stay as filed. A split the statements miss
gives a wrong Q4.

**Stock splits.** Each source finds splits on its own
([filings/splits/](filings/splits/)), and none reads another's data:

- The filings (`filing_splits`): a filing filed after a split reprints
  earlier periods' EPS and weighted share counts at its ratio (Apple's
  fiscal 2013 diluted EPS, 39.75 in that year's 10-K, is 5.68 in the next).
  Basic and diluted EPS and every weighted share count are read by local
  name in any namespace (IFRS's `DilutedEarningsLossPerShare`, Tesla's own
  share counts); EPS from continuing or discontinued operations is not,
  since edgartools sums it across share classes (Alphabet's 2014
  discontinued operations reprinted at four times their value). A split is
  confirmed where a per-share amount and a count moved, or one of them in
  two periods, and falls between the last filing on the old count and the
  first on the new.
- The documents (`document_splits`): the same reprints in the earnings
  releases' tables, which reach back to the first release stored
  (Netflix's 2004 split, Apple's 2005 and NVIDIA's 2007 3-for-2), and the
  sentence a release states it in ("a three-for-two stock split on
  September 10, 2007"), which `make documents-extract` stores in
  `docs.document_split_mentions`
  ([split_mentions.py](filings/documents/split_mentions.py)). A sentence
  gives the quote and the date, and alone gives Microsoft's February 2003
  split, older than its first release stored.

`stock_splits` merges both with
`stock-split-overrides.csv` (in each company's folder)
([resolve.py](filings/splits/resolve.py)). Evidence of one ratio whose
windows overlap is one split, between the latest print on the old count
and the earliest on the new. Its date is a pin's, else a sentence's where
the window allows it (a sentence may date the announcement: "On January
30, 2024, we announced ... a 3-for-1 forward split"), else the day after
the last print on the old count. The refresh and the chart marker compare
a split only with filing and release dates, so for all 20 splits the CSV
held they read the derived date as they read the true one. The statements
read `filing_splits`, the filings and the overrides alone, so a document
never changes a financial figure. `GET /splits` reads `stock_splits`,
places each applied split in the first fiscal quarter whose earnings
release (the rule of the price charts' markers), else its end, came
after it (`fiscal_place` in [db/splits.py](filings/db/splits.py)), and the UI
draws it as a dashed line on per-share charts; per-share figures stay as
first printed. The tables are created by their own migration, `0010`.
A `pin` row adds a split or fixes its date and names the announcement; a
`delete` row vetoes one and says why. Both need a full `make refresh`, since
`filing_splits` runs with the statements and `STAGES=splits` does not
rebuild it. `11` lists each split the sources
disagree on: documents alone after the first XBRL filing (a release row
read on two bases, or a split the filings miss, which a pin gives the
statements), one figure in one period (applied for the KPI charts where
documents confirm it, never for the statements without a pin), a
sentence dated after every document that states it (announced, not yet in
effect), and a pin no source's window allows. A share count that only
jumps is no split: Palantir's listing and SoFi's merger in 2021. Nor is a
per-share amount that moved where a count of the same line or class, in
the same two filings, stood still (`contradicted` in
[reprints.py](filings/splits/reprints.py)): Microsoft's April 2004
release reprinted fiscal 2003's EPS restated for SFAS 123, 0.74 diluted
for the nine months as 0.55, beside the basic shares filed, and read as a
4-for-3 split. Nor is a
count read at another scale: Alphabet's 2021 releases print shares in
thousands under a table in millions, which after its 20-for-1 split read
1-for-50. Reverse splits read the same way, as 1 new share for a whole
number of old, up to 1-for-250; a proxy's range ("between 1-for-5 and
1-for-50") is not one.

In a year that mixes profit and loss quarters, a
loss quarter's diluted EPS uses basic shares and the remainder is only
close. Tesla's Q4 2018 and 2019 (0.84 and 0.62 against 0.78 and 0.56)
and Uber's Q4 2019, the year of its IPO (−0.02 against −0.64), are deleted
by `financial-rewrites.csv` rows, and so are Tesla's Q4 2016, the quarter
it acquired SolarCity (−0.74 against −0.78), and Palantir's Q4 2020, the
year of its listing (0.23 against −0.08), whose counts the year's average
cannot back out. The KPI tables then take the figure the release printed.

That subtraction is then checked against the filer's own arithmetic, Q4
net income over Q4's weighted share count, which the share counts the 10-K
and 10-Qs tag give: the year's count is the day-weighted average of its
quarters', so Q4's is the year's times its days less Q1–Q3 times theirs,
over Q4's days ([quarterly/eps.py](filings/refresh/stages/quarterly/eps.py)).
Each quarter's count is its own, not a year to date beside it (Moody's
fiscal 2023 third quarter, whose table row is the nine months' average),
each is put on the 10-K's across a split, a count tagged in thousands
(NVIDIA's early 10-Qs) on shares, and a loss quarter's diluted
count, printed as basic, gets the year's dilutive shares back when the
year shows income, since the year to date still counts them. A loss Q4
divides by basic shares, and a profit Q4 in a loss year is left alone.
The numerator is net income available to common stockholders where
tagged, else net income, else `ProfitLoss` less the noncontrolling
interests' share (Visa tags its net income as `ProfitLoss`). Share counts
named `...Adjustment` are the dilutive shares alone and are not read.
Convertible notes break the back-out (AMD's 2020 diluted count for the year
is below every quarter's), so the result, to the cent, replaces the
subtraction only within 2 cents or 3% of it, whichever is wider. Against
154 printed fourth quarters that matched 121 to the cent where the
subtraction matched 82, and 142 within a cent against 131; against the 38
earnings releases printed, 35 against 21. The bounds won in 11 of 13 folds
with each company held out.

Where the year's own 10-K tagged its fourth quarter, that figure is Q4
instead, with `source_type` `10-K` ([quarterly/tagged.py](filings/refresh/stages/quarterly/tagged.py)).
10-Ks printed each quarter of the year until fiscal years ending in 2021,
and their XBRL tags the three months to the year's end. It is read from
EDGAR's company facts of that 10-K (`make documents-ingest SOURCES=xbrl`),
and only that 10-K counts: a later one reprints the quarter on its own
share count (Mastercard's FY2013 10-K, after its 10-for-1 split). The
derivations cannot reach some of those figures: Mastercard's Q4 2011
earned 19 million, 0.15 a share, where the year less nine months gave 20
million, and Broadcom's fiscal 2015 Q4 divided by a diluted count its
convertible notes raised to 288 million (1.49, where both derivations
gave 1.55). A filer can tag its quarterly table on the wrong dates
(Amazon's FY2012 10-K gives 2012's quarters 2011's figures, a Q4 of 0.38
against the 0.21 it earned), so the tagged figure stands only within 10
cents or 10% of the derived one; of 491, every other one was within 5%.
Only per-share lines take it; elsewhere the 10-K's quarter and the year
less nine months differ by rounding only. An
undimensioned per-share amount that equals the sum of two or more of its own
share-class members is dropped (`without_summed_per_share` in
[rules/facts.py](filings/refresh/rules/facts.py)): edgartools totals a face
line that only has class members, so Visa's EPS by share class read 6.10
(A + B + C) and Alphabet's 2016 EPS four times its 6.02. A share count
summed the same way is dropped where the filing's EPS by class differs by
more than 5%, since the classes then convert at different rates
(`without_summed_share_counts`):
Visa's 1,933 million Class A diluted shares, which already count B and C
as converted, read 2,067 million with them. Fact overrides 1100201-1100202 clone
Class A onto the line, as 1100197-1100198 do for its EPS. Alphabet's classes earn
the same per share, a cent of rounding apart at times, so their sum is its
count and stays. Members on other
axes keep the total: Moody's 2018 10-Qs print EPS beside "Under Previous
Accounting Guidance" and "Effect of Change" columns that add up to it.

**Original and restated.** `quarterly_financials` and `yearly_financials`
hold each figure on two bases. `value` is the one shown. `original_value` is
what the period's own filings give: the 10-Q's quarter, the 10-K's year, and
for a Q4 the 10-K less the quarters as filed. `restated_value` is a later
filing's figure for the period where it differs: next year's 10-Q for a
quarter, the next annual report for a year. A reprint within 0.1% of the
figure filed, or within its own rounding (a quarter filed in thousands
reprinted in millions), or the same amount with the other sign, restates
nothing.
`original_filing_id` and `restated_filing_id` name the two filings, and
`filing_id` the one `value` came from. A quarter shows the restated figure
only in a year that moved, as above; the quarterly stage derives the table
twice, restated and as filed, and merges the two row by row (`on_both_bases`
in [quarterly/](filings/refresh/stages/quarterly/__init__.py)). Uber's first
quarter of 2020 is 3,248 with 3,543 as its original, and its Q4 3,165 with
2,226. A quarter next year's 10-Q printed otherwise in a year that did not
move stays as filed, with the later figure beside it. A member the
restatement dropped (one next year's 10-Qs no longer print) keeps a row with
its original value and no `value`, so a reader of the table skips a
non-abstract row whose `value` is null. A year always shows the figure
filed, and keeps the next annual report's reprint in `restated_value`:
showing it would need the year's quarters to follow, and the restated year
less next year's 10-Q comparatives matched the fourth quarter a later
release reprinted in only 6 of 15 cases checked, because the next 10-K is
often on a later basis than the next 10-Qs. The FY2020 10-K took Uber's 2019
revenue from 14,147 to 13,000 while the 2020 10-Qs reprinted 2019's quarters
unchanged. A `financial-rewrites.csv` row edits the basis shown and leaves
the other; a member is on the restated basis wherever its line shows a
restated figure that period, and a `set` to the row's `restated_value`
shows that later print and keeps the figure filed. `GET /financials` serves `original_value`, `restated_value` and
`basis` with each value, and `basis=original` returns every period as
filed. The KPI tables read the lines as filed (below). The full account,
with what each combination of the three values means and how to check a
company, is in [docs/restatements.md](docs/restatements.md).

## Override cookbook

The CSVs in [migrations/data/](migrations/data/) are the source of truth
for the config tables, one file name per table, all loaded by
[seed_overrides.py](filings/scripts/seed_overrides.py) (`--tables` names
them): `concept-normalization-overrides.csv` (`concept`),
`dimension-normalization-overrides.csv` (`dimension`),
`financial-facts-overrides.csv` (`facts`),
`dimension-breakdown-overrides.csv` (`breakdowns`),
`financial-rewrites.csv` (`rewrites`), `kpi-definitions.csv`,
`kpi-mappings.csv`, `kpi-manual-facts.csv`, `stock-split-overrides.csv`,
`ratio-input-sources.csv` (`ratio_input_sources`; see Ratio inputs below) and
`manual-estimates.csv` (`manual_estimates`; see Analyst estimates below),
and the entity graph's `entities.csv`, `entity-aliases.csv` and
`activities.csv` (`entities`, `entity_aliases`, `activities`; see Entity
graph below). Six more are read where they are used and checked by the same loader:
`company-ids.csv` (migration 0002 and ingest), `ir-sources.csv`
(`make documents-ingest SOURCES=ir`), `price-listings.csv` and
`price-splits.csv` (`make prices-ingest`: a listing priced beside or
instead of the company's first ticker, and a split the price provider
applies without listing it, with its source; see
[docs/market-data.md](docs/market-data.md)), and `archive-symbols.csv`
(`make estimates-ingest BACKFILL=1`: the symbols a listing traded under
before its own, with their dates; see Analyst estimates below), and
`estimates-universe.csv` (`make estimates-capture`: the listings whose
raw consensus the capture keeps as files, one folder for every company;
see Analyst estimates below).
This section covers the first five;
the KPI files are in [fix-kpis](.claude/skills/fix-kpis/SKILL.md) and the
split overrides under Stock splits above. `make overrides-load` replaces the
table contents with the CSVs, so deleting a line removes the override.
Always follow with `make refresh`.

**One folder per owner.** Each file name is in a folder per owner, with
the full header in every file ([override_files.py](filings/core/override_files.py)):

```
migrations/data/
  company-ids.csv                         the registry, ids and tickers
  global/kpi-mappings.csv                 company 0's rows, for every filer
  companies/wmt/kpi-mappings.csv          Walmart's (15) rows only
  companies/googl/financial-facts-overrides.csv
```

A company's folder is named by the first ticker `company-ids.csv` lists for
it, in lower case, and holds that company's rows alone: the loader refuses
a row whose `company_id` is not its folder's, and a file whose header
differs from the global file of its name or another file it reads; a whole
load also refuses a folder no pinned company names. Copy the header from
another company's file to start one. A missing file is no rows. `make
overrides-load COMPANY_IDS=15` (and `overrides-check`) reads, checks and
replaces Walmart's rows alone, and reads the global catalog to look its
KPIs up without checking it, so a run on one company never fails on or
rewrites another's, nor on a half-made global edit. An id `company-ids.csv`
does not pin is refused. `COMPANY_IDS=0` loads the global rows, which
change every company, so refresh them all after it; it reads no company's
files, so a global catalog load checks the KPIs every company's loaded
mappings and manual facts name, and fails on one it no longer defines.
Without `COMPANY_IDS` every table is replaced whole.

**Ids per company.** Where a file carries `id` (`financial-facts-overrides.csv`,
`kpi-mappings.csv`, `kpi-manual-facts.csv`, `stock-split-overrides.csv`,
`manual-estimates.csv`),
each company takes ids from its own block, `company_id × 100,000` to the
next: global rows keep 1 to 99,999, Walmart's run from 1,500,000. Take the
next id of the company's own file; the loader refuses an id outside the
block, so two runs on two companies never take one id. Ids filed before
December 2026 were renumbered by that rule, so an older note's "fact
override 134" (AMD) is 1000134, its last five digits the old id.

**Parallel runs.** A load and a refresh hold an advisory lock per company
(`COMPANY_LOCK` in [core/locks.py](filings/core/locks.py)): a load from its
first read to its commit on each company it writes, a refresh while it
reads that company's own config rows, computes and writes it. Two loads or
refreshes of one company take turns, and a refresh waiting logs so; other
companies never wait. The admin API picks a new override's id under a
second lock, `OVERRIDE_LOCK`, which a load holds too and a refresh does
not, so it waits for a load of the company, never for its refresh. A load
only raises a table's id sequence, under that table's lock, since a load of
another company at once has taken ids it cannot see. The refresh reads the global rows once, in one
snapshot, so a global load committing meanwhile is seen in every table or
none. Each load records a hash per table and company (`config.override_loads`),
and a company edited since its last load blocks only that company's load.

Blank cells mean NULL. In `financial-facts-overrides.csv` only, the literal
`__EMPTY__` means "match the empty string" as opposed to blank, which means
"match anything".

### Symptom to fix

| Symptom | File | Key columns |
| --- | --- | --- |
| Two labels for the same line across years | `concept-normalization-overrides.csv` | `normalized_label` on both concepts |
| Line item sits under the wrong subtotal, or under none | `concept-normalization-overrides.csv` | `parent_concept`, `weight` |
| Missing section header in the statement tree | `concept-normalization-overrides.csv` | `is_abstract`, `abstract_concept` |
| Expense reported positive in some years, negative in others | `concept-normalization-overrides.csv` | `weight` |
| Segment or product members named differently across years | `dimension-normalization-overrides.csv` | `normalized_member_label` |
| Same segment on Product for Revenue but on `StatementBusinessSegmentsAxis` (or Geographical) for Operating Income or segment costs | `dimension-normalization-overrides.csv` | the segment's qname on `us-gaap:StatementBusinessSegmentsAxis`, `normalized_axis_label` = revenue's axis |
| Segment members never add up to Operating Income | `dimension-normalization-overrides.csv` | the corporate, unallocated or elimination member (`CorporateNonSegmentMember`, `MaterialReconcilingItemsMember`, `IntersegmentEliminationMember`) onto the segment axis |
| A set of members that adds up to a subtotal or to the line is missing, or one is a coincidence | `dimension-breakdown-overrides.csv` | `parent_member`, `members` |
| One member is wrong for one period on the quarterly or yearly layer | `financial-rewrites.csv` | `granularity`, `action`, `period_end`, `value` |
| The same fact must also appear on another axis, and the original line stays | `financial-facts-overrides.csv` | `action=clone` |
| Company-specific concept that should be a dimension of a standard concept | `financial-facts-overrides.csv` | `to_concept`, `to_axis`, `to_member`, `to_member_label` |
| Advertising and other revenue filed as their own concepts, with no axis | `financial-facts-overrides.csv` | `to_concept` is the face revenue concept, plus `to_axis`, `to_member`, `to_member_label` |
| One bad value in one filing only | `financial-facts-overrides.csv` | `from_period`, `to_period`, `form_type`, `from_filing_period`, `to_filing_period` |
| Every member of an axis collapses onto one label (AMD's regions all "CHINA") | `financial-facts-overrides.csv` | One filing's label linkbase crossed the labels (AMD's FY2024 10-K labels `country:JP` "China"), and grouping chained every member through them. Rewrite that filing's facts onto their own qnames with their own labels, bounded by filing period |
| A split adds up only to a member on another axis (TSMC's nodes to wafer revenue) | `financial-facts-overrides.csv` | `action=clone` of the remaining member onto the split's axis, so the split adds up to the line (TSMC's non-wafer revenue on Technology) |
| A two-dimension fact is stored on one cut only (Netflix's streaming regions only on Geographical) | `financial-facts-overrides.csv` | `action=clone` onto the other cut's member, unbounded; where a filing prints that member too, the clone ties it |

Reach for `concept-normalization-overrides.csv` first. It is declarative and
global-capable, so one row can fix every company at once. Use
`financial-facts-overrides.csv` only when the fact itself is wrong, since it
rewrites raw data and is almost always company-specific.

`financial-rewrites.csv` is the last resort. Prefer a parser fix when the
amount is in the filing's XBRL and never lands in `financial_facts`. Prefer an
override when the fact is stored and the label, parent, member, sign, or
period is wrong. A rewrite types one number onto the quarterly or yearly layer
after derivation, and only when neither of those can express the correction.

### `financial-rewrites.csv`

Last resort, after a parser fix and an override. One row edits one member on
one already-derived layer.

`company_id,statement,normalized_label,axis,member,period_end,granularity,action,value`

One row edits one member on one layer. `granularity` is `quarterly` or `yearly`. `delete` removes it, `set` replaces its value, and `add` inserts a member copied from another member of that axis and period, or from the undimensioned line when that axis has no row yet. Blank `axis` and `member` are the undimensioned line. `value` is set for `set` and `add` only. A quarterly row leaves the annual figure as filed.

```csv
8,Income Statement,Revenue,Geographical,Other,2023-07-30,quarterly,delete,
```

### `concept-normalization-overrides.csv`

`company_id,concept,statement,normalized_label,is_abstract,is_global,abstract_concept,parent_concept,description,unit,weight`

Primary key is `(company_id, concept, statement)`. `parent_concept` and
`abstract_concept` must refer to another row in this file with the same
`statement` and `company_id`. Set `unit` on non-abstract rows and `weight`
whenever `parent_concept` is set. Quote any field that contains a comma,
including `description`: the loader refuses a row with more fields than the
header, since an unquoted comma shifts the columns.

Do not set concept `weight` when the raw fact weight is already `-1`. The
normalized value is negated when `raw weight × override weight` is negative, and
the stored weight is the override, so a `+1` override on a `-1` fact flips the
sign and the rollup subtracts the line. Correct that fact with
`to_weight` in `financial-facts-overrides.csv` instead. Any weight change is a
chaining input on the next refresh: two unrelated lines that now share an amount
will link. Re-check those chains before merging labels.

Give every company the same label for cash:

```csv
0,us-gaap:CashAndCashEquivalentsAtCarryingValue,Balance Sheet,Cash and Cash Equivalents,False,True,,,,usd,
```

Attach payables to current liabilities so the subtotal adds up:

```csv
0,us-gaap:AccountsPayable,Balance Sheet,Accounts Payable,False,True,us-gaap:LiabilitiesCurrentAbstract,us-gaap:LiabilitiesCurrent,,usd,1.0
```

Declare the section header that row points at:

```csv
0,us-gaap:LiabilitiesNoncurrentAbstract,Balance Sheet,Non-current Liabilities,True,True,us-gaap:LiabilitiesAndStockholdersEquityAbstract,,,,
```

Relabel one company's concept without touching anyone else:

```csv
2,us-gaap:AdvertisingRevenue,Income Statement,Revenue,False,False,,,,usd,
```

### `dimension-normalization-overrides.csv`

`company_id,axis,member,member_label,is_global,normalized_axis_label,normalized_member_label,tags`

Match on `member` when the company uses a stable XBRL member, on `member_label`
when it only has a human label, and on neither to rewrite a whole axis. `tags`
is semicolon-separated.

```csv
2,us-gaap:StatementBusinessSegmentsAxis,goog:GoogleServicesMember,,False,Product,Google Services,
0,us-gaap:StatementBusinessSegmentsAxis,,Japan,True,Geographical,Japan,
0,srt:ProductOrServiceAxis,,,True,Product,,
6,us-gaap:StatementBusinessSegmentsAxis,uber:RidesMember,,False,Product,Mobility,
8,srt:ConsolidationItemsAxis,us-gaap:CorporateNonSegmentMember,,False,Business Segment,All Other,
```

The first maps one company's segment member. The second matches any company that
labels a segment "Japan". The third renames an axis globally and leaves members
alone. The fourth is the Operating-Income case: segment revenue, operating
income and the ASU 2023-07 segment expenses all arrive on
`StatementBusinessSegmentsAxis` with the segment's qname once the refresh reads
`OperatingSegmentsMember` facts on their real slice, so one row per qname puts
every line on revenue's axis, and a legacy qname (Rides) joins its successor.
Grouping is per metric, so inference will not pull OI onto Product by itself.
The fifth puts the corporate member beside the segments so they add up to the
line.

A raw segment axis (`us-gaap:StatementBusinessSegmentsAxis`,
`srt:StatementBusinessSegmentsAxis`, `ifrs-full:SegmentsAxis`) is shown as
`Business Segment` (`display_axis` in
[rules/facts.py](filings/refresh/rules/facts.py)), so a row that keeps a member
on the segment cut writes `Business Segment`. The name is given after
grouping, not by a global axis row, because an axis label keeps a member out
of the group of its twin on another axis: a global row put Apple's Americas
segment on `Business Segment` beside the Americas region instead of joining it
on `Geographical`.

Key these rows on the qname: a row on `ConsolidationItemsAxis` with a
label such as `Operating Segments - X` only matches facts the refresh could
not move (see `15`). `13_dimension_axis_splits.sql` and
`15_segment_alignment.sql` flag these splits.

An override labels a whole group, not one member. Members that share an XBRL
member name, a member label, or a normalized label are one group, and the
override of the group's latest member wins. Tesla's 2014–2017 credits on
`us-gaap:ProductOrServiceAxis` and the 2018 10-K's on `srt:ProductOrServiceAxis`
both use `tsla:RegulatoryCreditsMember`, so two overrides on them land on one
label. To give part of a series its own label, rewrite those facts onto another
member with `financial-facts-overrides.csv` (bounded by `from_period` and
`to_period`), and check `dimension_normalization` after the refresh.

### `dimension-breakdown-overrides.csv`

`company_id,normalized_label,axis,parent_member,members`

One row is one breakdown, written with normalized axis and member labels.
`members` is semicolon-separated. A blank `parent_member` is the undimensioned
line. A blank `normalized_label` applies the row to every metric that reports
the members on that axis. There are no global rows.

The rows for one parent on one axis are its complete list of breakdowns: they
replace everything inferred for that parent on that axis, and other axes keep
their inferred breakdowns. Restate any inferred alternative you want to keep. A
row with blank `members` leaves the parent without breakdowns.

```csv
1,Revenue,Geographical,,U.S.;China;Other countries
1,Revenue,Geographical,,Americas;Asia-Pacific;China;Europe;Japan
5,Revenue,Product,Automotive Revenues,Automotive sales;Automotive regulatory credits;Automotive leasing
5,Revenue,Product,Total revenues from sales and services,
```

The first two pin Apple's two geographic splits. The third declares a split
that inference missed (it needs two matching 10-K years). The fourth removes
every breakdown of a subtotal. A declared breakdown skips the two-year and
expansion rules but, like an inferred one, only lands on rows where its members
add up, so a wrong one shows in `14`. Overriding a parent also hides any split
that inference would find for it later.

### `financial-facts-overrides.csv`

`id,company_id,concept,statement,axis,member,label,form_type,from_period,to_period,to_concept,to_axis,to_member,to_member_label,to_weight,is_global,action,from_filing_period,to_filing_period`

Left-hand columns match, `to_*` columns rewrite. `to_axis`, `to_member` and
`to_member_label` must be all set or all blank; a check constraint enforces it.
`to_concept` is required on every row, including a weight-only rewrite; repeat
the source concept there. `from_period` and `to_period` bound the fact's
`period_end`; `from_filing_period` and `to_filing_period` bound the fiscal
period of the filing it came from, so a rewrite can leave a later filing's
comparatives alone. Bound a member rewrite by filing period whenever a later
filing restated those periods. A rewrite bounded only by `from_period` and
`to_period` also catches the restated reprints. `dimension_normalization`
then sees two values in one slot and drops the slot, so the target member
gets no mapping. Alphabet's overrides 200063 and 200065 left Q2 and Q3 2019 other
revenues on the raw axis that way, drawn as "Google (remainder)". The `id` column is preserved so admin CSV exports
round-trip, and a clone's row id is a hash of it. A new row takes the next id
of its company's block (Ids per company, above); a blank `id` fails the load.

`action` is `rewrite` or `clone`. Blank means `rewrite`: one matching row
replaces the fact, and a company-specific row beats a global one. `clone`
keeps the fact and inserts an extra copy for every matching row, so one
undimensioned line can be placed on two axes. A clone requires `to_axis`,
`to_member` and `to_member_label`; `__EMPTY__` in all three puts the copy on
the undimensioned line. Visa prints EPS only by class of stock, and Alphabet
did from the second quarter of 2015 through 2017, so overrides 1100197-1100198 and 200199-200200 clone
Class A onto the line (bounded by period for Alphabet, whose other years tag
the line and whose Class A differs from it by a cent in some). Its
`to_concept` is what the copy is
labeled as; the source concept is unchanged. Point a dimension override at
the clone's member so the copy lands on Product or Geographical.

Turn a company-specific revenue concept into a dimension of the standard one:

```csv
5,tsla:AutomotiveRevenues,Income Statement,__EMPTY__,__EMPTY__,,,,,us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax,srt:ProductOrServiceAxis,tsla:AutomotiveRevenuesMember,Automotive Revenue,,False
```

A revenue note sometimes lists the product split as its own concepts, with no axis. The parser keeps those lines as filed when they add up to the face total. Rewrite them onto the product axis. `to_concept` is the revenue line on the face, and `to_member` is the member later filings use for that line, so the years join one series:

```csv
9,us-gaap:AdvertisingRevenue,Income Statement,__EMPTY__,__EMPTY__,,,,,us-gaap:Revenues,srt:ProductOrServiceAxis,us-gaap:AdvertisingMember,Advertising,,False
9,us-gaap:OtherSalesRevenueNet,Income Statement,__EMPTY__,__EMPTY__,,,,,us-gaap:Revenues,srt:ProductOrServiceAxis,us-gaap:ServiceOtherMember,Other revenue,,False
```

Flip a sign for one form type only:

```csv
500006,5,us-gaap:IncomeTaxExpenseBenefit,Income Statement,,,,10-K,,,us-gaap:IncomeTaxExpenseBenefit,,,,-1,False
```

`to_weight` only flips the value against a concept weight: the value is
negated when the fact's weight and the resolved concept weight disagree, and
with no concept weight the fact's own weight is the resolved one. A concept
whose global row leaves `weight` blank (Operating Income) needs a
company-specific concept row with `weight` 1 beside the fact override. AMD's
10-Ks from FY2022 tag the All Other operating loss as a positive
`MaterialReconcilingItemsMember` amount; fact override 1000134 sets `to_weight`
-1 and the company 10 `us-gaap:OperatingIncomeLoss` row sets weight 1. Check
that no other fact of that concept has raw weight -1 first, or it flips too.

Scope a rewrite to a single filing period:

```csv
500007,5,us-gaap:NetIncomeLoss,Income Statement,,,,,2018-09-30,,us-gaap:NetIncomeLossAvailableToCommonStockholdersBasic,,,,,False
```

Give a line its own member while it meant something else. Tesla counted
regulatory credits inside automotive sales until the fiscal 2021 10-K, and that
10-K's comparatives moved them out, so the rewrite is bounded by the filing:

```csv
500095,5,us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax,Income Statement,srt:ProductOrServiceAxis,tsla:AutomotiveRegulatoryCreditsMember,,,,,us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax,srt:ProductOrServiceAxis,tsla:RegulatoryCreditsInAutomotiveSalesMember,Regulatory credits included in automotive sales,,False,,,2021-09-30
```

Keep an undimensioned hedge and also report it on both cuts. The source
concept stays; each clone is revenue on one axis:

```csv
200066,2,us-gaap:RevenueNotFromContractWithCustomer,Income Statement,__EMPTY__,__EMPTY__,,,,,us-gaap:Revenues,us-gaap:StatementBusinessSegmentsAxis,goog:OtherRevenueHedgingGainLossMember,Hedging gains (losses),,False,clone
200067,2,us-gaap:RevenueNotFromContractWithCustomer,Income Statement,__EMPTY__,__EMPTY__,,,,,us-gaap:Revenues,srt:StatementGeographicalAxis,goog:GeographicRevenueHedgingGainLossMember,Hedging gains (losses),,False,clone
```

Every CSV is checked whole before anything is written
([seed_overrides.py](filings/scripts/seed_overrides.py)), and every problem
is listed at once: a row with more fields than the header, two rows on one
key, a `parent_concept` or `abstract_concept` no row of that company and
statement declares, a parent with no `weight`, `is_global` that disagrees
with `company_id = 0` (a check constraint too), a blank facts `id`, a KPI
the catalog lacks, a KPI bound to a line the statements do not publish, an
`ir-sources.csv` kind that `discover` does not read,
and a `company_id` that `company-ids.csv` does not pin. `make
overrides-check` performs the load in a transaction, lists the rows each
table would gain and lose, and rolls it back (`TABLES=concept,facts` narrows both targets to some tables, `COMPANY_IDS=` to some companies); `python -m
filings.scripts.seed_overrides --validate-only` checks without a database,
as CI does. The migrations create the config tables empty, and `make
db-init` loads them all through the same loader.

Rows for a company pinned in `company-ids.csv` but not yet ingested are
skipped with a warning rather than failing the load, so overrides can be
written ahead of time.

## Diagnostics

`make diagnose COMPANY_IDS=7` runs every section of
[sql/diagnostics/](sql/diagnostics/) filtered to those companies, without the
files' `LIMIT`, and prints only the sections that return rows (at most 200
rows each). Its filter wraps each query, so Postgres never applies it
inside a materialized CTE. Such a section reads the companies the runner
puts in the session setting `diagnose.companies`, once, in a `scope` CTE
(`nullif(current_setting('diagnose.companies', true), '')::int[]`), and
filters on `scope.companies IS NULL OR company_id = ANY(scope.companies)`:
NULL under plain `psql`, every company (`17`'s row labels).
`FILES=14,16` restricts it to files by number (`FILES=1` is `01` alone, not
`10` to `19`), or by the start of a name; one that names no file is an
error. Every section carries `company_id`, which a test holds; one without
would print for every company, titled "(all companies)". Use it, not the
plain target: plain `make diagnose` runs each file through `psql` for every
company, most queries `LIMIT` 50, and on a populated database that first page
belongs to other filers. Microsoft's negative Q4 FY2023 Other was in `11` all
along, one row of 68 for Microsoft alone and off the global page. A section whose
SQL fails is printed as FAILED, the others still run, and the command exits
non-zero, so do not filter its output before checking the last line. Run one
file by hand with `psql "$DATABASE_URL" -f sql/diagnostics/03_duplicates.sql`.
Refresh stays narrow too: `make refresh COMPANY_IDS=7`.

The queries that mirror a display rule (`14`'s remainder query mirrors
`_breakdowns_to_show` in [api/financials.py](api/financials.py)) must change
in the same commit as the rule. A query that disagrees with the chart lists
periods the chart draws correctly, teaches you to skip it, and hides the
period it draws wrongly. `make chart-audit` runs the UI's own code and cannot
drift that way, so when the two disagree, trust the audit and fix the query.
It exits non-zero when a ticker is not in `company-ids.csv`, when a request
failed (the API not running, a company named in `TICKERS` it does not know),
and when the UI module it loads has an import it does not rewrite. A full
run lists the pinned companies the API does not know yet as skipped.

It runs the KPI page's code too: `groupTimelines` in the UI's
`kpi-model.ts`, on the responses that page fetches (`/kpis/` on every
timeline and `/kpis/guidance`). For each KPI, axis and timeline it lists
the members with results that the card leaves out, two drawn members on
one color in one period, and a member whose color differs between the
quarterly and yearly timelines. A card draws at most eight members at
once (`MAX_SERIES`, the palette), counted as the page counts them: a
member's results and guidance on both timelines, since one color holds
on both, a half on the quarter it closes. A member left out where every
color holds a drawn member with a figure in one of its periods is a cut
wider than the palette (Alphabet's 2019-2020 revenue lines, SoFi's
products), and a finding; one left out with a color to spare, a shared
color or a moved color is a page bug and fails the run, as does a KPI
request that failed. The page
had kept the first eight members by name across all history, so
Microsoft's revenue by segment drew two quarters of its current segments
and none of fiscal 2016 to 2026; the KPI rows are in the JSONL with
`"kind": "kpi"`.

| File | Finds |
| --- | --- |
| `00_reported_issues.sql` | Open issues reported against the company's statements, segments or KPIs (`review.data_issues`), each with the value the tables hold today beside the one reported |
| `01_coverage.sql` | Filings and facts per company and year, missing 10-K years, filings that yielded no facts |
| `02_unmapped.sql` | Concepts with no `concept_normalization` row, and dimensions with no normalization row. A missing concept row is not a defect when the presentation label is already canonical |
| `03_duplicates.sql` | `is_duplicate` rows, one label carried by several concepts, one concept split across labels. Amendment twins and non-overlapping renames are expected; same-period clashes are not |
| `04_period_gaps.sql` | Missing years and quarters inside otherwise continuous series |
| `05_rollups.sql` | Parents that do not equal the weighted sum of children; synthetic subtotals stuck at zero |
| `06_orphans.sql` | `parent_id` and `abstract_id` pointing at rows that do not exist |
| `07_sign_flips.sql` | Series that change sign between periods; labels carrying conflicting weights; quarters a moved year shows with the other sign from the one filed |
| `08_quarterly_vs_annual.sql` | Fiscal years where four quarters do not sum to the 10-K figure |
| `09_conflicting_facts.sql` | Slots where filings disagree. Dedup keeps the latest filing; a conflict inside that filing is dropped |
| `10_unlinked_series.sql` | Series that should be one series: renames the inference step failed to link |
| `11_value_anomalies.sql` | Negative / outlier Q4s, repeating Q4 anomalies, yearly spikes, rare sign outliers, stock splits whose sources disagree or that an override decides against them (`derived.stock_splits`) |
| `12_balance_sheet_structure.sql` | BS identities and missing Current / Non-current section abstracts |
| `13_dimension_axis_splits.sql` | Same segment under Product for one metric and ConsolidationItems/Segments for another; product-like members not remapped to Product |
| `14_dimension_breakdowns.sql` | Exact breakdown years that do not add up in yearly_financials, axes with years no exact breakdown covers, added overrides that never add up, years a known breakdown falls short, members the chart draws with a remainder, every breakdown with its years, axes whose members add up to a member of another axis rather than the line |
| `15_segment_alignment.sql` | Segment members a line reports on another axis than revenue, profit and cost lines on revenue's segment axis with no breakdown, segment amounts still under an axis total, breakdowns that are earlier presentations, revenue facts cut two ways but stored on one cut only |
| `16_chart_breaks.sql` | One period that looks wrong beside its neighbours: members covering a different share of the line than the periods around it, a member negative between positive periods, two members carrying the same values under two names, distinct members of one filing merged into one label |
| `17_kpis.sql` | KPI quarters with no release, documents not extracted, unmapped row labels, mapped rows never placed in a period, gaps in quarterly, half-yearly and yearly KPI series, prints that disagree, slots filled from a later document that restated the period by 5% or more, anchors that do not tie to XBRL, flows whose quarters miss the year, one quarter off its neighbours, facts awaiting review, guidance with no result |
| `18_override_coverage.sql` | Override rows that match nothing: concept rows whose concept no fact reports, dimension rows whose axis and member no fact carries, fact overrides that rewrote no fact (or were shadowed by a more specific row), rewrites that name no row of their layer, ratio input rows whose concept or KPI the company never prints. A row under the wrong company's id, or on `us-gaap:` where the facts are on `srt:`, lands here |
| `19_kpi_coverage.sql` | KPI completeness: series short of their span, the company's or a segment's own (late starts, early stops, gaps, quarters the company or a sibling segment has), table rows naming a KPI that nothing reads (a change column on a KPI's line counts for its `_growth` key), a series' own label left unread in another table or column, segment rows in tables that name a KPI, rejected prose facts in slots a series lacks, splits whose every member stops a year or more before the company series, segments a split KPI lacks, years missing beside four quarters, guidance that stopped. A series explained as not printed is a dismissed `gap` issue and drops out. `make kpi-grid COMPANY_ID=` draws every series, one character per fiscal year |
| `20_prices.sql` | Daily prices: companies with no priced listing, series that failed or were refused, series behind their exchange, trading days most of the exchange has and a listing lacks, closes that move more than 40% in a day with splits taken out, splits the price provider and `derived.stock_splits` disagree on, prices in a period the company filed as a shell, trading days a listing in another currency than its company reports in has no exchange rate for |
| `21_ratios.sql` | Ratio inputs and period ratios: inputs a company has in no period and no `none` row for, gaps inside an input's series, negative figures of inputs positive by definition, four quarters that miss their year by more than 1% and two million, inputs in two currencies, long-term debt off its maturity table, leases inside long-term debt that total debt adds again, total debt against the debt and lease total the notes tag, debt that moved unlike the debt issued less repaid, debt fair value far from its carrying amount, interest expense outside 0.3% to 15% of average debt, total debt against the total debt the company prints, shares outstanding far from the weighted basic count, diluted EPS off net income over diluted shares, periods with no day they were published, quarters dated by a release that prints none of their results, KPI quarters the ratios group did not build, companies with inputs and no ratios, ratios outside bounds only a wrong scale crosses (market ratios included), ratios against the KPI of the same key per company (a steady offset is a definition), ratios a company has in no period, daily bases far from their four quarters as first printed, and every input's coverage per company |
| `22_estimates.sql` | Analyst consensus: priced listings with no estimates series, series whose last run failed or that no run checked for 3 days, provider dates no fiscal period takes, listings whose last day lacks a quarter or two fiscal years ahead for EPS or revenue, a consensus that moves more than 25% within 14 days on today's share count with no release before it, quarters whose actual follows neither of the company's EPS series, the basis of the actuals by company, archived pages read as nothing, archived figures in another currency than the live ones, other sites' archived figures off the provider's of the same days, manual estimates off the provider consensus of their day, the listings the agent should source (`make estimates-due`), listings whose last bar has no forward P/E or PEG to divide by, the share of each year's trading days with a forward base, and coverage by company, origin and year |
| `23_graph.sql` | The entity graph: companies with filings and no graph, no SIC code, or a SIC code or current name of their latest filer the graph does not hold (a rebuild still to make), members with revenue on a segment, product or region cut that the node rule counts as a line or a reconciling item and no node goes by, KPI-only lines beside a statement line whose name holds theirs (one line under two names, or two lines), KPI series on a cut that measure the company because the cut names no node (a whole that totals none, a name the rules do not read), accepted mentions whose name is no entity with the entity linker's proposal and its decision, accepted mentions no edge cites, mentions awaiting review, entity links awaiting review, and names linked to a line no node of that company is |


How to read each file's rows, and which rows are not defects: `01`-`12` in
[fix-statements](.claude/skills/fix-statements/references/reading-diagnostics.md),
`13`-`16` in [fix-segments](.claude/skills/fix-segments/references/reading-diagnostics.md),
`17` and `19` in [fix-kpis](.claude/skills/fix-kpis/SKILL.md), `20` in
[docs/market-data.md](docs/market-data.md) (Diagnostics and monitoring),
`21` in [review-company](.claude/skills/review-company/references/reading-ratios.md),
with the rows already read in [docs/ratios.md](docs/ratios.md) (sections 4,
6 and 10), `23` in [docs/entity-graph.md](docs/entity-graph.md) (section 8).

## Balance Sheet structure

The presentation tree — not the raw XBRL parent chain — must satisfy:

```
Total Assets      = Total Current Assets      + Total Non Current Assets
Total Liabilities = Total Current Liabilities + Total Non Current Liabilities
Total Assets      = Total Liabilities + Equity
```

Equity on the credit side means the full ownership residual: prefer
`Total Equity including NCI` when present, otherwise `Total Equity`, plus
redeemable / mezzanine NCI when the filer reports it. Equivalently, the BS total
`Total liabilities, redeemable non-controlling interests and equity` should equal
`Total Assets`.

Required abstracts (section headers, `is_abstract`) parallel the liability side:

| Abstract label | Typical concept |
| --- | --- |
| Current Assets | `us-gaap:AssetsCurrentAbstract` |
| Non-current Assets | `us-gaap:AssetsNoncurrentAbstract` |
| Current liabilities | `us-gaap:LiabilitiesCurrentAbstract` |
| Non-current Liabilities | `us-gaap:LiabilitiesNoncurrentAbstract` |


How to make `12` pass (scaffold rows, company-scoped parents):
[fix-statements](.claude/skills/fix-statements/references/balance-sheet.md).

## KPIs from untagged documents

Operating KPIs, non-GAAP measures and guidance are not in XBRL's face
statements. They come from the earnings exhibits of 8-Ks and 6-Ks, the MD&A
section of each 10-Q and 10-K, the tagged facts the statement parser leaves
out, and IR documents, and land in `quarterly_kpis`, `yearly_kpis` and
`kpi_guidance`. The design and the
per-company source audit are in [docs/kpi-pipeline.md](docs/kpi-pipeline.md)
and [docs/kpi-source-audit.md](docs/kpi-source-audit.md).

The statements come first (see Statements first, then KPIs, under [Stage
reference](#stage-reference)): these commands assume the company's
statements are ingested and refreshed.

```bash
make documents-ingest COMPANY_IDS=7          # SOURCES=edgar,mdna,xbrl,ir,proxy; all by default
make documents-extract COMPANY_IDS=7         # tables -> document_cells
make overrides-load
make refresh COMPANY_IDS=7                   # no STAGES=: the statements read the 10-Ks' tagged Q4 EPS from these documents
make diagnose COMPANY_IDS=7 FILES=17
```

| Piece | Where | What it does |
| --- | --- | --- |
| `source_documents` | [filings/documents/](filings/documents/) | One row per stored exhibit, MD&A section, filing's tagged facts or IR document; bytes in the blob store (`DOCUMENT_STORE`, default `~/.edgar/_documents`), keyed by SHA-256 |
| `document_cells` | [filings/parsers/doc_tables/](filings/parsers/doc_tables/) | Every numeric table cell of HTML, workbooks and plain-text exhibits whose tables are aligned with spaces ([text.py](filings/parsers/doc_tables/text.py): Moody's, S&P Global and ASML before 2008; a header centred over a rule of dashes, on the line above it or a header line higher, heads every column the rule spans where no other header of its line sits over that rule (a line of years heads one column a year), `_ruled`, so McGraw-Hill's "Three Months" reaches both years and Moody's "December 31, 2005" all three of its reconciliation's columns, and a day named for two years, "Periods ended March 31, 2004 and 2003", takes the year its column prints, parser 45): row label and section path, column header, printed period or fiscal label, value, unit, scale. Rebuilt from the blob store; `PARSER_VERSION` decides what is stale. PDFs are read as prose, except the operational data supplements (`document_type` `supplement`), whose tables are read from where their glyphs sit ([pdf.py](filings/parsers/doc_tables/pdf.py): lines by baseline, words by the gaps between glyphs, columns from the figures' right edges, section rows left of them, white text and page numbers left out); a supplement's cells are read only by mappings that name its `document_type` (`matching_mappings` in [normalized.py](filings/kpis/stages/normalized.py)), so a company's other mappings never see them. Visa's supplements are the only copy of its operating data from fiscal 2018. Every other PDF letter and release since 2004 has an HTML twin on EDGAR whose tables are parsed. A document marked `is_image_only` is neither extracted nor shown to the model: a PDF with no text, or HTML with eight or more images whose text prints fewer than 30 numbers. Slides that carry their figures as a text layer (Mastercard's 2006-2016 decks, TSMC's presentations) are read. A glyph whose font maps it to no character comes out of pypdf as its name ("$25/zero.tf", "2/one.tf deals", "Palan/t_ir"), and a name with a variant suffix, a ligature of names or a `uniXXXX` code point is read as its character (`with_glyph_characters` in [text.py](filings/documents/text.py)): Palantir's 2020-2022 decks |
| `kpi-definitions.csv` | `migrations/data/{global,companies/<ticker>}/` | The catalog: key, label, category (`operating`, `engagement`, `retention`, `non_gaap`, `anchor`, or `input`: a note's figure only the ratio inputs read, which the KPI page, `17` and `19` leave out), unit, aggregation (`flow`, `stock`, `rate`, `average`), and optionally the fiscal years the key stands for (`from_year`, `to_year`: Netflix's `subscribers` end in 2011, its `paid_memberships` begin there), the statement line the value is read from (`statement`, `statement_label`), whether a document's print is checked against it (`check_prints`) and its place among the KPI page's GAAP results (`display_order`). Company 0 is global |
| `kpi-mappings.csv` | `migrations/data/{global,companies/<ticker>}/` | Row label (and optionally section path, document type or column header) to KPI, cut, scale, sign, period bounds. `column_pattern` reads a table that puts the region or the basis in the row and the measure in the column: Visa's operating data ("Visa Inc." under "Total Volume ($ billions)", 2005-2017, with credit, debit and regions) and the reconciliations laid out across ("As adjusted" under "Diluted Earnings per Share") |
| `kpi_prose_facts` | `raw` schema | Figures and guidance the model read from prose, each with its source URL and verbatim quote, written once by `make kpi-propose` and never edited. A fact is a proposal until `review.kpi_fact_decisions` holds its decision, keyed by its `fact_key` (KPI, cut, kind, period, issue date, source and amounts), so the same figure proposed again keeps its decision and another value is decided again. Only accepted facts reach the refresh: `make kpi-accept` accepts guidance by rule (`decided_by` `rule:kpi-accept`), and `/<ticker>/kpis?review=1` in the UI reviews the rest, drawing proposals on the charts and asking why on Reject. `make kpi-propose REPLACE=1` deletes the undecided facts of its scope first, so a run after a prompt change does not leave the old run's proposals beside its own. A run where a request failed or a document was missing from the store writes what it found and skips `REPLACE`. A failed request exits non-zero, and re-running asks only what failed, the rest is cached; a missing document is a warning, fixed by `make documents-ingest` |
| `kpi-manual-facts.csv` | `migrations/data/companies/<ticker>/` | Figures entered by hand or read by a one-off pattern, with source and quote; no run regenerates them, so they live in git and every one is used |
| `kpi_facts_normalized` | [kpis/stages/normalized.py](filings/kpis/stages/normalized.py) | Mapped and placed cells, first print kept, later prints marked duplicate |
| `quarterly_kpis`, `half_yearly_kpis`, `yearly_kpis` | [kpis/stages/periods.py](filings/kpis/stages/periods.py) | Derived quarters, halves and years by aggregation |
| `kpi_guidance` | [kpis/stages/guidance.py](filings/kpis/stages/guidance.py) | Every guidance issue, its actual, and the last issue before the result. An outlook a company repeats in one report cycle (its release, call, deck, CFO commentary, the IR copies and the 10-Q's MD&A, all published while the same fiscal quarter is the last one ended) is one issue, the first published, the EDGAR copy first (`_one_per_cycle`); a day that gives other ranges than the day before is a new issue. Of 9,498 rows, 3,958 were such repeats, and the latest range of every series stayed |

**Every value names its source.** Each row of the KPI tables carries
`source_url` (the exhibit or IR document) and `source_quote`: for a table
cell "row label | column header | printed value", for a model fact the
verbatim sentence, for a calculated quarter or year the arithmetic with each
component's URL. `GET /kpis` adds `source_link`, the URL with a text fragment
that scrolls to the row. Do not add a value that cannot name its document.

**Mapping a KPI** and reviewing proposed rows: the
[fix-kpis](.claude/skills/fix-kpis/SKILL.md) skill.

**Sources on EDGAR.** `edgar` stores the earnings exhibits. Before 2011
an 8-K that lists only other events and exhibits (Items 5, 7 and 9 before
August 2004, 8.01 and 9.01 after) is read too, and kept where its Exhibit
99's text reads like results: Costco furnished its third quarter of fiscal
2003, fourth of 2004 and first of 2005 that way, and two earnings outlooks
and a sales release with one ("Releases fourth quarter ... results" reads
like results; a dividend does not). From 2011, where two earnings 8-Ks
(Item 2.02) are more than four months apart, an 8-K with exhibits (Item
9.01) filed within 25 days of a quarter after the one before, or before
the one after, is read the same way (`_fills_gap` in
[edgar.py](filings/documents/edgar.py)): Broadcom furnished its first
quarter of fiscal 2011 under Item 2.01, the completion of an acquisition
(`tsla B5`); of the 30 such 8-Ks at 12 companies, its release is the one
whose text reads like results. A title may name the fiscal year between the quarter and its
results ("First Quarter Fiscal Year 2011 Financial Results", "Fourth
Quarter and Fiscal Year 2020 Financial Results"), from `RESULTS_TEXT_VERSION`
5. So may its opening, in the past tense ("today announced financial
results for its fourth quarter and fiscal year", from version 6), where
the headline names none: Amazon's Q4 2002 release, headed "Amazon.com
announces 28% sales growth ...", its only 8-K release before 2003, and
Moody's first and second quarters of 2003 ("announced results for the
first quarter"); a notice that results will be announced stays out. Of
the 1,590 8-Ks and 6-Ks rejected before, these three changed. A 6-K whose
only document is its own body, described as nothing but "FORM 6-K", is
kept when the text after its cover reads like results: TSMC furnished its
earnings presentation and management report that way until 2023
(`reads_like_results` in [edgar.py](filings/documents/edgar.py)). Its 6-Ks
to 2010 put the release or the report right after the cover's questions
and sign at the end, so where nothing but the signer follows the
signature block, the text between the cover's Rule 12g3-2(b) question and
the signature is read instead (`_own_text`). A title broken over two
lines is one title: TSMC's third-quarter 2012 release heads "TSMC Reports
Third" over "Quarter EPS of NT$1.90". A fourth quarter's title names the
year beside it, hyphenated or not ("2012 Fourth Quarter and Full Year
Results", "fourth-quarter and full-year results", "2003 Q4 and Annual
Results"), and a half year's too ("Second-Half and Annual Results for
2002"): ASML's Q4 releases of 2002, 2003, 2007, 2010, 2012 and 2014 had
been rejected. Both were rejected until `RESULTS_TEXT_VERSION` 4. A 6-K read
and rejected that way is remembered in the document store, per version of
that rule (`RESULTS_TEXT_VERSION`), so a re-run does not download it again.
`mdna` stores
the MD&A section of each 10-Q, 10-K and 20-F the XBRL ingest attached to the
company ([mdna.py](filings/documents/mdna.py)): Item 2, Item 7 or a 20-F's
Item 5 (Operating and Financial Review) up to the next item, the heading
followed by the longest section, so the table of contents is skipped.
An item number set in a table cell of its own, before the cell whose
paragraph holds the title ("ITEM 2." | "MANAGEMENT'S DISCUSSION AND
ANALYSIS ..."), makes the row the item's heading (`_row_item` in
[mdna.py](filings/documents/mdna.py), `SECTION_VERSION` 3, issue 633), and
"Qualitative and Quantitative Disclosures" ends a 10-Q's or 10-K's MD&A as
the usual order does: Palantir's Q3 2020 10-Q to Q2 2021 10-Q and its
FY2020 10-K print their headings so, only the table of contents named
their items, and the Q3 2020 section stored was the contents' entry while
the FY2020 10-K and the Q1 2021 10-Q stored none. Measured on the 1,614
primary documents of every stored MD&A and headcount section and of the
31 filings with none: 1,597 MD&A sections and 453 headcount sections came
out byte for byte as before; seven filings gained a section (Palantir's
FY2020 10-K, 575 cells, and Q1 2021 10-Q, 161; Moody's Q1 2019 10-Q, 453,
and a 2001 10-Q before its XBRL) or had their contents' entry replaced
(Palantir's Q3 2020, 310 cells; Netflix's Q2 2002, 228; Moody's Q3 2018,
637); four now stop before Item 3 rather than run into it (Netflix's Q3
2002, Visa's fiscal 2026 second and third quarters, Palantir's Q2 2021),
and TSMC's 20-Fs open on "ITEM 5." and stop before "ITEM 6.", with the
same cells. A stored section of 3,000 characters or fewer
(`is_stub`: a contents' entry, or a reference to Exhibit 13) that no prose
fact quotes is read again on the next `make documents-ingest SOURCES=mdna`
and replaced, cells and all, where the rule now finds a section; where it
does not, the filing is remembered per `SECTION_VERSION` and not
downloaded again (Mastercard's Q1 2012 10-Q heads its MD&A "Item 7.").
ASML's integrated annual reports from about 2020 print no Item 5 heading
and yield nothing. A 10-K whose Item 7 only refers to the annual report
("incorporated herein by reference to ... Exhibit 13") is read from that
exhibit instead, its MD&A up to the consolidated statements
(`by_reference` and `annual_report_url` in
[mdna.py](filings/documents/mdna.py)): Walmart's 10-Ks to fiscal 2017 and
S&P Global's to 2010, whose stubs held no figure, now give Walmart's store
counts by segment for every fiscal year end from 2009; a reference stored
before is replaced as a stub (above). A 10-Q or 10-K filed before the company's first
XBRL filing has no `filings` row, and is stored too, placed in the fiscal
quarter its report date falls in by the company's fiscal calendar, a 10-K
only on a year end and a 10-Q only off one (`_before_xbrl` in
[documents.py](filings/scripts/documents.py)): Microsoft's 10-Qs of
fiscal 2003 to 2008 print its segments' operating income, and from fiscal
2005 their revenue, where five quarters' releases print no table. A
10-K whose listed report date is no period end, after the last year end
and no later than its filing, filed within 100 days of that year end,
reports on that year end (`_year_before_filing`): EDGAR lists NVIDIA's
fiscal 2008 10-K and Walmart's fiscal 2009 10-K with their filing dates,
and their MD&A and headcount sections were not stored (issues 510, 511).
A date within a week of a year end was already placed on it. Alphabet's paid clicks, impressions and TAC are only
there after its releases stopped printing them in 2020. The same pass
stores each 10-K's and 20-F's headcount section as a document of type
`employees` ([employees.py](filings/documents/employees.py)): in Item 1
(Business, up to Item 1A, 1B or 2) or a 20-F's Item 6 (up to Item 7), the
heading that names the workforce ("Employees", "Human Capital", "Our
People", "6.D Employees") up to the next heading set the same way, by
weight, slant, underline, capitals, size and centring. A heading is a line
of its own or the emphasised words that open a paragraph ("Employees."
run into Walmart's 2008 text), and a run-in section also ends at an
emphasised line of its own. A line repeated three times or more (a running
title), a link (the table of contents) and a table row (a bold header
row) end nothing, unless the heading itself is in a table (TSMC's 20-F),
and a heading followed at once by another is a contents entry. An item
that has no such heading keeps the lines of it that state a headcount
("approximately 17,000 employees"). A bare "Item 1." in a table row takes
its title from the rest of the row, unless the row ends in a page number
(`_row_text` in [mdna.py](filings/documents/mdna.py)), and a cell in a row
whose only blocks are empty is a line where it states a headcount
(`_cell_of_split_row`, issue 512): McGraw-Hill's 10-Ks set "Item 1." and
"Business" in two cells and "The Registrant's 17,253 employees are located
worldwide" in the last cell of a row whose first holds an empty block, and
its FY2004 10-K gave no section. Checked against the 1,581 stored filings'
MD&A and headcount sections, which are unchanged. Its URL is the filing's with
`#employees`, since a document is unique on its company and URL and the
filing's MD&A has the plain one; `source_link` puts its text directive
after that fragment. A 20-F filed before the company's first XBRL filing
is placed as a 10-K is. A report with no section is remembered per
`SECTION_VERSION` and not downloaded again. `kpi-propose` reads the type
by default for the `employees` KPI alone (`TYPE_KPIS` in
[kpi_propose.py](filings/scripts/kpi_propose.py)), so its prompts ask
nothing else of it. Before, Apple's and Visa's headcounts were manual
facts and twelve companies had no series; every company but TSMC, whose
20-Fs print the count in a table no mapping reads, now has one for most
years from 2002. The same pass stores each 10-K's Item 1 and 20-F's Item
4 as a document of type `business`, and each 10-K's Item 1A and 20-F's
Item 3 as type `risk_factors`, and `proxy` each DEF 14A's
Compensation Discussion and Analysis as type `proxy`
([business.py](filings/documents/business.py),
[risk_factors.py](filings/documents/risk_factors.py),
[proxy.py](filings/documents/proxy.py)), each found as the MD&A is. They
are the entity graph's (Entity graph, below): `make documents-extract`
leaves their tables out, so no KPI mapping reads them, and `17` does not
list them as not extracted. `xbrl` stores each
such filing's undimensioned tagged facts from EDGAR's company-facts API
([xbrl_facts.py](filings/documents/xbrl_facts.py)), one document per filing
whose URL is the filing's index; a cell's row label is the concept
(`us-gaap:RevenueRemainingPerformanceObligation`), which a mapping with
`document_type` `xbrl` matches exactly. A fact's span is its months, and a
span of whole weeks takes the months its count of weeks stands for
(`_months` in [xbrl_facts.py](filings/documents/xbrl_facts.py), parser
38): Costco's 24-week half year had read as five months and its 36 weeks
as eight, and no year to date it tagged from fiscal 2020 placed, so its
capital expenditures and share repurchases kept one quarter a year. An
amount in any ISO currency is read, per share where its unit divides by
shares (`unit_kind` in [xbrl_facts.py](filings/documents/xbrl_facts.py)):
ASML tags its us-gaap statements in EUR, which only USD had been read of,
so the global mappings now give its capital expenditures, gross profit,
share repurchases and dividends per share from 2009 to 2025 as its 20-Fs
tag them, PP&E alone where its releases print PP&E and intangible assets
(2025: 1,573.6 million, where the release's 1,631 adds 57.6 of
intangibles). TSMC's IFRS facts in TWD are stored too and read by no
mapping, since its 20-Fs tag the same concepts in USD as a convenience
translation. A filing stored before keeps its document unless the company
facts now give it more facts and none fewer: its bytes are replaced and it
is extracted again (`_replace_if_grown` in
[documents.py](filings/scripts/documents.py)). It also stores each filing's
dimensioned facts from its own XBRL instance (EDGAR's `_htm.xml` extract of
an inline filing, else the filing's `.xml` instance;
[xbrl_instance.py](filings/documents/xbrl_instance.py)), one more document
per filing whose URL is the instance's, titled "Tagged facts by
dimension". Such a fact's row label is the concept with its cut after it,
axes in order (`us-gaap:RevenueRemainingPerformanceObligation
[srt:MajorCustomersAxis=amzn:OpenAIGroupPBCMember]`), so a mapping that
names the concept reads the undimensioned line only, one that names a
member reads that member, and the quote names it. A typed timing axis
whose date is the day after the fact's own (`...ExpectedTimingOf
SatisfactionStartDateAxis=2026-10-01` on a September 30 balance), on an
amount, is the whole amount and is dropped (a share due within a window,
`...RemainingPerformanceObligationPercentage`, is tagged on the same date
and keeps it), unless the instance tags that total itself,
where the axis marks a part (Uber's obligations due within twelve months,
52 million of 126 at March 31, 2019): Amazon's 10-Qs from the third
quarter of 2020 tag their remaining performance obligations only that way,
which the company facts leave out. The stored document holds every numeric
fact of the instance as filed, and those rules apply when it is extracted
(`dimensioned`), so a change to them needs `make documents-extract`, not a
new download. Revenue backlog comes from there for every filer that tags
it. `17`'s unmapped labels leave the dimensioned ones out.

**Sources on IR sites.** `ir` reads the rows of
`ir-sources.csv` (in each company's folder) by kind
([ir.py](filings/documents/ir.py)), one request at a time with an
identifying User-Agent, and nothing follows links beyond the listed page:
`q4` is Q4 Inc's JSON feed of every quarterly report (most of the
companies; Costco's pages sit behind Cloudflare, its feed does not);
`links` is one page that links every quarter's files, each dated by the
period its URL or link text prints ("FY27 Q3", "2Q26") or by a sibling
file in its folder (Walmart's and AMD's quarterly results pages), and a
file that names a fiscal year alone ("FY 2021 Business Update") as that
year's fourth quarter, which it comes out with (`link_period` in
[ir.py](filings/documents/ir.py)): Palantir's site, a script-built page,
lists each year's decks on a static `reports-YYYY.html`, one `links` row
a year, and its Q4 feed only 2020. A linked file name's spaces are stored
encoded; `template`
is a URL per fiscal quarter (Microsoft's investor metrics and call
transcript pages, from FY2023 and FY2022); `page` is one fixed document.
A report is dated by its fiscal quarter's EDGAR earnings release, not by
the feed: the first day within 100 days after the quarter's end on which
an 8-K's or 6-K's own tables print the quarter on a revenue, income or
per-share row, else the first day that prints nothing of the quarter,
else the first 8-K or 6-K (`release_of` in
[core/releases.py](filings/core/releases.py); the price charts'
earnings markers, the splits' fiscal places and the ratios'
`published_on` read the same rule). Q4 Inc dated Visa's fiscal
2008-2009 reports one release late, and the first 8-K after the quarter
had dated Uber's, AMD's and NVIDIA's decks by a preliminary or other
release weeks early. A report with no such release keeps the feed's
date where it is after the quarter's end, else takes the day its own
10-Q or 10-K was filed (Moody's 2001-2002 reports, dated on their
quarters' ends). A network run re-dates a stored report whose date
the rule changes. A report whose headline names another quarter than the feed's ("Reports Results for Third Quarter 2013", "Third Quarter 2012 Earnings Call", a date beside it left out) takes the headline's, stored or new (`stated_period` in [ir.py](filings/documents/ir.py)): Moody's feed swapped its third-quarter 2012 and 2013 release and deck, and 2013's guidance read as issued in 2012 (issue 772). A period named elsewhere in the opening is as often a comparative or a trend table's first column, so only the headline counts; of 2,386 stored IR documents, those four moved. A document of an annual report
whose title opens on the year before the report's is that year's, dated by
that year's fourth-quarter release, else its year end (`year_of_title` in
[ir.py](filings/documents/ir.py)): Amazon's feed files each letter under
the next year's report, the proxy's year, so every letter read as the next
year's and came out a year late (issue 47). A quarter before the first XBRL
filing takes its end from the company's year ends
(`FiscalCalendar.period_end_of`), which reach back 12 years before the
first annual report and at least to 2000 (`HISTORY_FROM`): TSMC's first
XBRL 20-F is for 2015 and its 6-Ks reach 2002, whose columns had no
period end and so no mapping bounded by period read them. A filer on
52- or 53-week years whose 10-Qs all end whole weeks after the year end
before has its earlier quarters ended that many weeks after the year end,
the count most of its 10-Qs give, and its third quarter that many weeks
before the next where the year ends before the first annual report are
shifted back by whole years, so a 53-week year's extra week falls in its
fourth quarter only between year ends its filings give (`quarter_weeks` in
[fiscal_periods.py](filings/fiscal_periods.py)): Costco's quarters run
12, 12, 12 and 16 weeks, and three months before its August 31 year end
put the third quarter of fiscal 2003 on May 31, after its May 28 release,
so its results read as not yet ended (issue 565); it ended on May 11. A listed EDGAR document filed under a
CIK that is not one of the company's is skipped (`ir.edgar_filer`): S&P
Global's feed lists IHS Markit's own releases. A stored document is
known by its URL without a cache-busting folder (`ir.stored_url`):
Walmart's site moved every file under a new `/_assets/_<hash>/` in
December 2026, and a re-run stored all 298 again until it was read so; the
stored row keeps the URL its facts quote and takes the corrected date. A
folder of an underscore and a hash is cache-busting anywhere in the path:
AMD's files moved from `cloudfront.net/_260b459d.../amd/` to
`.../_242e3bd4.../amd/`. A period cut with an apostrophe ("Q4 & FY'20")
dates a link like the full year. The IR sites of Alphabet, Tesla, Broadcom,
TSMC and ASML refuse an identified client, so their results come from
EDGAR, except Alphabet's calls, read from the Internet Archive and
blog.google (below). `wayback` reads a walled site's files
from the Internet Archive: it lists the PDFs the archive captured under a
URL prefix (its CDX API, which takes 30 seconds or more for a site and
often answers 503, so after a timeout, a 429 or a server error it is asked
again, up to four times a minute apart; a refusal is not asked again), and
reads each from the capture as made, query string included (`?cache=`,
`?ref=`), since some files have no capture of the bare URL; the document
is stored under the URL without it, once per file name. Alphabet's row
reads its earnings call transcripts from `abc.xyz/assets/`, Q2 2016 to Q2
2025 (the archive has none for Q3 2016 and Q2 2018, and its captures of
abc.xyz stop in October 2025); its pattern leaves out the conference and
court transcripts in the same folders. The rows for TSMC and ASML are
commented out until the owner decides to use them. Alphabet's CEO's
prepared remarks from blog.google, which answers this client, are a
`template` row of type `remarks`, Q1 2024 and from Q3 2024: the
transcripts' source for the quarters after the archive stops.

A zero-width space in a document's text is a word break, and the
zero-width joiners and a byte-order mark are dropped (`without_zero_width`
in [text.py](filings/documents/text.py), in every text the documents
give): Alphabet's Q2 2019 transcript sets " \u200b \u200b " between every
two words. The model reads a document's text when it is asked, so its
prompts follow at once; the split sentences and place counts stored by
`make documents-extract` follow at the next extract of a document, which
`PARSER_VERSION` did not change for this.

**Columns and periods.** A column is placed by its printed date and span
("Three Months Ended September 30, 2026") or its fiscal label ("Q3'26",
"FY2026"), against the company's fiscal calendar from `filings`. A stock KPI
(memberships, backlog) is a balance at the period end whatever its column's
span. A row of trailing twelve months ("Free cash flow -- TTM", "Net income
attributable to common stockholders – TTM (GAAP)") under a quarter's
column is no quarter's figure: only a mapping whose own `row_pattern`
names TTM reads it (`matching_mappings` in
[normalized.py](filings/kpis/stages/normalized.py)), as Amazon's `_ttm`
keys do, and Tesla's TTM rows no longer print as its quarterly net
income. A flow's missing quarter is its year to date less the quarters before;
a rate or average is never derived, except the effective tax rate the
statements divide out (below). A quarter missing before or between
printed ones is a later half year or nine months less the other quarters
it covers, where each of those and the year to date are printed as filed
(`_inner_quarters` in [periods.py](filings/kpis/stages/periods.py)):
Netflix's 2002 second quarter is the nine months less the first and
third, and Walmart's segments' first-quarter adjusted operating income
the half year less the second quarter. The year less three quarters is
not read, since its fourth quarter is often calculated or a reprint (S&P
Global's 2012 segments); 152 quarters at 20 companies gained so. A
derived quarter below zero, in a series no print of which is below zero,
where the year to date and the quarters it subtracts agree within their
rounding (`_adds_up`), is zero, and its quote says so (`_only_rounding`):
NVIDIA's fiscal 2009 half year of share repurchases, 123,896 thousand as
its 10-Q reprints it, less the first quarter's 123.9 million, and Moody's
nine months of 2001 less its first and third quarters, 195.0 less 96.5
and 99.0 million, had read -4,000 and -0.5 million. Dividends declared per share are a flow
(`dividends_per_share`, global): Apple's fourth quarters from fiscal 2019
are the 10-K's year less the third 10-Q's nine months, Mastercard's
2010-2018 quarters its years to date less the quarters before, Walmart's
fourth quarter the zero left after the year's dividend it declares in the
first, and a year no filing tags is the sum of its quarters (Visa's). A
per-share quarter that comes out below zero is not derived (`PER_SHARE` in
[periods.py](filings/kpis/stages/periods.py)): the year to date was filed
after a stock split, on the new share count, and what it subtracts before
it, on the old (Apple's fiscal 2020, 0.795 less 2.36; Mastercard's 2013,
Walmart's fiscal 2024). Nor is one that comes out at exactly zero between
two quarters printed at other figures, which a 2-for-1 split gives (0.10
for the half year on the new count less 0.10 for the first quarter on the
old); Walmart's zeros sit between derived quarters and stay. The KPI
stages read no split, since `stock_splits` runs after them and
`filing_splits` is a statement table, so a split that leaves a positive
remainder is still derived. A filer that tags the quarter's rate in its
year-to-date and annual contexts ignores those with a mapping (Visa's
1100381). A year summed across a split mixes the two counts, and the
quarters a special dividend is left out of miss the year. A year-over-year change column ("Change
from Q4 2014 to Q4 2015 (YoY)") carries the period it ends on and the kind
`yoy`; only a mapping with `column_kind` `yoy` reads it, so a growth KPI
(Alphabet's paid clicks growth) takes it and a margin beside it never does.
So is a dated span set against the year before ("3 Months Ended September 30,
2014 vs. 2013", `yoy_period` in [headers.py](filings/parsers/doc_tables/headers.py),
parser 41): Visa's MD&A volume growth tables by region and product. A
change column that names its two years ("% Change | ’25 vs ’24", "2021 vs
2020 % Change", "2023 to 2024 % Change", parser 48), or one year beside the change words ("Percent Increase
(Decrease) | 2013"), is the change to the column of the later year,
nearest before it first, where the table prints the year before on the
same span (`_change_to_year`, parser 45): S&P Global's 10-K MD&A segment
tables, SoFi's 10-Qs and Mastercard's 10-Ks, about 14,000 cells at 12
companies; "to" between the years dates Uber's 10-K MD&A changes from
FY2019 and Meta's FY2012 10-K, 162 and 22 cells. One between a year and the year before ("2014 | Change | 2013 |
Change | 2012", Apple's 10-Ks) is the change to the year on its left
(`_between_years`). Both date only a column's percent cells, so a dollar
change under the same header stays a change, and a change in dollars or
on another basis (constant currency, organic, excluding, pro forma,
sequential, points, non-GAAP) stays one whole. A bare year against
another ("2014 vs. 2013") stays a change. A scale line under every column
("(in millions, except percentages)", Meta's 10-Q segment tables) is no
change column's own words: the column is dated as if it were not there,
on its percent cells only, so NVIDIA's "Change | (in millions)" keeps its
dollar changes (`_unscaled_segments`). Alphabet's releases from Q4 2022
print revenues by geography against the quarter a year back and against
the quarter before, each change headed "% Change from Prior Period": it
is over the year where the table's two periods of one span are 360 to
371 days apart, the later on the change's own date (`_from_prior_period`).
So is a plain "Percent Change" or "% Chg" column under the same header group
as exactly two dated columns of one span a year apart, on the later date
(`_year_over_year` in [cells.py](filings/parsers/doc_tables/cells.py)):
Walmart's income statement heads "Three Months Ended | January 31, | 2026",
"... | 2025" and "... | Percent Change", and its total revenues change is
its revenue growth from FY2013, Apple's 10-Q net sales change from fiscal
2009 and S&P Global's revenue change from 2004. A table with no header
group is one group (S&P Global's first quarters: "2026", "2025", "%
Change"); a header the filer misaligned ("2009 | Three Months | 2008")
stays a change, and so does a 10-K's change between three years, after
them too. Two changes headed alike under one pair of years are each
year's own ("2009 | Percent of Total | Percent Change | 2008 | ... |
Percent Change", Walmart's 10-Q segment tables), so only the one after
the later year is dated: 32 cells of two Walmart 10-Qs had dated 2008's
change to 2009 (parser 48). "% Increase (Decrease)" is a plain change; its parenthetical is
no basis, and so are "Growth" and "% Change Favorable (Unfavorable)", also
where the sign's parenthetical sits on a header row of its own (parser
41): Moody's MD&A segment tables and its releases' revenue tables, whose
segment and line growth had read as changes with no period. So are
"Inc./(Dec.)" and "Percentage" over "Inc./ (Dec.)", and "Percent" or "%"
over "Change" on the row below (parser 48): Microsoft's fiscal 2004 10-Qs
and 10-K, whose 168 segment and expense changes had no period, and
Walmart's 10-Q net sales tables of fiscal 2008 to 2010 (70 cells) and
Moody's staffing table (6). A plain change right after each later year,
where the column before that year is the year before, on the same span,
and every change of the table sits so ("(In millions) | 2003 | 2004 |
Percent Change | 2005 | Percent Change", Microsoft's fiscal 2005 10-K
MD&A), is the change to that year (`_after_years`, parser 48; 45 cells). A change that
names the year it is from ("% Change in NT$ from 2023", TSMC's 20-F MD&A
from 2015) is the change to the year after it, where the nearest period
column before it is that year (`_year_before`, parser 41): TSMC's yearly
revenue growth 2014-2025 had no period. Where
the columns name fiscal periods instead of dates, a change is read against
the two columns just before it, when both name the same quarter or fiscal
year a year apart ("Q4 FY20 | Q4 FY19 | Change | Change | FY20 | FY19 |
Change | Change", Walmart's "Key results" from fiscal 2017 to 2023), and
never beside bare years, which a quarter's table prints too
(`_labelled_pair_before`), unless the table's title names the later
fiscal year and no quarter or shorter span (`_title_fiscal_year`, parser
45): Broadcom's "Fiscal Year 2020 Financial Highlights" over "GAAP | 2020 |
2019 | Change" and "Fiscal Year 2016 Financial Results" over "2016 | 2015
| Change Y/Y". A title "2005 results" or "2005 consolidated results"
names the year too, and a "YoY" change beside two fiscal years under
such a title or a "Fiscal Year" one is the later year's (parser 48):
TSMC's "TSMC’s 2005 results" to 2007, "2005 | 2004 | YoY Inc. (Dec.)%",
whose revenue growth had no period (15 cells), and Microsoft's fiscal
2026 results (2). A column repeating the label of the one after it is that
period's second measure and is passed over ("Q2 20 | Q2 20 | Q2 19 | Q2
19 | Change", Broadcom's segment amounts and shares of revenue). Both
date only the change's percent cells, so "+$236" stays a change. A change column under no header group of its
own, after a group of two dated columns of one span a year apart with only
change columns between, is the change to the later one, its basis in
parentheses its own (`_dated_pair_before`): Uber's segment revenue tables
print "% Change" and "% Change (Constant Currency)" after "Three Months
Ended September 30, | 2025 | 2026", and S&P Global's releases to 2007
"% Change" after "Three Months | 2007 | 2006". A footnote mark inside the
basis is no part of it (`_without_marks`, parser 48): Uber's releases and
10-Ks from 2019 head the column "% Change (Constant Currency ⁽¹⁾)", and
its 162 cells, the only constant-currency growth Uber prints by segment
and for the year, had stayed changes with no period. A growth column after a
measure, under the same dated header group ("Three Months Ended September
30, 2026 | GDV (Bil.) | Growth (USD) | Growth (Local) | Purchase Volume
(Bil.) | Growth (Local)"), with only other growth columns between, is the
measure's change over the year: kind `yoy`, named after the measure ("... |
GDV (Bil.) | Growth (Local)"), and a column that names its measure
("Purchase Trans. Growth") keeps its name (`_growth_of_measures` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 41): Mastercard's
and Visa's operating performance tables, whose three "Growth (Local)"
columns had read alike as changes. A header row in the body that repeats an
earlier header's label, not a scale ("(Thousands)"), starts the table again
and its rows' paths afresh: Mastercard's 2007 operating performance table
prints "All MasterCard Credit, Charge and Debit Programs" over each year's
block, and the second year's regions had read under the first block's last
section, "MasterCard Debit Programs". A line that names a span and its day ("Three
Months Ended October 31,") over a block whose header prints bare years
dates that block, so a table that stacks the quarter over the nine months
places both (`is_span_line`), and a name printed between the span line
and the years joins the columns' header ("Nine Months Ended October 31 |
Consolidated | 2023"): Walmart's adjusted operating income
reconciliations of fiscal 2024 to 2027, and the first-quarter tables of
Microsoft, Amazon, Uber, Moody's, SoFi and others ("Three Months Ended
March 31," over "2025 | 2024"), whose figures had been read as the year.
A span printed over two lines ("Three Months Ended" over "April 30,") is
one span line, and it heads a plain change column beside the years too:
Walmart's first-quarter fiscal 2026 release prints its years beside the
scale line, "(Amounts in millions ...) | 2025 | 2024 | Percent Change".
A span line over a header that prints more than bare years heads every
column of it too, where no column names a span, a day or a quarter of its
own (`_under_span_line` in [cells.py](filings/parsers/doc_tables/cells.py),
parser 47): Meta's 10-Q MD&A tables print "Three Months Ended March 31,"
over "2026 | (in millions, except percentages)", and Microsoft's fiscal
2026 releases over "2026 | As Reported (GAAP)", whose years had read as
fiscal years; Microsoft's products under "Three Months Ended June 30,
2018" had no period. A line that names its years over columns that print
theirs gives its span and day alone, and over columns that print none
heads them where it names one year. A column under it that prints more
than its year and the scale (a member, a measure, a basis: "ASML excl.
Cymer", "Effects Cymer acquisition: ...", "As Reported (GAAP)") is the
kind `other`, as a member column beside its span and year is (issue 342).
A table that sets a period against the year before row by row, the
measures in the columns under a span and its day with no year ("Three
Months Ended December 31, | Revenue") and the years in the rows ("2023 As
Reported (GAAP)", "2024 As Reported (GAAP)", then "Percentage Change Y/Y
(GAAP)", "Constant Currency Impact"), is dated by its rows (`_year_rows`,
`_on_row_year`): a row that opens on a year is that year's, a row that
opens on none the year of the row above that does, and the row's basis
words give the kind as a column's would ("As Adjusted (non-GAAP)" and an
impact `other`), a change row's percent cells `yoy` to the later year and
a column naming per share its unit. Only where the rows name exactly two
years, a year apart, and a change row follows a row of each: Tesla's
"2018 Notes | 2019 Notes | 2021 Notes" and S&P Global's amortization by
year to come stay undated. Microsoft's releases are the only stored
documents that print that shape (its constant currency reconciliations
from fiscal 2015 and the GAAP to non-GAAP highlights from 2012): of the
reconciliations' 3,976 cells 3,431 had no period and 349 have none now,
the change and impact columns of the tables that put the measures in the
rows (fiscal 2015, 2026), whose headers name no year (issue 663). Measured
on every stored document: Microsoft 4,327 cells newly placed and 128
moved; Meta's Q1 10-Q MD&A 138 cells and Visa's 46 moved from the fiscal
year to the quarter; Moody's 426, S&P Global's 107, Walmart's 51 and
TSMC's 47 to the quarter or the nine months as `other`; Mastercard's 189,
Moody's 249, S&P Global's 88 and ASML's 80 newly dated, as `other` where
the column names a member. None was a print the KPI tables kept, and no
mapping reads an adjustment column as the line. Cells extracted before
parser 47 read none of this: run `make documents-extract` before the
refresh.
A whole span line in a header row's label cell, beside bare years, heads
those years (`_spans_from_labels` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 28): Microsoft's
fiscal 2004 10-Qs head the MD&A segment table "Three Months Ended Sept. 30
| 2002 | 2003" under "Revenue" and "Operating Income/(Loss)", whose years
had no span and were never placed. A span's words alone in the label
cell ("Three months ended,") over header rows that print each column's day
and year head those columns, and name no table, so the heading above it
does (`_under_span_words` in [cells.py](filings/parsers/doc_tables/cells.py),
`is_dated_span`, parser 41): ASML's quarterly summaries, five quarters a
table from 2004 to 2025, were titled "Three months ended," and none of
their 19,400 cells was placed. A column of bare decimal fractions (".1",
".8)") after a column of whole numbers holds the second half of each
figure, where every figure of the column is such a fraction
(`_with_decimals_joined` in [html.py](filings/parsers/doc_tables/html.py),
parser 41): ASML's 2004-2005 summaries set "329" and ".1" apart.
A table whose title or line right above its header is a span alone
("Three Months Ended", "Year Ended", over columns headed "April 30, |
May 1," and "| 2005") gives that span to its dated columns that print
none (`_title_months`, `_lead_span_months`, parser 41): NVIDIA's 10-Q
MD&A tables of margins, and ASML's quarterly summaries headed "Three
months ended,", whose dates had been placed nowhere. A day alone in the
label cell of a header row ("March 31,"), under a row that names the span
and over the row of years, is part of the header (`_DAY_ALONE`, parser
45): Alphabet's 10-Q executive overview prints it so from 2022, and its
years had read as fiscal years. A "Y/Y" column
after fiscal-labelled columns ("Q3 FY27 | Q2 FY27 | Q3 FY26 | Q/Q |
Y/Y") that hold exactly one pair of the same quarter a year apart is the
change to the later one (`_labelled_year_pair`), and "Q/Q" stays a
change. So is a change that sets two fiscal labels of one quarter a year
apart against each other ("Change | Q1-06 vs Q1-05", "Q3'24 vs. Q3'23"),
on its percent cells (`_labels_compared`, parser 45), where "Q1-06 vs
Q4-05" beside it stays a change and bare years ("2014 vs. 2013") too:
AMD's 2005-2007 releases, whose net sales growth excluding the Memory
Products Group had been manual facts (mappings 1000142-1000144), and
Netflix's and Costco's MD&A tables. A corner cell that names the table before a scale ("Non-GAAP
($ in millions)") names it without the scale, and a single title row
over the header ("GAAP", "Non-GAAP" over NVIDIA's CFO commentary
summaries, whose corner holds only the scale) names the table where the
corner does not (`_corner_name`, parser 41), so a mapping's
`path_pattern` reads `summary > non-gaap$`.
A header of a span and a year with no day ("Three Months | 2025") under a
title that names none takes the one day the document's dated titles end
on (`document_day` in [cells.py](filings/parsers/doc_tables/cells.py),
parser 41): S&P Global's releases date the statements "Three and nine
months ended September 30, 2026 and 2025" and print every reconciliation
after them that way. A lead-in that ends on the day ("for the periods
ended June 30:") dates the span headers below it, and one that names a
span short of a year ("for the six months ended June 30:") its bare
years too; a lead-in of years leaves bare years the fiscal years they
name. A title of one span and no day ("(unaudited) Nine Months") takes
the document's day, a span on a line of its own heads the years under
it, and a scale in a header segment ("2012 | (in millions)") no longer
hides its year. Where every dated title of a document names one span
short of a year (a first quarter's release), two bare years a year apart
under a title that names no period are that span to the document's day,
not fiscal years (`document_months`, parser 41): S&P Global's
first-quarter reconciliations had read as fiscal years. A dated span or a
span alone in a table's own first rows counts as its title for both,
though it names no table (`_dating_text`, `_leading_span`): S&P Global's
first-quarter 2012 cash flow statement prints "Three months ended March
31, 2012 and 2011" under its bold name, and its 2022 revenue by type
"Three Months" over the types. A header that
names a measure or member beside the span and the year ("2026 | Diluted
EPS | Three Months", "Three Months | Revenue | 2026", "Three Months | 2014
| Performance") is dated by the day of its title or, without one, of the
document's dated titles, as the kind `other`, so a member column never
reads as the line and a mapping reads it only where its `column_pattern`
names the column (`_measure_period` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 45): S&P Global's
adjusted EPS tables give its adjusted diluted EPS and net income from
2016 (mappings 1300426-1300427), at the figures prose had given, and
Alphabet's recast tables keep their previously reported and recast years
apart. The header must print one year, at most one span, and names that
open on a capital and hold no month or year: a lead-in run into the
header ("commentary: | Three Months Ended September | 30, | 2022") and a
maturity ("Senior Notes | due 2030") stay undated. Cells extracted before
parser 41 lack all of this: run `make documents-extract` before the
refresh.
Weeks count spelled out ("Thirteen Weeks Ended", "Fifty-Two Weeks Ended"),
and a row of headers that names no period right above one that does is
that block's group: Walmart's comparable sales tables print "With Fuel |
Without Fuel | Fuel Impact" over the quarter's block and again over the
year's, whose groups were lost. A table that heads its columns with a
span alone ("12 Weeks", "24 Weeks", Costco's comparable sales tables since
2003) takes the latest date the document prints for that span, where that
is the document's latest date and the table prints no date, year or
fiscal label in its headers or row labels and one column per span on each
basis (`dated_spans` in
[doc_tables/\_\_init\_\_.py](filings/parsers/doc_tables/__init__.py),
parser 41): a table that lost its years or prints them in its rows has
two periods under one span, and a retail month's "4 Weeks" stays
undated. A lone span in the label cell of a one-column table heads the
column and is no title. A table of rates under a lead-in that ends in a
colon and says "excluding ..." ("Comparable sales ..., excluding the
negative impacts from gasoline price deflation and foreign exchange, were
as follows:") is on that basis: its period columns take the basis in
their header and the kind `other` (`_on_lead_basis` in
[cells.py](filings/parsers/doc_tables/cells.py)), unless a row or header
names a basis of its own (a reconciliation's "Gross profit, excluding
stock-based compensation", "Total - Non-GAAP"). A mapping reads such a
column only with `column_kind` `other` and a `column_pattern`
(`adjusted|w/o|exclud`). A 16- or 17-week column closing the year (a
12-12-12-16 calendar's) is the fourth quarter, though the parser reads
it as four months (`resolve` in
[calendar.py](filings/kpis/stages/calendar.py)). A table
with no header row takes its period
from a lead-in that ends in a colon ("... to the three months ended March
31, 2023:"), and a lead-in that names two years a year apart ("changes in
paid clicks and cost-per-click ... from 2021 to 2022:", Alphabet's 10-Ks
from fiscal 2022) dates it the later fiscal year (`_LEAD_YEARS` in
[cells.py](filings/parsers/doc_tables/cells.py)). A table whose columns
name no period, the measure in the column and the line in the row, takes
the one period printed outside them: alone in its first cell ("Q4 2020",
and "2020" over the year's table), alone on the line right above it ("Q4
2025"), else in a title that names one quarter, one year, and no span or
forecast ("Tesla Q3 2019 Vehicle Production & Deliveries", "... for First
Quarter 2022"; `_table_period` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 34). A table with
a range's end or a forecast among its columns is left alone, and so is
one whose header prints a figure (Broadcom's fiscal 2009 "GAAP | Up 7% to
10%", the next quarter's outlook) or names two columns alike (two "GAAP"
columns are the figure and its change, where both print a row's
figure); a change column takes no period, and neither does a column
headed for another span or an earlier period ("Year-to-Date", "Prior
Year Quarter", "Six Months"; `_NOT_OWN_PERIOD`, parser 37).
Tesla's production and deliveries releases print
"Production | Deliveries" over its models' rows that way every quarter
from Q2 2019, and none of their 302 cells had a period, so its production
and deliveries by model stopped at the 2019 key metrics tables. A label
cell that spans the header rows repeats on a spacer row between them,
which does not end the header (parser 36): Visa's fiscal 2021 summaries
print "(in millions ...)" beside "Three Months Ended June 30, 2021 | YoY
Change" and, a spacer below, beside "GAAP | Non-GAAP", whose columns had
read as "GAAP" alone. A header block repeated in the body that names
no period keeps the periods of the header above it, column by column
(`_with_periods_above` in [cells.py](filings/parsers/doc_tables/cells.py),
parser 41), and a header row in the middle of a table heads the values it
reaches as the first header does (`_headers_over_values`): Apple's data
sheets print "Q3'06 Actual | Q4'05 Actual | Q4'06 Actual" once over the
segments' units and revenue and repeat only "Units K | Rev $M" over the
products', whose figures had no period. A row or cell styled
`visibility:hidden` or `display:none` is left out (`_is_hidden` in
[html.py](filings/parsers/doc_tables/html.py)). Where the repeated
header starts a table of its own under the same title, with no period,
only columns of the table before and no word its header lacks, no date,
and two periods or more above it, its columns take the table before's
periods, a dated change's period too (`with_periods_of` in
[doc_tables/\_\_init\_\_.py](filings/parsers/doc_tables/__init__.py),
parser 41). A change column whose header spells out year over
year ("Year/Year Change", "Year-over-Year") is the change to the later
period of the table's one pair of periods a year apart
(`_named_year_over_year`, parser 41): Apple's data sheets set it beside a
quarter, its quarter before and its quarter a year before. "Y/Y" and
"YoY" are dated the same way (`_short_year_over_year`, parser 45), on
their percent cells: measured first on every company's documents, 3,911
of the 3,941 they dated recompute from the row's own figures within
rounding, NVIDIA's 30 of 30 and TSMC's 476 of 477, and Amazon's releases
and Tesla's letters gain their growth columns. Cells extracted before parser 41 read none of these: run
`make documents-extract` before the refresh. A row of headers in the body, with no label, that
shares a heading with the header's last row renames that row for the rows
below it (`_renames`): Palantir's financial summaries span "Third
Quarter | Amount" over two columns and print "Amount | Margin" above
operating income, whose margins had read as amounts. A row that names a
period or a year is a block's own header, never a rename (S&P Global's
"2009 | 2008" over each segment measure, Tesla's 2010 balances under
"June 30, 2010" after a quarter's "Three Months Ended"), and a renaming
row heads no block with the row above it (Apple's summary data, "Units K"
under a row repeating "Sequential Change"): both had lost or misdated
their columns' periods (parser 37). A title that names a quarter dates a table of
another company's figures as well: S&P Global's 8-K of February 2022
reprints IHS Markit's quarterly reconciliations, which S&P Global's
mapping 1300379 ignores. A percentage printed as "—%" is zero, and so is a change
printed "flat" (Walmart U.S.'s average ticket in Q1 FY2025). In a
table titled as a financial statement (operations, income, cash flows,
balance sheet, comprehensive income, equity), a dash alone under a period
column ("—", "$ —") is 0 where its row prints figures in other columns
(`_STATEMENT_TABLE` in [cells.py](filings/parsers/doc_tables/cells.py),
parser 45): Amazon's releases print "—" in "Common stock repurchased" for
the quarters without a buyback beside the trailing twelve months', and
its share repurchases had 37 quarters missing (issue 300). A dash
elsewhere, in a change column, or in a row of dashes alone has no value;
about 15,300 cells at 20 companies became zeros.
A block of rows under one heading that prints "%" on its first figure
only is percentages throughout: a bare figure below it in the same column,
of at most 1,000, is a percentage too where its row names no currency or
scale (`_percent_blocks` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 32). Amazon's
releases print "Y/Y net sales growth" and "Net sales mix" by segment with "%" on
North America's row alone, and AWS's and International's growth had read
as dollars; ASML's "(x €1,000)" rows keep their amounts.
A header row's first cell, over the row labels, names the table where it
is a short name and no period, scale, lead-in or caption ("Unaudited",
"ADVANCED MICRO DEVICES, INC.", any corner of several words in capitals),
and joins the table's
title (`_with_corner` in [cells.py](filings/parsers/doc_tables/cells.py)):
Walmart's 2016-2022 releases print "Segment results" tables headed "U.S."
and "Sam's Club U.S." over the same rows (comp sales, transactions,
ticket), and only that cell tells them apart, so a mapping's
`path_pattern` reads it at the end of the path (`> u\.s\.$`). Rows the filer set one column left of their headers, under an empty
header cell, move right where they then end within the last header and
every other row already sits under the headers
(`_with_rows_under_headers` in
[html.py](filings/parsers/doc_tables/html.py)): Walmart U.S.'s tables of
Q4 FY2021 to Q4 FY2023 printed comp sales, transactions and ticket under
the prior year's header, and operating income under its own. The
reverse, a header set over the label column, heads the values it
reaches: in a header row of several headers, a cell that starts right of
every row label and runs past the start of the values heads that column
(`_headers_over_values`). TSMC's 2005-2006 releases span "2Q06" and
"Amount*" over a spacer and the quarter's figures, which had no period
and left each quarter to the management report filed a day later. The
header row may print its own row label beside them (parser 45):
Broadcom's fiscal 2016 "Net Revenue by Segment | Q1 16 | Q4 15 | Q1 15 |
Q/Q | Y/Y", TSMC's "Summary" tables to 2010, whose current quarter had
no period, and ASML's quarterly summaries, whose latest quarter had none
(about 8,000 cells at ASML and TSMC). Such a
header that prints a year is placed too, where it read as a figure left
of the values and was dropped (parser 41): Moody's MD&A staffing tables
span "2010" over a spacer and the current year's figures, which had no
year. A percent sign over a change column right of the years ("2022 |
2021 | %") is no percentage of the year before it (parser 41). A
header row wider than the table's rows of figures, where a cell carries
the colspan of the columns it heads and the filer still prints the empty
cells it covers after it, loses those cells (`_within_width`, parser 45):
the row is cut at the widest row of figures where only empty cells run
past it, or else first loses, after each cell wider than the row's usual
cell, as many empty cells as it covers less one, whichever puts more of
its headers over a column of figures. Amazon's 2019-2020 10-Qs had set
"Six Months Ended June 30," over the second "2020" alone, so "2019" read
as fiscal 2019 and the twelve months as six; Broadcom's fiscal 2020
highlights put "Non-GAAP" and its quarters one column right of their
figures, Mastercard's and Visa's 2020 10-Qs their nine months and regions
one block right, and S&P Global's 2020 tables lost the span over the
half year and their title. About 4,800 cells at 14 companies moved, most
gaining the span they lacked. A header row that ends short of the
figures, in a wide header after an empty cell, moves that header to the
table's edge where it then heads every column of figures it headed and
more: Amazon's Q1 releases from 2021 print two spacer cells fewer in the
span row of their cash flow statement, so "Twelve Months Ended March 31,"
sat over the first trailing year alone and the second read as fiscal
2021 (with Uber's, Visa's and Walmart's tables, about 1,300 cells). A
header row whose cells span rows and that ends short of the figures by
the same count of columns all along is placed again that many columns
right, where then fewer columns of figures lack a header, no header sits
over no figure and a header over several figures of a row still heads
them all (`_with_short_headers_padded` in
[html.py](filings/parsers/doc_tables/html.py), parser 48): Uber's 10-K
MD&A tables of FY2019 to FY2025 print "Year Ended December 31," and the
change headers six cells short, so "2019 to 2020 % Change" sat over
2020's figures and the last change had no header; in six of its 10-Ks,
113 amounts moved back under their years and 63 cells to their own
columns, and no other company's table moved. A
bold table of one column of heading lines and no figure (TSMC's statements
print their name, period and scale in a box above the table) reads as
those lines printed above the next table (`_box_lines`); a box of plain
text (highlights, a footnote) stays a table the next one continues, as
before. A table right under such a box is named by the
last line that is not a parenthetical, its end or a period line, so the
statement's name and basis title it ("Condensed Income Statements
(Unconsolidated)"; `_box_title`). An item's heading that states a scale
("Item 2—Management's Discussion and Analysis ... (Continued) (dollars in
millions, except per share ...)", at the item's start or at the top of
every page), or a scale line alone right under the item's heading, holds
until another item's heading (one whose title opens on a capital, not a
sentence that opens on "Item 1A") for each later table of amounts (one that prints a currency sign) that
states no scale of its own, a row's own label aside ("Total cardholders
(000s)"), and is set before the table's context, which may end in a
lead-in's colon (`_heading_scale`, `_scale_alone` in
[html.py](filings/parsers/doc_tables/html.py), parser 45). Costco's 10-Q
and 10-K MD&A state it so, and the last scale carried had been a row
label of the table before, so its gross margin dollars, SG&A and interest
had read in thousands, or at 1 (issue 432); mapping 1700379 reads its
gross profit from fiscal 2006, the first MD&A to print it in dollars
beside the share of sales. A table of rates keeps the scale carried
before. Only Costco's and McGraw-Hill's cells moved. "(000’s)" with a
curly apostrophe is thousands too. A scale line whose parentheses nest
keeps the words around the scale (`_scale_line`), and a parenthetical
followed by a footnote mark is no title. Nor is the end of a bracket the
line before opened ("Except for Per Share Amounts and Shares
Outstanding)"): such a table takes the name from the bold lines above
it, as under a box (`_is_fragment`), so TSMC's unconsolidated and
consolidated statements, printed one after the other under the same lines
but the name, read apart. Nor is a period line right under a bold
heading ("For the Six Months Ended June 30, 2006 ..." under "Condensed
Statement of Cash Flows (Unconsolidated)"): the heading names the table,
unless the line names a comparison ("... compared with nine months ended
...") or the heading is "Table of Contents". An underlined line marks a
heading as bold does, outside a link ("Table of Contents" names no
table): Walmart's 10-Q MD&A underlines "Walmart U.S.
Segment" over each segment's table, which had read as "Results of
Operations" or "Table of Contents", so its fiscal 2011 and 2012 unit
counts were three segments under one name. From the first quarter of 2006, when its
releases headlined the consolidated results, TSMC's unconsolidated tables
are ignored (mapping 1900300, whose id ranks it before the mappings that read those tables); 2005 and before stay as reported. The statements had read as "Table
of Contents" at scale 1, or under a heading far above them. "In Million"
before a currency is a scale too ("Expressed in Million New Taiwan
Dollars"). Cells extracted before parser 26 read the old headers, so run
`make documents-extract` before the refresh. A table's
first row, a short name with no figures, right above another such row at
its indent heads the table in the path (`_is_block_heading` in
[cells.py](filings/parsers/doc_tables/cells.py)): Microsoft's fiscal 2005
to 2007 releases print "Revenue" over "Segments" over the segments' rows,
then "Operating Income / (Loss)" over "Segments" again, and both blocks
read "Segments" until the heading joined the path. The heading stays over
every later sub-section at its indent ("Assets > Current assets", then
"Assets > Non-current assets") until a row that totals it ("Total
assets"), or a section another section follows at that indent
("Liabilities and equity" over "Current liabilities"), which heads
nothing. A row at the heading's own indent is in none of its sections and
keeps a top-level path: "Total revenue", and a statement's "Gross margin"
under an MD&A table's "Statements of Operations Data". No later section in the table heads another, so a caption after a
repeated page header ("Commitments and contingencies" over "Stockholders'
equity") stays apart. Cells extracted before parser 24 read the old paths:
after pulling the change, run `make documents-extract` before the refresh,
or Microsoft's fiscal 2005 second-quarter segments, which mappings now
read from those paths, are gone. A row with no figures that names a basis ("Excluding the
effect of exchange rates", "Including ...", constant currency), set under
a heading beside the sections it qualifies, stays in the path over them
until the heading closes (`_QUALIFIER` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 33): Amazon's
2010-2011 10-Qs print "Year-over-year percentage growth:" over that row
over "International" and "Consolidated", and their growth excluding FX
had read as reported.
A table of blocks, one per segment, prints the same lines under each
heading at its own indent: SoFi's "Segment Financials" print "Lending",
its "Total noninterest income", an indented "Total net revenue",
"Adjusted net revenue" and "Contribution profit", then "Technology
Platform" and the same lines. There a "Total" row, or a line back at the
indent after the indented subtotal, is the block's own line and does not
close its heading (`_labels_repeated_under_siblings` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 41). Sections at
one indent are blocks where they print three or more of the same lines,
subtotals included, compared without case or a trailing parenthetical
("Total noninterest income (loss)"), and only the lines another block
prints stay under the heading. A "Total" under "Revenue" and again under
"Expenses" still closes each (Moody's releases). SoFi's segment revenue
of 2019-2021 had read as the company's, 887 prints at odds with the
statements; Netflix's 2014-2018 letter summaries now give each region's
net additions, and Microsoft's and Uber's segment blocks keep their
heading over every segment's operating income and bookings. Cells
extracted before parser 41 read the old paths: run `make documents-extract`
before the refresh.

A statement that runs over a page break is two tables, and the second has
no header rows. It takes the first one's column headers and periods where
it uses only that table's columns and has its title, or where nothing but
page furniture sits between the two (a page number of up to three digits,
a scale line, "(Unaudited)", "Continued"), it uses every one of those
columns and names no statement in its own first rows; it then takes the
first one's title too (`continued` in
[doc_tables/\_\_init\_\_.py](filings/parsers/doc_tables/__init__.py),
`_is_furniture` in [html.py](filings/parsers/doc_tables/html.py)). Meta's
2012-2017 releases name their reconciliation in its first row, and its
second page, with free cash flow and the non-GAAP tax rate, took the
heading over the section above and had no period. A heading, a footnote
("(1) Includes share-based compensation"), a bare year or a table of text
between them, or a first row naming another statement ("CONDENSED
CONSOLIDATED BALANCE SHEETS", a name in capitals or one that says
statement, balance sheet, reconciliation, outlook, summary or highlights;
`_names_statement`), makes it a table of its own. A line's caption with no
figures in the first row is no such name: NVIDIA's releases break the
reconciliation before "Diluted net income per share", and its free cash
flow continues the page before. Cells extracted before parser 33 read
neither this nor the two-year lead-in: run `make documents-extract` before
the refresh.

**Slides.** EDGAR's copy of some decks and letters is one image per slide,
each followed by the slide's text in 1pt white type, so the HTML holds no
table: Tesla's quarterly updates from Q3 2019, ASML's, TSMC's and
Walmart's decks. That text prints each table as one run of words, the
headers and then every row's label and figures ("Q3-2023 Q4-2023 Q1-2024
Q2-2024 Q3-2024 YoY Model 3/Y production 416,800 476,777 ..."), and
[slides.py](filings/parsers/doc_tables/slides.py) reads it back into
tables where nothing else can say which figure is whose: a header of three
or more distinct periods in order, quarters, years or days ("dec 31, 2016
sep 30, 2016 dec 31, 2015", which take the span the text names before them,
"three months ended"), the change columns it names ("QoQ", "YoY"), and rows
of one figure per period and at most one per change column. Two periods
are a header where a change column follows them and each row's change
follows from its two figures within rounding, two rows at least
(`_with_changes_that_follow`); a row whose change cannot be told is left
out, since two figures fit any two columns: TSMC's fourth-quarter decks'
"Financial Highlights" (2011-2014, 2016, 2018, 2025), where Mastercard's
2011 deck, whose text sets "$" apart, keeps only its rows that check. A
scale in parentheses right after the header ("(In NT$ billions unless
otherwise noted)") is the table's, not its first row's label. A row that
prints more figures ends the table; one that prints fewer, inside a table
and before a whole row, is skipped, since its blank cell cannot be placed
(Tesla's Q3 2026 "Less: Total regulatory credit revenue recognized 0.6%
0.4%" had ended its reconciliation before the 18.1% non-GAAP automotive
margin), unless its label is a period, a chart's series whose blank
columns are its latest (ASML's "Q3" under 2005-2010). An "Amount | %" pair
per period (TSMC's "Selected Items from Balance Sheets") is read for its
amounts where one row is the total, every share 100%, and each row's
shares are its amounts' share of the total's within a unit of the share's
last digit, two rows besides the total at least (`_pair_tables`); its
periods are the run right before the pairs or, where the text printed none
there (TSMC's decks of 2009-2011 and 2023-2025), the first run of as many
after the rows. ASML's "2025 2026 2025 2026" repeats a period and is left to
the model, as are charts whose figures come before their periods; so is
the tail of such a run ("3Q26 2Q26 3Q25"), which would put three figures
under the wrong columns. TSMC's summary slide prints its headers out of
order ("3Q23 Guidance" above the rows, "3Q23 2Q23 3Q22 3Q23 Over 2Q23 3Q23
Over 3Q22" after them), and is read where the slide names its guidance
once, prints three distinct periods or more, latest first, and a change
word, and where each row's figures run the latest period, the guidance
(optional, a range read as its low end), the earlier periods and one change
per change header (`_guidance_tables`). A row whose changes do not follow
from its figures, within their rounding, is left out, and the table needs
two rows that follow, so a column set in the wrong place does not pass;
the guidance column is the kind `forecast`. A slide with two guidance
columns (TSMC's 1Q14 deck, revised beside original) is not read. A pie
chart under a title that names one period and a measure ("2Q20 Revenue by
Platform", "... Net sales by ...", "... mix") followed by three or more
"label N%" pairs with distinct labels of at most four words, whose shares
add up to 100 (within 2 for whole percents, 0.5 for tenths), is one table:
each pair a row, the period its column, unit percent (`_share_charts`). A
legend printed without its shares, or shares glued to the next label
("2%90nm"), is not read. A header
printed again where a row's figures would start is the next table's
(ASML's annual report runs its tables' headers into one text), and a
change word that opens the first row's label is no column ("Y/Y Change
in net sales", Walmart's decks). A heading in capitals run into the next row's
label ("REVENUES Automotive sales") heads the rows under it, unless its
capitals are part of the line's name ("EBITDA Margin", "GAAP Net income",
AMD's "TTM GAAP Net Income"); a "Diluted" row after a label ending in
"Basic" takes that label's words ("Net income per share ... Diluted"), so
Tesla's diluted EPS reads per share and its diluted shares as a count,
where they had read as millions of dollars. A label
that holds only a change figure ("Total GAAP gross margin 160 bp", where
Tesla's Q3 2026 letter left the quarters out) is dropped. A footnote mark
after a label ("(GAAP) (1) 2,128 409 ...") reads as a negative figure, so
it is one where the row prints one figure more than its columns; Tesla's
reconciliations had given each quarter the figure before it. A lone short
figure after a row is the slide's page number only after a figure that
cannot be its start: ASML's 2009 text sets "555" apart as "55 5", and that
row is not read. A decline in parentheses with its unit ("(4) bps",
"(5.5)ppts", "$(0.07)") is a figure. A hidden row is left out where the
document's own tables print half of its figures or more (TSMC's releases
repeat their tables in it), and the rest is read (parser 46: before, any
figure in the HTML's tables kept the whole layer out, and Tesla's Q4 2016
letter, whose key metrics table is hidden text alone, gave none), and a
block printed twice once (parser 36); white
type is the text's own colour, not a white background (TSMC's 20-F), or a
`<font color="#FFFFFF">` per line (TSMC's decks before 2019, ASML's 2012-2015
releases, whose HTML held no table and gave no cell); such lines one after
another, with no image, rule or visible text between them, are one slide's
text. Text placed on the page piece by piece (`position:absolute; left:
...px; top: ...px`, ASML's 2011-2012 decks) is read the same way, a slide
per parent element, its pieces in lines from the top and each line from the
left (`_placed_texts`). A figure glued to the label before it
("Flow(1)72.68", "Expenditures(112.54)") is split off where it cannot be a
footnote mark, and a lone "(1)" between two rows is a mark only where the
slide prints it again after a label. Tesla's 19
letters with such text give 11,274 cells, its operational summary among
them (production, deliveries, storage, Supercharger and location counts,
the lease fleet); its letters of 2021 to April 2023 print those figures in
the image alone. TSMC's decks give its free cash flow for 26 quarters from
2014, ASML's for 2014 to 2017. Parser 44 adds 2,101 cells in 51 of TSMC's
documents (20 read for the first time: its 2010-2018 decks' cash flows,
operating expenses and wafer shipments, the summaries beside guidance, the
platform and technology pies from 2Q20), 1,455 in 17 of ASML's 2011-2015
releases and decks (its free cash flow for 2013 and Q1 2014), and 55 in
five Tesla letters. TSMC's pies print their figures in the image alone in
3Q20, 4Q20, 2Q22-4Q22, 3Q23 and from 3Q25. Cells extracted before parser
44 read these tables otherwise: run `make documents-extract` before the
refresh. Parser 46, on the 1,119 HTML documents with a hidden layer, adds
1,491 cells in 42 of TSMC's (1,254 from the balance sheet slides, 41
documents, so cash and marketable securities has 76 quarters where it had
22, to Q2 2010; 201 from six highlights slides; 36 rows of three 2008-2010
management reports the HTML does not print), 210 in three of Tesla's (its
Q4 2016 key metrics, its Q3 2019 balance sheet dated by days, the Q3 2026
non-GAAP automotive margins), 260 in four of Visa's results releases of
2019-2021 (quarterly expenses under "Quarter Ended" days), 9 in a
Mastercard deck and 35 in two ASML decks (cash flow rows after a short
row); a leading scale left six Visa and three TSMC labels. The rows are
read, not mapped: TSMC's "Cash & Marketable Securities" and Tesla's
"supercharger sites", "supercharger connections" and "store & service
locations" match no mapping yet.

**Counts listed by place.** A release that states a count in prose, total
first and then each place ("Costco currently operates 416 warehouses,
including 307 in the United States, 61 in Canada, 15 in the United Kingdom,
five in Korea, three in Taiwan, four in Japan and 21 in Mexico"), is read
without the model, beside its tables
([place_counts.py](filings/documents/place_counts.py), parser 44): a total
of a unit ("operates N <units>", "with N <units> in operation", "a total of
N <units> worldwide", "employed N full-time employees"), then "including",
"with", a colon, a dash or a bracket, and items "<count> in <Place>" in
digits or words ("five in Korea", "one each in Iceland, France, and
China", "23 warehouses in Mexico"), with nothing but commas, semicolons
and "and" between them. Only a list whose parts add up to the total
exactly is read: "including 20 in Texas" is a selection, and Amazon's 2019
letter ("840,000 workers worldwide, including over 590,000 in the U.S.,
...") is not read. A line that breaks inside the list ("21 in the United" /
"Kingdom, ...") is joined to the next. The sentence gives one cell for the
total, row label the unit as printed ("warehouses"), and one per place
("warehouses in the United States and Puerto Rico"), unit `count`, a
balance (`period_months` 0); a sentence is no table, so its cells carry a
negative `table_index` and the sentence as `table_title`, which is what the
KPI refresh quotes for them, so `source_link` scrolls to it. The period is
the sentence's own date ("At February 15, 2004", "as of December 31,
2012") or the fiscal year it closes ("ended its 2017 fiscal year": FY),
else the latest period end the document's own tables print, a retail
month's aside: a count stated "currently" in a results release is that
quarter's, as the owner decided. A document whose tables print no date
gives such a sentence no cell, since a monthly sales release heads its
tables "4 Weeks" and "52 Weeks" and the day its text names is a month's
end (Costco's August 2006 and November 2012 sales releases had won their
quarters as the earlier print). Costco's 94 results releases from 2003 give
its warehouses, by United States and Canada (mappings 1700355-1700357,
document type `release`); of the other companies only Alphabet's 2012-2014
releases (full-time employees in Google and Motorola) and Tesla's second
quarter 2013 letter (41 retail locations by region) print the shape. A
release whose tables the parser does not date and that prints no retail
month's span is dated by its opening ("results for the first quarter (12
weeks) of fiscal 2005, ended November 21, 2004"; `stated_period`, parser
45): Costco's plain-text first quarter of fiscal 2005 gives its 449
warehouses. A sales release or an outlook ("fourth quarter ... ending
August 31") states no period so. Cells extracted before parser 44 lack
these: run `make documents-extract` before the refresh.

**Forecast columns.** A header that names a period and says forecast,
outlook, guidance or projected ("Q4'21 Forecast", "Q1 FY2023 Outlook") is
the kind `forecast`; a range's low or high column stays `other`. The
mappings that read a row's results read its forecast cells too, and a cell
whose period had not ended at publication becomes a `kpi_guidance` issue
with `source` `table`. Accepted model guidance from the same document for
the same KPI and period is not listed twice, and `kpi-propose` drops the
model's copy before the verifier, as it does for results a table prints.
An outlook table whose title names
the period ("Third Quarter Fiscal Year 2018 Business Outlook", "Q2 FY2021
Outlook") and whose columns name a basis or a range's end is read too
(`outlook_cells` in [normalized.py](filings/kpis/stages/normalized.py)):
a Non-GAAP or Adjusted column turns a row mapped to a GAAP KPI into its
`non_gaap_` twin, Low and High columns make one range, and a reconciling
items column is skipped. A cell that prints a whole range ("42.5% -
43.5%", "$285 - $295 million", "$7.20 to $7.40") is stored as its low end
with the range in its raw text, and the guidance stage reads both ends:
S&P Global's outlook tables print every row that way under GAAP and
Adjusted columns, and before the parser read such a cell the whole table
was text. A point plus or minus a tolerance ("$3,533M +/- $75M", "30.75%
+/- 1%", "47.5% plus/minus 75bpt") is the range around the point, stored
the same way (`plus_minus` in
[values.py](filings/parsers/doc_tables/values.py), parser 45): Broadcom's
outlook tables print gross margin so from fiscal 2010 and revenue from
fiscal 2015, and none of it had landed (`tsla B4`). "bpt" is basis points,
not billions. "~$1.11 billion" is a value, and "24% / 22%" (Microsoft's
investor metrics: growth as reported, then in constant currency) is its
first percentage. A column of "Two Fiscal Quarters Ended" is six months
(Broadcom's half year), one headed "(As a percentage of net revenue)" holds
percentages though its cells print no "%", and so does a column whose
first figure is revenue or sales at "100%" and whose others, under the
same header, print "%" or no unit at all (a growth or ownership rate of
100% above amounts is no such line), a common-size statement (NVIDIA's, Alphabet's, Meta's and Palantir's
"Results of Operations" as a share of revenue: "Revenue 100.0%", "Total
operating expenses 34.7", "Net income 6.9%"; `_common_size` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 27), whose 34.7
had read as an amount; the column may open on revenue's parts instead,
"%" on the first, where they add up to revenue at 100 below them
(Netflix's 2002-2005 10-Qs: "Subscription 97.9%", "Sales 2.1", "Total
revenues 100.0", then operating income's "(6.2)", parser 44). A column
of shares of sales or revenue right after a period column of its header
group ("Q4 2004 | NTD | % of | Sales", "As a percentage of revenues", "%
of Net Sales") takes that column's period and stays the kind `other`, so
only a mapping that names it reads it (`_shares_of_sales` in
[cells.py](filings/parsers/doc_tables/cells.py), parser 48): TSMC's
2002-2005 management reports, whose gross and operating margins from the
fourth quarter of 2001 had no period (266 cells), with 212 of Alphabet's,
34 of ASML's and 28 of Walmart's. A bare date under a title that
says "Quarterly" is that quarter (ASML's quarterly summary), and a lone
"(b)" beside a figure is a footnote mark, not billions; only "(B)", "($B)"
or "(in billions)" scale a table. A capital M, B or K in a cell of its
own right after a figure is that figure's scale (parser 41, `_SCALE_LETTER`
in [html.py](filings/parsers/doc_tables/html.py)): AMD's 2009-2014
summaries print "$ | 969 | M" and "(50 | )M", which had read as 969
dollars; a small letter stays a footnote (Mastercard's "48 | b"), and a
letter after no figure stays text. A row whose label names an amount and
then a per-share figure ("Non-GAAP net income / earnings per share", AMD's
reconciliations) and that prints exactly two figures under every header
("$1,504 | $0.92") reads the first of each pair as the amount, under the
label's first half, and the second under the row's label, where both had
read as per share (`_amount_columns` in
[cells.py](filings/parsers/doc_tables/cells.py)).
Outlook tables whose title names no
period, or whose columns are the current and the last issue (Moody's
"Current guidance"), stay with the model.

**Totals from a split.** A quarter that prints a KPI's split and no total
gets a calculated total when the company's own totals show how the split
adds up: the set of one axis's members whose sum equals the printed total
in every quarter both exist, four at least (`totals_from_splits` in
[periods.py](filings/kpis/stages/periods.py)), within 0.1% of the total or
half a rounding unit per figure, up to 1% of the total (`_adds_up`):
Netflix's letters print US and international net additions to 0.01
million, 0.90 and 2.37 beside a total of 3.28. A trailing zero is lost
("0.90" reads as tenths), so each figure's unit is taken at most at the
coarsest unit a figure of three significant digits shows, and with no such
figure at the finest unit any of them shows: a member its 10-Q prints in
thousands, 2.374 million, still adds up with the letter's. Netflix printed
domestic and international streaming memberships from Q3 2011 and a global
total only from Q1 2013, always their sum without DVD; ASML's systems sold
are new plus used. The average of a count (average paid memberships) sums
the same way. An average per member (Netflix's ARM) is the members'
average weighted by a count average on the same split, kept only when that
weight reproduces the printed totals (Q4 2018 to Q1 2020 for Netflix, so
its global ARM now runs 2017 to 2024). The quote spells out the sum or the
weights with each member's URL. Rates never combine. A flow's year that
prints a split and no total takes the split's total the same way, before
the sum of its quarters (`years_from_splits`): Walmart's fiscal 2009
release prints the year's net sales and membership income, 401,244 and
4,363 million, where its quarters as first printed add up to 405,728.
Only printed figures count, as evidence or as parts.

**Half years and other spans.** A KPI published twice a year has no
quarters. A prose or manual fact states its span in `period_months`: 6 with
`fiscal_quarter` 2 is the first half and with 4 the second (Netflix's hours
viewed, quoted in its letters from its engagement report). Such a series
lands in `half_yearly_kpis`, and a flow's year is the sum of its halves. A
year with a three-month figure, or next to one, is quarterly and gets no half rows,
so a series can change cadence: Netflix's hours viewed are quarterly in its
2011-2015 letters, absent from 2016 to 2022 (only a per-day floor in the
10-K boilerplate), and half-yearly from the 2023 engagement report.

**The global catalog.** Company 0's rows apply to every filer, so a
measure most companies print belongs there, not in a company's rows: the
anchors, growth (`revenue_growth` as reported, `organic_revenue_growth` on
the organic or constant-currency basis, `comparable_sales_growth`), margins
(`gross_margin`, `non_gaap_operating_margin`, `adjusted_ebitda_margin`),
`eps_diluted`, operating expenses and tax rates with their `non_gaap_`
twins, cash flow, capital expenditures, share repurchases, employees, and
sector measures (ARR, payment volume, GMV, net interest income and margin)
whose words only appear where they apply. A GAAP KPI and its non-GAAP twin
share a key but for the `non_gaap_` prefix, which the basis checks rely on.
A growth rate's basis is read in the number's own words, from the figure
before it to the clause that names a measure after it: "revenue growth of
12% (or 11% F/X neutral)" is 12 reported and 11 organic, "14%, as reported
and on a currency-neutral basis" is both, and "3% sequentially" is neither.
A change "from the first quarter" is sequential, unless the quarter named
with its year is the figure's own quarter: AMD's 2004-2009 releases print
"First quarter sales increased by 73 percent from the first quarter of 2003
and increased by three percent from the fourth quarter of 2003", whose 73
was dropped as sequential (`_is_sequential` in
[clauses.py](filings/kpis/clauses.py)). The same holds "compared to",
"versus" or "a year ago" after the quarter, and a figure followed by
"compared to net revenue of $918 million in the first quarter of 2007"
is a change from that quarter: sequential where it is another quarter,
the year's where it is the figure's own (`_THEN_QUARTER`).
Adding a global KPI changes every prompt and asks every golden document
again; label it in the golden documents first, from the documents alone.
So does editing any KPI's label or description, which every prompt's
catalog prints: widen a `quote_pattern` instead where that is the fix, which
only re-asks the documents whose candidate sentences change. A company
KPI does the same to that company's prompts, and golden documents with an
empty `kpis` column are scored for every KPI, so label it in the company's
golden documents in the same change.

**Churn and engagement.** `churn_rate`, `net_revenue_retention`,
`renewal_rate`, `daily_active_users`, `monthly_active_users` and
`customer_count` are global, so the model looks for them in every company's
prose; each company's own definition applies, so the series are not
comparable across companies. Where a table prints one (Netflix's churn to
2012, SoFi's members), map the row.

**The statement tables come first.** A KPI whose catalog row names a
`statement` and a `statement_label` is that line as the statements publish
it (`standard_lines`, above), undimensioned: revenue, operating income, net
income, diluted EPS and operating cash flow. Revenue and operating income
are also that line by reporting segment (`segment_lines`), each segment on
the statements' axis and member. A reporting segment is a member operating
income is reported on, or one of the members a segment note's own measure
is reported on: an Income Statement line with members and no undimensioned
row, which names no revenue or sales, and which in some fiscal year is
reported on exactly the members (two at least) revenue is split by on that
axis that year (`_segment_measure_members` in
[published.py](filings/refresh/published.py)). Uber's Segment Adjusted
EBITDA makes Mobility, Delivery and Freight segments, whose operating
income is reported by segment only to 2019, and so its segments' revenue
is the statements' every quarter from 2018, where prose had given it to
the nearest $0.1 billion from 2020 and nothing from 2025; Tesla's,
Netflix's and Palantir's segments gain the same way. Bookkeeping members (corporate,
eliminations, the whole of the segments as Alphabet's 2011-2013
"Operating Segments", a reconciling line as S&P Global's "Equity in income
of unconsolidated subsidiaries", and "Other" or "All other", though
"Other International" is a region) are left out by the segment vocabulary's rule (`is_segment` in
[segments.py](filings/kpis/segments.py)), and a bound margin is the
segment's line over its own revenue. A table's or the model's print of a
segment ranks after it and fills only the periods the statements lack:
Walmart's segments' operating income is the statements' every quarter
from fiscal 2010, where the releases' tables name the segments in some
years only, and its segments' revenue from fiscal 2025, the first year
its statements split total revenues (before, they split net sales, which
is not the revenue KPI). The unstated-scale check reads company figures
only. The pair must name a published
line (`LINES` in [published.py](filings/refresh/published.py)); the
override loader refuses another. The line is read as filed
(`original_value`): a KPI is the figure first printed, so a year the
statement tables show restated keeps its 10-Qs' quarters here, and its
fourth quarter is the 10-K less those (Tesla's Q4 2024 net income is the
2,317 its release printed, Uber's first quarter of 2020 the 3,543). A year
whose 10-K stands on another basis than its 10-Qs has no fourth quarter as
filed: where a bound line's three quarters as filed exceed its 10-K by more
than 5%, every line of that year is read as the tables show it, restated,
and its quarters quote "as restated" (S&P Global's 2012, whose 10-K left
out McGraw-Hill Education; `_years_off_their_quarters`). A
percent KPI bound to a line
is that line's share of the revenue KPI's line: gross and operating margin.
Where the statements give no such figure (a year before XBRL, a segment
no statement line reports), the margin is the line's KPI over revenue as
the KPI tables hold them, first prints both, quoted with each figure's
URL (`margins_from_series` in [periods.py](filings/kpis/stages/periods.py)),
and it only fills a slot no print holds: Microsoft's operating margins
from fiscal 2002, AMD's segments' from 2002. A margin the statements give
only as a reprint yields to it, since the KPI is the figure first printed
(Apple's fiscal 2009 first quarter, 20.91% on the 10,167 million it
reported, not 26.1% restated); 944 slots at 20 companies gained.
The effective tax rate is bound to the provision and is its share of income
before tax instead (`RATE_BASES` in
[statements.py](filings/kpis/stages/statements.py)), and since filers
print that rate themselves it only fills a slot no document prints: it
ranks after every print, reprints included (source rank `rate`), and is
quoted as the division. Uber's releases state no fourth quarter's rate
before the Q4 2025 release, and its Q4 2019 to Q4 2023 come from it (issue
226). The division reproduces 781 of the 795 quarters the companies print
within half a point. `kpi-propose` does not count such a slot as printed,
so the model still reads a rate a call states there.
The binding names the statement because labels repeat across statements:
Moody's and Costco print "Net Income" on the Cash Flow Statement too. Net
income is the parent's share, the figure a release headlines and EPS
divides, read by concept before label: `NetIncomeLoss`, else `ProfitLoss`
less the noncontrolling interests' line, since filers that print both put
`ProfitLoss` on the statement's "Net Income" line (S&P Global's second
quarter of 2025: 1,160 less 88 is its 1,072 million), else the bound line
(Palantir's 2022 quarters print only "Net income attributable to common
stockholders"). Operating cash flow is the continuing operations' where a
filing tags them apart, the figure releases headline (AMD's 2025: 6,493
million, not the 7,709 with discontinued operations), and the whole line
where none were. Those readings are `standard_lines`' own.
[statements.py](filings/kpis/stages/statements.py) is the one
reader of that frame for the KPI tables, the guidance's actuals and the
model's checks.

A print of the period's own documents ranks before a later document's
reprint of the period, whatever their sources (12co D6 A; `_with_own_period`
in [normalized.py](filings/kpis/stages/normalized.py)): a document is the
period's own where the company's next fiscal quarter had not ended when it
came out, a quarter ending on the date most of its rows print, and one no
quarter or year row closes (ASML's Q2 2003 prints only its backlog) where
the fiscal calendar puts it, not at the next quarter that has an end. ASML's Q1
2003 release states a backlog of EUR 870 million in prose, which a 2004
table's 889 had beaten as a table; Moody's MIS operating income for 2007 is
the 1,105.4 million it reported, not 955.2 recast after its 2008
reorganization. Of 327,623 prints at 21 companies, 40 slots moved to their
own print, at 12 companies, and 210 kept the value under their own
document's quote. Within each, prints rank by their `source`: `statement`, then
`company_facts` (the facts a 10-Q or 10-K tagged, EDGAR's company facts,
document type `xbrl`), then `table` (a document's table cell), then
`extracted` (prose), then `reprint` (a statement figure of a prior period,
printed only as a later filing's comparative, and a tagged fact of a
period its filing did not report on), so wherever the statement
tables hold a figure as filed it is the value. Walmart's FY2010
second-quarter 10-Q tags FY2009's half year of operating cash flow at
10,164 million, where FY2009's own release printed 9,983: as a
`company_facts` print it ranked first, and FY2009's second quarter read
6,459 instead of the 6,278 the first prints give. Such a tag is quoted
"as reprinted in the 10-Q filed ...", and like a statement reprint it
fills only a quarter or year the prints as filed leave empty, so it never
joins them in a sum: Netflix's 2008 operating cash flow is the 284.0
million its next 10-K reprinted, not 297.7 from two letters' quarters and
two comparatives. Two exceptions: a calculated per-share quarter is no figure and
is not used (a Q4 the year's 10-K tagged is reported, and is), and a calculated quarter that every document print of the slot
contradicts (none within 2%, and the period's own documents print it: a
later print alone is as often recast or rounded, as Amazon's Q4 2023
International operating loss of 419 million said a year later as "$0.4
billion") ranks after the tables, since a fourth quarter
as a restated year less nine months filed on the old basis is wrong
(Apple's fiscal 2009 10-K/A: 16.2 billion against the 9.9 printed). A
segment's such quarter ranks after prose too, since a mid-year
resegmentation leaves its nine months on another basis and its prints are
mostly prose (AMD's 2022 Data Center: 1,161 million calculated, 444
reported). Without
XBRL (before a company's first tagged filing), the income statement's print
of revenue, operating income, net income or diluted EPS beats a summary
table's in the same document, which can be non-GAAP without saying so
(Avago's fiscal 2009 "Financial Results": net income 147 against the
statement's loss of 44). Prints of one day rank by their document's type,
prose included: a release, then a letter, commentary, supplement, remarks,
a transcript, a deck, the MD&A (`DOCUMENT_RANK` in
[normalized.py](filings/kpis/stages/normalized.py)), so Meta's call's
"approximately 37,700 employees" no longer beats the release's count, and
its capital expenditures read the release's $3.36 billion, not the call's
$3.4 billion. A winner, a table cell or prose, yields to the finest other
print of the slot that it is the rounding of, whatever that print's source
or date (12co D5 B; `_finest_print`): Netflix's letters print 94.36 million
paid memberships where its 10-Q prints 94.363, ASML's summaries 892 million
of net sales where its statements print 892.1, S&P Global's release "$2.6
trillion" of ETF assets where its call's slides print "$2,601 billion", and
Alphabet's Q4 2019 release a tax rate of "0%" where its call gives 0.3%;
Microsoft's call's 15% revenue growth for fiscal 2024 is no rounding of the
release's 16%, which stays. A table cell's unit is its printed last digit
times its scale, so "4,000" in millions is exact and Microsoft's fiscal
2005 release reprinting that half year as 4,026 restated it. Prose keeps
only its value, so a whole figure of 10 or more counts as rounded to two
significant digits at most ("$3 billion" is no rounding of 2.5). The finer
print shows more significant digits (a 2-for-1 split halves -0.10 a share
to -0.05, which rounds back by coincidence), at most four decimals (AMD's IR
workbooks store a gross margin of 44.9349903179732% beside the 45% it
reports), and a statement figure or tagged fact never yields. 774 slots at
18 companies moved so. A split's members then mix two precisions, so
`totals_from_splits` allows each figure its own rounding, at most the
coarsest unit a figure of three significant digits shows (Netflix's 10-Q's
2.374 million international additions beside its letter's US 0.90 and
total of 3.28). A prose figure its own sentence hedges is a bound or an
estimate, not the period's figure: where a round figure (two significant
digits, or a whole number ending in zero) follows "over", "more than",
"nearly", "approximately", "about" or the like, it yields to the finest
print of the slot that is not hedged, within 5% of it and on the hedge's
side (above a floor, below a ceiling, in size, so "a loss of more than $2
billion" is a floor under 2.1 billion lost), whatever its source or date,
except that an estimated rate ("approximately 61%") yields only to the
period's own documents, since a later rate within 5% is as often a
restatement (`_exact_for_hedged` in [normalized.py](filings/kpis/stages/normalized.py)),
and a floor or ceiling rounds nothing for the finer-print rule. Visa's
call's "over 2.1 billion cards" yields to its supplement's 2,188 million,
Walmart's "more than 8,400 retail units" to its 10-K's 8,459 and 8,488,
Tesla's "approximately 367,500" deliveries in 2019 and "about 2,650" in
2012 to 367,656 and 2,636. A figure printed to its last digit is the
figure, hedged or not: Costco's "approximately $271.1 million" of
repurchases stays. Five slots at three companies moved. A loose figure
with no hedge ("we've got 2.2 billion cards") is rejected in review where
an exact print of the slot exists.

**Anchors.** A KPI whose catalog row sets `check_prints` (revenue,
operating income and net income; it needs a binding) has its documents'
prints checked against the statement figure. A table that prints no scale
in any cell is read at the scale its document's undimensioned anchors in
such tables match within 0.5% (Alphabet's, Moody's and Walmart's releases),
or, where the document has none, at the stated scale of its anchors that
match (Moody's releases state millions on the income statement only). A
document the statements reach no figure of (a 20-F filer's quarters, a
release before the first XBRL filing) is checked the same way against the
prints other documents make of those anchors at a stated scale: ASML's
releases print "Net sales | Q3 2011 | 1,459" with no scale, and its
quarterly summary of the same day 1,458.5 in millions. A
cell at scale 1 in a table that states a scale is an exception it states
("in thousands, except ARM") and keeps it. `17` lists anchors no table
print ties to; one means a column was placed in the wrong period or read at
the wrong scale, and every KPI from the same table is suspect. The model's
proposals of an anchor more than 20% off the statements are another line
(`off_anchor`). Diluted EPS and operating cash flow are read from the
statements but their prints are not checked.

A statement row quotes its concept, its filing and the value. `source` and
`source_type` (`reported`, or `calculated` for a quarter the statement
tables derive, a margin, and net income less a restated noncontrolling
interest) are columns of `kpi_facts_normalized` and of every period table,
and the API serves both with each value, beside `source_kind` (`xbrl` for a
statement or tagged fact, `table`, `prose`, `calculated`), the kind a data
issue names. A derived quarter or year keeps the source of the figure it
starts from. The API also gives each series its page section, `group`
(`gaap_results` for an anchor or a statement-bound KPI, else its category),
and `display_order`, so the KPI page holds no list of its own. Revenue is total revenues: Walmart's and Costco's
own `revenue` rows leave net sales out of the quote pattern, and so do their
`revenue_growth` and `organic_revenue_growth` rows, since net sales growth
is another measure. Walmart's fiscal 2007-2011 totals come from its net
sales and membership income rows.

**The model tier.** `make kpi-propose COMPANY_IDS=7` runs the local model
(`KPI_LLM_BASE_URL`, see [docs/kpi-pipeline.md](docs/kpi-pipeline.md)) over
transcripts, remarks, letters, commentary, releases, report pages and the
10-Q and 10-K MD&A sections (`PROSE_TYPES` in
[kpi_propose.py](filings/scripts/kpi_propose.py)).
`KPIS=` narrows it to some KPIs. Documents are asked about four at a time (`JOBS=`), and each
document's verifier questions `KPI_LLM_PARALLEL` at a time; rows are
numbered in publication order after, so a run writes what a sequential one
would. The model never reads a whole document
([llm.py](filings/kpis/llm.py)): code picks the sentences that name a KPI
(`kpi_definitions.quote_pattern`, a regular expression for the words prose
uses for it), print a number and read as prose, and the model is shown those,
numbered, each with its candidate KPIs. It answers with a sentence number,
the KPI, the period and the number; the quote is the sentence itself, so it
cannot be misquoted. A non-GAAP KPI is also a candidate where the sentence
names its GAAP line in a clause put on another basis ("operating income,
excluding restructuring charges, was", "before special items", "pro
forma"; `names_kpi` in [llm.py](filings/kpis/llm.py)), whatever words the
KPI's own pattern lists; "adjusted" and "non-GAAP" stay with the pattern,
since near another line they are mostly not about it. A sentence that
leaves its measure to the one before ("This represents", "That equates
to", "Which implies") is read with it for a KPI that sentence does not
name alone: Netflix's "For 2026, we forecast revenue of $50.7B-$51.7B.
This represents 12%-14% year over year growth (or 11%-13% F/X neutral
growth)" (`referred_to` in [llm.py](filings/kpis/llm.py)). Where a table of the period's own documents already prints a KPI for
the quarter a document reports on, only its forward-looking sentences are
shown: prose can add guidance there and nothing else. A later document's
print of the quarter, and a statement figure only a later filing reprinted,
cover nothing, since the period's own prose outranks them (`table_values`
in [kpi_propose.py](filings/scripts/kpi_propose.py)): ASML's Q1 2003
release states its backlog of 87 units in a sentence, which a 2004 table's
93 had kept from the model. 4,074 company slots at the 21 companies were
covered so; their documents ask again only when a run re-asks them, which
the owner left to future runs (2026-12-24), but the nine whose later
document restated the period by 5% or more. In a fourth quarter's document, a KPI
whose quarter a table prints and whose year none does keeps the sentences
that name a year as well ("for the full year", "in 2013"), and its year
result is not dropped as the table's (`open_years` in
[proposals.py](filings/kpis/proposals.py), `wmt 2.1`): TSMC's
fourth-quarter releases state the year's EPS and margins in prose alone.
A year the document says it "exited" with ("exiting the year with 12%
revenue growth", Netflix's Q4 2023 letter) is the fourth quarter's rate,
not the year's (`exit_rate` in [clauses.py](filings/kpis/clauses.py)).
A request whose answer is cut off at `KPI_LLM_MAX_TOKENS` twice is asked
again in two halves (issue 87). A bullet looks ahead when the lead-in
that opens its list does ("For Q2 2023, we anticipate: •Gross Bookings of
$33.0 billion to $34.0 billion"), and so does a line under a short heading
that ends in outlook, guidance or forecast ("Financial Outlook:"). A
guidance table's line has no verb and still reaches the model: a short
line with one or two figures under an outlook heading or a lead-in ending
in a colon, with no paragraph between ("Operating Margin 37% to 39%" under
"2024 Outlook"; `outlook_line` in [llm.py](filings/kpis/llm.py)), and
grounding accepts it where the document prints it that way. A
reconciliation of the outlook is not one.

A release that sets the quarter's bullets and the year to date's side by
side, one table cell each under a header row of periods (Moody's from the
second quarter of 2022: "Second Quarter 2022 | Year-to-Date 2022"), is read
one column after another, each under its own header
(`_period_columns_in_turn` in
[text.py](filings/documents/text.py)), and a result in a column for more
than a quarter is not the quarter's (`column_span` in
[clauses.py](filings/kpis/clauses.py)): "Revenue declined 8%" there is the
half year, beside the quarter's 11%. A table of figures is left as it is.
The PDF copies of those releases print both columns on one line and are not
read apart.

A key with `from_year`/`to_year` is asked about only in documents that
report on those years or the year after, and a fact for a year outside
them is dropped. A preface such as "All comparisons are year over year
and on a constant currency basis, unless otherwise noted" (Uber's remarks,
Microsoft's calls) puts every later rate that notes no basis of its own on
constant currency (`preface_basis` in [llm.py](filings/kpis/llm.py)).

**Segments.** A company whose statements report segments or regions
(revenue members on Business Segment, Geographical or Product that also
carry operating income or a segment note's own measure, or members its KPI
tables already hold; at most
15, bookkeeping members such as Corporate or Eliminations left out:
[segments.py](filings/kpis/segments.py), from the published
`segment_members`) gets them listed in its prompt,
those of the fiscal year the document reports on: a member from the first
year revenue is reported on it, by the statements or the KPI tables, to the
year after its last (`CompanySegments.of_year`, decision `wmt D13` A).
Microsoft's fiscal 2003-2009 divisions (Client, MSN) are not offered for
today's prose, nor Alphabet's Google segment for the years before 2010,
when Google was the company (issue 26). Measured 2026-12-22, every prompt
whose list changed asked again: dev model-only 3,337 right and 91 wrong
before, 3,327 and 78 after; production 1,194 and 40, 1,193 and 39; test
model-only 1,015 and 28 both; production 329 and 14, 322 and 15, the
seven new misses skips spread over seven documents. The model answers a `segment` beside the KPI: "" for the company, else
one of the list, exactly. A figure under a listed segment's heading or
naming one is that segment's (Walmart U.S. comparable sales, Uber's
Mobility gross bookings) and is stored on `kpi_prose_facts.axis/member`,
the statements' own member labels, so prose and table splits share a
series. A PDF's text runs a segment's table, its name and its bullets into
one line ("... $0.1 5.7% Walmart International • eCommerce sales up 19%"),
so a name of at most four words right after two figures of a table row is
the heading over the bullets that follow (`_own_short_line` in
[clauses.py](filings/kpis/clauses.py)); one figure is a title's ("New $5.0
Billion Share Repurchase Program"). The model is shown such a heading as
the sentence's section where it starts with a listed segment's name
(`segment_heading` in [llm.py](filings/kpis/llm.py)): "Bodega and Sam's
Club", Walmex's formats, is not Sam's Club's. A deck's slide title that
runs into its bullets on one line ("Walmart International net sales •
...") is the heading of those bullets too, where it is capitalised, at
most ten words, and holds no figure or sentence end (`line_title` in
[clauses.py](filings/kpis/clauses.py)); it only names a segment, and is
never a paragraph's setting, where a release's title would take its
place. A PDF's copy prints the page number in the title ("Sam's Club -
quarterly financial highlights 16 Sales"), which is dropped, and pypdf can
put the title last on the page, after the bullets it heads, which is read
there too (`closing_title`), except on a line whose bullets follow a
table's row ("Net sales $100.1 $95.2 5.1%"), a release's page, where the
closing words are the next section's heading; a table's caption ("US$ in
millions") is no title. A slide of one market's figures under the segment ("Walmart
International - key market highlights Canada") is not the segment's: a
heading that says market after the segment's name heads no segment, while
a segment named for markets ("Market Intelligence") keeps its own. In
Walmart's PDF decks 276 bullets gained their segment's slide title and 20
China bullets lost a market slide's; S&P Global's decks gained 10. A heading may end on an initialism's stop ("Sam’s Club U.S.",
"Walmart U.S."; `is_heading` in [llm.py](filings/kpis/llm.py)), which
otherwise read as a sentence's end, so Walmart's HTML releases showed the
Sam's Club and Walmart U.S. bullets under the heading before them,
"Walmart International". A KPI member that is a statement member's label as filed, which
a dimension override renamed, reads under the statements' name, where that
label names one member on the axis and is no member's name there
([members.py](filings/kpis/stages/members.py), from the published
`member_renames`): Moody's filings
label its segments MIS and MA, its mappings and the model's answers said
so too, and each segment stood as two series beside "Moody's Investors
Service" and "Moody's Analytics". A KPI that names its own product (Microsoft's Azure revenue
growth) keeps that figure for the company under a segment heading, and a
KPI named after a segment is the company's series: a figure the model
files on that segment, by its name or another name ("MA Recurring Revenue
Share", "MIS Rated Issuance Growth", Alphabet's Google Cloud backlog,
SoFi's Technology Platform accounts), moves to the company once the
checks and the verifier kept it on the segment (`on_own_segment` in
[proposals.py](filings/kpis/proposals.py)): checked as the company's, the
segment's heading made "Recurring revenue comprised 95% of total MA
revenue" a part, and the verifier keeps the segment's name in its
description, which is the KPI's own ("Google Cloud backlog"). A table's print of the company figure drops it as for
any company figure. The KPI refresh reads such a figure accepted on the
segment before that rule on the company too (`on_own_segments` in
[members.py](filings/kpis/stages/members.py)), with the
segment's names read as the extractor reads them
([names.py](filings/kpis/names.py)), so one measure is not two series of
the same figures; a document that states one guidance twice, under the
segment and in its outlook, is one issue. A
segment fact must have its segment named in the sentence, heading,
paragraph label or parent bullet (`segment_unnamed` in
[clauses.py](filings/kpis/clauses.py)), the verifier's subject must name
it, or the heading over the sentence must where the subject names no
other and does not call itself global, total or consolidated, and the
company-series checks (`off_anchor`, the table drops) do not apply to it.
The model also files a segment's figure on the company: "Computing and
Graphics segment revenue decreased 29 percent sequentially and 54 percent
from Q2 2014", which the part check drops as the company's. Where the
sentence and the part it names name one listed segment (a name inside a
longer listed one, "Client" of "Client and Gaming", is the longer one's),
the figure moves to that segment and is checked again there, unless the
model filed it there too (`on_named_segment` in
[proposals.py](filings/kpis/proposals.py)). A segment's own line may call
it a segment ("... segment revenue"), which no longer makes it a part
(`part_of_segment`). Where the sentence names two listed segments, the one
named right before the KPI's mention is the figure's, and an opening that
names the other says where that line sits: "Within MIS, global corporate
finance revenue of $244.9 million ... increased 73%" is Corporate Finance's
(`_named_before_mention`, `_own_name_before` in
[clauses.py](filings/kpis/clauses.py), issue 780).
A call names a segment once and goes on without it ("This is the third
consecutive year Sam's Club has been recognized. ... Membership income by
itself grew 10.9 percent"), so a segment named in the 1,200 characters
before the sentence names it too, for both checks, where nothing after
the name names another of the company's lines, says total,
consolidated, company or overall, or heads a section of its own
("Guidance"), and no heading over the sentence mentions the segment
without being its own ("Bodega and Sam's Club", Walmex's formats;
`named_before` in [clauses.py](filings/kpis/clauses.py)). A mention
inside another line's name is none: "U.S." in "Sam's Club U.S." names
no Walmart U.S., and a short name another segment's name holds is no
name of that segment at all (`with_member_names` in
[proposals.py](filings/kpis/proposals.py)).
It only keeps what the model filed on the segment. Showing the model such
a sentence under the segment's name, so that it files it there, was
measured and not kept: dev fell from 1,437 to 1,433 right facts (2 wrong
fewer) and test gained a wrong one, mostly answers moving between
batches. Dev gained 4 right facts and lost none (Walmart's Sam's Club
membership growth from its FY2015 calls, and two deck bullets under the
slide title "Sam's Club U.S. comp sales"), test was unchanged, and in dev
documents not labelled for segments it kept 44 more segment facts, all
read as right: Microsoft's CFO paragraphs after "Next, the Intelligent
Cloud segment", Uber's "Starting with Mobility", Moody's and SoFi's.
The subject is read on the longest of the segment's names it holds, with
any space between the words: Walmart's statements label the segment
"Sam's\xa0Club U.S.", and "membership income of Sam's Club U.S." read as
Sam's Club less a region, "U.S.". A name's initialism may drop its stops
("Sam's Club US membership income"). A name of three to six capitals
that a PDF's text breaks with a space, where the font kerns a pair, is
still that name, capitals only and not between two words in capitals,
as a line set in capitals prints them (`_with_initialisms_joined` in
[clauses.py](filings/kpis/clauses.py)): Amazon's 2023-2025 letters print
"A WS revenue", and its segment revenue there had been dropped as naming
no AWS. A member's name without the
company's words names it too, for a figure the model filed on that member
(`without_company` in [names.py](filings/kpis/names.py)): a call says "in
International" and "the U.S." for Walmart International and Walmart U.S.
A bullet's own line that ends in names ("•Growth in net sales cc1 of
10.7% led by Walmex, China and Flipkart") is no heading over the bullets
after it, and the walk goes on to the heading above the run (`setting` in
[clauses.py](filings/kpis/clauses.py)), also past a sub-bullet that ends
in a figure ("◦... will benefit growth for Q4": Walmart International's
eCommerce growth in its Q3 FY2024 release had read as Walmex's and
China's). A bullet that is little more than a name ("•Sam's Club U.S.")
still heads the sub-bullets under it. A label as filed that the statements renamed names the
segment too, where it names that one member and is not the company's
own name (`other_names` in [segments.py](filings/kpis/segments.py),
`with_member_names` in [proposals.py](filings/kpis/proposals.py)):
Moody's releases print "MIS" and "MA", and without it the next run would
have dropped 400 of its accepted segment facts as not named; Amazon's
"International segment sales" names its International segment as filed. Where a table already prints a KPI's company figure, a
sentence that names a listed segment is still shown for that KPI.
`KPI_LLM_SEGMENTS=0` turns it off; prompts are then those of before.
Measured on dev (2026-12-07): 58 of 107 labelled segment facts found
model-only, 63 in production, 0 and 2 wrong; company wrong facts fell
108 to 90 and 67 to 48. On test company recall fell 0.7 and 1.4 points
(skips, one fact moved to a segment) while wrong facts fell 39 to 29 and
21 to 12.

Every proposal then passes the checks in
[proposals.py](filings/kpis/proposals.py), all deterministic: the number is
printed in the sentence ("0%" counts, a bare 0 does not; the value kept is the sentence's own number and
scale, "97 billion", since the model is unreliable about scale; where the
sentence prints the value twice, the checks that place it and the verifier
read the print nearest a mention of the KPI, `locate_near` in
[grounding.py](filings/kpis/grounding.py): Walmart's flattened outlook
line prints capital expenditures' "Approximately 3.5% of net sales" after
net sales' "Increase 3.5% to 4.5%"; the value kept, and the plausibility
and statement checks that read it, still take the first print
(`value_in_units`), which differs where the two prints carry another
scale, "$3.5 million" before "$3.5 billion"), the
sentence matches the KPI's `quote_pattern`, a result's period had ended at
publication and guidance's had not, and an anchor's result (revenue,
operating income, net income) sits within 20% of the figure the filings
report for its period (`off_anchor`; a segment's net sales said by its
speaker is another line). A company's figure whose mention follows the
name of a line its statements split by, a segment, product or region in
any case, is a part (`line_names` in [segments.py](filings/kpis/segments.py),
`_line_before` in [clauses.py](filings/kpis/clauses.py)): Moody's
"Structured finance revenue was $161 million, up 66%", where the
qualifier walk took the lower-case words for the whole. A line that
shares a word with the KPI's label is the KPI's own (Microsoft's search
and news advertising ex-TAC growth), and so are words the KPI's own
pattern matches right before its mention: "Walmart Connect advertising
sales grew 26%" is one mention of advertising, not a "Connect" part
(`_joined` in [clauses.py](filings/kpis/clauses.py)). A mention of two
words or more in sentence case ("Net dollar retention was 108%") opens its
sentence, so the capitalized word before it is no qualifier: a deck's
slide text runs its column headers into the sentence ("Long-Term RPO
Total RPO Net dollar retention", `_SENTENCE_CASE`), and Palantir's
appendix figures for Q3 2023 to Q2 2026 had been dropped as a part. A
heading or paragraph label over the sentence is read without the KPI's own mentions,
where a mention is made of the label's or the company's words or of words
the pattern matches alone: Meta's 10-Qs label the paragraph "ARPP" over
its worldwide ARPP, which is no part, while "Walmart U.S. comparable
sales" still names Walmart U.S. and "AI networking revenue", which
Broadcom's AI revenue pattern matches whole, still names networking
(`_without_mentions`). A figure its own clause calls the
prior guidance, outlook or range ("higher than the prior guidance range of
$17.50 to $17.75") is an earlier issue, recorded with the document that
issued it, and is dropped. So is a six-month rate, result or guidance,
unless the KPI already holds halves in `half_yearly_kpis`, that year or
the one beside it, no quarter that year and no printed quarter the year
beside it, for the company and every segment alike: Walmart's "three and
six months ended" tax rates, NVIDIA's guidance for "the remaining half of
fiscal 2014" (`half_of_quarterly`). A company with no KPI series yet drops
them too, so the check does not wait on its tables. A flow's six months
stay, since a missing second quarter is the half less the first, and so
does a balance's, which closes the second quarter. A flow's figure the
model files as the quarter but its words state for a longer span ("for
the nine months ended", "year to date", "through the third quarter", "the
first 36 weeks") moves onto that span where the span closes the quarter
the document reports on (`on_own_span` in
[proposals.py](filings/kpis/proposals.py), `longer_span` in
[clauses.py](filings/kpis/clauses.py)): six months are the first half,
nine months a `period_months` 9 fact, from which the KPI periods derive
the third quarter as for a manual one, and a 10-K's fourth quarter is its
year (`on_year`). A rate or average named for a longer span is dropped,
never moved. "Three and six months ended ..." gives the first figure to
the quarter, not the half (`_PAIR_OF_SPANS`), and "GWh" is no scale
(`UNIT_SCALED`). Measured 2026-12-22: dev model-only 32 facts fixed, none
broken (recall 87.6% to 88.4%), test 92.0% to 93.0% with wrong facts
unchanged; production gained 3 right facts on dev and lost a wrong one,
and was unchanged on test. A pair named before its figures ("During the
three and six months ended June 30, 2013, we delivered 5,168 and 10,069
Model S vehicles, respectively") gives the first figure after it the
quarter and the second the longer span (`_months_of_pair`, issue 607). A
sentence that names no period of its own takes the span of the heading it
sits under, on a line of its own ("Nine Months Ended March 31, 2020
Compared with Nine Months Ended March 31, 2019"), until a section heading
in capitals (`heading_months`, `under_span_heading` in
[clauses.py](filings/kpis/clauses.py), issue 606): Microsoft's 10-Q MD&A
gives every segment under a three-month and then a nine-month heading, and
"Azure revenue grew 60%" under the second had been filed as the quarter, 67
facts in the review of 2026-12-23. A flow moves onto that span, a rate is
dropped. Measured on every decided MD&A fact, it dropped 69 the reviewers
had rejected and none they had accepted. A table's header set as a line,
the span and day and the two years joined by a rule ("Nine months ended
September 30, 2023-----2022"), is such a heading too: Moody's 10-Qs print
one under each section's heading in capitals, which ended the comparison
above, and MA's, MIS's and the lines' six- and nine-month growth from 2020
had been filed as the quarter (issue 774; on every decided MD&A fact 19
dropped, all rejected; golden set `r47-span-line`, dev production 1 wrong
fact fewer, nothing else moved). The same rule for a 10-K's "Fiscal
Year 2018 Compared with Fiscal Year 2017" dropped 7 rejected and 2 to 4
accepted facts, whose sections the heading did not reach, and is not kept
(issue 608). Measured 2026-12-23 (backlog 4.5.8) on dev with the two
documents that showed them labelled (`r47-span-heading`): 8 facts fixed,
none broken, model-only and production alike (wrong 84 to 77, 45 to 38);
test unchanged. A "respectively" pair of days dates each figure before it
("were $3.65 billion and $3.36 billion at May 11, 2008 and September 2,
2007, respectively"), and a figure filed on the other day's quarter is
dropped (`dated_by_pair` in [proposals.py](filings/kpis/proposals.py),
issue 616): Costco's 10-Qs print the last year end's balance beside the
quarter's. A bare dollar amount the model gave as units takes the scale of
the section's scale line above it ("(dollars in thousands, except per
share data)", then "totaling $2,287,646 as of February 15, 2004";
`_in_document_scale`, issue 617): only Costco's fiscal 2004-2006 MD&A read
so, 25 decided facts, all rejected. Measured 2026-12-23 (backlog 4.5.9),
with both documents labelled (`r47-dates-and-scale`): dev 2 fixed and 1 in
production, none broken; the 2004 document, before `SINCE=2008`, scored
alone, both of its facts right; test 1 more right fact in each mode. Also
dropped: a result whose clause opens on a month or the days into one ("In
April, ...", "Through October 21, ..."), a growth rate from a pro forma
period, and the non-GAAP figure of a "GAAP and non-GAAP ..., respectively"
pair under the GAAP key, or the reverse. So is a flow's total since an
earlier start ("To date, we have repurchased", "an aggregate of", in the
figure's own clause or the sentence's opening; `cumulative_total`), a
balance's count of what was added ("30 to 36 new warehouses";
`counts_additions`), an outlook the document recalls in the past tense
("Our outlook for ... tax rates ... were both between 15 percent and 17
percent"; `recalled_outlook`), the earlier year a forecast is measured
from ("guidance is based on the following FY24 figures: ... adjusted
EPS: $2.22"; `guidance_base`), a range said in words ("the mid-70%
range"), and growth "over the second quarter" from a third-quarter
document, which is sequential. A rate "a 4.8 percent benefit" is
negative, as "a benefit of" was. "Excluding" a named business
("excluding VMware", "excluding the results of the Memory Products Group
segment") is an organic basis (`ORGANIC_BASIS`): growth without an
acquisition is organic, by the owner's decision, and Broadcom's company
`organic_revenue_growth` row adds "excluding VMware" to the global
pattern. A frequency counts the KPI named before it ("serves customers
and members more than 200 million times per week", Walmart's weekly
customers, a floor). A sentence that states a rate for a listed segment
beside the one the model answered ("92% in the U.S. and Canada and 89%
worldwide") gives that segment's too, checked and verified like any
other (`with_listed_cuts` in [proposals.py](filings/kpis/proposals.py)):
the model answered one cut of such sentences only. An amount printed in
MWh for a KPI counted in GWh is a thousandth ("846 MWh" is 0.846), and
grounding reads number words as calls say them ("a quarter of a
million", "one hundred and fifty thousand", "fifteen billion"). A
sentence outside any bullet takes no heading from the run of bullets
before it (Walmart's "About Walmart" paragraph had read under the
previous page's "U.S."), a PDF slide's title read at the end of its page
after the last figure ("... Inventory +2.9% Walmart U.S. 12") heads its
bullets, and so does one run on after the page before's footnote ("...
in FY25. 14 Walmart International net sales • ..."). An editorial run-in
label ("Editor's note:") labels no paragraph, and the verifier's "new"
before a name ("our new Shorts player") is a product, not an addition,
nor is what a figure includes ("guidance including VMware
contribution") a part. Measured 2026-12-22 (backlog 4.5.3) on dev
against the round before: model-only 3,327 right and 78 wrong to 3,372
and 77, production 1,193 and 39 to 1,230 and 37, with 37 new golden
facts; test unchanged model-only (1,015 and 28), production 322 right
both and 15 wrong to 16. A rate "for the quarters ended December 31,
2018 and 2019" names quarters, not years (`year_as_quarter`), so
Alphabet's "11% and 0%" is the fourth quarters'. The verifier's subject
reads revenue, income and sales as one line's words where the KPI names
one ("membership fee revenue" for Costco's membership fee income), and
"total", "worldwide" and "global" as the whole ("YouTube Music and
Premium subscribers globally"). "Factory production" is the company's
production. Revenue growth is held to GAAP like the statement lines
(`GAAP_TWINS`): under Broadcom's "Non-GAAP Results From Continuing
Operations" the net revenue adds back acquired deferred revenue, and its
growth there is dropped (issue 66), while revenue itself stays exempt.
Measured 2026-12-23 (backlog 4.5.4) on dev against 4.5.3: model-only
3,372 right and 77 wrong to 3,395 and 76, production 1,230 and 37 to
1,252 and 37, with 21 new golden facts (sets `r45-tesla-models`,
`r45-verifier-words`, `r45-zero-percent`); test model-only 1,015 to
1,016 right, production 322 to 323, wrong unchanged. No check reads a forward-looking
word as a forecast: a rule that did dropped the prior-year figure beside
every forecast ("We project an operating margin of 33.2% compared with
28.2% in the year ago quarter") and, on the test set, six right results and no
wrong one. The model says result or guidance, the publication date rules
out a result for a period not yet ended, and the verifier's `timing` is
the last word. What survives is written `proposed`. Improving this tier
is a measured loop on the golden set: the
[improve-kpi-extraction](.claude/skills/improve-kpi-extraction/SKILL.md)
skill.

## Daily prices

Each company's first ticker in `company-ids.csv` is priced: its daily bars
as traded, with the splits and cash dividends the provider lists, from
Yahoo's chart endpoint (personal use only; the provider is one interface,
chosen by `PRICE_PROVIDER`). The design, its rules and the measured costs
are in [docs/market-data.md](docs/market-data.md); this is how to run it.

```bash
make prices-ingest                         # every priced listing: whole history first, then from 10 days before its last bar
make prices-ingest COMPANY_IDS=7           # some listings (or TICKERS=NFLX)
make prices-ingest PROBE=1                 # what the schedule runs: one listing per exchange, the others only for a new final day
make prices-ingest FULL=1                  # every history again; a stored close that moved is refused
make prices-ingest TICKERS=NFLX FORCE=1    # take the provider's version over a refused one
make prices-schedule                       # print the two crontab lines for this checkout
make refresh COMPANY_IDS=7 STAGES=prices   # the derived price tables, from what is stored
```

- A run refreshes the `prices` group of every company whose store it
  changed, and a plain `make refresh` runs the group after the splits. A
  run holds `PRICES_LOCK` from start to end; one that finds it held stops,
  with exit status 0 under `PROBE=1` (the next scheduled run catches up)
  and 1 otherwise.
- A new company is priced by the first run after `make ingest` gives it a
  `core.tickers` row. A priced ticker the table lacks is passed over with
  a warning, and `GET /admin/prices/status` lists it under `problems`.
- Each series has a status in `raw.price_series`. `failed`: the request
  raised, the provider does not know the symbol, or it answered with no
  final bar over days already stored. Nothing was written, and the next
  run asks again. `conflict`: the response moves a stored close by more
  than 0.5%. Nothing was written, and every run reports it until it is
  settled. The cause is a split the provider applies to its prices before
  it lists it, one it lists and does not apply, or a rewrite of its own
  history: read the provider's splits and the move section of `20` first.
  A split applied and not listed goes in `price-splits.csv`; a provider's
  correction of its own history is taken with `FORCE=1` for that ticker.
- Two CSVs in the company's folder, read by the ingest when it runs and
  checked by `make overrides-check` and CI, never loaded by
  `overrides-load`: `price-listings.csv`
  (`company_id,ticker,priced,ordinary_per_unit,note`) prices another
  listing beside the first ticker, or stops pricing the first, and gives
  the company's shares one traded unit stands for, blank for 1 (TSMC's
  ADS is five), which every run copies to `raw.price_series`;
  `price-splits.csv`
  (`company_id,ticker,ex_date,new_shares,old_shares,source_url,quote,note`)
  holds a split the provider applies without listing it, with the
  document that states it (ASML's 77-for-100 consolidation of 2012). A
  changed `price-splits.csv` makes the next run fetch that listing's whole
  history and replace its stored override rows. Both speak for prices
  alone: the statements read `stock-split-overrides.csv`, and no price.
- `GET /admin/prices/status` lists every listing with its last final
  day, `behind_days` against the newest of its exchange, and the status
  and error of its last run: what to read when a schedule seems stopped.
  Diagnostic `20` (`make diagnose COMPANY_IDS=<id> FILES=20`) checks the
  stored bars themselves; how to read its rows is in docs/market-data.md,
  section 12.

## Analyst estimates

Each priced listing's analyst consensus is stored as it stood on each
day: EPS and revenue for the next two quarters and fiscal years, with
range, analyst count and currency, from Yahoo (personal use only; the
provider is one interface, chosen by `ESTIMATES_PROVIDER`), and placed on
the company's fiscal periods. The forward ratios (forward P/E, PEG,
forward P/S and EV/Sales, expected growth) divide by it. The design and
the owner's decisions are in [docs/estimates.md](docs/estimates.md).
Every phase is built: the store, the daily ingest, the placement, the
API, diagnostic `22`, the history (Yahoo's quarterly record and the
Internet Archive's copies of its page), the agent tier (the third fiscal
year and a five-year growth rate from public pages), the forward ratios,
and stonks-ui's estimates page (the consensus by period, how each
period's consensus moved, each quarter's surprise) with forward P/E
beside P/E on the ratios page's valuation chart.

```bash
make estimates-ingest                  # every priced listing's consensus today, then the estimates group of those it changed
make estimates-ingest TICKERS=AAPL     # some listings (or COMPANY_IDS=1)
make estimates-ingest TICKERS=AAPL BACKFILL=1   # also Yahoo's quarterly record and every archived week not read before
make estimates-ingest TICKERS=AAPL BACKFILL=1 WEEKS=10   # only the latest 10 of those weeks
make estimates-ingest BACKFILL=1 LISTINGS=<file>        # only the other sites' copies a saved listing names: the archive's index is not asked
make estimates-reread TICKERS=AAPL     # after a parser change: the stored archived copies read again, nothing downloaded
make refresh COMPANY_IDS=1 STAGES=estimates   # the placed consensus, from what is stored
make diagnose COMPANY_IDS=1 FILES=22   # listings unasked or failing, dates not placed, periods missing, jumps, coverage
make estimates-schedule                # print the daily crontab line for this checkout
make estimates-backup DEST=backups     # dump raw.estimate_* by ticker; make db-reset does so first
make estimates-restore SRC=<file>      # merge a dump back, in one transaction, then the estimates group of the companies it names
make estimates-due                     # the listings the agent tier should read pages for, and why (COMPANY_IDS=)
make estimates-pages TICKERS=AAPL      # read WallStreetZen and Finviz, print the report and the rows; WRITE=1 appends them
make estimates-capture                 # the raw consensus of every listing of estimates-universe.csv tonight, as files; no database
make estimates-capture SYMBOLS=AAPL,KO # some listings (a test; ESTIMATES_CAPTURE_DIR= another root)
make estimates-capture SYNC=1          # then this copy to the bucket, where .env names one
make estimates-capture-verify DAYS=30  # each part against its manifest, each day's coverage, the week's changes (REMOTE=1: the bucket too)
make estimates-capture-schedule        # print the launchd agent: three runs a night (AGENT=universe, AGENT=pull the others)
make estimates-universe FORCE=1        # rebuild the universe from the SEC's listings and Yahoo's quotes (EDGAR_IDENTITY)
make estimates-universe-update         # the weekly update: new listings in, delistings out, renames (EDGAR_IDENTITY)
make estimates-universe FOLD=1         # the live list back into estimates-universe.csv, for a reviewed commit
make estimates-capture-sync            # this copy to the bucket (CAPTURE_S3_*), never deleting
make estimates-capture-pull            # the bucket to this copy, never deleting
make estimates-capture-backup          # make estimates-backup DEST=backups, then the dumps the bucket lacks
make estimates-import TICKERS=AAPL DRY_RUN=1   # the capture's days into raw.estimate_* as the ingest would have stored them (FROM=, TO=); pull first
```

- A day's consensus cannot be fetched again later, so the store is the
  only copy: back it up before anything that could touch it.
- A snapshot row holds one period's figures from the day first seen
  (`as_of`) to the last day seen unchanged (`seen_through`); a run that
  sees nothing new only extends `seen_through`. Yahoo's EPS consensus 7,
  30, 60 and 90 days ago fills earlier days as origin `trend`, except a
  day a provider row covers and a day on or after the period's results
  (a year's come with its fourth quarter's).
- Each response is kept gzipped in the blob store, its hash in
  `raw.estimate_payloads`. After a parser change `make estimates-reread`
  reads the archived copies stored again from those payloads and adds
  only the periods a copy's day lacked, and the EPS trend of copies
  stored before it was read, since raw rows are never changed:
  Yahoo's 2003-2004 pages print "Current Year" with no date, dated by the
  listing's year-end month since 2026-12-28.
- A listing the provider fails for is marked `failed` in
  `raw.estimate_series` with its error, and the others are written. A
  mean that moves more than 40% in a day is stored and warned about: a
  split the provider applied, or a wrong figure.
- A ticker with estimates stored cannot be deleted (`409` from the admin
  API).
- Yahoo dates a period by a month end. `derived.consensus_estimates`
  places it on the fiscal quarter or year of the company's calendar
  that ends within 31 days (Costco's third quarter ends 21 days before
  the May 31 Yahoo gives it), with fiscal years up to six ahead, and
  keeps both ends; a date no period takes is left out and listed by `22`,
  and a snapshot dated before the listing's first trading day is another
  issuer's under the same ticker (Vivendi Universal's V, before Visa
  listed) and is left out.
  An EPS figure is put on today's share count by the splits the ratios
  put a close on it by (`valuation_splits` in
  [splits/listing.py](filings/splits/listing.py), below): the splits of
  `stock_splits` on the provider's ex-dates, and a split only the
  provider lists where no filing could show one (before the company's
  first fiscal period, after its last report), each period switching to
  a split's new count on the day its own means step. A split only the
  provider lists between them is none: S&P Global's 2026 spin-off of
  Mobility, 1,057-for-1,000 to the provider, had put every earlier
  consensus, actual and EPS of its 5.4% below the figures printed
  (Q1 2024's adjusted EPS read 3.79, where it reported 4.01).
  `reported_on` is the day the period's results came out (the provider's
  date, else its own 10-Q or 10-K filing).
- `BACKFILL=1` reads, after the day's run and one listing at a time,
  Yahoo's quarterly record of each quarter's consensus and actual (from
  1993 to May 2025, into `raw.estimate_reports`) and the Internet
  Archive's copies of Yahoo's estimates page from 2003, at most one a
  week and only before the listing's first live day, as origin `archive`
  snapshots with the copy's address and the text they were read from,
  and each copy's EPS trend, the mean 7 to 90 days before it, as origin
  `archive_trend` on the days no page or provider row covers: left out
  after its period's results, where its own trend contradicts it, and
  on the share count that puts it beside its period's pages, since
  Yahoo restated it across a split on some pages and not others
  (docs/estimates.md, section 10). On the five years to 2026-12-29 it
  takes the trading days with a forward P/E from 59.4% to 72.9%.
  Every copy downloaded is kept as a payload, read or not, so a week is
  never downloaded again and a backfill can be stopped and run again. It
  takes the estimates lock for each write only, and the scheduled run
  waits up to 15 minutes for it, so a backfill of hours never costs a
  day. Apple's took 48 minutes (414 weeks), Moody's a few (54). The
  archive's listing often answers 503: a listing whose archive step
  failed keeps its record, and the next backfill reads the weeks left.
  A company that changed its ticker is read under each symbol it traded
  under, inside the dates its `archive-symbols.csv` gives (Meta's FB to
  June 2022, Alphabet's GOOG to April 2014, S&P Global's MHP and MHFI
  to April 2016), and its own symbol's pages there are not read.
- The archive kept no copy of Yahoo's page from June 2025 to the
  listings' first live day, so `BACKFILL=1` then reads three other
  sites' archived pages from 2024, each under a source of its own, as
  origin `other_site`: stockanalysis.com's annual table (EPS on the
  analysts' basis and revenue for the years after its last reported
  one, dated from it) and FactSet's EPS a month and three months back on
  MarketWatch and Barron's (never its `Current`, often weeks old). A
  site's figure is read only where no other figure of its period is
  known on the day, by the placement's 120 days, in the forward bases
  and `/estimates/`, since each site is its own panel (a step of about
  2% where the source changes); a listing whose provider consensus is
  not all in dollars is not read (TSMC, ASML), nor a copy the archive
  serves from another day's capture. Measured against Yahoo on the
  copies of 2024-2026, a site's figure sat within 5% (revenue 3%) 81%
  to 89% of the time, a median 0.6% to 2% apart; in memory, the five
  years' trading days with a forward P/E go from 72.9% to 84.4%, with a
  forward P/S from 58.9% to 69.8% (docs/estimates.md, section 10).
- `derived.estimate_surprises` holds each quarter's final consensus and
  the provider's actual on today's count, the company's own diluted EPS
  as first printed, GAAP and non-GAAP, and `basis`: which of the two the
  provider's actual follows (`gaap`, `adjusted`, `unknown`), so a forward
  P/E is set beside the EPS the analysts forecast. Yahoo's record is read
  on one day but stands on that day's count only for the splits it
  applied: a split is read as not applied where the record's actuals
  before it follow the company's EPS only once divided by its ratio
  (`record_switches` in [surprises.py](filings/market/estimates/surprises.py)),
  as NVIDIA's, Broadcom's and Walmart's 2024 splits, Netflix's of 2025
  and S&P Global's 2026 spin-off are. The record is judged on the
  provider's own list, the one it was adjusted by, then put on the
  filings' count: ASML's record applied its 2007 and 2012 capital
  repayments, 8-for-9 and 77-for-100 to the provider, which no filing
  shows, and its actuals move with the company's EPS as printed.
- `derived.forward_bases` holds, per priced listing, each day its
  forward figures changed: `fy1`, the first fiscal year whose results
  were not out (the provider's actual, else its 10-K or 20-F, else 100
  days after its end), and `fy2`, each the latest snapshot seen within
  120 days, the year before `fy1` as the provider gives it, a far year
  and its yearly EPS growth from `fy1`, the long-term rate, and
  `split_factor`, what a close of its days is multiplied by to stand on
  the count the estimates are on (the ratios' split list). A base known on a day takes effect the next; the
  query blends `fy1` and `fy2` by the share of `fy1` still ahead on each
  bar's day (docs/estimates.md, section 12).
- `GET /estimates/?ticker=&as_of=` serves the consensus as known on a
  day (by default the last stored): per period the latest snapshot seen
  within 120 days whose results were not out, so Yahoo's stale periods
  (Costco's quarter reported on 2026-12-10) drop out.
  `GET /estimates/history` serves one period's snapshots by day (and a
  quarter's actual), `GET /estimates/surprises` every quarter's
  consensus against its actual, and `GET /admin/estimates/status` every
  series as the last run left it, and the listings due a reading.
- The provider serves two fiscal years. The third and a five-year EPS
  growth rate come from public pages into each company's
  `manual-estimates.csv`, read by the `source-consensus-estimates` skill
  through `make estimates-pages`, and loaded into `config.manual_estimates`
  by `make overrides-load`. A page is read only where its figures for the
  provider's two years agree with the provider's of that day within 5%
  (EPS) or 3% (revenue), and every row keeps its URL, the day read and the
  printed words. The refresh places the rows as origin `manual`; one whose
  period a provider row covers on its day is left out, so the provider's
  figure wins and the page's figures for its years stand only where it
  failed. No free page found prints years 4 and 5 (docs/estimates.md,
  section 11).
- The capture keeps Yahoo's raw responses every night for the listings
  of `migrations/data/estimates-universe.csv`, about 1,000 US-listed
  companies by tier (large, mid and small caps by three months' dollar
  volume, 20-F and 40-F filers, and every company of `company-ids.csv`),
  as files under `ESTIMATES_CAPTURE_DIR`, not in the database: most of
  them are not onboarded, and a company onboarded later imports its days
  from them (docs/estimates.md, section 18). A night asks each listing's
  quoteSummary (the live ingest's modules and `summaryDetail`; once a
  month the rating changes, profile and quote type), a batch quote of
  100 listings at a time, and Yahoo's quarterly record. Each fetch is a
  line of a sealed, gzipped part with a manifest beside it; a part is
  never written again, and per listing and day the last `ok` line
  counts. It reads no `DATABASE_URL`, so a server runs it; a run that
  hits 20 failures in a row or a refused crumb seals and exits 3.
- The capture's list changes every Sunday (`make
  estimates-universe-update`, docs/estimates.md, section 18.5), written
  under `<root>/universe/` as a new file each time. The git file's pins,
  exclusions and hand-added rows go on top each time the list is read and
  are never written into it, so a pin taken out of the git file stops
  being asked the next night. A new listing of $1 billion or more is
  admitted at once, and any other company once it clears its tier's
  floors, with no cap on the total. A member leaves only when Yahoo has
  not known it for ten nights, or the SEC's tickers file has listed it on
  no exchange for 30 days; a Form 25 or 15 is evidence only. A rename
  ends one row and begins another on the same CIK. A server (a
  DigitalOcean droplet, [deploy/capture/](deploy/capture/README.md)) runs
  the capture and the update from systemd timers, and syncs to a Spaces
  bucket, never deleting; the Mac pulls it weekly and stays the fallback.
  Only one host runs the update.
- `make estimates-import` (docs/estimates.md, section 18.7) stores a
  listing's captured days in `raw.estimate_*` as the live ingest would
  have, had it run on them, then refreshes like an ingest. A company's
  lines are those the capture stamped with one of its CIKs, under every
  symbol it was asked under. A day after its last provider day is merged
  as a live run; a day on or before it is dated beside the stored rows
  and changes none; a day with a payload stored is skipped, so a second
  import writes nothing. The record is read as a whole view, a row only
  where a figure changed. Pull the bucket first.

## Ratio inputs

The ratios pipeline computes ratios from the statements, the KPIs and
the prices. Its design, the ratio catalog, the coverage measured per
input, the data gaps and the build phases are in
[docs/ratios.md](docs/ratios.md). Phases 1 to 8 are built: the inputs,
the period ratios computed from them, debt read as three blocks, the
share counts (shares outstanding at a date, every per-share figure and
count on today's share count, the per-share ratios), valuation: the
market ratios at each period's end and every trading day, the foreign
filers, whose closes are put in their reporting currency, the skills, and
stonks-ui's ratios page, which draws each market ratio's window over the
band of its middle half from the first and third quartiles of `stats`.

```bash
make refresh COMPANY_IDS=7 STAGES=ratios   # the ratio inputs, period ratios and valuation bases, from the statements, KPIs, splits and prices as stored
make diagnose COMPANY_IDS=7 FILES=21       # inputs missing, gaps, negatives, quarters off their year, the debt and share checks, release dates, ratios off their KPI, daily bases, coverage
```

- A ratio is a key of the catalog in [catalog.py](filings/ratios/catalog.py):
  an expression over the inputs ([formulas.py](filings/ratios/formulas.py):
  a quotient, an amount, a growth rate, a return after tax, a sum of other
  ratios), each input read at the ratio's own span, its closing balance,
  the average of its opening and closing balances, or its trailing twelve
  months, and the granularities it is computed for. The stage computes
  each basis alone; a ratio has no value where an input is missing, where
  its inputs are in two currencies, or where its denominator (a growth
  rate's year before) is not positive. A sum of ratios can count a part
  as zero where the company's `none` row says the input it names does not
  apply in that year: the cash conversion cycle's days inventory, for a
  company that holds none (Uber, Meta, Netflix, Moody's, Palantir, S&P
  Global from 2013), whose days inventory itself stays empty; where
  inventory is merely missing, the cycle has no value. A new ratio is a row there and a
  refresh; a ratio wrong where its inputs are right is a formula to fix
  there, and one wrong because an input is wrong is fixed at the input.

- An input is a key of [catalog.py](filings/ratios/catalog.py): its kind
  (`flow`, `balance`, `average`) and unit (`currency`, `per_share`,
  `shares`, `count`). Which line, concept or KPI it is read from is
  `ratio-input-sources.csv`, in `global/` and each company's folder:
  `company_id,input,alternative,source,statement,concept,weight,required,from_year,to_year,agrees_with,approximate,note`.
- `source` is `line` (a key of `standard_lines`), `statement` (a concept on
  the statement `statement` names), `kpi` (a KPI key, the company's
  undimensioned series), `members` (a KPI key, the sum of its members on
  one axis: the cover's shares outstanding by class, a count tagged
  without a class beside them added where it equals neither their sum nor
  one of them), `tagged` (a KPI of category `input`, below), `input`
  (another input), `divide` (another input the alternative's other rows
  are divided by, one row per alternative: Alphabet's diluted share count,
  which it tags only by class, is its net income over its diluted EPS,
  marked `approximate`, and no figure where the EPS is under 0.05 either
  way) or `none` (the input does not apply to the company, and
  the note says why: SoFi's unclassified balance sheet). A `none` row
  bounded by `from_year` and `to_year` applies in those years only, beside
  the global rows: Tesla's finance leases are inside its long-term debt
  lines from fiscal 2015.
- The notes' figures the face statements leave out (the current portion of
  debt inside accrued expenses, finance leases, the maturity table,
  interest expense printed net, the cover's shares outstanding, and
  goodwill, intangibles, receivables, payables and stock-based
  compensation where a face line folds them in: Amazon's intangibles,
  Netflix's receivables, Moody's payables, Walmart's stock-based
  compensation) are global KPIs of category `input`, mapped from the
  `xbrl` documents; the KPI page and `17` and `19` leave them out. A
  `tagged` row reads one only
  in a period whose statement, named in `statement`, the tables hold, and
  only where none of its lines prints the amount, so a second tag of a
  printed line is never added (now and then that refuses a coincidence:
  Walmart's fiscal 2012 stock-based compensation equals its capital lease
  payments, 355 million). A tag that holds something else is no source,
  and a company row leaves it out: Netflix's `FiniteLivedIntangibleAssetsNet`
  is its content assets. `agrees_with` names an input the
  alternative's figure must be within 1% of (`long_term_debt` with the
  notes' current portion against `debt_principal_net`, the maturity table
  less the discount), else the next alternative applies; a quarter with no
  reference of its own follows the year ends around it. A quarter of a
  sum that lacks a part the year ends around it give at 5% or more, and
  falls short by it, has no sum (Amazon's and Costco's 10-Qs, which fold
  their finance leases).
- A period takes the first `alternative` that applies to it: every
  `required` row has a figure there, at least one row has one, and all are
  in one currency. Its figure is the sum of its rows times `weight`. A
  required row of weight 0 is a condition, which makes the alternative 0
  where that row prints: total debt where a balance sheet prints none,
  dividends of a company that never paid one. `from_year` and `to_year`
  bound a row by fiscal year, as where a filer changed a concept's sign or
  meaning (S&P Global's net interest line in 2018-2022, Mastercard's
  stock-based compensation). `approximate` on an alternative's rows says
  its figure stands in for one the company does not state, and marks its
  figures and every ratio that reads them so (Walmart's intangible
  assets, of which it tags the indefinite-lived alone, 4.3 billion); a
  `none` row is never approximate.
- A company's rows for an input replace the global rows for it, so a
  company that adds a concept restates the global ones beside it.
- Read by concept, not label: a label reaches a few companies, a list of
  concepts nearly all. A concept missing from the lists shows in `21` as
  an input with no period or a gap; a row whose concept or KPI the company
  never prints shows in `18`.
- Each row is on both bases, `value` (as the statement tables show it) and
  `original_value` (as first printed); a trailing twelve months is four
  consecutive quarters on each basis, summed for a flow and averaged for
  a weighted share count. `published_on` is the period's earnings
  release (the price charts' rule, which reads the releases' tables in
  `document_cells`), else its own filing's date, else the day its
  figure was printed, each only where it is after the period's end: an
  IR report dated on its quarter's end dates nothing, and such a
  period has none (Amazon's 1997-1999 letters).
- Every per-share figure and share count is on today's share count: divided
  (a count multiplied) by each applied split in `stock_splits` effective
  after the day its basis was printed, since a filing after a split
  restates for it (Apple's fiscal 2013 diluted EPS of 39.75 is 1.42). A
  weighted count a filer tagged in thousands is read on shares where the
  period's net income over its diluted EPS says so (NVIDIA's fiscal 2010-2012
  filings), and its fourth quarter, which the statements give as the
  year's count, is backed out of the year by days, where the result is
  within a quarter of the third quarter's count, or of the next year's
  first quarter's on the same side of the third (a listing at the third
  quarter's end: Palantir's 2020, 905 million in the third quarter, 1,768
  backed out, 1,821 in the first of 2021). On a basis that lacks one of
  the first three quarters (a reprint, as first printed) the fourth
  quarter has none there. `shares_outstanding`
  takes the cover's count (a cover fact is placed in its filing's own
  period by the KPI stage), else the balance sheet's, else the weighted
  basic count, marked `approximate` on the input and every ratio that
  reads it; a count ten times its weighted count or more, or a tenth, is
  at another scale and does not apply (AMD's second-quarter 2012 cover).
- A reprint is no first print: a statement figure first printed as a
  later filing's comparative (`reprint` in `statement_lines`), a KPI
  taken from one (source `reprint`), and a KPI printed in a later
  document than the period's own have no `original_value`. A document
  that names its fiscal period is the period's own where it reports on
  it, whenever it came out (TSMC's 20-F); one that names none, where the
  next fiscal quarter had not ended when it came out. Each basis takes
  the first alternative that applies to it, so a reprinted period takes
  its first print from a KPI where one is the period's own (Apple's first
  quarter of fiscal 2009: 11,880 million shown, 10,167 as first printed),
  and `original_source` and `original_alternative` say where it came
  from. A sum with a part printed only as a reprint has no first print.
- The market inputs are no CSV row: `price` is the listing's close on
  the period's last trading day and `market_cap` that close times
  `shares_outstanding` (from `period_prices`), and `dividends_per_share`
  the cash dividends that went ex in the period (from `raw.price_actions`),
  each of the company's first priced listing, on today's share count, and
  with source `price`. A listing whose reporting currency is not its
  own (TSMC in TWD, ASML in EUR, both priced in USD) has its close and
  each dividend divided by its `ordinary_per_unit` (TSMC's ADS is five
  shares) and converted at the USD rate of that day or the latest within
  14 days before it, from `core.usd_exchange_rates`, which `make
  prices-ingest` keeps daily for every currency a priced listing needs;
  the quote names the rate. A period no rate converts has no market
  input, so no series mixes two currencies, and the daily query converts
  each bar the same way, its `currency` the reporting one.
- The forward inputs are no CSV row either: the consensus in effect on
  a period's close day, from `forward_bases`, with source `estimates`
  (`forward_eps` the next twelve months, `forward_eps_fy1` and `_fy2`,
  `eps_year_ago`, their revenue twins, `forward_eps_growth` in percent),
  on the market inputs' share count and currency, so a forward P/E at a
  period's end equals the daily one on that day
  ([ratios/forward.py](filings/ratios/forward.py)). A period with no
  base seen within 120 days of its close has none: the archive's gaps
  stay gaps.
- Today's share count for prices is the same as for the filings' figures:
  the splits of `stock_splits`, each on the price provider's ex-date where
  the provider lists it within the split's window or 30 days of its date
  (`valuation_splits` in [splits/listing.py](filings/splits/listing.py),
  which the estimates read too). A split
  the provider lists and the filings never show, after the company's
  first period, moves no close: S&P Global's 1,057-for-1,000 of July
  2026 is the Mobility spin-off, which the provider adjusts its history
  for and the EPS of the filings never restated, and with its factor in
  the price the P/E fell 5.4% on the day. A split the provider lists
  after the company's last periodic report, which no filing can show
  yet, is pending: it puts the closes after it back on the count the
  bases are on until the next report prints on the new one.
- `valuation_bases` holds, per priced listing and basis, each day the
  figures a daily ratio divides by changed: trailing EPS, revenue, net
  income, EBIT, EBITDA, free and operating cash flow, repurchases and
  dividends, the latest balances, the shares, and `split_factor`, what
  that day's close is multiplied by to stand on today's share count.
  `as_known` reads only what was published by the day: the last year,
  plus this year to date, less last year's as the latest filing reprints
  it (`year_to_date_lines`, above), from the day after the period's
  release, an amendment from the day after it was filed. `restated` reads
  every period as the statement tables show it, dated where it was first
  published, as most providers' charts do. A period is read for 465 days
  after its end at most, a field the latest period lacks keeps the
  quarter before's for up to three quarters, and a trailing dividend
  counts until its successor goes ex 357 to 372 days later, else for 365.
  `approximate_fields` names the fields that sum an `approximate` input
  (shares from the weighted count, Walmart's tangible equity), and the
  API marks a daily ratio approximate where its SQL reads one of them
  (`approximate_ratios` on each base and on `/ratios/latest`), as a
  period ratio is where it reads such an input.
- `GET /ratios/?ticker=&ratios=&start=&end=&interval=&basis=` serves the
  daily market ratios, one statement that divides each bar's close by
  the base in force that day and samples like `/prices` (the bucket's
  last bar); `GET /ratios/latest?tickers=` each ticker's market ratios on
  its last bar beside its trailing-twelve-month ratios at their latest
  quarter; `GET /ratios/periods` also serves the market ratios at each
  period's end.
- After editing the file: `make overrides-load COMPANY_IDS=<ids>`, then
  `make refresh COMPANY_IDS=<ids> STAGES=ratios`, then `21` and `18`.
- Statement or KPI figures that are wrong are fixed there, not here: `21`
  lists them (a negative quarter, four quarters that miss the year), and
  docs/ratios.md section 6 lists those found when the lists were tuned.

## Entity graph

Each company's graph of what it reports on: the company, its segments,
product lines and regions, and its KPI series as nodes, every name each
goes by, and the edges between them, each with its fiscal years and a
basis that says what shows it. It is the core dataset for comp sets,
metric matching and the money flow between companies; the design, the
owner's decisions and the phases are in
[docs/entity-graph.md](docs/entity-graph.md). Phases 1 and 2 are built:
the registrants and the structural graph, and the relations read from
documents (competitors, compensation peers, activities) with the
counterparties they name. Phase 3 has begun with the entity linker, for
the names no rule resolves, and the risk factors as a second source of
competitors.

```bash
make entities-ingest                     # every company's registrants (SIC code, names), the SEC's listed issuers, pinned LEIs, then every company's graph
make documents-ingest COMPANY_IDS=7 SOURCES=mdna,proxy   # the business sections, the risk factors and the proxies' compensation discussions
make graph-propose COMPANY_IDS=7 DRY_RUN=1               # count the peer mentions and the model's requests; writes nothing
make graph-propose COMPANY_IDS=7 RULES_ONLY=1            # the peer groups, accepted by the rule; no model
make graph-propose COMPANY_IDS=7                         # also the model on the latest three years' business sections and risk factors (YEARS=, SECTIONS=); ask first
make graph-eval SPLIT=dev                # precision and recall on the golden documents (RULES_ONLY=1: the proxies alone, no model)
make graph-link COMPANY_IDS=7 DRY_RUN=1  # the names no rule resolves, their candidates, and the model's requests; asks nothing
make graph-link COMPANY_IDS=7            # the model chooses each name's entity among its candidates; ask first
make graph-eval LINKS=1 SPLIT=dev        # the linker on the golden links (filings/graph/golden/links.csv)
make graph-links-export                  # the accepted links into entity-aliases.csv and entities.csv; then overrides-load and refresh STAGES=graph
make refresh COMPANY_IDS=7 STAGES=graph  # the graph alone, from what is stored and decided
make diagnose COMPANY_IDS=7 FILES=23     # no graph or SIC code, a graph off its profile, revenue members no node goes by, KPI lines beside a statement line, cuts that measure the company, mentions no entity (with the name's link) or edge holds, mentions and links awaiting review, line aliases with no node
```

- A member of revenue's segment, product or region cut is a node where
  it is a line of the business: in a stored revenue breakdown, a
  reporting segment with revenue, or a member with two fiscal years of
  revenue or more. A bookkeeping member never is (`is_bookkeeping` in
  [published.py](filings/refresh/published.py), which the KPI segment
  list reads too). A member a KPI series alone names is a node as well.
  There is one node per name in the company, whichever axis holds it.
- A bookkeeping member that reconciles the lines to the whole
  (Microsoft's Corporate and Other, Moody's Eliminations, Uber's KPI cut
  "Corporate G&A and Platform R&D") is a `reconciling` node, with a
  `has_reconciling_item` edge from the company, where revenue, operating
  income or a segment note's measure is reported on it or a KPI series is
  cut by it. It is part of no line and never a comp. A whole of lines
  (`WHOLE` in [naming.py](filings/graph/naming.py): a total, Netflix's
  "Reportable Segment") is no node: its series measures the line it
  totals (Walmart's "Total U.S." comparable sales, its U.S. region), else
  the company.
- A name is joined to a node by the node's own name, a label as filed
  the statements rename (Moody's "MIS"), a label without its footnote
  mark, or a half of a name that ends in its short name (Netflix's
  "UCAN"). A name two nodes go by means neither.
- A nested split's label ("Non-U.S. - MA - Data and Information") is no
  node: its steps give `part_of` and `operates_in` edges, and a line
  that two segments cut is part of neither.
- A relation read from a document is a mention in
  `raw.relationship_mentions`, written once by `make graph-propose` and
  never edited, and an edge only where `review.relationship_decisions`
  accepts it. A proxy's compensation peer group is read by a rule, no
  model, and accepted by it (`rule:peer-group`): each company of the list
  is a `benchmarks_against` edge. After a change to the reader, `make
  graph-propose RULES_ONLY=1` rejects what the rule accepted and no
  longer reads (`not read`), and accepts it again if it reads it again;
  it never changes a reader's decision. The model reads the business
  sections' sentences code picks (competitors, activities) and the risk
  factors' (competitors only), a sentence opening on an example after one
  that names competitors with it, answers by sentence number, and what
  passes the checks (a name before parentheses is the company outside
  them; a risk factor's competitor is on a segment only where its words
  name the segment) and the verifier stays
  proposed until a reader decides it (`/admin/graph-review`). A reader's
  decision replaces the rule's. Each model run is estimated with
  `DRY_RUN=1` and asked for first.
- A name resolves to an entity by an alias (`entity-aliases.csv`, global
  or the company's), a ticker printed beside it, its key (case,
  punctuation, corporate suffixes and EDGAR's state of incorporation
  aside; a name printed with its legal form on its legal key first), its
  key without spaces ("Service Now"), where one entity goes by it, or a
  name in capitals as a ticker ([resolve.py](filings/graph/resolve.py)).
  A name with another in parentheses after it that resolves to nothing
  whole is its outer name ("Alphabet (Waymo)"). A registrant's former
  name holds only in the years EDGAR dates it to and the year after, and
  no name of a registrant before its first. A name that only opens
  another's ("Costco", "Tencent") is no match.
  An entity is an SEC registrant, `cik:<number>`, or a counterparty
  `entities.csv` pins (global). A name no rule resolves is no edge, and
  `23` lists it. An onboarded company named by another is that company's
  own node, and an alias with a `member` makes the name a line of it
  (Costco's "Sam's Club", Walmart's segment node). Resolution runs at
  every refresh, so an alias needs only `make overrides-load
  COMPANY_IDS=<id>` and a refresh.
- The entity linker settles what no rule resolves
  ([link.py](filings/graph/link.py), `make graph-link`). Each company's
  unmatched name, at its latest mention, gets its candidates from filed
  and reference data alone: the index's entities and the CIKs of EDGAR's
  full list of filer names ([sec_names.py](filings/entities/sec_names.py),
  kept a week on disk) whose key is the name's, and beside them those
  whose key is the name's with one word moved first as EDGAR files a
  person's name ("SCHWAB CHARLES CORP"), or, where none is, whose key it
  opens; each described by its
  submissions file and left out without a SIC code (or `operating`), or
  as a blank check or asset-backed trust; the onboarded companies' lines
  of that name; and GLEIF's search, always for a competitor and else
  where nothing matches exactly, less funds, records that share no word
  with the name, and records of a filer, which stand as that filer. The
  model chooses one or none, and each answer is written once to
  `raw.entity_link_proposals`. The rule `rule:one-candidate` accepts a
  choice of the only candidate, a filer or an index entity, that held
  the name in the mention's year by its submissions file; a reader
  decides the rest (`/admin/graph-review/links`), and where the model
  chose wrongly gives the right entity (`POST
  /admin/graph-review/links/choose`: a candidate, a line, a `cik:` or
  `lei:` entity outside them, or `none`), which writes a proposal of
  method `reader`, accepts it and rejects the name's other links, so a
  name has one. `make graph-eval LINKS=1` looks names up in filed data
  alone, leaving out the rows the review exported. docs/entity-graph.md
  section 10 has the rules and the measured candidates. `make graph-links-export` writes every
  accepted link to the CSVs: an alias, the company's own where the name
  is ambiguous, no entity or a line, else global; an `entities.csv` row
  with its LEI for a GLEIF record, named as printed, with no alias beside
  it. A name a file already holds is left as it is, and so is a name its
  pinned entity bears, so a second export adds nothing. The refresh never reads the proposals, only the CSVs. A load of
  some companies checks their aliases' entities against the global
  `entities.csv`, read as lookup data.
- `activities.csv` (global) is the activity taxonomy a line's business
  is tagged with, each with the pattern its sentences match and a NAICS
  code; a draft for the owner to review.
- `GET /graph/?ticker=&kinds=` serves the nodes, their names and the
  edges, each relation with its evidence (URL, `source_link`, quote);
  `incoming=true` adds the edges other companies' graphs point at it.
- The golden documents are in [filings/graph/golden/](filings/graph/golden/),
  dev and test by company, and `make graph-eval` scores the readers on
  them; label a document from the document alone.

## Guardrails

- Never ingest a new company with a `LIMIT`. Load its full XBRL history first; a partial history breaks comparative-value chaining and fabricates gaps and disjoint series.
- A change to a refresh stage or rule is proven by snapshots of every company: before and after must compare equal except for the rows the change means to move, and a `SHUFFLE=` refresh must compare equal to a plain one.
- Never `UPDATE` or `DELETE` in `financial_facts`. It is the raw record; corrections go in `financial-facts-overrides.csv`.
- Never `UPDATE` or `DELETE` in `raw.price_series`, `raw.price_bars` or `raw.price_actions`: `make prices-ingest` alone writes them. A split the provider applies without listing it goes in `price-splits.csv`, a listing in `price-listings.csv`, and a history the provider has corrected is fetched again with `FULL=1`.
- `make prices-ingest FORCE=1` only once the cause of a `conflict` is known, and for that ticker alone: it takes whatever the provider sends over the stored closes, a split it applies and does not list included.
- Never edit, move or delete a sealed file of the estimates capture (`ESTIMATES_CAPTURE_DIR`, or its bucket copy): `make estimates-capture` and `make estimates-universe-update` alone write them (and `estimates-capture-pull` copies them), each part checked by its manifest, and a past night cannot be fetched again. The bucket is synced without `--delete`, and never cleaned by hand. A listing leaves the universe by `removed_on`, never by deleting its row or its files.
- Never `UPDATE` or `DELETE` in `raw.estimate_series`, `raw.estimate_snapshots`, `raw.estimate_actuals`, `raw.estimate_reports` or `raw.estimate_payloads`: `make estimates-ingest` (and `make estimates-restore` and `make estimates-import`) alone write them, and nothing can fetch a past day's consensus again. `make estimates-backup DEST=<dir>` before anything that could touch them; `make db-reset` does so itself.
- Never edit `raw.kpi_prose_facts`. A wrong prose fact is rejected (`POST /admin/kpi-review/decide`, or the review page), not changed; a right value no run finds goes in `kpi-manual-facts.csv`.
- Never edit `raw.relationship_mentions` or `raw.entity_link_proposals`. A wrong mention is rejected (`POST /admin/graph-review/decide`), a wrong link too (`POST /admin/graph-review/links/decide`, or `links/choose` with the right entity), not changed; a name that resolves to the wrong entity, or to none, is settled by an alias in `entity-aliases.csv`, which `make graph-links-export` writes from the links accepted.
- Never drop, truncate or reload the `review` schema. It is the only copy of the decisions on prose facts, relationship mentions and entity links and of the reported issues: `make review-backup DEST=<dir>` before anything that could touch it (`make db-reset` does so itself; `make review-restore SRC=<file>` loads it back into an empty schema), and close an issue through the API rather than deleting it, so its cause and fix stay on record.
- Never hand-edit `financial_facts_normalized`, `quarterly_financials`, `yearly_financials`, or any `*_normalization` table. They are rebuilt on every refresh and your edit will vanish.
- Never edit the seeded override rows inside `migrations/versions/`. Edit the CSVs and run `make overrides-load`.
- Never record a consensus figure no page prints, nor work a year out of others: `manual-estimates.csv` holds what a page printed on a day, with its URL and quote, written through the `source-consensus-estimates` skill.
- Load what you changed: `make overrides-load COMPANY_IDS=<ids>` for a company's own rows, `COMPANY_IDS=0` for global rows, and a whole load only when every company is yours. Each load records a hash per table and company (`config.override_loads`), and a company whose rows were edited since, through the admin API or by hand, is refused: the load lists the rows it would remove, and `make overrides-check` reports the drift and exits non-zero. Export the edits with `GET /admin/*/export?company_id=<id>`, which writes the repo's CSV format (the export parses back to the same rows), and replace that company's file with it (`companies/<ticker>/`, or `global/` for 0). `FORCE=1` discards the edits.
- Edit only the files of the companies your task is about, and never another company's folder or `global/` without saying so: runs on other companies may be working in theirs at the same time.
- Always `make refresh` after changing overrides, and always re-run `make diagnose COMPANY_IDS=...` after refreshing. An unrefreshed database shows stale results and looks like the override failed.
- Do not report a company's charts as fixed until `16` and the chart-audit breaks for it are clear or explained. Fixing only the period someone asked about leaves the next one for them to find.
- Do not widen an override's scope to silence a diagnostic. If a global override fixes one company and breaks another, the mapping is wrong.
- Statements before KPIs, every time. A company's KPIs are refreshed only on statements already refreshed, and proposed only on KPI tables already refreshed; a change to the statements is followed by a KPI refresh (a plain `make refresh` does both), new or re-extracted documents by a plain refresh as well (the statements read the 10-Ks' tagged Q4 EPS from them), and a change to its segments by a new `kpi-propose` once the user agrees. See Statements first, then KPIs. The ratios come last and follow by themselves: a refresh that runs the statements or the KPIs runs the ratios group after them.
- KPI and ratio code never reads a statement table, in SQL or as a stage input. It reads what [published.py](filings/refresh/published.py) builds; a new need gets a frame or a column there, with the statements' logic beside it.
- A company-specific row's `company_id` must be the filer whose members it names. Look it up in `company-ids.csv` before writing it; a row naming `amzn:` members under Microsoft's id matches nothing and fails silently.
