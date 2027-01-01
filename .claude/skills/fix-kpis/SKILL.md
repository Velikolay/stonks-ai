---
name: fix-kpis
description: Fix and complete a company's KPIs from untagged documents in this pipeline (earnings releases, letters, MD&A, transcripts, IR pages). It covers building a company's full KPI catalog (definitions, mappings and golden labels, researched from its filings, IR site and outside sources) and taking it to high precision and recall, mapping table row labels to KPIs, adding catalog definitions, anchors that miss XBRL, gaps in a KPI series, series that start late or stop early, segments or years a KPI lacks, KPIs the catalog lacks, quarters with no release, and manual facts. Deciding the model's proposed facts is the review-kpi-proposals skill. Use it for diagnostics 17 and 19 (KPI completeness), edits to kpi-definitions.csv, kpi-mappings.csv or kpi-manual-facts.csv, whenever a user asks which KPIs a company reports or wants KPIs added for a company, and whenever a user says a KPI (subscribers, paid clicks, ARR, churn, guidance, non-GAAP margin) is missing, sparse, has gaps, lacks a segment, is wrong or unsourced for a company, or asks whether a company's KPIs are complete.
---

# Fix KPIs

The KPI tables (`quarterly_kpis`, `half_yearly_kpis`, `yearly_kpis`,
`kpi_guidance`) are filled from table cells mapped by `kpi-mappings.csv` and
from prose facts the model proposed and a reviewer accepted. AGENTS.md (KPIs
from untagged documents) describes the pieces, how columns and periods are
placed, the global catalog, anchors and the model tier. Design and
decisions: `docs/kpi-pipeline.md` and `docs/kpi-at-scale.md`. Paths are
relative to the repository root.

Hand off to `improve-kpi-extraction` when the model's mistakes have a
pattern (a kind of error, not one value), and to `debug-pipeline-code` for a
table the parser reads wrong.

## Every value names its source

Each KPI row carries `source_url` and `source_quote`. Do not add a value
that cannot name its document. That is the reason the tiers exist, and the
user relies on it.

## Complete, not only correct

A reader judges the KPI page by what is missing as much as by what is
wrong. A series can start late, stop early, have holes, lack a segment
its siblings have, lack the year beside four quarters, or lose its
guidance to another unit. A KPI the company prints can be missing from
the catalog altogether. `17` lists a gap only between a series' own first
and last quarter, so none of these is a row there. They went unflagged
until an owner read the page (Walmart's review of December 2026: 23
problems in three rounds, most of them gaps, each with its cause and the
`19` section that now shows it in the casebook's [Series short of the
company span](references/casebook.md#series-short-of-the-company-span-walmart-2026-12)).

So treat every shortfall as a gap until a document shows the company did
not print the figure. "Not printed" is a finding you make by opening the
document, not an assumption. The completeness pass below is how. It is
part of every KPI task for every company, not only onboarding, and it
works the same way for a company added tomorrow and a KPI added today.

## Procedure

The company's statements come first: `STAGES=kpi` reads the statement
tables as they stand, so refresh them (a plain `make refresh
COMPANY_IDS=<id>`) after any statement or segment fix before working on
its KPIs. A KPI that is wrong because its statement line is wrong (a
margin, a bound line, an anchor that misses) is fixed in the statements,
with fix-statements or fix-segments, not here.

```bash
make documents-ingest COMPANY_IDS=<id>       # only when documents are missing
make documents-extract COMPANY_IDS=<id>
make overrides-load COMPANY_IDS=<id>         # this company's rows only; 0 for global/
make refresh COMPANY_IDS=<id>                # plain after new documents; STAGES=kpi after a KPI CSV edit alone
make diagnose COMPANY_IDS=<id> FILES=17
```

After `documents-ingest` or `documents-extract` the refresh is a plain
one: the statements read the 10-Ks' tagged fourth-quarter EPS from the
company-facts documents, and `STAGES=kpi` would leave them on the derived
figure. Once the documents are in, an edit to `kpi-definitions.csv`,
`kpi-mappings.csv` or `kpi-manual-facts.csv` needs only `STAGES=kpi`.

A company's rows are in its own folder, `migrations/data/companies/<ticker>/`
(`global/` holds company 0's catalog and mappings), and a new row's `id` is
the next of that file, in the company's block (`company_id × 100,000` up).
Edit only the folders of the companies the task is about: other runs may be
working in theirs, and a whole-table load or a rewrite of another company's
file undoes their work. A global row changes every company; propose it
instead of adding it in a one-company run.

Work `17`'s sections in this order, since each one's fix changes the next
(section titles as `17` prints them):

1. **KPI quarters with no stored earnings release** and **Documents not
   extracted**: a source is missing or unread. Check
   the company's `ir-sources.csv`, then
   `make documents-ingest COMPANY_IDS=<id> SOURCES=...` and
   `make documents-extract`.
2. **Anchor KPIs that do not tie to XBRL** (`revenue`, `operating_income`,
   `net_income`). One means a column was placed in the wrong period or read
   at the wrong scale, and every KPI from that table is suspect. Fix the
   placement or the mapping's `scale` before mapping more from it.
3. **Unmapped row labels by frequency**: map the ones that are KPIs; see
   below. A label some mapping reads is not listed; one only conditional
   `ignore` rows match is listed with the documents none of them takes
   (`ignored_elsewhere`), so an `ignore` row of `.*` on one table's path
   hides that table only.
4. **Mapped rows whose columns were never placed in a period**: the
   column's period or kind wasn't read. Look at the column header and the
   section path in `document_cells`. Each cell is listed under the mapping
   the refresh gives it, so a cell an `ignore` row outranks, or a bounded
   mapping matches only outside its bounds, is not here. A bound is tested
   on the column's date, else the period end its fiscal label names
   ("2Q06"), as the refresh tests it.
5. **Missing quarters, halves or years inside a series**, and **Flow KPIs
   whose four quarters do not sum to the year**: a missing document, a label
   printed differently that quarter (widen `row_pattern`), or a figure only
   in prose (`make kpi-propose COMPANY_IDS=<id> KPIS=<key>`, a model run:
   ask the user first).
6. **KPI prints that disagree** and **One KPI quarter off beside its
   neighbours**: a restatement (explain it, naming both documents) or a
   wrong placement or scale. A print that is the other rounded to its own
   last digit (an MD&A's 4% beside the release's 4.5%, prose "$1.5
   billion" beside 1,460 million) is not listed. Where the statement figure outvotes every
   print, the casebook's [Prints the statement figure
   outvotes](references/casebook.md#prints-the-statement-figure-outvotes)
   lists the causes that are not defects (rounded prints, reprints, rules).
   **KPI slots filled from a later document that restated the period**:
   no document of the period printed the slot, and the later document
   that did reprints another figure of the period (the same KPI on
   another cut, or a KPI whose key holds the slot's) 5% or more off what
   the period's own documents printed. Look for the figure in the
   period's own documents first: a table row no mapping reads is a
   mapping, a sentence a manual fact (the model is not shown result
   sentences for a quarter some table prints, a later reprint included).
   Otherwise name the recast (a resegmentation, a new definition) and
   leave it.
7. **Extracted facts awaiting review**: decide them with `review-kpi-proposals`. **Guidance with
   no result** usually means the result's period hasn't been extracted yet.

Then run the completeness pass.

## Completeness pass

Run it once `17` is worked, after every refresh that changed the
company's KPIs, and before reporting a company's KPIs as done:

```bash
make diagnose COMPANY_IDS=<id> FILES=19
make kpi-grid COMPANY_ID=<id>              # KPIS=a,b SINCE=2010
```

**Read the grid first**, KPI by KPI, the way a reader reads the page. It
prints one line per series (the company, then each segment), one
character per fiscal year: the number of quarters held, `·` for none, and
under it the years (`Y`) and the guidance (`g`). Look for:

- a series that starts later than the company's others, or stops before
  the latest quarter;
- a hole inside a series;
- a segment thinner than its siblings, or absent beside them;
- quarters with no year;
- guidance that stops while results go on.

Write down every one you see before opening a document.

**Then work `19`'s sections.** Each is evidence, ranked from the
cheapest fix to the most expensive. Work the four table sections before
judging the series list, since their fixes fill most of it:

| Section | Means | Usual fix |
| --- | --- | --- |
| Table rows naming a KPI in periods it lacks | A table prints a row the KPI's own words name, and nothing reads it; a label a table series of another KPI reads (not the twin) is that KPI's and is left out (Netflix's "Net additions" are total, not paid, net additions) | A mapping: Walmart's MD&A "Gross profit margin as a percentage of net sales" (`gross_margin`), TSMC's release "Gross profit" (`gross_profit`, columns headed "4Q25"). A change column on a KPI's own line is its growth KPI's (`revenue_growth`, `organic_revenue_growth` where the header says constant currency): Tesla's MD&A "Total revenues \| Change", a mapping with `column_kind` `yoy`. A row that only shares the words gets an `ignore` mapping: Walmart's ROI numerator "Adjusted operating income", which adds back depreciation and rent |
| Cells under a series label left unread in periods it lacks | The exact label a series reads is printed in another table, column or document type, unread. A label that does not name the KPI (a segment's name, "Y/Y % Growth") counts only in a table whose title or path names the KPI, or under a path the series reads it under. A segment series takes no cell whose path names another member of its axis and not its own | Widen `path_pattern` or `column_pattern`, or add a mapping with the segment's `axis` and `member`: tables named only in their corner cell, segment rows beside the consolidated ones, a reconciliation's segment columns |
| Segment rows in tables naming a KPI in periods it lacks | A table whose title or section names the KPI prints a row for a segment, and nothing reads it | A mapping on the table's `path_pattern` with the segment's `axis` and `member`, one row per segment or a `row_pattern` of their names: Uber's "Revenue" and "Segment Operating Income" tables by Mobility, Delivery and Freight |
| Rejected facts in slots the KPI lacks | Prose says something about the slot, and review rejected it as not this series' figure; `lacking` names the series checked | `part`: each segment current then whose series lacks the slot is listed; the figure belongs on one of them, by a measured extractor fix (`improve-kpi-extraction`), else a manual fact. `other basis`: the twin key (a growth rate's `organic_` key, else the `non_gaap_` one) is checked and should hold it; where the catalog has no twin, the fact is not listed. `another kpi`: the catalog may lack the KPI |
| KPI series short of their span | The series' shortfall in numbers: missing inside, after its last quarter, before its first, and where the company or a sibling segment has a value, within its span: the company series' quarters for a company series, the quarters any KPI holds for the member for a segment | Open the document of the first missing quarter (and of the last one present) and look for the figure; where no document of that quarter is stored, the source is the gap (`17`'s quarters with no release, `ir-sources.csv`) |
| Splits that stop while the company series goes on | Every member of a KPI's split on one axis ends a year or more before the company series does; the series section measures a member against its own window, so a split that ends whole shows no shortfall there | Open a document after the split's last quarter: Tesla's production and deliveries releases printed its split by model every quarter from 2019 in a table the parser could not date (parser 34 dates it by its title). A split the company stopped printing is a dismissed `gap` issue on the KPI and axis, member blank |
| Segments a split KPI lacks | A KPI split by some of the company's segments and not all | The segment's table rows or prose |
| Years missing beside four quarters | A rate's or average's year is never derived, so it must be printed somewhere | The Q4 release's full-year column, a "Percent Change" column, the annual report's MD&A |
| Guidance that stopped | The company stopped guiding the KPI, or moved it to a basis or unit | A key that already holds the new unit explains it: TSMC's NT$ revenue guidance ends in April 2017 where its US$ revenue guidance (`revenue_usd`) begins. A unit no key holds is a new key, the owner's decision (Walmart's capex as a share of net sales) |

**What `19` reads, so it covers any company and any KPI.** No section
names a company or a KPI. Each reads:

- the catalog: a KPI's words are its `quote_pattern`, else the global
  row's, else its label, so a KPI with no pattern is still looked for;
  its unit decides which cells fit; `from_year` and `to_year` bound where
  it is looked for; a KPI outside the `non_gaap` category skips a row or
  table that says adjusted or non-GAAP, which is its twin's;
- the catalog's growth keys: a key ending in `_growth` is its line's key
  with `_growth` after it, and `organic_` before it on the
  constant-currency basis, so a change column ("% Change") on the line
  (the line's KPI's words, else the key's) is the growth KPI's print, its
  basis read from the column header (constant currency is the
  `organic_` key's, adjusted or non-GAAP the `non_gaap_` twin's); the
  words must name the whole label but for "Total" and the like, so "Cost
  of revenue" is no revenue growth; a company's change must agree with
  the growth its line's own figures give, where the line holds both
  years, so a segment's or another basis' column is no company growth; a
  table named for a member is that member's, and a growth KPI is split
  only by reporting segments (members another statement line's KPI
  carries, as segments carry operating income, or the growth KPI already
  holds). Name a new growth KPI that way and its change columns are
  looked for;
- the company's segments as its KPI tables carry them, the members any
  KPI holds, so a segment reached by one KPI is looked for in every
  table and split; a segment's series is measured against the quarters
  any KPI holds for that member, a company series against the company
  series' quarters, so a later presentation's segment is not short of an
  earlier one's years;
- the fiscal calendar the KPI refresh uses: a column's date (declared
  period ends, else whole quarters before a year end, back twelve years
  before the first annual report) or its fiscal label ("Q3 2025", "FY
  2025"), so a 20-F filer's quarters and the releases before XBRL count;
- the review decisions and the dismissed `gap` issues.

So a new company is covered once its catalog rows and documents are in,
and a new KPI once its definition is. What `19` cannot see is what none of
those holds: a KPI the catalog lacks (read the releases, below), a
segment no KPI carries yet (the published segments, `17`'s mappings), a
segment printed under another name (an older name or the label as
filed), and a figure only prose states that no proposal reached (the
series sections show its slot empty, not why). When you find a shortfall
by reading that `19` did not list, and it is a kind other companies can
have, change `19` so it lists it, and check the change against at least
two other companies' rows; a casebook entry alone leaves the next company
to be found by hand.

**Decide every shortfall** by opening the documents. There are three
answers, and only these three:

1. **A table prints it**: a mapping. This is exact and the cheapest fix,
   so look for a table before prose. `docs.document_cells` of that
   quarter's documents holds it; search them for the value or the label.
2. **Only prose states it**: `make kpi-propose COMPANY_IDS=<id>
   KPIS=<key>`, then review what comes out with `review-kpi-proposals`.
   It is a model run, so ask the user before starting it (AGENTS.md),
   with the documents it would ask and what it would cost; after a
   change to the checks alone most of it is cached. Where the extractor drops a
   figure the document states, label the document into `dev` and fix the
   extractor with `improve-kpi-extraction`. A manual fact comes last.
3. **The company did not print it**: record that once, so the next run
   does not search again. File a `gap` issue on the series (its KPI,
   `axis`, `member`, `kind`, and no period), then dismiss it with cause
   `not_a_defect`. The resolution names the documents read on each side
   of the shortfall, for example: "FY2016-FY2022 releases print
   comparable sales by segment only; checked Q1 FY2016 and Q4 FY2022."
   `19` then leaves that series out. `00` lists open issues only, so
   read the reasons with `GET /admin/issues/?ticker=<T>&status=dismissed&area=kpi`
   before searching a series again, and reopen the issue to see it in
   `19` again.

```bash
ID=$(curl -s -X POST "http://localhost:8000/admin/issues/?ticker=<T>" -H 'Content-Type: application/json' \
  -d '{"area":"kpi","issue_type":"gap","metric":"<kpi>","axis":"<axis>","member":"<member>",
       "kind":"actual","note":"<the shortfall 19 or the grid showed>","detected_by":"diagnose:19"}' | jq .id)
curl -s -X POST "http://localhost:8000/admin/issues/$ID/status?ticker=<T>" -H 'Content-Type: application/json' \
  -d '{"status":"dismissed","cause":"not_a_defect","resolution":"<what the documents print instead; which were checked>"}'
```

A partial answer is a finding too. A series filled from the statements
for recent years, with prose or tables before that, still leaves the
earlier holes; file and work those as their own shortfall.

**KPIs the catalog lacks** reach `19` only through `another kpi`
rejections and guidance that stopped. So also read, top to bottom, the
latest release and deck, and one release from each era: one about every
five years, and one either side of a resegmentation or a new reporting
format. Every figure in the highlights, segment tables and outlook must be
one of these:

- a statement line;
- a KPI series that holds it for that quarter;
- noted as left out (a one-off, or a measure printed for less than two
  years).

Note every figure that is none of these. A new measure is a definition and
the owner's decision of what it means. A KPI the company prints per
segment needs every segment, not only the company figure: segment tables
of gross profit, operating expenses or adjusted operating income are
easy to leave at the company's row.

**Try hard before calling a gap.** A series the documents cannot fill
from one source often fills from another: tables, then the MD&A
(`SOURCES=mdna`), the 10-K's tagged facts (`xbrl`), IR decks and
transcripts (`ir`), the statements' segment lines. Report what was left
open with its cause, as a data issue, never as a silent gap.

## Mapping a KPI

**Mapping a KPI.** `17`'s "Unmapped row labels" lists labels printed in at
least three documents. Add a definition (global if the measure means the
same everywhere, company-specific otherwise) and a mapping whose
`row_pattern` matches the label as printed, ignoring case and footnote
marks; it is a regular expression matched against the whole label. Use
`path_pattern` when the same label appears in several sections (a segment's
"Revenue" beside the total), and `column_pattern` (searched in the column
header) when the row names a region or a basis and the column names the
measure (Visa's "Visa Inc." row under "Total Volume", "As adjusted" under
"Diluted Earnings per Share"). Make a `column_pattern` on a reconciliation
also require a span word, since a bare year can head a quarter. A mapping's `scale` replaces the table's when
the parser read it wrong, `weight` -1 flips a sign. A percent KPI takes
percent cells only, and a ratio (0.40) or basis-point cell ("~520 bps")
only through a mapping whose `scale` converts it (100, 0.01); without one
the cell is left out, so a KPI printed only in bps has no series until
it is mapped. A KPI whose definition
changed gets a new key bounded by `from_period`/`to_period`, never one key
across the change.

Before adding a definition, check the global catalog (`company_id = 0` in
`kpi-definitions.csv`): a measure most companies print belongs there. Adding
or editing a global KPI changes every prompt, and the golden documents
should be labelled for it first (`improve-kpi-extraction`). What a KPI
*means* (paid vs total memberships, adjusted variants) is the user's
decision. Ask.

## Building a company's catalog

To give a company (or all of them) the full set of KPIs it reports, follow
[references/catalog-building.md](references/catalog-building.md):
evidence from printed table labels (`scripts/label_evidence.sh`),
researchers with a shared brief confirming every KPI in a company
document, owner decisions in one round, then
`scripts/merge_proposals.py` to validate and merge definitions, mappings
and golden labels, a load and refresh, and a series comparison before and
after. It also lists the decisions the owner has already made (the
company's headline basis goes on a global key; golden labels follow the
keys), so they are not asked again. Step 10 of that file is tuning the
new catalog to high precision and recall, in rounds measured on the
golden set (`improve-kpi-extraction`, `references/tuning-rounds.md`).

Before writing a mapping, check [references/casebook.md](references/casebook.md):
many KPI tables cannot be mapped yet for a parser or schema reason, and
the casebook says which.

## Proposed rows and manual facts

Deciding the model's facts, one or thousands, is the
[review-kpi-proposals](../review-kpi-proposals/SKILL.md) skill: re-propose
with current code, triage every fact against tables, statements and other
documents, review grouped claims in parallel with a shared brief, apply,
file a data issue for every problem, fix at the extractor, then find the
data gaps. The model's facts are in `raw.kpi_prose_facts`, never edited; a
fact is proposed until `review.kpi_fact_decisions` holds its decision, and
nothing rebuilds either table, so back them up with `make review-backup
DEST=<dir>`.

A figure no run can find (a number read off a chart, one stated only in a
footnote) goes in the company's `kpi-manual-facts.csv` with its source
and quote, and `make overrides-load COMPANY_IDS=<id>`; every row there is used. A manual
row is a gap in the extractor until shown otherwise: label its document
into `dev` and try a general fix (`improve-kpi-extraction`) first, and
delete the row once the extractor finds the fact.
`scripts/manual_facts_audit.py` says for every row whether its sentence is
shown to the model (`--offline`, free) and whether the production path
finds it, drops it or skips it. On 2026-12-11 it showed 58 of 128 rows
found by then (Alphabet's employees and Gemini milestones, NVIDIA's
revenue guidance, Netflix's hours viewed) and two fixes for the rest. Rows that stay are
those no general rule can reach: boilerplate read by `method` `pattern`
onto an axis the model cannot write (Alphabet's paid clicks on
`Property`), and figures whose basis only another document gives
(Walmart's transcripts saying "EPS" for adjusted EPS). After a
change to the prompt or the checks, `make kpi-propose REPLACE=1` replaces
the undecided proposals of its scope instead of adding the new run's
beside them; decided facts stay either way.

`make kpi-accept COMPANY_IDS=<id>` lists the guidance a rule accepts
without a reader: from a release, prepared remarks, a CFO commentary, a
letter or a deck (not a transcript), and either a range or the same figure
in two documents. `WRITE=1` accepts them. The rest is for a reader: the
user reviews on the KPI page with `?review=1` (`/<ticker>/kpis?review=1`),
which draws each KPI's proposals on its chart and lists them beside it
with Accept and Reject, and rebuilds the KPI tables on Apply.

## Reported issues

The review page's "Report issue" stores an issue with `area` `kpi` in
`review.data_issues` (the format and how to close one are in
`review-company`): `bad_value` (a period's value, with the source it came
from), `gap`, `missing` (a KPI the page lacks; the note names it) and
`redundant`. Its `kind` says whether it is about a result or guidance,
and `source_kind` where the value was read: `table` (a mapping, a
placement or the parser), `prose` (a fact to reject, its `source_ref` the
fact's `fact_key`), `xbrl` (the anchor or a tagged fact) or `calculated`
(the quarter or total derivation). Rejecting a fact on the review page
offers an issue for it: one whose `source_kind` is `prose` and whose
`source_ref` is a `fact_key` the reader already rejected, so the work is
the right value (a mapping, a fact from another document, a manual fact),
not the rejection. A gap is step 5 of the procedure; a
missing KPI is a definition and a mapping (ask the user what it means if it
is not clear); a redundant one is a definition to remove or merge, the
user's decision.

Read the quote's sentence in its paragraph, not alone. The common wrong
proposals are a segment's figure taken for the company's, the other GAAP
basis, a prior-year comparative, and a prior guidance range quoted in a
result. When a rejection has a pattern, it belongs to
`improve-kpi-extraction`: label the document into `dev` first, then fix.

## Stop condition

**Stop when**, for the company, `00` lists no open `kpi` issue,
`17` lists no quarter without a release
that the company published one for, no unmapped label that is a KPI, no
mapped cell left unplaced, no gap inside a series, no anchor that misses, no
print that disagrees without an explanation naming the document (a
restatement is a valid one), and no proposed row left unreviewed; `19`
lists nothing for the company (each shortfall filled, or recorded as a
dismissed `gap` issue naming the documents); and the latest release and
one release per era have been read against the page, with every figure in
them accounted for. A gap you could not close is an open issue with its
cause, and the report to the user lists it.

## Keep this skill current

If a `17` row needed a fix this skill doesn't describe, or a review turned
up a new kind of wrong proposal, invoke `update-pipeline-skills` before
closing the task. Cases go in `references/casebook.md`; a new owner
decision or a step of the catalog process goes in
`references/catalog-building.md`.
