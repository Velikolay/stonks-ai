---
name: fix-kpis
description: Fix and complete a company's KPIs from untagged documents in this pipeline (earnings releases, letters, MD&A, transcripts, IR pages). It covers building a company's full KPI catalog (definitions, mappings and golden labels, researched from its filings, IR site and outside sources) and taking it to high precision and recall, mapping table row labels to KPIs, adding catalog definitions, anchors that miss XBRL, gaps in a KPI series, quarters with no release, and manual facts. Deciding the model's proposed facts is the review-kpi-proposals skill. Use it for diagnostic 17, edits to kpi-definitions.csv, kpi-mappings.csv or kpi-manual-facts.csv, whenever a user asks which KPIs a company reports or wants KPIs added for a company, and whenever a user says a KPI (subscribers, paid clicks, ARR, churn, guidance, non-GAAP margin) is missing, wrong or unsourced for a company.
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
make overrides-load
make refresh COMPANY_IDS=<id>                # plain after new documents; STAGES=kpi after a KPI CSV edit alone
make diagnose COMPANY_IDS=<id> FILES=17
```

After `documents-ingest` or `documents-extract` the refresh is a plain
one: the statements read the 10-Ks' tagged fourth-quarter EPS from the
company-facts documents, and `STAGES=kpi` would leave them on the derived
figure. Once the documents are in, an edit to `kpi-definitions.csv`,
`kpi-mappings.csv` or `kpi-manual-facts.csv` needs only `STAGES=kpi`.

Work `17`'s sections in this order, since each one's fix changes the next
(section titles as `17` prints them):

1. **KPI quarters with no stored earnings release** and **Documents not
   extracted**: a source is missing or unread. Check
   `migrations/data/ir-sources.csv`, then
   `make documents-ingest COMPANY_IDS=<id> SOURCES=...` and
   `make documents-extract`.
2. **Anchor KPIs that do not tie to XBRL** (`revenue`, `operating_income`,
   `net_income`). One means a column was placed in the wrong period or read
   at the wrong scale, and every KPI from that table is suspect. Fix the
   placement or the mapping's `scale` before mapping more from it.
3. **Unmapped row labels by frequency**: map the ones that are KPIs; see
   below.
4. **Mapped rows whose columns were never placed in a period**: the
   column's period or kind wasn't read. Look at the column header and the
   section path in `document_cells`.
5. **Missing quarters, halves or years inside a series**, and **Flow KPIs
   whose four quarters do not sum to the year**: a missing document, a label
   printed differently that quarter (widen `row_pattern`), or a figure only
   in prose (`make kpi-propose COMPANY_IDS=<id> KPIS=<key>`).
6. **KPI prints that disagree** and **One KPI quarter off beside its
   neighbours**: a restatement (explain it, naming both documents) or a
   wrong placement or scale. Where the statement figure outvotes every
   print, the casebook's [Prints the statement figure
   outvotes](references/casebook.md#prints-the-statement-figure-outvotes)
   lists the causes that are not defects (rounded prints, reprints, rules).
7. **Extracted facts awaiting review**: decide them with `review-kpi-proposals`. **Guidance with
   no result** usually means the result's period hasn't been extracted yet.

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
the parser read it wrong, `weight` -1 flips a sign. A KPI whose definition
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
footnote) goes in `migrations/data/kpi-manual-facts.csv` with its source
and quote, and `make overrides-load`; every row there is used. A manual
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
restatement is a valid one), and no proposed row left unreviewed.

## Keep this skill current

If a `17` row needed a fix this skill doesn't describe, or a review turned
up a new kind of wrong proposal, invoke `update-pipeline-skills` before
closing the task. Cases go in `references/casebook.md`; a new owner
decision or a step of the catalog process goes in
`references/catalog-building.md`.
