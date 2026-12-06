# KPI extraction at a thousand companies: design

How the KPI pipeline keeps improving once it runs in production, and what has
to change for it to hold a thousand companies instead of 21. The pipeline
itself (document store, table parser, catalog, model tier, refresh stages) is
described in [kpi-pipeline.md](kpi-pipeline.md); the commands are in
[AGENTS.md](../AGENTS.md#kpis-from-untagged-documents). This document assumes
both.

## Context

The pipeline is built and measured for 21 companies. Companies will now be
added continuously, and the extraction has to improve while it runs: every
wrong value and every missed figure that review finds should become a fix
that holds for every company, and should be measured before it merges.

Two things do not scale as built:

- **Decisions lived in a CSV in git** (retired 2026-12-06; see Decided).
  `kpi-extracted-facts.csv` held every model result with its review status;
  a thousand companies would have put a million rows there. Facts and
  decisions now live in the database.
- **The catalog is hand-written per company.** `kpi-definitions.csv` and
  `kpi-mappings.csv` have 11 global mappings and 62 company rows, written by
  reading each company's documents. That does not reach a thousand.

### Where things stand

| Measure | Value |
| --- | --- |
| Model | Qwen3.8-27B (Q4), thinking off, on a primed `llama-server`; about 55 s an extraction request and 12 s a verifier request on an M1 Pro |
| Dev set (since 2008) | 117 documents, 538 required facts: 99% precision, 97% recall |
| Test set | `draw5`: 60 documents drawn at random, 302 required facts: 97% precision, 90% recall (94% and 86% for the code before the last round) |
| Volume per company | About 186 documents, 67,000 table cells, 2,400 KPI prints, 355 quarterly values |
| Model work per company | About 125 candidate requests and 380 verifier requests; a full run of the 21 companies (about 23M prompt tokens, 0.6M written) is about 65 hours on the M1 |

## What stays

The four principles of [kpi-pipeline.md](kpi-pipeline.md#design-principles)
hold, with the second one restated:

1. **Deterministic first.** Tables are read by code; the model reads only
   prose.
2. **The model proposes, recorded decisions decide.** A model result never
   becomes a value because the model produced it. It becomes a value when a
   rule in code accepts it or a person does, and both are reproducible on any
   machine. What changes is where the proposals and the decisions are kept:
   see [Data at scale](#data-at-scale).
3. **Raw stays raw.** Document bytes, table cells and model proposals are
   never edited. A correction is a decision or an override row.
4. **A series is one definition.** A redefined KPI is a new key.

And one rule from [AGENTS.md](../AGENTS.md#kpis-from-untagged-documents):
**every value names its source**, a document URL and a quote. That includes
values typed in by hand.

## Data at scale

### Volumes

| Data | 21 companies | 1,000 companies | Kept in |
| --- | --- | --- | --- |
| Stored documents | 3,906 | about 190,000 | `source_documents`, blobs in `DOCUMENT_STORE` (888 MB now, about 40 GB) |
| Table cells | 1.4 million | about 67 million | `document_cells` (790 MB now, about 40 GB) |
| Model proposals | not yet run in bulk | about 1 million | `kpi_proposals` (new) |
| Human decisions | 148 | tens of thousands | `kpi-review-decisions.csv` (new, git) |
| KPI prints | 50,657 | about 2.4 million | `kpi_facts_normalized` |
| Quarterly KPI values | 7,456 | about 350,000 | `quarterly_kpis` |

Everything the refresh reads is per company, so the refresh scales by
company as the financial pipeline does. `document_cells` and
`kpi_proposals` need a `company_id` index and, past a few hundred
companies, list partitioning by company. Nothing else changes shape.

### Where each kind of record lives

The rule: **what grows with the data lives in Postgres, what grows with human
effort lives in git.**

```mermaid
flowchart TD
    docs[source_documents + blobs] --> cells[document_cells]
    docs --> props[kpi_proposals]
    cells --> norm[kpi_facts_normalized]
    props --> rules{acceptance rules, code}
    cells --> rules
    decisions["kpi-review-decisions.csv (git)"] --> rules
    rules --> norm
    overrides["kpi-value-overrides.csv (git)"] --> norm
    norm --> q[quarterly_kpis / yearly_kpis]
    rewrites["kpi-rewrites.csv (git)"] --> q
```

| Record | Grows with | Lives in | Written by |
| --- | --- | --- | --- |
| Table cells | Documents | `document_cells` | `make documents-extract`, deterministic |
| Model and pattern proposals | Documents | `kpi_proposals` | `make kpi-propose` |
| Acceptance rules | Nothing | Code in the refresh | Us, with unit tests |
| Review decisions | Review | `kpi-review-decisions.csv` | Review |
| Value overrides | Review | `kpi-value-overrides.csv` | Review |
| Derived-layer rewrites | Rarely | `kpi-rewrites.csv` | Review, last resort |
| Catalog and mappings | Companies and sectors | `kpi-definitions.csv`, `kpi-mappings.csv` | Us, partly suggested by the model |

### `kpi_proposals`

One row per figure an extractor proposed, never edited:

`id, company_id, document_id, kpi, axis, member, kind, fiscal_year,
fiscal_quarter, period_months, value, low, high, quote, method, model,
prompt_version, checks, verifier, created_at`

- `id` is a hash of the document's sha256, the quote, KPI, cut, period, kind
  and value, so the same figure proposed again by another run or machine is
  the same row, and a decision made on it still applies.
- `method` is `llm`, `pattern` or a future extractor; `model` and
  `prompt_version` say which run produced it.
- `checks` and `verifier` record what the deterministic checks and the
  verifier said, including for dropped proposals. A dropped proposal stays,
  so a check that drops right figures can be found by querying
  (`missed: dropped` in production, not only in the eval).
- A re-run inserts the new proposals and marks the ones it no longer makes
  as superseded, rather than deleting them; the decision history stays
  attached to the id.

**One database.** The GPU server is compute only: a `llama-server` endpoint
the Mac's `kpi-propose` calls through `KPI_LLM_BASE_URL`. Proposals land in
the one Postgres database, which is backed up with `make docker-backup` on a
schedule, beside the document blobs. Nothing is exported between machines.

**Repeated runs.** Decisions stay in git so that a run rebuilt from scratch
gives close to the same values. The proposal id carries that: a re-run that
proposes the same figure from the same quote gets the same id, and its
decision applies again. Only a figure the new run reads differently (another
value, scale, period or KPI) is a new id and goes to review; the old id's
decision stays in the file and simply matches nothing.

### Acceptance rules

Code in the `kpi_facts_normalized` stage decides which proposals become
prints. A proposal is accepted when its checks passed and one of these holds,
in this order of trust:

1. **A human accepted it** (a decision row).
2. **A table corroborates it**: a mapped cell of a document of the same
   company prints the same KPI and period within 1%. On dev this tier is
   100% precise.
3. **Two documents agree**: two independent prose documents (not a release
   and its own copy) state the same value, or next period's comparative
   reprints it.
4. **High-confidence single source**, only if the sampled audit (below) shows
   the tier is at least 99% precise: kept checks, no verifier objection, a
   KPI and document type whose sampled precision is above the bar.

Everything else waits in the review queue and is not a value until decided.
A rejected decision always wins. The tiers are code, so the same proposals
and decisions give the same values on every machine.

### Deterministic checks, by phase

Each phase sees more of the data than the one before:

| Phase | Runs in | Checks | Effect |
| --- | --- | --- | --- |
| 1. What the model reads | `kpi-propose`, before the model | The sentence matches a KPI's `quote_pattern`, is prose, is not a heading or a table row, and is not a result a table already prints | The model never sees the rest |
| 2. Each answer | `kpi-propose`, after the model | Grounding (the quote is in the document and holds the number), the quote names the KPI, the period is possible, the clause checks of `clauses.py`, and a coarse series fit: within five times some value the KPI holds within two years. Then the verifier, the one judgement that is not deterministic | Drops, with the reason kept in `kpi_proposals.checks` |
| 3. Acceptance | Refresh, `kpi_facts_normalized`, with every document's prints together | Corroboration (a table, a second document, next period's comparative); **series plausibility** against the neighbouring periods of the same KPI and cut; disagreement with another print | Withholds auto-accept and ranks the review queue; never drops |
| 4. Derived series | Refresh, after `quarterly_kpis` and `yearly_kpis` | Four quarters against the year for flows, derived quarters that come out negative, outliers, anchors against XBRL | Listed in `17`; the values behind them go to the queue |
| 5. Gaps | After refresh | A hole inside a series | A targeted re-ask of the document that should print it, on the next `kpi-propose` |

Series plausibility runs at acceptance, not in phase 2, for two reasons.
Phase 2 sees only what the database held when that document was read, so its
outcome would depend on the order documents arrive in; phase 3 sees every
print and runs again on every refresh, so a value auto-accepted with no
neighbours is judged again when they arrive (a human acceptance stands). And
real jumps happen (a pandemic quarter, an acquisition, a split), so a jump is
a reason for a person to look, not to drop. Phase 2 keeps only the gross
five-times test.

The band depends on the KPI's aggregation: a flow against its prior quarter
and the same quarter a year before; a stock against the prior period's
balance; a rate or margin by its change in points, since a margin going from
2% to 4% doubles without being implausible. The bands are set from the
golden series and accepted values, and tested like any check.

### `kpi-review-decisions.csv`

`proposal_id, decision, reason, corrected_value, note, reviewer, decided_on`

- `decision`: `accept`, `reject` or `correct` (accept with
  `corrected_value`, for a right quote read at the wrong scale or sign).
- `reason`: the error name `kpi-eval` prints (`second value`, `not a fact`,
  `period`, `kind`, `sign`, `another kpi`, `part`, `other basis`) or
  `ok`. Rejections are then counts, not notes, and feed the triage below.
- One row per decision; the latest row for a proposal wins, so history is
  kept in git.

### Correcting values by hand: `kpi-value-overrides.csv`

Today a model result can be accepted or rejected in
`review.kpi_fact_decisions`, and a figure no extractor found can be added to
`kpi-manual-facts.csv`. What cannot be done is correct **one table value**:
a mapping fixes a row label everywhere, and a period-bounded mapping fixes a
period in every document. A misread cell in one release, or a period a
company restated that should take the restated print, has no fix.

`kpi-value-overrides.csv` acts on prints, before dedup:

`id, company_id, kpi, axis, member, fiscal_year, period, source_url, action,
value, quote, reason`

| `action` | Effect |
| --- | --- |
| `drop` | Removes the prints of this KPI, cut and period, from `source_url` when given, else from every document |
| `set` | Replaces the value of the print from `source_url` |
| `add` | Adds a print that no extractor found. `source_url` and `quote` are required, and the quote must be found in the stored document by the same grounding check the model's quotes pass |
| `prefer` | Makes the print from `source_url` win dedup for that period (a restated figure over the first print) |

The rows of `kpi-manual-facts.csv` move here as `add` rows.

### Derived layer: `kpi-rewrites.csv`

Like `financial-rewrites.csv`, and as much a last resort: one row deletes or
sets one value of `quarterly_kpis` or `yearly_kpis` after derivation, for a
derived quarter that no print can fix (a Q4 computed from a year that was
restated after the quarters). Used only when an override on the prints
cannot express the correction.

## Catalog and mappings at scale

The catalog has three levels:

| Level | Holds | Example |
| --- | --- | --- |
| Global (`company_id` 0) | Measures that mean the same everywhere | revenue, free cash flow, adjusted EBITDA, non-GAAP EPS, churn, DAU |
| Sector template (new) | Measures of an industry | Banks: net interest margin, deposits, CET1. Retail: comparable sales, store count. SaaS: ARR, net revenue retention, RPO. Payments: GDV, cross-border volume. Semis: segment of data center, gross margin guidance |
| Company | A company's own measures and wording | Netflix paid memberships, Uber trips, Alphabet TAC |

A sector template is a set of definitions and mappings with a `sector` key
in place of a company. A company inherits the rows of its sector (from the
SIC code EDGAR gives, overridable in `company-ids.csv`), and its own rows
replace them, as company rows replace global ones today.

**Suggested rows.** For a new company the work is to find its measures, not
to type them. Two suggestion sources, both reviewed in git like any row:

- **Mappings.** `17`'s unmapped row labels printed in three or more
  documents. For each, a suggested mapping is scored before review: how many
  of its values agree with a prose figure or another document for the same
  period. A label whose values agree across documents is a measure; a
  suggestion with no agreement is listed but not proposed.
- **Definitions.** Sentences the model skipped that print a number and name
  something measured every quarter (`"... average revenue per membership
  ..."`) are grouped by their noun phrase; a phrase that recurs across a
  company's documents is a candidate KPI. The model may draft the
  definition and `quote_pattern`; a person decides.

**Coverage metric.** For each company: the share of its row labels printed
in three or more documents that are mapped or ignored, and the number of
candidate KPIs undecided. A company is onboarded when both are at their
floor.

## Extraction at scale

**Compute.** A full run of the 21 companies is about 88 hours on the M1. A
thousand companies is about 4,000 hours on the M1, so production runs on the
GPU server; it needs to be about twenty times faster than the M1 for a full
run to take under ten days. That speed is to be measured, not assumed. A full
run is rare once incremental runs exist.

**Incremental runs.** A change to a check re-scores from the answer cache in
minutes. A change to the prompt, the examples or the candidate sentences asks
the model again, today for every document. Instead:

- `kpi-propose --changed` computes each document's requests and runs only
  those whose cache key (prompt text, model, prompt version) has no answer.
  A change to one KPI's `quote_pattern` then re-asks only the documents
  where that KPI's candidate sentences changed.
- The new proposals are diffed against the old by `id`; only proposals that
  are new, and that no acceptance tier accepts, enter the review queue.
  Decisions on unchanged proposals carry over.

**Scheduling.** On the server, cron runs ingest, extraction of new documents,
refresh and the review queue after each filing day. Earnings season is the
peak: about a quarter of the companies in a few weeks.

**Gap-driven re-asks.** For each hole inside a series that `17` lists, the
document that should print it (that quarter's release, letter or MD&A) is
asked about that KPI alone, with its candidate sentences widened. This is the
main way recall improves without review.

## Review

**The queue** lists proposals no tier accepted, ordered by risk: guidance
before actuals, non-GAAP and segment-prone KPIs first, single-source
proposals with a verifier note first, and proposals that disagree with a
table or another document at the top. A reviewer sees the quote highlighted
in its source (`source_link` already scrolls to it) and decides with a
reason. A review page (an artifact backed by the proposals table and writing
decision rows) replaces editing a CSV by hand.

**Sampled audit.** Each week a seeded sample of auto-accepted values, about
5% per tier, goes to review like any proposal. The accepted share is the
tier's measured precision. A tier under 99% loses auto-accept until fixed.

**Scorecard** per company and document type, over time: sampled precision,
golden recall, auto-accept share, queue size, open gaps, unmapped-label
coverage. It is to KPIs what `refresh-compare` is to the financial tables:
the place a regression shows.

## The improvement loop

```mermaid
flowchart LR
    signals[Signals] --> triage[Name the error and its layer]
    triage --> fix[Fix the cheapest layer]
    fix --> golden[Label the document into dev]
    golden --> gate[Dev eval before and after]
    gate --> rerun[Incremental re-extraction]
    rerun --> signals
```

### Signals

| Signal | Finds | From |
| --- | --- | --- |
| Rejections with a reason | Wrong values | Decisions file |
| Prose that disagrees with a table, same company and period | Wrong values, periods or scales | Acceptance tier 2 run in reverse |
| Two documents that disagree | Wrong values or restatements | `17` |
| A hole inside a series | **Missed figures** | `17` gaps |
| Unmapped labels, skipped sentences that name a measure | **Missed KPIs** | `17`, propose logs |
| Anchors off XBRL | Wrong period or scale | `17` anchors |
| Dropped proposals of a KPI that a table prints | Checks dropping right figures | `kpi_proposals.checks` |

### Fix the cheapest layer

| Layer | Error | Fix |
| --- | --- | --- |
| Catalog | KPI missing, definition too loose | A definition, a new key, a sector template row |
| Pattern | Not shown, another KPI's figure | `quote_pattern` |
| Document text | Headings glued to sentences, rows read as prose, a PDF that reads badly | `text.py`, `llm.is_heading`, `llm.is_table_row` |
| Tables | A figure in a table no mapping reads | `kpi-mappings.csv` |
| Checks | Dropped wrongly, or a part or the other basis kept | A rule in `clauses.py`, with a unit test of the sentence |
| Verifier | Dropped wrongly | `verify.py` |
| Examples | Skipped, or period, kind or sign misread | A row in `examples.csv` |
| Model | Misreadings nothing above catches | A model swap, scored on the golden set |
| One value | Nothing general is wrong | `kpi-value-overrides.csv` |

A global fix is preferred to a company one, and a company one to a value
override, as with the financial overrides.

### The gate

A change merges when:

1. its unit tests pass;
2. the document that showed the error is labelled in full into dev (from the
   document, not from the model's output), so the fix is measured;
3. dev before and after lists every fact it fixed and broke, and every
   broken fact is explained;
4. a change to the checks, the prompt or the examples is scored on all of
   dev, never on the company that prompted it alone.

### Keeping the test set honest

- Test is scored on a schedule (monthly, or after a round of changes), not
  after each change.
- Once its errors are read to write a fix, it moves to dev and a fresh draw
  replaces it. The draw is seeded and stratified by document type and era,
  at most one document per company within a type and era, labelled from the
  documents alone before any model output exists.
- The draw takes documents of companies added since the last one, so test
  keeps covering companies no fix was written for.
- Test stays large enough to see a two-point change: about 300 required
  facts.
- The draw and labelling tools move from scratch scripts into the repo
  (`kpi_draw`, a labelling brief beside the golden set).

## Onboarding a company

1. `make ingest` and `make documents-ingest`; `17`'s coverage shows which
   quarters have a release, letter, MD&A or transcript.
2. Sector template applied; suggested mappings and definitions reviewed.
3. Three to five of its documents, drawn across eras, labelled into dev;
   `make kpi-eval --only <its sets>` before the bulk run.
4. Bulk extraction; review of its queue; its first errors go through the
   loop.
5. Its documents enter the next test draw.

Done when its coverage metric is at the floor, `17` lists nothing
unexplained for it, and its queue is empty.

## Cadence and roles

| When | What | Claude | You |
| --- | --- | --- | --- |
| Each new company or batch | Onboarding | Steps 1 to 4, a note on catalog choices | Approve judgement calls in the catalog |
| After filing days, peaks in earnings season | New documents extracted, queue reviewed, gaps re-asked | Run it, triage, fix, present the queue | Spot-check and decide doubtful rows |
| Weekly | A round of fixes from the error backlog, gated by dev; the sampled audit | Write the fixes and the before and after | Review the diff and the broken list |
| Monthly | Test scored; scorecard | Draw, label, score | Read the trend |
| A new model | `kpi-eval` comparison | Run it | Decide the switch |

Decisions that stay with you: what a KPI means (whether table guidance
counts, total against paid memberships, adjusted variants), which companies
come next, and anything that changes accepted history.

## Changes needed

In build order. Sizes as in [kpi-pipeline.md](kpi-pipeline.md#build-order).

| # | Change | Size | Why first |
| --- | --- | --- | --- |
| 1 | `kpi_proposals` table, `kpi-review-decisions.csv`, migration of the 148 rows; `kpi-propose` writes proposals with their checks and verifier notes | M | Everything after it reads proposals and decisions |
| 2 | Acceptance tiers and the phase-3 checks (corroboration, series plausibility, disagreement) in `kpi_facts_normalized`, with unit tests | M | Most values then need no review, and none is accepted unseen against its series |
| 3 | `kpi-value-overrides.csv` and `kpi-rewrites.csv`, with the grounding check on `add` | S | Manual correction of any value |
| 4 | Incremental `kpi-propose --changed` and the proposal diff | M | A prompt change costs hours, not days |
| 5 | Review page with reasons; sampled audit | M | Review at volume |
| 6 | `kpi_draw` and the labelling brief in the repo; scorecard | S | Test refresh and trend |
| 7 | Gap-driven re-asks | S | Recall without review |
| 8 | Sector templates and the `sector` key; suggested mappings and definitions with agreement scores | L | Onboarding without hand-writing each company |
| 9 | Partitioning of `document_cells` and `kpi_prose_facts` by company; scheduled backups | M | Before a few hundred companies |
| 10 | GPU server as a `llama-server` endpoint, its speed measured on the golden set; scheduled ingest and extraction | M | Production |

`kpi-extracted-facts.csv` was retired on 2026-12-06, ahead of step 3 (see
Decided).

## Decided

- **One database.** The GPU server is compute for the Mac; proposals land in
  the connected Postgres, backed up on a schedule.
- **Decisions live in the database only** (decided 2026-12-06, replacing
  "decisions stay in git"). `kpi-extracted-facts.csv` was retired. The
  model's facts are `raw.kpi_prose_facts`, beside the XBRL facts, never
  edited; each decision is a row of `review.kpi_fact_decisions` keyed by
  the fact's `fact_key`, with who decided (a reader or `rule:kpi-accept`)
  and why a fact was rejected. Hand-entered and pattern figures are
  `kpi-manual-facts.csv` in git. Reported data issues, for every area, are
  `review.data_issues`. `make review-backup` dumps the `review` schema and
  the prose facts.
- **Total memberships and total net additions** (paid plus free trials, as
  Netflix printed them before 2011 and in some letters) are KPIs of their
  own, beside the paid ones.
- **Guidance is read both ways.** Companies print it differently: of the 21,
  11 have any outlook table in their releases, letters or commentary (NVIDIA
  in 78% of them, Broadcom 54%, S&P Global 34%, Netflix's forecast column
  29%, Walmart and Moody's 16%, five others 1 to 4%), and ten never do (AMD,
  Uber, Amazon and Tesla state it only in prose). Guidance in a table is a
  fact like any other, so the golden labels count it as required. The model
  stays the reader of guidance everywhere, including table rows that read as
  a sentence once flattened ("Free Cash Flow guidance $1.4 to $1.6
  billion"). Table mappings for guidance are added only where a company's
  outlook table is regular (NVIDIA, Broadcom, Netflix's forecast column), as
  a second reader that also corroborates the model's figure.
- **Single-source auto-accept at 99%.** A value that one document states and
  that passed every check is accepted without review while that tier's
  sampled precision is at least 99%: at most 3 wrong in the last 300 sampled
  values. Each week a seeded 5% of every tier's values, drawn across all
  companies and documents, is checked by Claude, and you check every value
  marked wrong and a few marked right. A fourth wrong value in 300 switches
  the tier off until its cause is fixed. Revisit the bar if the queue fills
  with proposals that are nearly all accepted.
