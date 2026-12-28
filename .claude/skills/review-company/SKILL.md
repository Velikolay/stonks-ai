---
name: review-company
description: Find and fix everything wrong with a company's financial data in this SEC filings pipeline (statements, segment charts, KPIs, daily prices, analyst estimates, ratios), and decide when it is clean. Use it whenever a user reports a number, quarter, chart, KPI or ratio that looks wrong ("Alphabet's Q4 2018 cloud revenue is off", "the NVDA segment chart has a gap", "Netflix's churn is missing for 2015", "TSMC's P/E looks too high"), asks to check, review, audit or clean up one company or all of them, or after an override or code change that needs re-checking. It runs the diagnostics, sends each finding to the specialist skill that fixes it (fix-statements, fix-segments, fix-kpis, debug-pipeline-code) and holds the stop condition. Use it even when the question names one period only.
---

# Review a company

This is the entry point for "something looks wrong" and "is this company
clean". It finds every problem, sends each class of problem to the
specialist skill that knows how to fix it, and decides when the company is
done. AGENTS.md describes the pipeline rules this skill assumes. Paths are
relative to the repository root.

## Why review the whole company, not just one fix

A user asking about one broken quarter means the check was not run. A fix
to one quarter often leaves its neighbour broken (Alphabet's Q4 2018 and
Q2 2019 had two different causes), and an override written for one company
can move another company's rows. So before answering about any period, run
the full diagnosis for that company. After every fix, re-check every company
the fix could touch.

## 1. Set up

- **Company id**: look it up in `migrations/data/company-ids.csv`. Override
  rows key on it, and a row under the wrong id matches nothing and fails
  silently.
- **Fresh state**: if `git status migrations/data` shows edited CSVs, run
  `make overrides-check COMPANY_IDS=<id>`, then
  `make overrides-load COMPANY_IDS=<id>` and `make refresh COMPANY_IDS=<id>`
  (`COMPANY_IDS=0` for edits under `global/`, then refresh every company).
  A company's rows are in `migrations/data/companies/<ticker>/`, one file
  per table; edit only the companies the task is about, since another run
  may be working in another company's folder. A database that wasn't refreshed shows
  stale results, which looks like the override failed. `overrides-check`
  lists the rows each table would gain and lose; if it says a table changed
  since the last load, someone edited it through the admin API, and the
  load would erase that edit: ask the user, then export it
  (`GET /admin/*/export?company_id=<id>`) into that company's file, or load
  with `FORCE=1` if they say
  it can go.
- **API**: chart-audit needs it. Check with
  `curl -s -o /dev/null -w '%{http_code}' localhost:8000/` (200 when it is
  up). If it is
  down, ask before starting it with `make run`, since the user may run their
  own server on that port.

## 2. Diagnose everything, once

```bash
make diagnose COMPANY_IDS=<id>                 # every section, only those with rows
make chart-audit TICKERS=<T> OUT=runs/audit-<T>.jsonl
```

Read the last line of `make diagnose` before reading any section. A section
printed as FAILED is a broken query, not a clean result. Keep the audit file:
after each fix, pass it as `BASE=` to see what moved.

## 3. Triage

Send each finding to one specialist, and read that specialist's skill before
fixing anything:

| Finding | Specialist |
| --- | --- |
| `00`: an open issue a reader reported, by its `area` (below) | `fix-statements` for `statement`, `fix-segments` for `segment`, `fix-kpis` for `kpi` |
| `01`–`12`: coverage, unmapped concepts, duplicates, gaps, rollups, orphans, signs, quarters vs 10-K, conflicts, unlinked series, anomalies, Balance Sheet | `fix-statements` |
| `13`–`16`, and chart-audit's axes that do not add up and its breaks | `fix-segments` |
| `17`, KPI tables and mappings; `19`, KPI completeness (series that start late or stop early, segments, years and guidance a KPI lacks, prints nothing reads) | `fix-kpis` |
| `18`: override rows that match nothing | `fix-statements` for concept rows, fact overrides and rewrites; `fix-segments` for dimension rows |
| Proposed KPI rows to review (`raw.kpi_prose_facts` with no decision) | `review-kpi-proposals` |
| Extraction precision or recall, `make kpi-eval` | `improve-kpi-extraction` |
| A raw fact that is right but normalized wrong in a way no override can express; a fact in the filing's XBRL that is missing from `financial_facts`; one override that behaves differently for two companies | `debug-pipeline-code` |
| `20`: daily prices (no priced listing, a series failed or refused, a listing behind its exchange, days it lacks, a close moving more than 40%, a split the provider and the filings disagree on, prices in a shell period) | No specialist: each row's shape and fix is in `onboard-company` phase 1 step 6; how to read the rows is docs/market-data.md section 12; `failed` and `conflict` in AGENTS.md, Daily prices |
| `22`: analyst estimates (a listing with no series or a failed one, provider dates no period takes, a missing quarter or year ahead, a jump with no release, actuals that follow neither EPS series, manual estimates off their anchor, listings due a reading, a last bar with no forward P/E or PEG to divide by) | `source-consensus-estimates` for the due listings, the manual rows and a missing growth rate; the rest is read as docs/estimates.md, sections 9, 10, 12 and 13, say (the trading days with a forward base are a count, not a defect) |
| `21`: ratio inputs and ratios (an input in no period or with a hole, below zero, quarters off their year, the debt and share-count checks, release dates, ratios out of range or off their KPI), and `18`'s `ratio-input-sources.csv` rows; a ratio someone says looks wrong | No specialist: [references/reading-ratios.md](references/reading-ratios.md) says, section by section, whether the fix is a statement (`fix-statements`), a KPI (`fix-kpis`), the company's `ratio-input-sources.csv`, a price (`20`, the company's `price-listings.csv` or `price-splits.csv`) or the catalog's formula (`debug-pipeline-code`) |

Work in this order: statements, then segments, then KPIs. Coverage gaps and
raw labels cause most of what the later sections report, and fixing them
clears those rows for free. KPI anchors are checked against the statements,
so they come after the statements. Prices read only the ticker and the
filings' fiscal calendar, so `20` can be settled at any point, and so can
`22` but its quarters whose actual follows neither EPS series, which read
the KPIs. The ratios read the statements, the KPIs, the splits and the
prices, so `21` comes last: most of its rows are a figure upstream, and a
fix there clears them.

**Work one class of problem at a time.** Inside genuinely unmapped concepts,
fix the most frequent one, refresh, and re-diagnose. A single concept
override often closes dozens of downstream gaps, and fixing several classes
at once makes it impossible to tell which override did what.

When several companies are involved, diagnose them in parallel (it is
read-only, and one subagent per company works well) but fix them one at a
time. The override CSVs are shared files, and one company's override can
move another company's rows.

## 4. After each fix

1. `make overrides-check COMPANY_IDS=<ids>`, then
   `make overrides-load COMPANY_IDS=<ids>`, then
   `make refresh COMPANY_IDS=<ids>`, without `STAGES=`, so the KPI tables
   are rebuilt on the fixed statements, and the ratios after them. An edit
   to `ratio-input-sources.csv` alone needs only `STAGES=ratios`. A fix
   that changed a segment axis,
   a member or a member's name also changes what `kpi-propose` shows the
   model: ask the user whether to re-propose those companies.
2. Re-run `make diagnose COMPANY_IDS=<ids>` and chart-audit with `BASE=`,
   and fix anything that got worse.
3. Which companies to re-check:
   - a company-specific row: that company;
   - a global row (`company_id = 0`): every company that reports the concept
     or member (query `financial_facts`);
   - a code change: every company, with `make refresh-snapshot` and
     `make refresh-compare` (see `debug-pipeline-code`).

Reported issues (`review.data_issues`, listed by `00`) share one format
for every area:

| Columns | Say |
| --- | --- |
| `area`, `statement`, `metric`, `axis`, `member`, `kind` | What it is about: a line (`statement` and its normalized label in `metric`), a KPI (its key in `metric`; `kind` result or guidance), a split (`axis`, `member`) |
| `granularity`, `fiscal_year`, `fiscal_quarter`, `period_end` | The period; overrides and rewrites are keyed on `period_end` |
| `value_reported`, `value_now`, `expected_value` | What the reporter saw, what the tables hold today (`00` joins it), and the right figure when known. When `value_now` differs from what was reported, a fix may already have landed: check before fixing |
| `source_kind`, `source_quote`, `source_ref`, `source_url` | Where the value was read and the text shown with it: `xbrl` (look up the fact by accession and concept), `table` (the cell by URL and row), `prose` (the fact by `fact_key`), `calculated` (the derivation) |
| `issue_type`, `note`, `detected_by` | `bad_value`, `gap`, `missing` (the note names it), `redundant` (removing it is the user's decision) or `other`; who found it |

Reproduce the issue, fix it in its specialist's way, and once the fix is
refreshed close it through the API (`POST
/admin/issues/<id>/status?ticker=<T>` with `{"status": "resolved",
"cause": ..., "resolution": "<what fixed it>", "fix_ref": "<override row or
commit>"}`), or `dismissed` with `cause` `not_a_defect` and why, and tell
the user which. `cause` is the layer at fault (`source`, `parser`,
`mapping`, `override`, `model`, `derivation`, `display`); counted, causes
say which skill or casebook needs a new entry. Report a defect you find and
leave for later the same way (`POST /admin/issues/?ticker=<T>`,
`detected_by` `agent` or the diagnostic, as `diagnose:16`).

## 5. Stop condition

**Stop when**, for the company under work, `00` lists no open issue,
coverage shows no missing 10-K
years or empty filings (a Part III 10-K/A aside), period gaps inside a real
series are gone, `04` lists no fiscal period holding rows of two period
ends and no period end placed in two fiscal periods (a 52/53-week filer's
one period end printed a few days apart aside), orphaned
parents are gone, no fiscal year fails the four-quarters-sum-to-the-10-K
check, Balance Sheet identities hold, dimension axis splits are gone, `14`
lists no member the chart draws with a remainder, the first three queries of
`15` list nothing for the company but explained rows, and neither `16`, nor
the breaks, nor the axes that do not add up that `make chart-audit` prints
list a period you have not explained, its KPI page lists no page bug for
the company (a cut wider than the palette is a finding to report), and `18` lists no override row of the
company you have not explained, and `20` lists nothing for the company
but explained rows (docs/market-data.md section 12 holds the ones known: a
real move over 40%, a split the provider lists with a documented reason, a
de-SPAC's SPAC bars), and `22` lists nothing for the company but
explained rows: a listing due that `source-consensus-estimates`'
sources.md says no free page covers, an actual on neither basis that
docs/estimates.md section 10 explains, a jump at a release, a last bar
with no forward base where the provider serves one fiscal year or the
newest consensus takes effect after the last bar stored, and `21`
lists nothing for the company but rows docs/ratios.md section 4, 6 or 10
explains (reading-ratios.md says which kinds are not defects). Explain each remaining rollup,
sign-flip, conflicting-fact, value-anomaly, and remainder row as a
source-data artifact. Segments get their own pass once the rest holds (the
`fix-segments` skill). For KPIs, the `fix-kpis` skill has its own stop
condition, which includes its completeness pass (`19`): a KPI page with
no wrong value can still be missing half its quarters.

The stop condition is re-checked after every fix, for every company the fix
could touch, not only the period that prompted it. A user asking about one
broken quarter means the check was not run: before answering, run `16` and
the chart-audit breaks for that company and fix or explain everything they
list, so the next broken period is found by the diagnostics and not by the
user.

The same goes for every company, not only the one asked about: a review is
done when the stop condition holds for all of them (section 6).

Duplicate and disjoint rows are not themselves a reason to keep going:

- An `is_duplicate` row whose twin is an amendment (a 10-K beside its 10-K/A,
  same concept and period) is the dedup step keeping one filing. Leave it.
- Two concepts that share a `normalized_label` over periods that do not
  overlap are a rename the label override already merged. `03` keeps listing
  that pair.
- Act when two concepts share a label in the same period, so dedup drops a
  value, or when one concept still carries two labels.

A concept with no `concept_normalization` row is acceptable when the
presentation label is already canonical. One whose presentation label is
still the raw filing label, and which appears in every filing, is not.
Unlinked-series candidates need not be empty, but each one must have been
either merged with an override or dismissed as a coincidence.

## 6. Every company

A review ends with every company, not only the ones someone asked about.
Each of these lists was built because a reader once found a problem before
a diagnostic did:

```bash
make chart-audit OUT=runs/audit.jsonl     # all companies; statement charts, then the KPI page's cuts
make diagnose COMPANY_IDS=<id> FILES=14,15,16
```

1. **Axes that do not add up** (the audit's last list): every key line and
   charted axis with members in a period that does not draw exactly, with
   the runs of periods and their status. Every row is a finding. Start with
   `0/n` rows: an axis that never adds up almost always has one cause.
2. **Breaks**: one period that looks off beside its neighbours (see the
   `fix-segments` casebook, "One period that looks wrong").
3. **`14`, `15` and `16`** for each company the lists name. They show the
   cause.

Diagnose broadly, then group the findings by cause before fixing. One global
override often closes rows at several companies.

## 7. Report

For each finding, say whether it was **fixed** (the CSV and row id, or the
commit) or **explained** (the filing's accession or URL, the period, and why
it is source data). An explanation that a filing "does not tag it" must come
from the filing's XBRL, not from `financial_facts`, which only holds what
the parser keeps:

```bash
make xbrl-facts ACCESSION=0001193125-24-099840 DIMENSION=nanometer
make xbrl-facts ACCESSION=0000002488-23-000076 CONCEPT=Revenue DIMENSION=Geograph
```

TSMC's 20-Fs tag revenue by node from FY2019, which the stored facts only
showed from FY2025; AMD's 10-Qs tag no geography at all, so its quarterly
geography stays empty. A claim from a subagent's report gets checked the
same way before it becomes an explanation.

Do not report a company's charts as fixed until `16` and the chart-audit
breaks for it are clear or explained.

## Keep this skill current

If the review met a finding that no specialist's procedure or casebook
predicted, a triage route above was wrong, or a step wasted time, invoke
`update-pipeline-skills` before closing the task. The next review then
starts from what this one learned.
