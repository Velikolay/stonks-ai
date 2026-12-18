---
name: fix-statements
description: Fix the financial statement layer of the SEC filings pipeline (income statement, balance sheet, cash flow) through the override CSVs. It covers lines with two names, renamed concepts, false chains, missing subtotals, orphaned parents, flipped signs, quarters that don't sum to the 10-K, conflicting facts, and assets that don't equal liabilities plus equity. Use it for diagnostics 01 to 12, for writing rows in concept-normalization-overrides.csv, financial-facts-overrides.csv or financial-rewrites.csv, and whenever a statement line or total for a company "looks off", even if the user doesn't name a diagnostic.
---

# Fix statements

Statement problems for one company: labels, the line tree, signs, periods.
The goal is `yearly_financials` and `quarterly_financials` that are clean,
continuous and comparable. Every fix is an override row, never an edit to a
derived table. AGENTS.md describes the stages, the precedence rules and the
CSV formats (Override cookbook). Paths are relative to the repository root.

Hand off to `fix-segments` for anything on an axis (members, breakdowns,
charts), and to `debug-pipeline-code` when no override can express the fix.

## Procedure

1. **Diagnose**: `make diagnose COMPANY_IDS=<id> FILES=01,02,03,04,05,06,07,08,09,10,11,12`.
   Check the last line for FAILED sections.
2. **Work in file order, one class at a time.** `01` coverage first, since a
   missing filing fakes gaps everywhere. Then `02` raw labels, then
   `03`-`04` duplicates and gaps, `05`-`06` rollups and orphans, `07` signs,
   `08` quarters vs the 10-K, `09` conflicts, `10` unlinked series, `11`
   anomalies, and `12` the Balance Sheet last, because the earlier fixes
   change its tree. What each file's rows mean, and which rows are not
   defects: [references/reading-diagnostics.md](references/reading-diagnostics.md).
3. **Find the layer before choosing the fix.** Query the same concept in
   `financial_facts`, `financial_facts_overridden`, `concept_normalization`,
   `financial_facts_normalized` (look at `is_duplicate`) and
   `yearly_financials`/`quarterly_financials`. The first stage where the
   value is wrong or absent is the one to fix (`debug-pipeline-code` has the
   queries).
4. **Check the casebook**:
   [references/casebook.md](references/casebook.md). Most statement findings
   are a known pattern with a known override shape.
5. **Choose the cheapest fix that is true**, in this order:
   - `concept-normalization-overrides.csv`. It is declarative and can be
     global: one global row (`company_id = 0`) fixes every filer whose
     concept means the same thing.
   - `financial-facts-overrides.csv`, when the fact itself is wrong (wrong
     concept, sign, member), bounded by period or filing period.
   - `financial-rewrites.csv`, only when neither can express it.

   The Symptom to fix table in AGENTS.md maps symptoms to files and
   columns.
6. **Write the row with its evidence.** The `description` column says what
   you confirmed and where: the filing, period and amount. The casebook shows
   the phrasing in use ("False chain onto X. Filing label is Y on the
   2022-2024 10-Ks"). The next reader must be able to tell a confirmed merge
   from a guess.
7. **Apply and re-check**: `make overrides-check COMPANY_IDS=<id>`,
   `make overrides-load COMPANY_IDS=<id>`, `make refresh COMPANY_IDS=<id>`,
   then diagnose again. A company's rows go in its own folder,
   `migrations/data/companies/<ticker>/`, with an `id` from its own block
   (the next of its file). A global row goes in `migrations/data/global/`
   and loads with `COMPANY_IDS=0`; refresh and diagnose every company that
   reports the concept. A weight
   change is a chaining input, so re-read `10` and `03` for new chains.
   Refresh without `STAGES=`: the plain refresh rebuilds the company's KPI
   tables on the corrected lines too, and `17` (anchors, margins, EPS) is
   part of the re-check. A narrower refresh leaves the KPI tables on the
   old figures (AGENTS.md, "Statements first, then KPIs").

Two more references for the larger cases:

- Balance Sheet tree and scaffolds: [references/balance-sheet.md](references/balance-sheet.md).
- Unlinked-series candidates (`10`) and how to decide on them:
  [references/unlinked-series.md](references/unlinked-series.md).

## Stop condition (statements part)

`00` lists no open issue with `area` `statement` (how to work and close
one is in `review-company`); `01` shows no missing 10-K years or empty
filings; `04` shows no gaps inside
a real series; `06` shows no orphans; `08` shows no failing fiscal year;
`12`'s identities hold. No concept that appears in every filing still shows
its raw filing label, and each `10` candidate has been merged or dismissed.
Every remaining `05`, `07`, `09` and `11` row is explained as source data,
naming the filing. The full condition, including segments, is in
`review-company`.

## Keep this skill current

If a finding didn't match any casebook row, or the fix took a shape the
casebook doesn't show, invoke `update-pipeline-skills` before closing the
task.
