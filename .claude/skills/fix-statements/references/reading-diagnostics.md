# Reading diagnostics 01-12 and 18

What each statement diagnostic's rows mean and when they are a defect. The catalog of all files is in AGENTS.md, Diagnostics.

Start with `01` and `02`, scoped to the company. Coverage gaps and concepts
whose presentation label is still raw cause most of what the later files report,
and fixing them removes those findings for free.

`02` lists concepts grouping and chaining never selected. Its `sample_label` is
`MIN(label)`, which is alphabetical, so read the latest filing label before
writing an override. Call the concept unmapped only when no override matches it
and `yearly_financials` or `quarterly_financials` still shows the raw label. A
statement-of-equity or comprehensive-income concept that uses several labels in
one filing (beginning balance, ending balance, adoption adjustments) has
grouping disabled on purpose. Do not force it onto one label.

`04`'s last two sections list a fiscal period whose rows carry two period
ends, and a period end whose rows sit in two fiscal periods. A column a
filing prints for another period is placed in the period that date's own
filing declared (`on_own_fiscal_period`, `FiscalCalendar.filed_period_of`),
so a row here means a filing's fiscal period is wrong, or the date was
closed by no filing of the company and kept its filing's period shifted by
whole years: read the cover corrections in the ingest log and the filings
in `01` before anything else. A 52/53-week filer whose two dates are the
same period end a few days apart is the one explained case; no current
company has it.

`09` deserves attention because nothing else surfaces it: when filings disagree
on one slot, dedup keeps the latest filing and the earlier value stays on a
duplicate row. A slot whose latest filing still reports two values is dropped
entirely. If a
line item is missing and appears nowhere else, check here.

`07`'s last section lists quarters shown with the other sign from the one
filed: a year that moved onto next year's reprints where one of the two
filings tagged the line with the wrong sign. Both bases add up to the year,
so that proves nothing. Check a working-capital line against the quarter's
change on the balance sheet (NVIDIA's FY2014 receivables: the shown
quarters match it, the filed ones are reversed), and any other line against
its sign in other years and the size of its Q4 as filed (Netflix's 2011
content additions: negative in the 10-Qs only, a filed Q4 of 3,665 million
against a year of 2,321). Two concepts with opposite conventions on one
label (Tesla's `DecreaseInRestrictedCash` beside
`IncreaseDecreaseInRestrictedCash`, Visa's `InterestIncomeExpenseNet` beside
`InterestExpense`) are the usual cause; the fix for those is a weight, see
`07`'s weights query.

`11` catches years that pass `08` but still look wrong: a Q4 whose sign flips
against Q1–Q3, a Q4 that is more than 3× any earlier quarter, the same Q4
pattern repeating across years, a yearly value more than 5× the series median,
or a rare negative (or positive) in an otherwise one-sided series. Prefer the
repeating-Q4 query when triageing — one-off seasonality is common; a repeat is
usually a systematic YTD or calculated-Q4 bug. Confirm in the filing before
overriding. Its last section lists stock splits whose sources disagree
(`derived.stock_splits`, see Stock splits in AGENTS.md). Each row names
its conflict:

- *documents show it, the filings do not*: the releases or a sentence show
  a split after the first XBRL filing. Open `evidence_url`. A real split the
  filings missed (EPS under a concept they do not read, rounding too coarse)
  needs a `pin` row in `stock-split-overrides.csv`, since Q4 EPS reads the
  filings' splits only; a release row read on two bases needs a `delete`
  row whose quote says so.
- *the filings show one figure in one period*: open the filing. A split
  shown once (EPS under a concept the reprints do not read, share counts
  rounded too coarsely) needs a pin; a restatement that lands on a ratio is
  left alone. `is_applied` says whether documents confirmed it for the KPI
  charts; the statements never apply it without a pin.
- *announced, not yet in effect*: leave it; the next filing confirms it.
- *override outside the evidence* or *no source shows it*: the pin's date
  or ratio is wrong, or the split is in a filing the parser left out.
- *override deletes no split*: the delete's date or ratio matches nothing.

After editing the company's `stock-split-overrides.csv`,
`make overrides-load COMPANY_IDS=<id>` and a full
`make refresh COMPANY_IDS=<id>`: `filing_splits` runs with the statements,
so `STAGES=splits` alone leaves Q4 EPS on the old splits.

A share count that only jumps (an IPO, a merger) is not reprinted and is
not listed.

A quarter that differs from the figure the company's release printed is not
a defect by itself: both tables keep each figure as filed and as a later
filing reprinted it (`original_value`, `restated_value`), and a quarter
shows the restated one where its year moved onto next year's 10-Qs. Compare
the two columns before fixing anything. A Q4 that is wrong on both bases is
usually a 10-K on another basis than its 10-Qs whose year did not move;
[docs/restatements.md](../../../../docs/restatements.md) lists which years
move and why the rest stay as filed.

`12` is the Balance Sheet shape check. `05` only verifies each parent against its
*direct* children, so a synthetic Non-current Assets bucket that never attaches
to Total Assets can look fine in `05` while the BS is still wrong. `12` asserts
the accounting identities below and that the Current / Non-current section
abstracts exist.

`18` lists override rows that match nothing; the dimension rows are read in
fix-segments. Each row is a fix that never applied, so the figures it was
written for are still wrong:

- A concept row whose concept no fact of the company reports: first check
  `company-ids.csv`. A block of rows under the wrong id names the other
  filer's concepts (`amzn:` concepts under Microsoft's id), and belongs to
  that company. Otherwise read the concept as the filings tag it
  (`make xbrl-facts`): a typo, or a concept the filer never used on that
  statement. A global row (company 0) is listed when no company reports it,
  which is harmless and only noise.
- A fact override no fact took: its match columns name no stored fact
  within its bounds (the axis `srt:` against `us-gaap:`, a member given as
  its label, a `form_type` or period bound that excludes every fact), or a
  more specific row wins every fact it matches. Query `raw.financial_facts`
  for the company and concept, and compare each match column.
- A rewrite whose row is not on its layer: the line, member or
  `period_end` is spelled otherwise there (rewrites key on the normalized
  label and axis), or a refresh renamed the line since. A delete is checked
  only by its line and period, since it leaves no row.

Moving or deleting a row changes figures: do it as any other override fix,
refresh, and re-diagnose every company the row could touch. A row kept on
purpose (a filer that stopped reporting a concept) stays, and the report
says why.
