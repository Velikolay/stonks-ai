# Reading diagnostics 01-12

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
overriding. Its last section lists a diluted share count that
jumps between two quarters by a whole ratio (2 to 50) with no split in
`stock-splits.csv` near it: a split to add there, since Q4 EPS depends on
it. An IPO or a merger moves the count by an arbitrary ratio and is not
listed.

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
