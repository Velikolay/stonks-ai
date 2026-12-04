# Statement casebook

Every statement symptom seen so far, its cause, and the fix or explanation,
with the company and filing it was found at. Find the matching row before
writing anything. Add a row when a fix taught something no row covers (see
`update-pipeline-skills`). The override CSVs' `description` column holds
hundreds more instances. To find precedent, grep it for a phrase from the
cause column, for example
`grep -i "false chain" migrations/data/concept-normalization-overrides.csv`.

Contents: [Labels and chains](#labels-and-chains) ·
[Tree and subtotals](#tree-and-subtotals) · [Signs](#signs) ·
[Explained, not fixed](#explained-not-fixed)

## Labels and chains

| What shows | Cause | Fix |
| --- | --- | --- |
| A concept carries an unrelated line's label (`03`: one label over two concepts in the same period; the line vanishes from its subtotal) | **False chain**: in some period its comparative value equalled another line's value by coincidence, and chaining merged them (Meta's `us-gaap:RestructuringCharges` labelled "Proceeds from issuance of long-term debt") | A company row in `concept-normalization-overrides.csv` giving the concept its own filing label. Description: "False chain onto X. Filing label is Y on the 2022-2024 10-Ks." This is the most common statement fix (58 rows) |
| A line ends in year N and a new concept starts in N+1 at a matching value (`10`, or `04` gaps) | The filer renamed the concept (Meta's `fb:NonmarketableEquitySecuritiesCarryingValue` → `meta:...` in 2022) | The same `normalized_label` on both. Description: "2022 successor of X; the 10-K gap vs Total Assets equals this line" |
| A subtotal misses by exactly one line's amount, and that line is listed as `is_duplicate` | Two concepts share one label in the same period, so dedup keeps only one (Mastercard's deferred tax asset and deferred tax liability both "Deferred income taxes", 2009-2019) | Distinct labels for the two concepts, company-specific when another filer uses the concept differently |
| A cash flow's beginning balance disappears beside the ending balance | One concept tagged for both, with the same label in every period, so dedup drops one (Uber, Netflix, Meta) | A fact override matched on the beginning-of-period `label`, rewriting onto a company concept such as `meta:CashCashEquivalentsRestrictedCashBeginningOfPeriod` (fact overrides 18, 25-34, 36-38), plus a concept row for it |
| Lines collide on a generic label ("Other", "Securitizations") | Two different lines print the same caption in different sections (SoFi) | Distinct `normalized_label`s, named after their section |
| A line printed twice in one statement (SoFi's FY2022 10-K repeats Total assets in its VIE block) | One key for the copies | Handled in code (`with_parents_on_kept_twins`); no override needed |

## Tree and subtotals

| What shows | Cause | Fix |
| --- | --- | --- |
| `12` fails: assets hang directly under Total Assets, so there is no Current/Non-current subtotal | Valid XBRL; the filer parents every line to the total | Company scaffold rows (Assets, AssetsCurrent, AssetsNoncurrent and their abstracts) and parent rows for each line; see [balance-sheet.md](balance-sheet.md). Mastercard (12), Meta (9), Costco (17) |
| A proprietary concept cannot point at a global parent | Foreign keys need the parent stored under the same `company_id` | A company scaffold copied from the global row with every field, blanks included |
| `12` keeps listing a bank's current/non-current identity | An unclassified bank balance sheet has no such split (SoFi) | Lines go directly under Total Assets with a company row each ("Unclassified bank balance sheet; directly under Total Assets"). The remaining `12` row is explained as the filer's format |
| A non-current line drops out because it shares the current line's label | Label collision across sections (Mastercard's non-current prepaid expenses, 2009-2011) | Its own label, parented to Non-current Assets |

## Signs

| What shows | Cause | Fix |
| --- | --- | --- |
| A reconciling item flips sign from one 10-K on (`07`) | The filer changed the tag's sign convention (AMD from FY2022, S&P Global from FY2024, SoFi from FY2025) | `to_weight` -1 in `financial-facts-overrides.csv` bounded by filing period, plus a company concept row with `weight` 1 when the global row leaves weight blank (AMD: fact override 134). First check that no other fact of the concept has raw weight -1 |
| A sign flips for one form type only | 10-K and 10-Q tagged differently | A fact override with `form_type` set |
| A concept's weight is wrong on one statement only | edgartools took the weight from the first statement presenting it | Handled in the parser (`statement.with_own_weights`, SoFi's provision for credit losses) |

## Explained, not fixed

Rows that stay listed after the fixes, with why. Name the filing when you
add one.

| Diagnostic row | Why it stays |
| --- | --- |
| `03` pair over periods that do not overlap | A rename the label override already merged |
| `03` `is_duplicate` beside a 10-K/A | Dedup keeping the amendment |
| `12` current/non-current rows for SoFi | Unclassified bank balance sheet |
