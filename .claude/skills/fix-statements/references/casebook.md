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
[Per-share lines](#per-share-lines) · [Explained, not fixed](#explained-not-fixed)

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

## Per-share lines

Find EPS gaps with a grid of fiscal years against the quarters of the
undimensioned "Diluted EPS" line; a company's first XBRL year and the year
whose 10-K is not out yet are expected gaps.

| What shows | Cause | Fix |
| --- | --- | --- |
| A Q4 EPS far off its neighbours or of the wrong sign (`11`) in a year with a stock split | The statements miss the split: Q4 puts each quarter on the 10-K's count from `derived.filing_splits` (`rules/splits.py`), which only the filings' reprints and the overrides fill. Alphabet's April 2014 Class C dividend was missing from the hand-kept CSV until the reprints found it | Check `filing_splits` for the company; where the filings show the split once or not at all, `11` lists the documents' evidence, and a `pin` row in `stock-split-overrides.csv` gives it to the statements |
| EPS on several lines (`03`), quarters scattered between them | A loss-making filer tags one "basic and diluted" figure under another concept (Tesla's `EarningsPerShareBasicAndDiluted` 2014-2017, `IncomeLossFromContinuingOperationsPerBasicAndDilutedShare` 2011-2013) | Company rows labelling those concepts "Diluted EPS", and the share-count extensions "Diluted (in shares)" |
| A share-class filer's undimensioned share count is far above the count its EPS divides by, and Q4 EPS stays on subtraction | edgartools summed a share count printed only by class; where the classes' EPS differ the sum is dropped (`without_summed_share_counts`), leaving the line empty, and label inference, which skips clones, loses the line's label | Clone the class the company EPS uses onto the line (Visa's Class A: fact overrides 201-202) and give the concept a company label row, or the clones fall back to each filing's raw label and the series splits |
| Undimensioned EPS missing for a year, its members present | `without_summed_per_share` dropped it as a sum of share classes. Only share-class axes count; Moody's 2018 adjustment columns once dropped its EPS | If the members are share classes the line has no total. Where the filer headlines one class, a company `clone` row in `financial-facts-overrides.csv` copies it onto the line with `__EMPTY__` targets: Visa's Class A (197-198), Alphabet's from Q2 2015 through 2017 (199-200, bounded by period because its other years tag the line) |
| A Q4 EPS off by more than rounding in a year the share count moved (an offering, an acquisition paid in stock) | Q4 subtracts Q1-Q3 because no 10-Q tagged the nine months; each quarter divides by its own count | Check the third-quarter 10-Q's XBRL for a nine-month EPS (`make xbrl-facts`); if it is there and not in `financial_facts`, the parser dropped it (`debug-pipeline-code`) |
| A Q4 EPS before fiscal 2021 still `calculated`, though the 10-K printed quarterly data | The 10-K's own tagged Q4 (`quarterly/tagged.py`) comes from its EDGAR company facts, which only `make documents-ingest SOURCES=xbrl` stores; or the 10-K tagged EPS by class only (Visa) | Ingest the company's `xbrl` documents and refresh; check the cells with `row_label` the EPS concept, `period_months` 3 and the year's end in that 10-K's document |
| A Q4 EPS a cent off the printed figure, or off where a share-based Q4 was expected | Q4 is the subtraction unless net income over Q4's backed-out share count lands within 2 cents or 3% of it (`quarterly/eps.py`). It stays the subtraction when a line is missing (net income, or a basic or diluted count for any quarter or the year), a profit Q4 falls in a loss year, Q4's count lands outside 0.75-1.33 of the year's, or convertibles move the year's diluted count (AMD's 2020, Broadcom's FY2014-2015, NVIDIA's FY2017) | Check the share-count lines of that year in `quarterly_financials`; a count in thousands among counts in shares is put right only where its quarter's EPS is tagged. A cent either way is rounding of the printed inputs |
| One quarter's EPS has the wrong sign while net income has the right one, and the next Q4 is far off (`07`, `11`) | The filer tagged that 10-Q's undimensioned EPS with the sign flipped, its class members right: Meta's Q3 2012 10-Q tags +0.02 for the quarter's loss of 0.02 and -0.11 for Q3 2011's 0.11, so Q4 2011 came out at 0.88 | Check the filing's company facts (`document_cells` of its `xbrl` document) against its class members and the next year's reprint. Then `to_weight` -1 on the undimensioned facts, bounded to that filing's period, plus a company concept row with `weight` 1 (fact overrides 203-204) |
| A Q4 EPS 10% or more off in a year mixing profit and loss, or of an IPO | A loss quarter's diluted EPS uses basic shares, and an IPO multiplies the count, so the 10-K less nine months misses the quarter (Tesla Q4 2018: 0.84 against 0.78; Uber Q4 2019: -0.02 against -0.64) | A `delete` row in `financial-rewrites.csv`; the KPI page shows the printed figure |

## Explained, not fixed

Rows that stay listed after the fixes, with why. Name the filing when you
add one.

| Diagnostic row | Why it stays |
| --- | --- |
| `03` pair over periods that do not overlap | A rename the label override already merged |
| `03` `is_duplicate` beside a 10-K/A | Dedup keeping the amendment |
| `12` current/non-current rows for SoFi | Unclassified bank balance sheet |
| `11` Q4 EPS sign disagreeing with Q1-Q3 | A real fourth-quarter loss: Microsoft FY2015 (-0.40, Nokia write-down), Alphabet 2017 (-4.35, tax reform), S&P Global 2014 (-3.11), Walmart FY2021 (-0.74), Moody's 2016 (-2.25) |
| `11` yearly share counts spiking | Share counts are as filed, so a stock split multiplies them (Tesla: 100 million before 2020, 3.5 billion after) |
| Diluted EPS missing for S&P Global's 2012 second and third quarters | Its 10-Qs tag only EPS from continuing operations, beside discontinued operations |
