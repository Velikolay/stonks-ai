# Reading diagnostic 21 and 18's ratio rows

What each section of `21_ratios.sql` lists, where its fix lives, and which
rows are not defects. The design is [docs/ratios.md](../../../../docs/ratios.md);
the rows already read are in its section 4 (each input's coverage, and the
companies it does not apply to or reaches only in part), section 6 (fixed in
the upstream fixes, explained, and left as they are) and section 10 (each
check, measured when it was built). A row none of the three names is a
finding.

## Where a ratio is wrong

The ratios group computes nothing a filing, a document or the price
provider did not print: an input is one line, concept or KPI chosen by
`ratio-input-sources.csv`, or a market input from the stored prices, and a
ratio is an expression of the catalog over the inputs. So a wrong ratio has
one of five causes, and its fix lives in one of five places:

| Cause | Fix |
| --- | --- |
| The statement figure is wrong (a sign, a quarter, a restated year) | `fix-statements`, in the statement overrides; the ratios follow on the next plain refresh |
| The KPI figure is wrong or missing (a scale, a placement, a gap) | `fix-kpis` |
| The right figure exists and the input reads another one, or none | the company's `ratio-input-sources.csv` (below) |
| A market input is wrong (the close, a split, the shares one traded unit stands for, an exchange rate) | the prices: `20`, the company's `price-listings.csv` (`ordinary_per_unit`) or `price-splits.csv` (The market inputs, below) |
| The inputs are right and the ratio is not | the catalog's expression ([catalog.py](../../../../filings/ratios/catalog.py), [formulas.py](../../../../filings/ratios/formulas.py)): a code change, proven by snapshots of every company (`debug-pipeline-code`) |

Never change ratio code, or a global row, to make a company's row pass.

Find the layer from the input row, which names its source:

```sql
SELECT granularity, fiscal_year, fiscal_quarter, value, original_value,
       source, alternative, original_alternative, approximate,
       left(source_quote, 160) AS quote
FROM derived.ratio_inputs
WHERE company_id = 13 AND input = 'interest_expense'
ORDER BY fiscal_year, granularity, fiscal_quarter;
```

`source_quote` names the concept and filing, or the KPI's document, and the
arithmetic of a derived quarter or a trailing twelve months. Compare it with
the statement tables (`derived.quarterly_financials`) or the KPI tables
(`derived.quarterly_kpis`) for the same period: wrong there too means
upstream; right there means the input row. `alternative` is the row number
of the CSV's alternatives the period took; read them with
`grep '^13,interest_expense,' migrations/data/companies/spgi/ratio-input-sources.csv`,
and the global ones in `migrations/data/global/` when the company has none
for that input.

## Changing an input row

- The company's rows are in `migrations/data/companies/<ticker>/ratio-input-sources.csv`,
  with the header of the global file. A company's rows for an input replace
  every global row for it, so restate the global alternatives it still needs
  beside the new one.
- The shapes, all in AGENTS.md (Ratio inputs): a concept the global lists
  lack (`statement`); a KPI (`kpi`, `tagged` for a note's figure); a sum of
  a KPI's members (`members`); a `none` row whose `note` says why the input
  does not apply, bounded by `from_year` and `to_year` where it applies only
  some years; a required row of weight 0 as a condition; `agrees_with` to
  check a note's part against a reference; `divide`.
- Read by concept, not label: a label reaches a few companies.
- Load and check one company:

  ```bash
  make overrides-check COMPANY_IDS=<id> TABLES=ratio_input_sources
  make overrides-load COMPANY_IDS=<id> TABLES=ratio_input_sources
  make refresh COMPANY_IDS=<id> STAGES=ratios
  make diagnose COMPANY_IDS=<id> FILES=18,21
  ```

  A global row (`COMPANY_IDS=0`) changes every company: refresh them all
  with `STAGES=ratios` and compare `make refresh-snapshot` before and after.

## The inputs

**Inputs a company resolves in no period.** The lists name no concept the
company prints, or it prints none. Search its statement lines and the
`xbrl` documents' tags for the figure; a concept or KPI found is a row, a
figure the company does not report (an unclassified balance sheet, no
inventory) is a `none` row with its note, and the section drops it. A
balance the face folds into a wider line is read from the notes' tag, a
KPI of category `input` (gaps 12 and 13: Amazon's intangibles, Netflix's
receivables, Moody's payables). Where no note tags it either, search the
company's `xbrl` documents for the concept family (`row_label ilike
'%Intangible%'`) before writing the `none` row: a tag that holds something
else is no source (Netflix's `FiniteLivedIntangibleAssetsNet` is its
content), and one part alone is no total, unless the owner takes it as a
stand-in, an alternative marked `approximate` (Walmart's indefinite-lived
intangibles, decision 14 of docs/ratios.md). A balance the company holds
none of, whose filings never name it, is 0 by a weight-0 condition row,
not `none` (Netflix's goodwill), so the ratios over it still have a
value.

**Periods inside an input series that the input lacks.** A quarter or year
the company's other inputs have. Look at the same period upstream first:
a statement quarter missing is `04` or `08`, a KPI quarter `17` or `19`.
Otherwise the input row: an alternative bounded by years that leaves a
hole, a `tagged` row read only where the statement it names is held, or a
sum refused for a part the year ends around it give (Amazon's and Costco's
total debt in the 10-Qs that fold their finance leases: explained). A
dividend or buyback quarter in a year with the figure is a quarter the line
opens after (Costco's first quarters, its first payment in the second). A
balance read from a 10-K's note in a year whose 10-Qs tag it in no quarter
is not listed for those quarters; a year a note tags none of is, and is
explained once the company's `xbrl` documents show no tag that year
(Apple's intangibles in fiscal 2018-2024, Costco's goodwill in fiscal
2014-2018). So is a year whose end only a later filing reprints: its
quarters are listed, since no filing of the year tagged the balance
(Costco's fiscal 2025 goodwill, from its fiscal 2026 10-K). A `tagged` figure equal to another line the statement prints
in that period is refused as a second tag, which now and then is a
coincidence (Walmart's fiscal 2012 stock-based compensation and capital
lease payments, both 355 million): explained, since the rule is what
keeps NVIDIA's short-term debt from counting twice.

**Inputs below zero that are amounts, balances or counts.** A sign. A
statement figure filed with the other sign is `fix-statements` (`07`); a
net line read as an expense is the input row (Visa's fiscal 2012 prints net
interest income where expense is tagged in other years: explained, interest
coverage has no value there). A figure the filing prints below zero stays
(Mastercard's third quarter of 2013, -3 million of interest expense).

**Four quarters that miss their year.** The quarters and the year come from
different places or bases. Read `year_alternative` and the quarters' quote:
a year that is a restating 10-K's reprint beside quarters as first printed
(Apple's fiscal 2008, restated by the fiscal 2009 10-K/A), quarters from
releases beside a 20-F's year, or two alternatives that read two
definitions (gap 14, Costco's gross profit before its decision). A
statement flow that misses its 10-K is `08` first; a KPI flow is `17`'s
"Flow KPIs whose four quarters do not sum to the year".

**Inputs in more than one currency.** A 20-F filer's KPI quarters beside
statements in another unit, or a statement unit read wrong. Fix the KPI's
unit or the alternative. The market inputs never land here: a period no
exchange rate converts has none.

## Debt

Total debt is three blocks read once each: long-term debt with its current
portion, short-term borrowings, finance leases (AGENTS.md, Ratio inputs;
plan section 6, gap 5). The checks catch a block missing or counted twice.

- **Long-term debt off its maturity table**, at year ends. Under the table:
  a discount the mappings do not read (Microsoft's fiscal 2020-2026, its debt
  exchanges) or a current portion the balance sheet prints as short-term
  debt, where total debt is right (AMD's 2021, 2023, 2025). Over it by a
  lease part: a debt line that holds the leases, so they count twice; the
  next section says so.
- **Leases inside long-term debt that total debt adds again** and **Total
  debt against the debt and lease total the notes tag**: never right. Read
  the amounts the filing tags, not the concept's name (a concept named for
  debt and leases can hold the notes alone): a company row that reads the
  filer's own total with a weight-0 condition in `total_debt` (Alphabet), or
  one that subtracts the lease part (Broadcom's fiscal 2025). Both are empty
  today.
- **Debt that moved unlike the debt issued less repaid.** Debt that came
  without cash: an acquisition's notes (AMD's 2022 Xilinx, S&P Global's 2022
  IHS Markit, Tesla's 2016 SolarCity, Broadcom's 2016 and 2024), conversions
  (Uber's 2019), leases moving in or out of a debt line (Alphabet's fourth
  quarter of 2024). Name the deal or the filing and it is explained; a part
  that dropped out of the sum is a fix.
- **Debt fair value far from its carrying amount.** A fair value of all the
  notes beside a carrying amount without the current part (Alphabet's
  2013-2016), convertible notes trading far from it (Tesla's 2013-2014), or a
  tag at the wrong scale (Visa's 0, Tesla's 1.12 million): explained.
- **Interest expense outside 0.3% to 15% of average debt.** Capitalized
  interest (Tesla's 2011-2012) or a first year of commercial paper
  (Alphabet's 2010). A rate far off otherwise is a scale or a definition.
- **Total debt against the total debt the company prints.** A steady offset
  is the company's definition; a period off is a part. Empty today.

## Share counts and per-share figures

- **Shares outstanding far from the weighted basic count.** A listing, a
  merger or a share issue moves the count at a date ahead of the weighted
  one; Tesla's covers from its fourth quarter of 2025 count unvested award
  shares EPS does not. Explained when the period holds such an event. A
  class missing from the cover's sum is the `members` row or the KPI
  mapping; a count at another scale is refused by the rule already.
- **Diluted EPS off net income over diluted shares.** A definition:
  preferred dividends, income allocated to participating securities before a
  listing, convertible interest added back, a loss quarter's count, a
  payment to one class of shares (Alphabet's Class C adjustment payment in
  the second quarter of 2015, which the printed Class A and B EPS leaves
  out). A
  statement EPS that is wrong (a year less nine months across a listing) is
  a `financial-rewrites.csv` delete in `fix-statements`, as Palantir's and
  Tesla's fourth quarters were.

## Dates

- **Periods with no day they were published.** The period's earnings
  release is not stored and its filing is none of the company's stored
  ones. An IR report its feed dates on the quarter's end dates nothing
  (Moody's 2000-2002, Amazon's 1997-1999 letters): explained. Otherwise a
  release to ingest (`fix-kpis`, `17`'s first section).
- **Quarters dated by a release that prints none of their results.** The
  release rule's fallback (AGENTS.md, Sources on IR sites). Right where the
  release prints its results in prose or images (Tesla's letters of 2020 to
  2023, Microsoft's fiscal 2005-2008 releases); a quarter whose first KPI
  print is quoted months later may have its own release missing from the
  store.

## Period ratios and daily bases

- **Quarters the KPI tables hold that the ratio inputs lack** and
  **Companies whose inputs have no period ratios**: the ratios group did not
  run or failed. `make refresh COMPANY_IDS=<id> STAGES=ratios`, and read the
  run's failures at the end of its log.
- **Period ratios outside a plausible range.** Bounds only a wrong scale or a
  misread input crosses, the market ratios in USD: never right. Find the
  input at the wrong scale (a KPI mapping's `scale`, a listing's
  `ordinary_per_unit`, a currency not converted). Earnings multiples,
  returns and growth are not bounded, since near zero they are large and
  right.
- **Daily bases far from their four quarters as first printed.** A year to
  date restated on its annual report's basis while the quarters mix two
  (Apple's first half of fiscal 2010, Uber's 2021, S&P Global's 2012):
  explained. Elsewhere a year to date read from the wrong line in
  `year_to_date_lines`, a published frame (`debug-pipeline-code`).
- **Period ratios that differ from the KPI of the same key.** A steady
  offset over every period is a definition (Costco's and Walmart's gross
  margins, most companies' free cash flow); a few periods off are figures to
  read, or growth across a change of basis.
- **Ratios a company has in no period.** An input missing or `none`. By
  nature: gross margin without a cost of revenue (Visa, Mastercard, SoFi),
  inventory ratios for the companies that hold none (decision 11 counts
  their days inventory as 0 in the cash conversion cycle, so only days
  inventory and inventory turnover stay empty; the cycle itself is empty
  where a company prints no cost of revenue, as Visa and Mastercard),
  liquidity for an unclassified balance sheet.

**Coverage of each input, by company** is no defect list. Read it for an
input that starts years after the company's others, an alternative the
company should not take, rows with no first print (a reprint is none,
decision 9) and rows whose first print comes from another alternative than
their value.

## The market inputs

`price`, `market_cap` and `dividends_per_share` read the first priced
listing, so a wrong one is usually a price: `20` lists the splits the
provider and the filings disagree on, and for a listing in another
currency than its company's reports the trading days with no exchange
rate. Check a period by hand against its quote: the close, the split
factor, the shares one unit stands for, the rate. The daily values around a
fiscal year end are
`GET /ratios/?ticker=<T>&ratios=pe&start=<a week before>&end=<the year end>&interval=1d`:
the last bar is the period's close. `interval=1y` samples calendar years,
whose last bar is a fiscal year end only for a December filer. A daily P/E
on the fiscal year end differs from the period ratio of that year, since on
that day the year's fourth quarter was not yet published (`as_known`).

## The forward inputs

`forward_eps`, `forward_revenue` and the seven beside them (source
`estimates`) are the analysts' consensus in effect on a period's close
day, from `derived.forward_bases` (docs/estimates.md, section 12). `21`
leaves them out of its gap and release-date sections: a period without
them is a stretch the Internet Archive kept no copy of Yahoo's page for
(2017 for every company), which `22`'s trading days with a forward base
measure by year. A forward P/E that looks wrong is a consensus that looks
wrong: compare the period's quote (the years, the share of the first one
ahead, the day it was known) with `GET /estimates/?ticker=<T>&as_of=<day>`,
and the provider's year with the sum of its own quarters on
`/estimates/surprises` (Broadcom's fiscal 2026, 19.75 against quarters of
11.19 on 2026-12-28, is the provider's and stays). A consensus is mostly
on the analysts' adjusted basis, so a forward P/E far below the trailing
one is often the basis, not a defect: `22` gives the basis of each
company's actuals.

## 18's ratio rows

`18` lists a `ratio-input-sources.csv` row whose concept or KPI the company
never prints: a typo, a concept on another namespace (`us-gaap:` where the
facts are on `srt:`), a KPI key the catalog lacks, or a row under another
company's id. A company row that repeats a global row is not listed. Fix
or delete the row.
