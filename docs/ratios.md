# Ratios and derived metrics: design and implementation plan

Status (2026-12-27): phases 1 to 5 are built: the inputs (section 4, measured there), the `ratios` group and its record, the period ratios and their API, debt read as three blocks with the notes' parts, the share counts, and valuation for the 19 filers that report in their listing's currency (the release rule of decision 10, the market inputs and ratios, `valuation_bases`, `GET /ratios/` and `/ratios/latest`), with diagnostic `21`. The upstream fixes of section 12 are built (section 6). The rest is a plan, in the order section 12 sets (2026-12-27): phase 6, the folded balances, phase 7, and phase 8 at any time. It builds on the statements and KPI pipelines and on the market prices of [market-data.md](market-data.md), whose phases 1 to 5 are merged. The owner took every default of section 13 (2026-12-26), then changed two the same day: finance leases always count as debt (decision 5), and daily ratios use the figures as known each day (decision 2). Phase 3, debt, was added after measuring `total_debt` against the notes. Section 12 lists the build order.

## 1. Context

The database holds fundamentals per company (statements, segments, KPIs) and daily prices per listing. Nothing combines them: there is no margin on a common definition, no return on equity, no P/E. This adds a fifth pipeline, `ratios`, so that:

- every common ratio is computed once, by one definition, for every company;
- a ratio is a time series: per fiscal period for ratios of fundamentals alone, per trading day for ratios that hold a price, sampled like the price chart;
- a ratio is never older than what it is computed from: a filing, a document, an override, a split, a dividend or a new bar that changes an input changes the ratio in the same run;
- every value can be traced to its inputs, and each input to the filing or document that prints it.

[core/pipelines.py](../filings/core/pipelines.py) already expects this ("a new one (market data, ratios) is one more record"), and market-data.md section 10 lists what it left for this pipeline.

## 2. The design in one page

| Question | Decision |
| --- | --- |
| Two families | **Period ratios** use fundamentals only (margins, returns, leverage, liquidity, efficiency, growth) and have one value per fiscal quarter, trailing twelve months (TTM) and fiscal year. **Market ratios** hold a price (market cap, EV, P/E, P/S, P/B, EV/EBITDA, yields) and have one value per trading day. |
| What is stored for period ratios | `derived.ratio_inputs` (each input per period, with its source) and `derived.period_ratios` (each ratio per period, with numerator and denominator). |
| What is stored for market ratios | Not the daily values. `derived.valuation_bases` holds one row per listing, basis and day on which a denominator changed (a period's results became known, an amendment was filed, a period went stale, a dividend went ex or left the trailing year, a split went ex): 4,827 rows for the 19 listings with bases, both bases, about 127 a listing a basis. A day's ratio is its close times that row's split factor over its bases, computed in the query, as `price_adjustments` gives an adjusted price. **A new bar needs no derived write.** |
| Sampling | The `/prices` rules unchanged ([sampling.py](../filings/market/prices/sampling.py)): range presets, `interval=auto` under `max_points`, a bucket's value is that of its last trading day. |
| Inputs | Read from what the pipelines publish, never from their tables: the statements' frames, the KPI tables, `stock_splits`, `period_prices`, and the listings' raw price actions. Which concept is which input is config: `ratio-input-sources.csv`, global with company rows. |
| Formulas | Code, one registry ([catalog.py](../filings/ratios/catalog.py): the inputs, and the ratios as expressions over them, [formulas.py](../filings/ratios/formulas.py)). A formula is logic, and the API serves the registry so the UI holds no list. |
| Point in time | A daily ratio uses the figures as known that day: a trailing twelve months is the last fiscal year plus this year to date less last year's year to date as the latest filing reprints it, from the first trading day after the period was published. A restatement counts from the day it is filed, and no day's P/E knows a quarter that had not been reported (section 8). `basis=restated` reads every period as the statement tables show it instead, restatements read back, as most providers' charts do. |
| Refresh | A `Pipeline` record after `PRICES`. Every refresh that runs a group it reads from runs it too, so `make ingest`, `make refresh`, `STAGES=kpi` and `make prices-ingest` all leave ratios current. |

```mermaid
flowchart TD
    st["statements: statement_lines"] --> inp[ratio_inputs]
    kpi["KPIs: quarterly_kpis, yearly_kpis"] --> inp
    spl["splits: stock_splits"] --> inp
    cfg["ratio-input-sources.csv"] --> inp
    inp --> per[period_ratios]
    pp["prices: period_prices"] --> inp
    act["raw.price_actions (dividends, splits)"] --> inp
    inp --> vb[valuation_bases]
    ytd["statements: year_to_date_lines"] --> vb
    spl --> vb
    act --> vb
    per --> apip["GET /ratios/periods"]
    vb --> apid["GET /ratios/ (daily, sampled), /ratios/latest"]
    bars["raw.price_bars"] --> apid
    adj --> apid
    fx["core.usd_exchange_rates (daily, phase 6)"] --> apid
```

## 3. The ratios

Formulas use the input keys of section 4. "avg" is the mean of the balance at the start and at the end of the span; a ratio that needs it has no value where either is missing. In period ratios TTM flows are the sum of four consecutive fiscal quarters, all four present; the daily ratios' trailing twelve months are taken as known (section 8). A ratio with a zero or negative denominator has no value (a P/E on a loss is null, not negative), except where the table says otherwise. A growth rate needs a positive figure a year before, and a ratio has no value where its inputs are in two currencies. A percent is stored as one (45.3 is 45.3%), as the KPI tables store them.

**Built (phase 2, 2026-12-26; phase 4, 2026-12-27):** every ratio of the first table, the per-share ratios, EPS growth, the EPS CAGR and the net buyback rate from phase 4, once every per-share figure and share count is on one share count across splits (section 5). The cash conversion cycle has no value where a company holds no inventory (its `none` row), as Uber, Meta, Visa, Mastercard, Moody's, Palantir, Netflix and SoFi do; days inventory there is no figure, not zero.

### Period ratios

| Category | Ratio | Formula | Spans |
| --- | --- | --- | --- |
| Profitability | Gross margin | `gross_profit / revenue` | Q, TTM, Y |
| | Operating margin | `operating_income / revenue` | Q, TTM, Y |
| | Net margin | `net_income / revenue` | Q, TTM, Y |
| | EBITDA margin | `(operating_income + depreciation_amortization) / revenue` | Q, TTM, Y |
| | FCF margin | `(operating_cash_flow - capital_expenditures) / revenue` | Q, TTM, Y |
| | Effective tax rate | `income_tax / pretax_income` | Q, TTM, Y |
| | R&D, SBC, capex as % of revenue | each over `revenue` | Q, TTM, Y |
| Returns | ROE | `net_income / avg equity` | TTM, Y |
| | ROA | `net_income / avg total_assets` | TTM, Y |
| | ROIC | `operating_income x (1 - tax rate) / avg (total_debt + equity_incl_nci - cash - short_term_investments)`; the tax rate is the effective rate held to 0-50%, else no value | TTM, Y |
| | ROCE | `operating_income / avg (total_assets - current_liabilities)` | TTM, Y |
| Leverage | Debt to equity | `total_debt / equity_incl_nci` | Q, Y |
| | Net debt to EBITDA | `(total_debt - cash - short_term_investments) / EBITDA (TTM)`; negative means net cash and is kept | Q, Y |
| | Interest coverage | `operating_income / interest_expense` | TTM, Y |
| | Liabilities to assets | `total_liabilities / total_assets` | Q, Y |
| Liquidity | Current ratio | `current_assets / current_liabilities` | Q, Y |
| | Quick ratio | `(cash + short_term_investments + receivables) / current_liabilities` | Q, Y |
| Efficiency | Asset turnover | `revenue / avg total_assets` | TTM, Y |
| | Days sales outstanding | `avg receivables / revenue x days` | TTM, Y |
| | Days inventory | `avg inventory / cost_of_revenue x days` | TTM, Y |
| | Days payable | `avg payables / cost_of_revenue x days` | TTM, Y |
| | Cash conversion cycle | DSO + DIO - DPO | TTM, Y |
| | Revenue per employee | `revenue / employees` | Y |
| Cash flow | Free cash flow | `operating_cash_flow - capital_expenditures` (an amount) | Q, TTM, Y |
| | FCF conversion | `FCF / net_income` | TTM, Y |
| Growth | Revenue, operating income, net income, diluted EPS, FCF growth | the span against the same span a year before; EPS on one share count (section 5) | Q, TTM, Y |
| | 3- and 5-year CAGR of revenue and diluted EPS | from fiscal years | Y |
| Per share | Revenue and FCF per share | over `diluted_shares`, on today's share count | TTM, Y |
| | Book value and tangible book value per share | equity (less goodwill and intangibles) over `shares_outstanding` at the close, on today's share count | Q, Y |
| Payout | Payout ratio | `dividends_paid / net_income` | TTM, Y |
| | Net buyback rate | fall in `shares_outstanding` over a year, on today's share count | Q, Y |

### Market ratios (daily)

`P` is the close on today's share count (as traded times the base row's `split_factor`, by the same splits as the per-share bases: section 5), and every per-share base is on today's count too, so no ratio moves at a split. The bases a day divides by are those known that day (section 8).

| Ratio | Formula |
| --- | --- |
| Market cap | `P x shares_outstanding` |
| Enterprise value | `market cap + total_debt - cash - short_term_investments + noncontrolling_interest` |
| P/E | `P / diluted EPS (TTM)` |
| P/S | `market cap / revenue (TTM)` |
| P/B, P/tangible book | `market cap / equity`, `/ (equity - goodwill - intangibles)` |
| P/FCF, P/OCF | `market cap / FCF (TTM)`, `/ operating_cash_flow (TTM)` |
| EV/Sales, EV/EBITDA, EV/EBIT, EV/FCF | `EV` over each TTM figure |
| Earnings yield, FCF yield | `diluted EPS (TTM) / P`, `FCF (TTM) / market cap`; kept when negative |
| Dividend yield | the listing's trailing dividends, on today's count, over `P`: each dividend from its ex-date to the ex-date of its successor a year on (the first dividend 357 to 372 days after it), else for 365 days, so four quarterly dividends stay four when an ex-date moves in the year. From `raw.price_actions`, so it needs no filing |
| Buyback yield, shareholder yield | `share_repurchases (TTM) / market cap`; plus the dividend yield |

**Built (phase 5, 2026-12-27):** the 17 ratios above, family `market` in the catalog, each with the SQL expression the daily query selects (`Ratio.daily`) beside its formula, daily for the 19 listings whose company reports in the listing's currency. TSMC's ADR (five ordinary shares) and ASML's listing trade in dollars beside statements in TWD and EUR, so they have no bases and, at period ends, no market cap or ratio over it until phase 6 converts them; their price and dividends per share are stored. A year's dividend yield counts a special dividend in full (Microsoft's $3.00 of November 2004 gives fiscal 2005 13%), and ASML's capital repayments of 2007 and 2012, which the provider lists as dividends, read as such (20% and 25%).

The same market ratios are also stored once per fiscal period in `period_ratios`, priced at `period_prices.close` (the last close of the period) over that period's own TTM figures. That is the convention of every "P/E by year" table and it places valuation on the fiscal keys the statement and KPI charts use. It looks ahead by a few weeks (the price of the quarter's last day over results reported after it), which the daily series never does; the API labels the two apart.

Left for later: PEG and forward P/E, which divide by the analyst estimates [estimates.md](estimates.md) stores and plans these ratios on (section 6, gap 7), scores (Piotroski, Altman), ratios by segment (segment margin is one `segment_lines` division away, and already a KPI where the company prints it), sector-specific ratios (a bank's net interest margin and efficiency ratio stay KPIs).

**Ratios the KPI catalog already holds.** `gross_margin`, `operating_margin`, `effective_tax_rate`, `revenue_growth` and `free_cash_flow` are KPIs: the figure the company printed, first print kept. The ratio of the same name is computed from inputs, for every span and on one definition for every company (free cash flow is always operating cash flow less capital expenditures here; companies define their own otherwise). The two are compared in the diagnostic (section 10), which checks both.

## 4. Inputs, and what the data holds today

An input is one figure per company and period under one key, in `derived.ratio_inputs`. The catalog of inputs is code ([catalog.py](../filings/ratios/catalog.py): key, kind `flow`, `balance` or `average`, unit `currency`, `per_share`, `shares` or `count`); which line, concept or KPI each is read from is config.

Measured from `derived.ratio_inputs` on 2026-12-26, after tuning the lists on the 21 companies (the share counts and interest expense on 2026-12-27, phase 4). A company is complete when its yearly figures cover every fiscal year from 2010 to 2025 that its balance sheet covers (counts of 21):

| Input | Read from | Complete | Partial | Missing | n/a | Note |
| --- | --- | --- | --- | --- | --- | --- |
| `revenue`, `net_income`, `eps_diluted`, `operating_cash_flow` | standard line, else the KPI | 21 | | | | The KPI series reach 1996-1999, before XBRL |
| `operating_income` | standard line, else the KPI | 20 | | | 1 | SoFi prints none |
| `pretax_income`, `income_tax` | standard line | 21 | | | | |
| `cost_of_revenue` | five concepts | 17 | 1 | | 3 | Alphabet's 2012-2013 lines are missing from the statements. Visa, Mastercard and SoFi print none |
| `gross_profit` | standard line, two concepts, revenue less cost of revenue, the KPI | 17 | 1 | | 3 | As cost of revenue |
| `research_development` | three concepts; Amazon's technology and content, Netflix's technology and development | 14 | 1 | | 6 | ASML 2015-2018 |
| `depreciation_amortization` | three concepts for the total, else depreciation and amortization, both required | 21 | | | | Company rows for Alphabet, Microsoft, Tesla, Uber, AMD, Broadcom and S&P Global, whose parts move between concepts |
| `stock_based_compensation` | three concepts | 18 | 2 | 1 | | Walmart folds it into other operating activities; Mastercard's 2013-2016 tags are a net figure, left out; TSMC partial |
| `interest_expense` | three concepts, else the notes' tag (`InterestExpense` or `InterestExpenseNonoperating`, else interest on debt or borrowings) | 15 | 5 | 1 | | Gap 6, closed in phase 4 for Apple, Alphabet, Microsoft and Moody's, which print it net; Apple tags none from fiscal 2024. Meta's 10-Qs tag interest on debt alone, its 10-Ks the total, so its four quarters of 2023 are 420 million and its year 446. TSMC tags its finance costs in TWD and yearly only, which no mapping reads. Visa's sign is read by years |
| `capital_expenditures` | three concepts, else the KPI | 21 | | | | |
| `dividends_paid` | four concepts | 17 | 4 | | | Apple, NVIDIA, Alphabet and Meta began paying within the span. The seven that never paid read 0 by a company row |
| `share_repurchases` | two concepts, else the KPI | 12 | 8 | 1 | | A year with no buyback prints no line; Tesla has never bought back |
| `diluted_shares`, `basic_shares` | three concepts (Tesla's own two besides) | 19 | 1 | 1 | | Alphabet by class only outside 2013-2015 (gap 9), TSMC none. On today's share count (section 5); a count tagged in thousands is read on shares where the period's net income over its diluted EPS says so (NVIDIA's fiscal 2010 10-K to its second-quarter fiscal 2012 10-Q), and the fourth quarter, which the statements give as the year's count, is backed out of the year by days (section 5). Their trailing twelve months average four quarters |
| `employees` | the KPI | 15 | 6 | | | Year-end counts |
| `total_assets`, `total_liabilities`, `equity_incl_nci`, `cash` | concepts | 21 | | | | |
| `equity` | two concepts, else `equity_incl_nci` less the noncontrolling interests | 21 | | | | The third reading gives Visa after 2011 and Broadcom after 2018 |
| `noncontrolling_interest` | six concepts, else `equity_incl_nci` less `equity` | 21 | | | | |
| `short_term_investments` | seven concepts, else cash and investments less cash, else 0 where cash is printed | 21 | | | | |
| `total_debt` | `long_term_debt` + `short_term_debt` + `finance_lease_liabilities`, else 0 where total assets are printed | 21 | | | | Operating leases left out, finance leases always (decision 5). Phase 3 raised 94 of the 330 company-years from 2010, at 12 companies, and lowered none: Microsoft's fiscal 2025 from 43,151 to 89,323 million, Amazon's 2023 from 58,314 to 79,064, Alphabet's 2024 from 10,883 to 15,859, Costco's fiscal 2024 from 5,897 to 7,395 |
| `long_term_debt` | 17 balance sheet concepts, current portion included; with the current portion the notes tag, where the sum then agrees with `debt_principal_net` | 12 | 9 | | | Partial by nature: a year with no debt prints none (Apple before fiscal 2013, NVIDIA before fiscal 2014). The notes' current portion is in 98 rows at seven companies, most of them Amazon's (2012-2025), Uber's (2018-2025), Alphabet's (2024-2026) and Costco's. Amazon's 2010 and 2011 balance sheets fold their long-term debt (184 and 384 million) into other liabilities, and the notes' noncurrent tag is not read |
| `short_term_debt` | six balance sheet concepts, else the commercial paper or short-term borrowings the notes tag | 2 | 13 | 6 | | Partial by nature: commercial paper comes and goes. From the notes in 41 rows: Amazon's short-term borrowings from 2020, Alphabet's commercial paper in 2024 and 2025 |
| `finance_lease_liabilities` | nine balance sheet concepts (an IFRS filer's lease liabilities among them), else the lease note's total, its parts, before ASC 842 the capital leases', else the payments due less their interest | 5 | 11 | 5 | | Netflix, Visa, S&P Global, Moody's and Palantir tag none. `none` rows bounded by years where the long-term debt lines hold them (Alphabet to 2023, Tesla from fiscal 2015, Broadcom in fiscal 2020-2024, AMD to fiscal 2015). Where a debt line holds them in some filings of a year and not in others, years cannot say which, and company rows read the figure itself: Broadcom's long-term debt subtracts the noncurrent leases its fiscal 2025 10-Qs put in it, and where Alphabet tags its own total of notes and leases (to Q3 2024) long-term debt reads it and total debt adds no leases beside it, a required row of weight 0 on that total |
| `debt_principal`, `debt_discount`, `debt_principal_net` | the maturity table's buckets, else the principal the notes tag; the unamortized discount and costs, without sign; principal less discount | 4 | 14 | 2 | 1 | For `agrees_with` and `21` only. NVIDIA and TSMC tag no maturity table the mappings read; Netflix's holds interest beside principal (a `none` row) |
| `debt_fair_value` | the notes' fair value of long-term debt, else of the debt instruments | 3 | 12 | 6 | | For `21` only |
| `debt_net_issuance` | 46 cash flow concepts of debt issued (+1) and repaid (-1); Tesla's, Amazon's, Microsoft's and AMD's own concepts beside them | 13 | 8 | | | For `21`'s roll-forward only |
| `current_assets`, `current_liabilities` | concepts | 20 | | | 1 | SoFi's balance sheet is unclassified |
| `receivables`, `payables` | concepts | 19 | | 1 | 1 | Netflix prints receivables in other current assets, Moody's payables with accrued liabilities |
| `inventory` | two concepts | 11 | 2 | | 8 | |
| `goodwill` | concepts | 14 | 3 | 4 | | Netflix, Costco, Palantir and TSMC print none on the face |
| `intangibles` | concepts | 10 | 5 | 6 | | Amazon, Netflix, Walmart, Costco, Palantir and TSMC fold them into other assets |
| `price`, `market_cap`, `dividends_per_share` | the first listing's `period_prices`: the period's last close on today's share count; that close times `shares_outstanding`, where the company reports in the listing's currency; the dividends that went ex in the period, from `raw.price_actions`, on today's count | 19 | | | 2 | Built in phase 5, source `price`, read by no CSV row. 2,363, 1,522 and 4,197 rows. TSMC and ASML have a price and dividends and no market cap (gaps 2 and 3) |
| `shares_outstanding` (at a date) | the cover's count by class added up, else undimensioned, else the balance sheet's the same two ways, else the weighted basic count (`approximate`) | 21 | | | | Built in phase 4 (section 5). 1,597 periods: 1,400 from the cover, 50 from the balance sheet, 53 from the weighted basic count, and Visa's 94 from its weighted diluted count (a company row); 149 are `approximate`, those on a weighted count on either basis |

The quarters are the same, except that TSMC and ASML have no quarterly balance sheet (gap 4). The table holds 51,846 quarterly rows, 25,385 trailing twelve months and 14,391 years (2026-12-27, with the market inputs of phase 5), from 1996 to fiscal 2027, built in about 45 seconds for the 21 companies (22 before phase 4). The first and last sections of diagnostic `21` print it per company.

A label reaches few companies (gross profit 11, capital expenditures 8, weighted diluted shares 9) where a list of concepts reaches nearly all, so inputs are read by concept.

`ratio-input-sources.csv`, in `global/` and per company, loaded like every override file ([override_files.py](../filings/core/override_files.py)) into `config.ratio_input_sources` (`derived.ratio_inputs` holds the figures):

`company_id,input,alternative,source,statement,concept,weight,required,from_year,to_year,agrees_with,note`

- `source` is `line` (a key of the statements' standard lines), `statement` (a concept on one of the five statements, `statement` naming it), `kpi` (a KPI key: the company's undimensioned series), `members` (a KPI key: the sum of its members on one axis per period, with a count tagged without a class beside them where it is a class of its own; a period whose members sit on two axes has none: the cover's shares outstanding by class, phase 4), `input` (another input, already resolved), `tagged` (a KPI of category `input`: a concept the period's own filing tags in its notes, read only in a period whose statement, named in `statement`, the tables hold, and only where none of that statement's lines prints the amount, so a part the balance sheet folds into a wider line is read and a second tag of a line it prints is not; a 10-Q's tag of the balance a year back, whose balance sheet no filing printed, is no part: Walmart's commercial paper of fiscal 2009 had given four quarters of 4,960 to 11,514 million of debt) or `none` (the input does not apply to this company: its ratios are absent and the diagnostics stay quiet). A `none` row bounded by `from_year` and `to_year` says so for those years only, and the global rows apply in the others: Tesla's finance leases from fiscal 2015 are inside its long-term debt lines.
- A period takes the first `alternative` (default 1) that applies to it: every `required` row has a figure there, at least one row has one, and all are in one currency. Its figure is the sum of its rows times `weight` (default 1), a row with no figure counting as zero. So `total_debt` is a sum of the parts a filer prints, and `gross_profit` the tagged line, else revenue less cost of revenue.
- `agrees_with` names an input the alternative's figure must agree with, within 1% (every row of the alternative names the same one): where it does not, the next alternative applies. `long_term_debt`'s first alternative adds the notes' current portion to the balance sheet's lines and must agree with `debt_principal_net`, the maturity table less the unamortized discount; its second is the balance sheet alone. A quarter whose own filing tags no reference takes the alternative where the year ends on both sides of it took it (a fourth quarter's year end is its own), and after the last year end where that one did.
- A quarter of a sum of inputs that lacks a part the year ends around it give at 5% of their sum or more, and whose sum falls nearer theirs less that part than whole, has no figure on that basis: the 10-Qs fold the part into another line, or only the 10-K's notes tag it. Amazon's 16 quarters of 2011-2017 and Costco's 28 of fiscal 2011-2027 have no total debt, where they had read it without their finance leases. A part that moves into another block keeps the quarter, since the sum keeps its size: AMD's 2026 10-Qs print inside long-term debt the 874 million its fiscal 2025 10-K printed as short-term debt. A fourth quarter is its year.
- A required row of weight 0 is a condition: the alternative gives 0 where that row prints. Total debt is 0 where a balance sheet prints total assets and no debt line, and dividends are 0 for the seven companies that never paid one.
- `from_year` and `to_year` bound a row by fiscal year: Mastercard's 2013-2016 filings tag a net figure as stock-based compensation, so its rows read the concept to fiscal 2012 and from 2017.
- A company's rows for an input replace the global rows for it, as everywhere else; a company that adds a concept restates the global ones beside it (Tesla's total debt).
- The loader refuses an input the catalog lacks, a `line` the statements do not publish, a `kpi` the KPI catalog lacks, an `input` row naming no input, a global `none` row, a `none` row beside other rows of its company and input, a statement that is not one of the five, and a company whose inputs read each other round a cycle. Diagnostic `18` lists a row whose concept or KPI no line of its company carries.

```csv
0,gross_profit,1,line,,gross_profit,,,,,
0,gross_profit,2,statement,Income Statement,us-gaap:GrossProfit,,,,,
0,gross_profit,4,input,,revenue,,True,,,Revenue less cost of revenue where no gross profit is tagged
0,gross_profit,4,input,,cost_of_revenue,-1,True,,,
0,total_debt,2,input,,total_assets,0,True,,,No debt line printed on a balance sheet that prints total assets
11,interest_expense,1,statement,Income Statement,us-gaap:InterestExpense,-1,,,,"Visa prints interest expense negative, as it adds into non-operating income"
21,current_assets,,none,,,,,,,SoFi's balance sheet is unclassified
```

Each row of `derived.ratio_inputs` quotes where its figure is from, as the KPI tables do: a statement figure its concept, filing and amount ("us-gaap:Revenues | 10-K FY 2020 less nine months (Q4) | 105"), with the restated figure and its filing where the bases differ; a KPI its own quote; a sum or a trailing twelve months each part with its URL ("= Q2 2020 = 10 (https://...) + ..."); a condition its note ("0: No debt line printed ...").

**What the statements publish for this.** A ratios stage may not read `quarterly_financials`. [published.py](../filings/refresh/published.py) has one more frame, `statement_lines`: every undimensioned line of the five statements per quarter and year, with fixed columns: `line`, `statement`, `concept`, `label`, `unit`, `value` (as the tables show it), `original_value` (as first printed), `calculated`, `reprint`, `filing_id`, `original_filing_id`, `period_end`, the fiscal keys and `period_months`. The lines of `standard_lines` are also given by their key in `line`, read as that frame reads them (net income the parent's, operating cash flow the continuing operations'), so `source=line` reads the same figure the KPI tables bind to. A balance sheet line is the balance at the period end. What a column of the statement tables means stays in that module; which concept is which input is the ratios' config.

A second frame, `year_to_date_lines` (built in phase 5): per filing, for the flows a trailing twelve months reads, its year-to-date figure with its months and period end (a first quarter's is the quarter, a 10-K's the year) and the prior-year comparative the same filing prints beside it, with its period end, dated by the filing. `financial_facts_normalized` holds both already, the `value` and `comparative_value` of each year-to-date fact: S&P Global's third-quarter 2013 10-Q prints 3,625 million of revenue for the nine months beside 3,224 for 2012's, both without McGraw-Hill Education. Where a filing prints two concepts under one line on the period's end, the line is the concept dedup kept for that filing and day: Tesla's 10-Qs print total revenues (`Revenues`, 18,756 million for the first quarter of 2022) beside a partial `RevenueFromContractWithCustomer...` line (1,895 million). Of one concept, it is the row the filing printed, not a rollup the refresh made: Costco's overrides make operating cash flow the parent of its non-cash lease expense, and the synthetic subtotal of that one child (303 million in fiscal 2025) sat beside the 13,335 printed, which row order decided between. The frame reads `financial_facts_normalized` and `core.filings` (each filing's form and date).

**Two bases.** Each input row carries `value` (as the statement tables show it, restated in a year that moved, else the figure filed) and `original_value` (as first printed; a KPI is a first print, the same on both). A sum and a trailing twelve months are taken on each basis alone, and are absent on a basis a part lacks. `period_ratios` is computed on both, like `/financials` serves both, so a ratio as first printed exists only where every input was first printed.

**A reprint is no first print** (decision 9). Three kinds of figure have a `value` and no `original_value`: a period the statements know only from a later filing's comparative (`reprint` in `statement_lines`: the year or two before the company's first XBRL filing, and a line a later filing printed first for an earlier period); a KPI the KPI tables took from such a comparative (source `reprint`); and a KPI printed in a later document than the period's own. A document that names the fiscal period it reports on (a periodic report's sections, most IR documents) is the period's own where it reports on that period, whenever it came out (TSMC's 20-F, filed in April). A document that names none (an EDGAR 8-K or 6-K) is the period's own where the fiscal quarter after the period had not yet ended when it came out, the KPI tables' own test. Each basis takes the first alternative that applies to it on that basis, so a reprinted period takes its first print from a KPI the period's own documents printed, where the input reads one. Apple's first quarter of fiscal 2009 is 11,880 million in `value`, as its fiscal 2010 10-Q reprinted it after the 2009 revenue recognition rules, and 10,167 million in `original_value`, as its release printed it. `original_source` and `original_alternative` say where the first print came from, and the quote names both prints. Two rules keep the bases from mixing: a part printed only as a reprint makes a sum unknown as first printed rather than zero, and a condition (a required row of weight 0) gives a period no figure on one basis where an earlier alternative gave it one on the other. Measured on the 21 companies (2026-12-26):

- 1,604 quarters, 816 years and 1,497 trailing twelve months have no first print; from 2010 on, 519, 243 and 659 (1% to 4% of the rows). Before, every row had one.
- 300 rows take their first print from another alternative than their value, 62 of them at another amount: Apple's fiscal 2008 and first half of 2009; Alphabet's third quarter of 2008, 1,346 million of net income where the reprint says 1,290; Walmart's fiscal 2009 revenue; Costco's fiscal 2009 gross profit (section 6, gap 14).
- No `value` changed. `valuation_bases` uses neither alone: its trailing twelve months are taken as known each day from the filings' years to date (section 8), with every period as shown as a second basis.

**Trailing twelve months** in `ratio_inputs` are the sum of four consecutive fiscal quarters in one currency, per-share figures on today's share count, and a weighted share count's the mean of its four (section 5). The daily bases take theirs as known instead (section 8).

**When a period was published.** `published_on` is the period's earnings release (decision 10: the first day within 100 days after the quarter's end on which an EDGAR 8-K's or 6-K's own tables print the quarter on a revenue, income or per-share row, else the first day that prints nothing of the quarter, else the first 8-K or 6-K; `release_of` in [core/releases.py](../filings/core/releases.py), the rule the price charts' markers read), else the day its own 10-Q, 10-K or 20-F was first filed, else the day its figure was printed, each only where it is after the period's end. A year is published with its fourth quarter, a trailing twelve months with its last quarter. An IR report dated on its quarter's end dates nothing, so 81 inputs have no `published_on` (Amazon's 1997-1999 letters, Moody's 2000-2002 reports, Netflix's second quarter of 2003). `printed_on` is the day of the document the first print is quoted from, else the value's.

**Foreign filers.** TSM (TWD) and ASML (EUR) file 20-Fs: yearly statements, no quarterly ones. Their flows come from the KPI quarters their 6-Ks give (revenue, gross profit, operating income, net income, EPS, operating cash flow and capital expenditures, about 90 to 100 quarters each from 2001-2004), so margins and growth are quarterly. Their balance sheet inputs are yearly, so returns, leverage and liquidity are yearly, and a daily EV steps once a year. An input row carries its currency, and an alternative whose parts are in two currencies does not apply. TSMC's quarters are its releases' Taiwan-IFRS figures and its years the 20-F's IASB IFRS ones, which book the tax on unappropriated earnings in another year: four quarters of net income miss the year by 1 to 4% (2022: 1,016.5 billion in the releases, 993.3 in the 20-F). Diagnostic `21` lists those years.

## 5. Share counts and per-share figures

Three rules make every per-share ratio continuous across splits.

1. **A per-share input is put on today's share count** (built in phase 4, `on_todays_count` in [inputs.py](../filings/ratios/inputs.py)). The statements and KPIs keep per-share figures as first printed. A figure is divided by `new/old` of every applied split in the published `stock_splits` whose `effective_date` is after the day it was printed, and a share count is multiplied by it. The plan had the split's first print on the new count (`by_date`); the effective day is the line itself, since a filing made after a split restates its per-share figures and counts for it, earlier periods included (SEC Staff Accounting Bulletin Topic 4C), and one made before does not. Each basis takes the day of its own print: `original_value` the first print's (`printed_on`), `value` the filing it is shown from, so a year restated by a filing after the split is not divided again. Apple's fiscal 2013 diluted EPS of 39.75 becomes 39.75 / 7 / 4 = 1.42. A figure whose day is unknown keeps its value only where no split came after its period's end. The quote names each split it was put across. Trailing twelve months are taken after that step (four quarters in the period ratios; the last year plus the year to date less the year before's in the daily bases): a per-share flow sums its quarters and a weighted share count averages them, so a year that straddles a split adds like to like. The step runs after every input is resolved, so an input read from another (`shares_outstanding`'s fallback to `basic_shares`) is put across a split once.
2. **The price is put on today's count by the same splits** (built in phase 5, `valuation_splits` in [market.py](../filings/ratios/market.py)), each on the day the provider lists it: the splits pipeline dates a split by its prints (Apple's 2005 split on January 13, the day after its last release on the old count), the provider by the day it traded on the new count (February 28). The `valuation_bases` stage stores the factor on each row (`split_factor`), a row from each split's ex-date, and the period-end market inputs read the same list. The price chart's `price_adjustments.split_factor` is the provider's list, for returns.
3. **The two split lists are reconciled, not refused.** The plan had the `valuation_bases` stage refuse a listing whose lists differ; the two that differ after their first filing would have lost their daily ratios for one split each. A split both lists hold (same ratio, the provider's ex-date inside the filings' window or within 30 days of their date, diagnostic `20`'s rule) is the filings' at the provider's date; a pair of two ratios on those days is the filings' ratio at the provider's date (Alphabet's 2014 Class C dividend: 2:1 in the filings, 1998:1000 for GOOGL, whose classes traded apart that day; 0.1% on its closes to 2014); a split only the filings hold stands on their date; and a provider's split the filings do not show after the company's first fiscal period is no share count and is left out (S&P Global's 2026 spin-off of Mobility, listed as 1057:1000, which had put every close before July 2026 5.4% low beside its EPS: its P/E stepped 7.7% on a day its price rose 1.9%; ASML's 2012 consolidation with a capital repayment, which IFRS does not restate EPS for, 23% on its period-end prices to 2012). Before that first period the filings cannot show a split, and the provider's stands (ASML's 2007 consolidation, 8 for 9, before its first XBRL year, 2009, to read when phase 6 gives ASML bases). Nor can they show one after the company's last periodic report: such a split is pending until the next 10-Q prints on the new count, and puts the closes after it back on the count the bases' EPS and shares are on, where leaving it out had divided every close since by EPS on ten times fewer shares (Netflix's 10-for-1 of November 17, 2025, which no filing showed until its 10-K of January 23, 2026); a spin-off listed as a split moves the closes after it so for those weeks. Diagnostic `20` lists each disagreement; none moves another company's ratios beyond rounding.

**Shares outstanding** is the count market cap needs, at a date (built in phase 4; it was gap 1). A period takes, in this order:

1. the cover page count (`dei:EntityCommonStockSharesOutstanding`, the KPI `tagged_shares_outstanding`) by class, added up (source `members`): Alphabet's Class A, B and C, Meta's A and B, Mastercard's A and B, Palantir's A, B and F. A count the same period tags without a class beside the classes is the class they leave out, where it equals neither their sum nor one of them: Alphabet's 10-Qs of the third and fourth quarters of 2009 tag Class A's 243 million without a class and Class B's 74 million on its member, as Mastercard's and Visa's 2009-2010 10-Qs do;
2. the cover count without a class, a filer with one class;
3. and 4. the balance sheet's count (`us-gaap:CommonStockSharesOutstanding`) at the period end, the same two ways, where the cover tags none;
5. the period's weighted basic count, marked `approximate` on the input and on every ratio that reads it.

The cover dates its count a few weeks after the period it reports on (Apple's FY2023 10-K: October 20, 2023), which no fiscal calendar places reliably, so the KPI stage places a cover fact in its filing's own period (`_on_cover_period` in [normalized.py](../filings/kpis/stages/normalized.py)), and the quote keeps the cover's day. A count ten times its period's weighted basic count or more, or a tenth or less, is at another scale and does not apply, so the next alternative does: AMD's second-quarter 2012 cover tags 707,555,106 million shares. A listing or a merger moves the count a few times over within a quarter, and stands (Uber's first quarter of 2019: 1,696 million on the cover beside 454 million weighted).

Every class is valued at the priced listing's close, so Alphabet's market cap is all Class A, B and C shares at GOOGL's price. Visa's Class B and C convert to Class A at rates that change, so its count is the weighted diluted Class A count, which already holds them as converted (a company row in `ratio-input-sources.csv`), marked `approximate`.

**Weighted share counts.** Two of the statements' readings are put right for the ratios:

- a count a filer tagged in thousands is read on shares where the period's net income over its diluted EPS gives a thousand times it, the statements' own rule for their Q4 EPS (`on_shares` in [inputs.py](../filings/ratios/inputs.py)): NVIDIA's filings from its fiscal 2010 10-K to its second-quarter fiscal 2012 10-Q tag 549,574 diluted shares for 549,574,000;
- the fourth quarter, which the statements give as the 10-K's count for the year, since a 10-K tags no count of the quarter alone, is backed out of the year: the year's count times its days less Q1-Q3's times theirs, over Q4's days (`fourth_quarter_counts`). Every fourth quarter of every company had equalled its year. Uber's 2019, its year of listing, is 1,248 million for the year and about 1,728 million for the fourth quarter. A result more than a quarter off the third quarter's count is no quarter's, and that fourth quarter has none.

## 6. Gaps in the data

Ordered by how much they block.

| # | Gap | Blocks | Fix |
| --- | --- | --- | --- |
| 1 | **No share count at a date.** Both readers of tagged facts dropped the `dei` taxonomy before the document was stored | Market cap, EV, every ratio over them, book value per share | **Closed in phase 4** (2026-12-27): both readers keep `dei:EntityCommonStockSharesOutstanding` (`COVER_FACTS` in [xbrl_facts.py](../filings/documents/xbrl_facts.py)); the company-facts documents of all 21 companies grew on `make documents-ingest SOURCES=xbrl`, and the instance documents, which record the reader's `VERSION` from 2, were read again from their stored URLs (`_read_instances_again` in [documents.py](../filings/scripts/documents.py)): 913 company-facts and all 1,205 instance documents replaced, the KPIs of every other key unchanged. Every company has a count in every year its balance sheet covers (section 4); the order a period takes is in section 5 |
| 2 | **No daily exchange rates.** `core.usd_exchange_rates` holds period ends only: 11 rows for TWD, 19 for EUR | Every market ratio of TSM and ASML, whose prices are in USD | [rates.py](../filings/market/rates.py) already calls the provider's chart endpoint; store the daily series for each currency a priced foreign filer reports in (two series, about 7,000 rows each), updated by `make prices-ingest` |
| 3 | **No ADR ratio.** One TSM ADR is five ordinary shares | TSM's market cap and per-share ratios | A column `ordinary_per_unit` in `price-listings.csv`, default 1 |
| 4 | **20-F filers have no quarterly balance sheet** | Quarterly leverage, liquidity and returns for TSM and ASML; their EV steps yearly | Accept. TSMC's decks give cash and marketable securities by quarter (90 quarters as a KPI); the rest is not published quarterly in a form the pipeline reads |
| 5 | **Total debt is no line, and the balance sheet folds parts of it into other lines.** Long-term debt is tagged by 20 companies and short-term by 16, under a dozen concepts. Measured against the notes' own tags at year ends (2010-2026): phase 1's sum agrees with the filer's tagged total in most years at Apple, Microsoft, NVIDIA, Meta, Visa, Mastercard, S&P Global, Moody's, Broadcom, AMD, Costco and SoFi. It is short at Amazon every year, whose current portion of long-term debt is inside "Accrued expenses and other" (`us-gaap:LongTermDebtCurrent` in the notes, 8,494 million at the end of 2023), and at Alphabet from 2020 (999 million of current portion and 2,300 of commercial paper in 2024); Uber's 2024 is 15% short: its current portion, 1,150 million, sits in a wider line. Finance leases sit outside the debt lines at Microsoft (66.6 billion at fiscal 2026, more than its debt), Amazon (12.3 billion), Alphabet, Costco, Apple, Meta and Uber. The notes' totals are no source on their own: `us-gaap:LongTermDebt` is the carrying amount at Apple, Microsoft and Costco, the face value at Amazon, Alphabet and Uber, includes short-term debt at McGraw-Hill in 2011-2012, and at Netflix in 2017-2019 equals its maturity table, 14,873 million against 10,360 of debt, probably principal and interest. Filling parts from the notes without a check counts some twice: NVIDIA, AMD, Tesla and Microsoft tag a balance sheet amount again under a second concept | EV, leverage, ROIC | **Built in phase 3** (2026-12-26): three blocks read once each, the notes' parts used only where long-term debt then agrees with the maturity table within 1% and only where no balance sheet line prints them, finance leases always (decision 5), five checks in `21` that need no tagged total, and two that find leases counted twice (section 10). Amazon's 2023 is 79,064 million, Alphabet's 2024 15,859 and Microsoft's fiscal 2025 89,323; Uber's 2024 takes its notes' current portion of 1,150 million. The review found leases counted twice in six quarters, now fixed by company rows: Alphabet's 2024 10-Qs read the balance sheet line, which holds the noncurrent leases, and added the notes' leases beside it, 1,228, 1,238 and 297 million over the total of notes and leases they tag (they now read that total, as 2019-2023 did); Broadcom's fiscal 2025 10-Qs, 11, 7 and 7 million over their maturity table. Amazon's 2010-2011 long-term debt reads the notes since the upstream fixes (184 and 384 million). Left: the quarters of Amazon and Costco whose 10-Qs fold their finance leases, which have no total |
| 6 | **Interest expense is not on every face.** Measured before phase 4: 11 companies complete, 5 partial (Meta, Visa, Palantir, ASML, SoFi), 5 with none (Apple, Alphabet, Microsoft, Moody's, TSMC), which print it net or inside other income | Interest coverage | **Closed in phase 4** but for TSMC: two global KPIs of category `input` mapped from the `xbrl` documents (`tagged_interest_expense`: `InterestExpense`, from the 2024 taxonomy `InterestExpenseNonoperating`; `tagged_interest_expense_debt`: interest on debt or borrowings, Moody's), read by `tagged` rows where the income statement prints none. 15 complete, 5 partial (Apple tags none from fiscal 2024), TSMC none: its 20-F tags finance costs in TWD, yearly. Companies with interest coverage: 19 |
| 7 | **No estimates.** Only the company's own guidance (`kpi_guidance`) looks forward | Forward P/E, PEG | [estimates.md](estimates.md): analyst consensus from Yahoo kept day by day from 2026-12-26 (its phase 1), history from archived copies of Yahoo's page, fiscal years three to five from an agent skill; the forward ratios are its phase 5, read from the `forward_bases` it publishes |
| 8 | **Fundamentals start later than prices.** Prices reach 1980; balance sheets start with XBRL in 2008-2009; revenue, net income and EPS reach 1999-2002 through the documents | P/E and P/S before about 2000; EV and P/B before 2009 | Accept. A series starts where its inputs do |
| 9 | **Weighted share counts by class only** (Alphabet outside 2013-2015) | Alphabet's revenue and free cash flow per share | **Closed in the upstream fixes** (2026-12-27). Basic counts by class add up, diluted counts by class do not, since Class A's diluted count holds Class B as converted; Alphabet's classes earn the same per share, so its diluted count is its net income over its diluted EPS, a `divide` row marked `approximate` (no figure where the EPS is under 0.05 either way). Revenue and free cash flow per share reach 2003, EPS growth 2004 |
| 10 | **Long-term marketable securities** are tagged apart by 5 companies; Apple holds most of its cash there | Net cash, EV | A decision (section 13): the conventional EV subtracts cash and current investments only |
| 11 | **Closed by decision 10 (phase 5).** **The release a period is dated by is not always its results.** The old rule took the first EDGAR 8-K or 6-K within 100 days after the quarter's end, and Item 2.02 does not set a results release apart: Tesla files its deliveries releases under it. Measured against the first day an EDGAR document printed the quarter's revenue, net income or diluted EPS, over 1,755 quarters: 1,606 on the same day, 131 earlier, 18 later. The early ones are Tesla's 49 quarters from 2013 (the deliveries release, three to five weeks before the results letter), about 15 of ASML's (other 6-K releases), 5 of TSMC's (its monthly revenue report, a day before), Walmart's and Costco's monthly sales releases, preliminary releases (Apple's of January 2, 2019, NVIDIA's of August 8, 2022) and a few others. Visa's 2018-2021 quarters count as early but are its results releases; the KPI tables read Visa's figures from other documents. A period with no stored release takes its filing's date, and an IR document with no EDGAR release to date it keeps its feed's date, the quarter's end: 57 inputs of Moody's 2000-2002 and Netflix's second quarter of 2003 are published on their period's last day | The day a daily base takes effect: Tesla's P/E would take each quarter's EPS weeks before it was public. The price charts' earnings markers, the IR documents' dates and the splits' fiscal places read the same rule | Decision 10, before phase 5: for every reader, the first 8-K or 6-K after the quarter's end whose own tables print a three-month figure of the quarter on a revenue, income or per-share row, else the first 8-K or 6-K. Measured: 1,460 quarters on the same day, 1 early, none late, and 294 with no such document (all 100 of TSMC's, whose tables are not read with a three-month span; 34 of Tesla's letters, slide images; 30 of Costco's 16-week fourth quarters; releases in prose or images), which the fallback dates, 66 of them early. Those three are tuned in the same phase. A document dated on or before its period's end dates nothing. **Built:** a column of the quarter is one dated within a week of its end on a three-month span, or one labelled with its fiscal quarter ("Q3 2027", which dates TSMC's and Tesla's tables), and a fourth quarter's 16 weeks count as four months (Costco's); a row of amounts in an unknown unit counts, since Visa's 2019-2021 release tables are parsed so; and where no day prints such a row, the first day that prints nothing of the quarter is the release, which passes over Tesla's deliveries releases where its letter is slide images (2021 to Q1 2023). Measured against the first day a document printed the quarter's revenue, net income or EPS, over 1,757 quarters: the old rule 1,621 on the same day, 109 early, 27 late; the new 1,699, 26 and 32, mostly quarters whose reference is itself an IR document the old rule misdated, a reprint or an image letter. It moves 99 quarters, all later: Tesla's 49, preliminary releases (Apple's January 2019, AMD's October 2022, NVIDIA's January 2019), Uber's other 8-Ks, Walmart's and Costco's sales releases, TSMC's monthly revenue reports, ASML's other 6-Ks. In the ratio inputs, 5,251 rows' `published_on` moved, 5,167 later and 3 earlier (Costco's fiscal 2006 fourth quarter, now its release rather than a 2007 reprint), across 83 quarters (Tesla 49, Moody's 12, ASML 11, Walmart 6). No split's fiscal place moved. 62 of the 2,387 stored IR reports take another date on the next network run of the IR ingest |
| 12 | **Balances folded into other lines.** Amazon's, Netflix's, Walmart's, Costco's, Palantir's and TSMC's intangibles, the last four's goodwill, Netflix's receivables and Moody's payables are inside a wider face line | Tangible book value, the receivable and payable turnover of those companies | The notes' tags in the stored `xbrl` documents, as KPIs read by `source=kpi`, like gap 6 |
| 13 | **Stock-based compensation not on the face.** Walmart folds it into other operating activities; Mastercard's 2013-2016 cash flow tags a figure net of something else, left out by year bounds | Adjusted free cash flow, SBC to revenue | As gap 12 |
| 14 | **Alternatives that differ in definition.** An input's alternatives are meant to read one figure from several places, and some do not. Costco's gross profit is revenue less cost of revenue (membership fees in) from its statements and its own gross margin (membership fees out) from the KPI tables: 2,119 against 1,760 million in the first quarter of fiscal 2009. ASML's 2008 share repurchases read 0 from the statements' reprint and 87.6 million from the KPI | A ratio's trend across the first XBRL year: the series steps where the alternative changes, the first prints a year later than the values since decision 9 | Costco: **the statements' definition, taken by the owner (2026-12-26)**, membership fees in. Its company rows leave out the KPI alternative, so its gross profit starts with the statements in fiscal 2009, and diagnostic `21` shows its own gross margin 1.9 points below the ratio in every period. ASML's 2008 figure is the 87.6 million its 20-F prints for the purchase of shares in conjunction with conversion rights and stock options, read first by a company row |

Not gaps, by nature: gross margin for companies with no cost of revenue (Visa, Mastercard, SoFi), liquidity and inventory ratios for SoFi, inventory ratios for the eight companies that hold none, dividends for the seven that never paid one (0, by a condition). A `none` row or a condition in `ratio-input-sources.csv` records each, with its note.

**Fixed in the upstream fixes** (2026-12-27; what tuning and phases 3 and 4 found in the statement and KPI figures, each fixed where it lives, not in ratio code):

- Statements, by override rows:
  - Palantir's fourth quarter of 2020 diluted and basic EPS, the year less nine months across its direct listing (0.23 diluted, where it reported -0.08), and Tesla's fourth quarter of 2016 diluted EPS (-0.74, where it reported -0.78), deleted by `financial-rewrites.csv` rows as Uber's fourth quarter of 2019 is; the KPI's printed figure applies.
  - Tesla's fourth quarter of 2016 net income: its 2016 10-Qs tag only `NetIncomeLoss` and its 10-K `NetIncomeLossAvailableToCommonStockholdersBasic` beside `ProfitLoss`, so fact override 500216 clones the 10-Qs' figure onto the attributable concept and the year less nine months is -121.3 million, attributable to common stockholders, where `ProfitLoss` less `NetIncomeLoss` gave -219 with SolarCity's noncontrolling interests in. Its `net_income` reads that concept for 2016.
  - Alphabet's 2012-2013 cost of revenue, tagged only by legal entity in those 10-Ks: a company alternative reads costs and expenses less research, selling and general expenses and the 2013 investigation charge, 20,634 and 25,858 million, as the 10-Ks print it.
  - AMD's fourth quarter of 2024 depreciation and amortization: no sign, but a line its FY2024 10-K carved out of it, the amortization of acquisition-related intangibles, which the 10-K tags under the old `AdjustmentForAmortization` (fact override 1000219 reads it as `AmortizationOfIntangibleAssets`, as its 2025 10-Qs tag it). The quarterly stage's carved-line rule (AGENTS.md) gives the line the 2025 10-Qs' reprints, and the input adds it: 784, 769, 756 and 755 million in 2024. The rule gave 12 line-years at nine companies their quarters.
  - Moody's second- and third-quarter 2013 financing lines, filed with the other sign across the whole section, which the sign rule cannot flip since the section adds up either way: four concept rows with weights and fact overrides 1600001-1600004.
  - Palantir's FY2021 and FY2022 10-Ks swap the tags of option proceeds and debt proceeds (507 million of options as `ProceedsFromDebtNetOfIssuanceCosts`, 2020's debt proceeds as `ProceedsFromIssuanceOfCommonStock`, and in the FY2021 10-K 2020's common stock issuance as `ProceedsFromSaleOfOtherAssetsInvestingActivities`): fact overrides 1800208-1800212.
  - Costco's dividends in the fourth quarters of fiscal 2013-2016 (271, 311, 351 and 394 million): a refresh rule, not a row. The nine months a fourth quarter subtracts end 80 to 125 days before the year end, where a quarter's 80 to 100 had left Costco's 16- or 17-week fourth quarters without them. Its first quarters stay empty: the line opens at the second 10-Q, its first payment falling after the first quarter's end.
- KPIs, by mappings and one rule:
  - Moody's printed total debt of 2006-2008, in millions where its MD&A and supplements state no scale (mappings 1600511-1600512): 300.0, 1,159.9 and 1,467.7 million at the year ends. The unstated-scale rule had no anchor to read from those MD&As, since mapping 1600448 ignores their segment lines.
  - The three quarters derived below zero: a derived quarter below zero by its parts' rounding alone, in a series that never prints one, is zero (`_only_rounding`, AGENTS.md): NVIDIA's second quarter of fiscal 2009 and Moody's second quarter of 2001. TSMC's first quarter of 2005 is the "nil" its own report prints under "Increase in Treasury Stocks" (mapping 1900465 widened), where the 2006 reports' consolidated comparatives reprint 26 and (26) for the first two quarters.
  - SoFi prints total debt only in its average balance tables (an average balance, its interest and its rate), never at a period's end: mapping 2100247 ignores it, and `21` has no printed total for SoFi.
- Ratio input rows:
  - Meta's interest expense on one definition: interest on debt (`InterestExpenseDebt`) from 2022, which its 10-Qs tag and its 10-Ks tag beside the total, so 2023 reads 420 million in the quarters and the year; to 2021 the notes' total, interest on its finance leases.
  - Amazon's 2010 and 2011 long-term debt from the notes' `LongTermDebtNoncurrent` and current portion, 184 and 384 million (255 + 129 is the 384 `LongTermDebt` tags); no maturity table is tagged before 2012 to check it against.
  - Alphabet's diluted share count, its net income over its diluted EPS where it tags the count only by class (a `divide` row, `approximate`): revenue and free cash flow per share and EPS growth from 2003-2004 (gap 9).
  - ASML's 2008 repurchases, 87.6 million, the "Purchase of shares in conjunction with conversion rights of bond holders and stock options" its 20-F prints, where the statements' reprint read 0 (gap 14).
- Explained, not changed: Visa's fiscal 2012 10-K prints net interest income of 29 million under "Interest income (expense)", so that year reads -29 and its fourth quarter -57, after nine months of 28 million of expense; `21` lists them with the first quarter of fiscal 2011, and interest coverage has no value there. Mastercard's third quarter of 2013 interest expense, -3 million as printed; S&P Global's 2008-2009 stock-based compensation; four quarters that miss their year before XBRL and at TSMC and ASML (section 4).

**Left as they are:**

- Walmart's fiscal 2019 second-quarter bond issue of 15,851 million: the 10-Q tags it and presents it only in its debt note. Its cash flow role leaves the concept out, in presentation and calculation alike, so no statement row holds it, and no parser rule built on what the filing declares can add one. That year's quarters miss their year and the roll-forward skips them.
- Palantir's fourth-quarter 2020 diluted share count: backed out of the year it is 1,768 million, which `fourth_quarter_counts` refuses as more than a quarter off the third quarter's 905 (the listing's settlement of restricted stock units moved it), and as first printed it keeps the year's 979 million under a quote that says it was backed out, since its first two quarters of 2020 are reprints. `21`'s EPS check lists the quarter; a change to that guard is phase 4's rule, for the owner.
- Microsoft's fiscal 2020-2026 long-term debt, 5 to 11% under its maturity table: the unamortized discount from its debt exchanges, tagged under no concept the mappings read.
- AMD's IR workbooks print "Total debt" under bare year columns that no cell places; mapping 392 reads the rest.
- NVIDIA's fiscal 2010 to second-quarter fiscal 2012 weighted share counts in thousands, read on shares by the ratio inputs (section 5), kept as filed by the statements; AMD's second-quarter 2012 cover count, refused for its scale.
- Netflix's fourth quarter of 2002 and second quarter of 2003, dated by their filings weeks after their releases; the sign of a debt premium, until a filer tags one.

## 7. Data model

Migration `0012_add_ratios.py` (a new domain gets its own revision; later phases add their tables to it while it is unmerged, and edit it in place after). Tables registered in [pg_schemas.py](../filings/pg_schemas.py) and [core/schemas.py](../filings/core/schemas.py).

```
config.ratio_input_sources  from ratio-input-sources.csv, replaced by make overrides-load (built)
  id, company_id, input, alternative, source, statement, concept, weight,
  required, from_year, to_year, agrees_with, note
  -- agrees_with: an input the alternative's figure must agree with, within 1% (phase 3)

derived.ratio_inputs        one figure per input and period, with its source (built)
  company_id      int
  input           text
  granularity     text      -- 'quarterly', 'ttm', 'yearly'
  fiscal_year     int
  fiscal_quarter  int       -- 0 for a year
  period_end      date      -- null where no source dates the period
  value           numeric   -- as the statement tables show it
  original_value  numeric   -- as first printed; null for a reprint (decision 9)
  currency        text      -- null for counts
  source          text      -- of value: 'statement', 'kpi', 'calculated' (a sum of rows, a condition, a TTM),
                            -- 'price' (a market input, phase 5)
  alternative     int       -- the config alternative value came from
  original_source      text -- of original_value, where it has one
  original_alternative int  -- the alternative original_value came from; differs from alternative
                            -- where the value is a reprint and a KPI holds the first print
  concept         text      -- a statement concept, or the KPI key
  filing_id           int   -- of value
  original_filing_id  int   -- of original_value
  source_url      text      -- the filing or document of the first print, else of value;
                            -- for 'calculated', of each part
  source_quote    text      -- the print, or the arithmetic; both prints where they differ
  printed_on      date      -- the first print's document date, else value's: decides the share count (section 5)
  published_on    date      -- the period's earnings release, else its filing (section 8)
  approximate     bool      -- a stand-in on either basis: a count at a date read from a
                            -- weighted count (phase 4)
  PRIMARY KEY (company_id, input, granularity, fiscal_year, fiscal_quarter)

derived.period_ratios       one value per ratio and period (built)
  company_id, ratio, granularity, fiscal_year, fiscal_quarter, period_end
  value           double precision -- from the inputs as the statement tables show them
  original_value  double precision -- from the inputs as first printed
  numerator, denominator           numeric -- of value: a growth rate's span and the span
                                   -- a year before; an amount's denominator is null
  original_numerator, original_denominator  numeric -- of original_value
  currency        text             -- of a ratio that is an amount (free cash flow) or per
                                   -- share, else null
  approximate     bool             -- an input it reads is approximate (phase 4)
  PRIMARY KEY (company_id, ratio, granularity, fiscal_year, fiscal_quarter)

derived.valuation_bases     what a bar on or after effective_date is divided by (built in phase 5)
  company_id      int
  ticker_id       int
  basis           text             -- 'as_known', or 'restated' (every period as shown)
  effective_date  date             -- a calendar day; a bar takes the latest row on or before its own
  fiscal_year, fiscal_quarter      -- the latest period known on that day
  currency        text             -- of the amounts below
  split_factor    numeric          -- puts a close of the row's days on today's share count (section 5)
  shares, eps_ttm, dividends_ttm   -- on today's share count
  revenue_ttm, net_income_ttm, ebit_ttm, ebitda_ttm, fcf_ttm, ocf_ttm, repurchases_ttm
  equity, tangible_equity, total_debt, cash_and_investments, noncontrolling_interest
  approximate     bool
  PRIMARY KEY (ticker_id, basis, effective_date)

core.usd_exchange_rates     existing; gains daily rows (gap 2, phase 6)
```

Notes:

- **Size.** Measured 2026-12-27: 46 inputs, 91,622 input rows for 21 companies (4,360 a company), built in about 46 seconds; about 2.2 million at 500. `period_ratios` holds 101,609 rows (24,130 of them the 17 market ratios at period ends), in 5 seconds. `valuation_bases` holds 4,827 rows for 19 listings, about 127 a listing and basis, in 8 seconds: a row where a period is published, an amendment changes a base, a dividend goes ex or leaves the trailing year, a split goes ex, or a period goes stale, and only where a field changed. The plan's estimate was 300.
- **Why `ratio_inputs` is stored.** It is the audit trail: a ratio's API response names its inputs and their documents from it, and the diagnostic reads coverage from it. Ratios are a few divisions away, and storing them keeps the API a plain read like `/kpis`.
- **Why `valuation_bases` is wide.** One row holds every base of a day, so the query looks the row up once per bar. A row whose effective date is after today is a period going stale (section 8), which no bar reaches yet. A new market ratio from existing bases is a formula and no migration; a new base is a column, added to this revision while it is unmerged.
- **Values.** Inputs are exact `numeric` like the tables they come from. Ratios are floats, as the price factors are.
- **`effective_date` reads the other way round from `price_adjustments.ex_date`:** a base applies to bars on or after it, a price factor to bars before it. A row's `split_factor` is the factor of its own days, which a split's ex-date row starts.

## 8. The stages and the refresh

The package `filings/ratios/` (a pipeline in [test_architecture.py](../tests/test_architecture.py)): the input catalog in [catalog.py](../filings/ratios/catalog.py), the rules in [inputs.py](../filings/ratios/inputs.py), the record `RATIOS` in [stages.py](../filings/ratios/stages.py), appended to `PIPELINES` after `PRICES`:

| Stage | Reads | Does |
| --- | --- | --- |
| `ratio_inputs` (built) | `statement_lines`, `quarterly_kpis`, `yearly_kpis`, `filings`, `source_documents`, `document_cells` (the release rule), `stock_splits`, `tickers`, `price_series`, `price_actions`, `period_prices`; config `ratio_input_sources` | Resolves each input per quarter and year by the config's alternatives, each basis by the first alternative that applies to it (decision 9); derives TTM rows; dates each period's publication (`published_on`); puts per-share figures and share counts on today's count (phase 4); adds the market inputs `price`, `market_cap` and `dividends_per_share` from the first listing's period prices and actions, on today's count by the bases' splits (phase 5, [market.py](../filings/ratios/market.py)) |
| `period_ratios` (built) | `ratio_inputs` | Applies the catalog's formulas per granularity and basis, at every period an input has a row for ([period_ratios.py](../filings/ratios/period_ratios.py)), the market ratios at each period's last close from the market inputs |
| `valuation_bases` (built) | `ratio_inputs`, `year_to_date_lines`, `stock_splits`, `filings` (the first period end), `price_series`, `price_actions` | One row per listing, basis and calendar day a base changes ([valuation.py](../filings/ratios/valuation.py)): the day after each period's `published_on`, the day after each amendment (10-K/A, 10-Q/A) that changes a figure a base holds (as known only), each dividend's ex-date and the day it leaves the trailing year, each split's ex-date, and the day a period goes stale. A row is written only where a field changed. It reads no bar: a bar takes the latest row on or before its day, so a new bar needs no row |

For this `STATEMENTS` publishes `statement_lines` and `year_to_date_lines`, and `PRICES` declares `publishes=("price_adjustments", "period_prices")`. `KPIS` and `SPLITS` publish what is read. `raw`, `core` and `docs` tables are sources any stage may read. `RATIOS.follows` is `("financials", "kpi", "splits", "prices")`.

**When a period's figures take effect.** `published_on` is the date of the period's earnings release (decision 10, `release_of` in [core/releases.py](../filings/core/releases.py), the rule the price charts' earnings markers read), else the date its 10-Q, 10-K or 20-F was filed. The base takes effect the calendar day after it, not on it, because most releases come out after the close and the stored date has no time; a bar takes the latest base on or before its own day, so the first bar after the release is the first to read it. An amendment, which has no release, takes effect the day after its own filing date, on the as-known basis only: the restated basis already reads the amended figure from the period's first publication.

**Built (phase 5).** The rules [valuation.py](../filings/ratios/valuation.py) adds to the plan:

- **One basis.** The year and the year to date a year before must stand on one basis. They do where the filing's comparative is the year to date its own 10-Q filed, within rounding, or where the year's 10-K restated the year before it too (Apple's fiscal 2009 10-K/A, Uber's 2020 10-K). Otherwise the filing restated the year to date before on a basis the year's 10-K does not share (Microsoft's fiscal 2018 10-Qs, restated for the revenue standard its fiscal 2017 10-K predates), and the period takes its four quarters as first printed (`_one_basis`).
- **EPS.** A year to date of diluted EPS adds up only where the share count held: across SoFi's 2021 merger with its SPAC the year less a year to date gave 0.47 a share over twelve months of losses. So the filings' EPS stands only where it moved with net income, within 2 cents or 3% of the four quarters' EPS as first printed times the ratio of the two net incomes; otherwise the four quarters' sum, the trailing EPS most providers show.
- **A field carried.** A field the latest period has no figure for on a basis keeps the one of the quarter before it, up to three quarters back: a quarter printed only as a later filing's comparative has no first print (decision 9).
- **Stale.** A period is read for 465 days after its end at most (a year and the release rule's 100 days), by when the same quarter a year later is out: where nothing newer was published (Apple's fiscal 2001 fourth quarter, before its releases reach EDGAR), the bases have no figures and the ratios no value, rather than a trailing twelve months two years old. A period whose end the fiscal calendar does not give is not read.
- **Dividends.** The listing's own cash dividends from `raw.price_actions`, each on today's share count, count from their ex-date to the ex-date of the first dividend 357 to 372 days after it, else for 365 days (`trailing_dividends`). A fixed 365 days counted five payments or three wherever an ex-date moved a few days within the year: 50 one-day blips over the 21 listings, none now; each of Apple's Novembers now steps by the raise alone. A special dividend counts for the year after its ex-date (Microsoft's $3.00 of November 2004, section 3).
- **Shares and currency.** The shares are the latest period's `shares_outstanding` (section 5). A listing whose reporting currency is not its own (TSMC in TWD, ASML in EUR, both priced in USD) gets no rows until daily exchange rates exist (gap 2, phase 6).

**Trailing twelve months as known.** On each day a daily base's trailing twelve months are the last fiscal year plus this year to date less the prior year's year to date as the latest filing prints it (`year_to_date_lines`), the usual definition in financial analysis; after a 10-K, the year itself. Only filings published by that day are read:

- No day knows a figure that was not public.
- A restatement counts from the day the filing that prints it is published. A 10-Q that reprints last year on a new basis puts last year's year to date on it, and a 10-K/A or 10-Q/A replaces what it amends.
- Each filing prints both years to date on its own basis, so the two never mix, and no calculated fourth quarter is read.

Summing four quarters as first printed does mix them. S&P Global's 2012 quarters were filed with McGraw-Hill Education and its 10-K without (4,450 million), so its fourth quarter as first printed is -380 million: the third quarter of 2013's trailing revenue is 3,245 million summed, and 4,450 + 3,625 - 3,224 = 4,851 as known. Uber's 2020 is the same shape.

Measured on the 74 quarters of revenue, net income and diluted EPS a later filing restated (of 3,158 at the 21 companies): 65 were restated by next year's 10-Q, the day the quarter leaves the trailing twelve months; the other nine are fourth quarters, three restated by amendments (Apple's fiscal 2009 10-K/A, S&P Global's 2012 10-K/A) and six in years that moved, whose restated figure needs next year's 10-Qs. So a later restatement reaches a daily base through an amendment or a reprinted year to date, and both are read as filed.

What it cannot fix: a business discontinued in the middle of a year, which the 10-Qs take out of last year's year to date while the 10-K's year keeps it, until a recast 8-K or a 10-K/A is filed; providers' trailing twelve months have the same seam. Per-share figures follow the same arithmetic after the split step of section 5, and balances are the latest filing's. A period before the company's first XBRL filing, read from the KPI tables, and a 20-F filer's quarters (KPI quarters, no 10-Q) take the sum of four quarters as first printed, and a quarter there that only a later document printed (decision 9) leaves its trailing twelve months with no first print: the day's base keeps the last one it had until a period with four first prints is published.

`basis=restated` builds the same rows from every period as the statement tables show it (`value`: restated where the year moved onto later filings), dated where the period was first published, so it reads later restatements back into earlier days, as most providers' charts do. The statement tables hold one later version of a period (next year's reprint), so a recast made two years or more later is not in it.

**Every change reaches the ratios.** The group is cheap (frames in memory, no network, no model), so the rule is that it always runs last:

| What changed | Command | Ratios |
| --- | --- | --- |
| A new or re-ingested filing | `make ingest` | Its plain refresh runs every group in order, ratios last |
| An override, a parser or stage change | `make refresh COMPANY_IDS=` | Same |
| Documents, mappings, accepted prose facts | `make refresh` or `STAGES=kpi` | A field on the record, `Pipeline.follows`: `select_stages` adds a group to any selection that holds a stage of a group it follows. `RATIOS.follows` is `("financials", "kpi", "splits")` from phase 4, since the split step reads the published `stock_splits`, and phase 5 adds `prices`. So `STAGES=kpi` runs `kpi` then `ratios`, and `STAGES=splits` `splits` then `ratios` |
| `ratio-input-sources.csv` | `make overrides-load COMPANY_IDS=`, then `make refresh COMPANY_IDS= STAGES=ratios` | The group alone |
| A new bar | `make prices-ingest` | No write for the daily series: the query reads the bar. The ingest refreshes `prices` for the companies it changed, then `ratios` only where what they read moved: a bar that closed a fiscal period (a new `period_prices` row, so new period-end valuations) |
| A split or dividend | `make prices-ingest` | Same path: the listing's actions change, so `ratio_reads` moves and `valuation_bases` is rebuilt |
| A daily exchange rate | `make prices-ingest` | None: the query reads the rate |

A narrow statement refresh (`STAGES=quarterly_financials`) still leaves the KPI tables stale, as today, and the ratios it triggers are built on them; the `STAGES=kpi` that must follow rebuilds both. The guardrail in AGENTS.md becomes "statements, then KPIs, then ratios", with the last step automatic.

At 500 companies a daily `prices-ingest` would refresh every company's ratios for one new bar. **Built:** the ingest runs the `prices` group alone (`select_stages(..., follow=False)`) and then the `ratios` group for each company whose hash of what the ratios read of the prices moved (`ratio_reads` in [db/prices.py](../filings/db/prices.py): its listings' symbols and currencies, actions, split factors and period prices). A new bar inside an open fiscal period moves none of them; a bar that closes a fiscal period adds a `period_prices` row and does.

`isolated=True`: a failing ratios stage leaves its tables as they were and never blocks another group. A stage that reads a table a failed group of the same run was to build is not run either, and is listed with the failures (`_unbuilt` in [pipeline.py](../filings/refresh/pipeline.py)): with the KPI group failed, the ratios would have been built on the KPI tables of the run before. Ties are broken as everywhere (`ordering`): an input with two rows of one alternative on one period takes the first by label. A `SHUFFLE=` refresh equals a plain one for all three tables (checked on the 21 companies, 2026-12-27). It did not at first for `valuation_bases`: Costco's overrides make operating cash flow the parent of its non-cash lease expense, and the synthetic subtotal tied with the printed line in `year_to_date_lines` (section 4), which now takes the print.

## 9. The read path and the API

Daily ratios are one statement in [filings/db/ratios.py](../filings/db/ratios.py) (built), the `/prices` query with one more lookup:

```sql
WITH v AS MATERIALIZED (                           -- the bases, one array per column
  SELECT array_agg(effective_date ORDER BY effective_date) AS bounds,
         array_agg(split_factor ORDER BY effective_date) AS split_factor,
         array_agg(eps_ttm ORDER BY effective_date) AS eps_ttm,
         array_agg(shares ORDER BY effective_date) AS shares, ...
  FROM derived.valuation_bases WHERE ticker_id = :id AND basis = :basis),
d AS MATERIALIZED (
  SELECT b.trade_date, b.close::float8 AS close,
         width_bucket(b.trade_date, v.bounds) AS i  -- the base on or before the day; 0: none yet
  FROM raw.price_bars b, v
  WHERE b.ticker_id = :id AND b.trade_date BETWEEN :start AND :end)
SELECT max(trade_date),
       (array_agg(p / nullif(greatest(eps_ttm, 0), 0) ORDER BY trade_date DESC))[1] AS pe, ...
FROM (SELECT d.trade_date, d.close * v.split_factor[d.i]::float8 AS p,
             v.eps_ttm[d.i]::float8 AS eps_ttm, ... FROM d, v) x
GROUP BY date_trunc(:unit, trade_date::timestamp) ORDER BY 1;
```

A bucket takes its last bar's value, as a weekly or monthly price bar takes its last close; at `1d` the rows are selected without grouping. Only the ratios asked for are selected, each from the SQL expression the catalog holds beside its formula (`Ratio.daily`), which may name only `p`, the base columns and `case`/`when`/`then`/`else`/`end` (`_checked`), so no request text reaches the SQL. For a foreign filer a third lookup of the same shape will convert the bases by the day's rate (phase 6). Measured on the local database: Apple's five years weekly with `stats`, 47 ms for the request; every day of its history with ten ratios and `stats`, 11,602 rows, 182 ms; `/ratios/latest` for six tickers, 22 ms.

| Endpoint | Returns |
| --- | --- |
| `GET /ratios/catalog` | Every ratio: key, label, category, family (`period` or `market`), unit (`percent`, `multiple`, `days`, `usd`, `usd_per_share`), granularities, the formula as text, its inputs, display order |
| `GET /ratios/?ticker=&ratios=pe,ev_ebitda` | Daily market ratios, sampled (built) |
| `GET /ratios/periods?ticker=&granularity=` | Period ratios on the fiscal keys of `/kpis` and `/financials`, the market ratios at each period's last close among them |
| `GET /ratios/latest?tickers=` | Per ticker: the latest value of each market ratio and of each TTM period ratio. One query for a header or a watchlist, up to 100 tickers (built) |

`GET /ratios/` takes the `/prices` parameters with the same meaning and defaults: `range` (`1w` to `all`, default `1y`), `start`, `end`, `interval` (`auto`, `1d`, `1w`, `1mo`, `3mo`, `1y`), `max_points`. `ratios` is required, up to 10 market keys. `basis` is `as_known` (the default: the figures known each day) or `restated` (every period as shown, restatements read back). `stats=true` adds each ratio's minimum, maximum, mean and median over the window's days, not its sampled rows, and the latest value's percentile among them. Apple, five years monthly:

```json
{
  "ticker": "AAPL", "requested": "AAPL", "company_id": 1, "currency": "USD", "basis": "as_known",
  "range": "5y", "start": "2021-12-25", "end": "2026-12-24", "interval": "1mo",
  "columns": ["date", "pe", "ev_ebitda"],
  "rows": [["2021-12-31", 31.6524, 24.7537], ["2022-01-31", 28.9851, 22.7051], ..., ["2026-12-24", 38.4933, 29.4379]],
  "bases": [..., {"effective_date": "2026-11-12", "fiscal_year": 2026, "fiscal_quarter": 4, "approximate": false}],
  "stats": {"pe": {"min": 20.4615, "max": 42.602, "mean": 31.6957, "median": 31.7886, "percentile": 90.0398},
            "ev_ebitda": {"min": 15.7923, "max": 31.3239, "mean": 23.8529, "median": 23.8816, "percentile": 95.5378}}
}
```

Rows are arrays under `columns`, as `/prices` serves bars, so one ECharts `dataset` can hold the price and the ratios. A value keeps six significant digits (a market cap of 5.02 trillion is no longer every digit). A null is a day with no base yet, a stale base, or a denominator at or below zero. `bases` lists every day inside the window on which a base changed: a period taking effect, an amendment, a dividend going ex or leaving the trailing year (Apple's 2026-11-12 above), a period going stale; a new period is where `fiscal_year` and `fiscal_quarter` change, which the chart marks.

`GET /ratios/latest` takes `tickers` (up to 100), optional `ratios` (market and TTM keys; all of both by default) and `basis` (of the market ratios). Per ticker: `date` (its last bar), the fiscal period of the base in effect that day and `approximate`, `market` (each market ratio on that bar) and `ttm` (each TTM period ratio at its latest period with a value, with that period, `period_end` and `currency`). Apple on 2026-12-24: P/E 38.49 on the fiscal 2026 base, return on equity 142.3% for the TTM to fiscal 2026's fourth quarter.

`GET /ratios/periods` (built, [api/ratios.py](../api/ratios.py)) takes `ticker`, `granularity` (`quarterly`, `ttm`, `yearly`, required), optional `ratios` (comma-separated; every ratio of the granularity by default), `fiscal_year_start`, `fiscal_year_end`, `basis` (`restated`, the default: the inputs as the statement tables show them; `original` returns every period as first printed and leaves out a period with no first print, as on `/financials`) and `components=true`. It returns one series per ratio with values, shaped like a `/kpis` series: `ratio`, `label`, `category`, `unit`, `granularity`, `basis`, and per period `fiscal_year`, `fiscal_quarter` (0 for a year), `period_end`, `value` (on the basis asked), `original_value`, `currency` (of an amount) and `approximate`. With `components=true` each value adds its `numerator` and `denominator` on that basis and every input row it read: the input's key and label, its granularity and period (an average reads the balance a year before too), its value on the basis, `source`, `source_url`, `source_quote` and `source_link` from `ratio_inputs`, so a reader can follow any ratio to the documents. A market ratio there is the period's last close over the period's own inputs, a different reading from the daily series, which divides each day by the latest period published by then.

`GET /ratios/catalog` (built) lists every ratio: `key`, `label`, `category`, `family` (`period` or `market`), `unit`, `granularities`, `formula`, `inputs`, `display_order`, `description`.

Errors follow the existing routers: 404 for an unknown ticker or a company with no priced listing (daily only, "No prices for X"), 422 for an unknown ratio, a ratio asked at a granularity it is not computed for (`roe` quarterly), a period ratio asked of the daily endpoint ("Not a market ratio, served by /ratios/periods"), no ratio or more than ten, more than 100 tickers, and the `/prices` range errors. The daily response carries an `ETag` built from the listing's price version, a digest of its `valuation_bases` rows and the resolved request (window, interval, basis, ratios, `stats`), and `/ratios/latest` one built from its content, both with `Cache-Control: max-age=60`; an `If-None-Match` that matches gets a 304.

stonks-ui (separate repo and PR): a ratios page per company from `/ratios/catalog`, period ratios drawn like KPI cards, a valuation chart on the price chart's range buttons with the mean and a band from `stats`.

## 10. Diagnostics

`sql/diagnostics/21_ratios.sql`, every section with `company_id`. Built in phase 1:

- inputs with no figure in any period and no `none` row (a concept the lists lack, or a line the company does not print);
- gaps inside an input's series: a quarter or year in which the company's other inputs have figures and this one has none (employees read by year only; dividends and buybacks only inside a year that has the figure, since a year with none prints no line);
- negative figures of inputs that are positive by definition (a payment, an expense, a balance);
- four quarters of a flow that miss the 10-K's year by more than 1% and two million;
- inputs whose rows of one company are in two currencies;
- companies whose revenue quarters in `quarterly_kpis` have no revenue row in `ratio_inputs` (a ratios group that did not run);
- coverage: per company and input, its quarters and years, the first and last, and the alternatives used, which section 4's table counts from 2010; and the rows with no first print and those whose first print comes from another alternative than their value (decision 9).

`18_override_coverage.sql` lists `ratio-input-sources.csv` rows whose concept or KPI no line of the company carries (a company row that repeats a global row is not listed).

Built in phase 2:

- companies with inputs and no period ratios (the stage failed or did not run);
- ratios outside bounds only a wrong scale or a misread input crosses: a share of revenue below -1000% or above 300%, a current or quick ratio above 100, days below zero or above 1,000, an asset turnover above 20, liabilities above ten times the assets. A small denominator gives large values that are right (Tesla's 2012 capital expenditures at 218% of revenue, Palantir's 2020 stock-based compensation above its revenue, Uber's 145% net margin in the first quarter of 2018 on a divestiture's gain), so returns, growth and coverage are not bounded. None crosses them today;
- the ratio as first printed against the KPI of the same key (`gross_margin`, `operating_margin`, `effective_tax_rate`, `revenue_growth`, `free_cash_flow`), summarized per company, ratio and granularity: the periods compared, those off by more than half a point (1% for free cash flow), and the mean and spread of the difference. A steady offset is a definition (Costco's and Walmart's gross margins, most companies' free cash flow); a few periods off is a figure to read. Measured (2026-12-26): 59 rows at 20 companies, all definitions or growth on first prints across a change of basis (Apple's fiscal 2010 on fiscal 2009 before its restatement, Microsoft's 2018 across ASC 606, S&P Global's after 2012);
- ratios a company has in no period (an input missing or `none`, interest expense printed net).

Built in phase 3 (measured 2026-12-26 on the 21 companies):

- long-term debt more than 1% off `debt_principal_net`, the maturity table less the unamortized discount, at year ends, with the alternative taken, so a year whose notes' part was refused shows on the balance sheet's: 58 rows at 11 companies, all on the balance sheet's alternative. Most are a discount the mappings do not read (Microsoft's fiscal 2020-2026, 5 to 11% under) or a current portion the balance sheet prints as short-term debt (AMD's 2021, 2023 and 2025, whose total debt is right). Tesla's from 2014 (convertible notes carried below principal; its 2016 reference read a thousand times small), ASML's 2010-2014 (3 to 11% over) and Moody's 2010 (178%) are still to read;
- debt that moved unlike the debt issued less repaid (`debt_net_issuance`), by more than 10% of the larger balance and 500 million, on long- and short-term debt (leases come without cash): 28 rows when it was written, 11 years and 17 quarters (27 since the upstream fixes), a quarter read only in a year whose four quarters of issues and repayments add up to the year's. Of 253 company-years, 212 are within 5% and 242 within the bounds. The rest are debt assumed in acquisitions (AMD's 2022 Xilinx notes, S&P Global's 2022 IHS Markit notes, Tesla's 2016 SolarCity, Broadcom's 2016 and 2024), Uber's 2019 conversions, leases inside Alphabet's debt line in 2019-2020 and leaving it in its fourth quarter of 2024 (2,785 million, as the FY2024 10-K reports them apart), and Palantir's 2021 option proceeds (section 6, fixed in the upstream fixes); Amazon's 2013 and nine of its quarters, Tesla's 2013 third and fourth quarters and SoFi's 2024 are still to read;
- long-term debt above `debt_principal_net` by the finance leases, or by the current or noncurrent part the lease note tags, within a million or 0.5%, in a period whose total debt adds the leases beside it: a debt line holds them and they count twice. 3 rows when it was written, Broadcom's fiscal 2025 10-Qs (the noncurrent leases, 11, 7 and 7 million), none since its company rows subtract them. Only a period with a maturity table is compared;
- total debt less short-term debt against the total of long-term debt and finance leases the debt note tags (`us-gaap:LongTermDebtAndCapitalLeaseObligationsIncludingCurrentMaturities`, Alphabet's alone), off by more than 1% and a million: 3 rows when it was written, Alphabet's 2024 10-Qs, none since they read that total;
- fair value outside 0.6 to 1.4 times long-term debt: 20 rows. Alphabet's 2013-2016 and S&P Global's 2011-2012 tag the fair value of all their notes beside a carrying amount without the current part the balance sheet prints as short-term debt; Tesla's 2013-2014 convertible notes trade far above or below their carrying amount; Visa's third quarter of fiscal 2016 (0) and Tesla's third quarter of 2013 (1.12 million) are tags at the wrong scale;
- interest expense outside 0.3% to 15% of average debt, yearly, where the average is over 100 million: 3 rows, Tesla's 2011 and 2012, whose interest was capitalized, and Alphabet's 2010 (0.29%: 5 million on commercial paper first issued that year), read from the notes since phase 4;
- `total_debt` as first printed more than 2% off the company's own printed total debt (the KPI `total_debt`, which the input never reads), per company: Netflix's 18 periods, AMD's 68, S&P Global's and Walmart's 2 agree. When it was written Moody's 4 of 61 were its prints read at scale 1 and SoFi's 23 of 25 an average balance; since the upstream fixes Moody's agree and SoFi has no print (section 6), and the section is empty.
- shares outstanding more than 10% off the period's weighted basic count, both on today's share count, the approximate ones left out (phase 4): 28 rows, all explained. Listings and mergers move the count at a date ahead of the weighted one (Tesla's 2010, Meta's 2012, Uber's 2019, Palantir's 2020 and SoFi's 2021 listings; Tesla's 2016, Broadcom's 2016 and 2023, AMD's 2022 and S&P Global's 2022 mergers; AMD's 2016 and SoFi's 2025 share issues), and Tesla's covers from its fourth quarter of 2025 count the 424 million restricted shares of its 2025 performance award, issued and unvested, which EPS does not;
- diluted EPS more than 5% and 3 cents off net income over diluted shares, both on today's count, each basis alone (phase 4): 40 rows. Definitions: preferred dividends (SoFi's 2020-2024, Broadcom's fiscal 2020), income allocated to participating securities before a listing (Meta's 2011, Uber's 2018 as restated), interest added back on convertible notes (AMD's fourth quarters of 2010 and 2020), a loss quarter's count (S&P Global's fourth quarter of 2014), and Tesla's fourth quarter of 2010, its year of listing. Two were statement figures, Palantir's fourth quarter of 2020 and Tesla's of 2016, deleted in the upstream fixes (section 6): 38 rows since. Palantir's stays, on the KPI's -0.08: its fourth-quarter diluted count backs out to 1,768 million on the restated basis, which the rule refuses as more than a quarter off the third quarter's 905 (its listing's settlement of restricted stock units moved it), and as first printed it keeps the year's 979 million, since its first two quarters of 2020 are reprints, under a quote that says it was backed out. Before the thousands and fourth-quarter rules it listed 57, NVIDIA's fiscal 2009 to 2012 among them.

The four-quarters section compares a weighted count's trailing twelve months, the mean of its quarters, with the year: with the fourth quarter backed out by days they agree within 1%, and none is listed. The input KPIs are left out of `17` and `19` (from phase 4 also of 17's flow and placement sections, which had listed them), and `18` checks a `tagged` row as it checks a `kpi` one.

Built in phase 5, with decision 10 (measured 2026-12-27 on the 21 companies):

- periods with no `published_on`, by company and span: 5 rows, Amazon's 1997-1999 years (letters only), Netflix's second quarter of 2003 and Moody's 2000-2002, each printed only in an IR report its feed dates on the quarter's end, with no release or filing stored;
- quarters dated by a release whose tables print none of the quarter's results (the rule's fallback), beside the first day a KPI print of the quarter is quoted from: 48 rows. Right where the release prints in prose or images: Tesla's letters of the fourth quarter of 2020 to the first of 2023, Microsoft's fiscal 2005-2008 releases, whose tables the parser does not date by quarter, Costco's first quarters of fiscal 2016-2018, Visa's fiscal 2018-2020 releases. Not yet read: ASML's 2002-2005 quarters, AMD's first two of 2001 and NVIDIA's second quarter of fiscal 2007, whose first KPI print is quoted from a document months later, so their own release may not be stored and the day taken another 6-K or 8-K.

Built in phase 5, with the valuation (measured 2026-12-27):

- the plausible-range section reads the market ratios at period ends too: a market capitalisation or enterprise value above 20 trillion or below 10 million, a price or EV to sales above 1,000, a dividend yield above 50%, a buyback yield above 100% (a price per depositary receipt over ordinary shares, a count or a dividend at another scale). Earnings multiples are left out, since near zero earnings they are large and right: a P/E above 1,000 would list 10 periods, all such (Amazon's 2012 and 2013, Tesla's 2020, Netflix's 2003-2004, Meta's 2012). None crosses them. A dividend yield above 10% is a special dividend or a return of capital (Microsoft's $3.00 of November 2004, ASML's 2007 and 2012 repayments);
- each period's first as-known daily base against its four quarters as first printed, where revenue or net income differ by 5% and a million, or diluted EPS by 5% and two cents: 6 rows, all a year to date restated on its annual report's basis while the quarters mix two (Apple's first and second quarters of fiscal 2010 after its fiscal 2009 10-K/A for the revenue standard, 46,708 million of revenue against 42,053 summed; Uber's second and third of 2021, whose 2020 10-K already stood on the new basis) or reprinted without a business discontinued later (S&P Global's second and third of 2012). A base far off elsewhere is a year to date read from the wrong line;
- the market inputs are left out of the release sections, since a close dates itself.

The splits the bases' closes are put across are diagnostic `20`'s comparison of the two lists (section 5, rule 3): 3 rows after the companies' first filings, Alphabet's 2014 pair, S&P Global's 2026 spin-off and ASML's 2012 consolidation, each reconciled by rule 3.

Later phases add:

- a ratio that changes by more than a factor of three between neighbouring periods with no split or acquisition in its inputs;
- `approximate` values, counted per company;

## 11. Tests

No test touches the network. By level, in the style of the price tests:

| Level | Holds |
| --- | --- |
| Catalog | Every ratio has a formula, a unit, its inputs exist in the catalog and the global config, a combination's parts at its granularities, no trailing twelve months read of a balance; keys unique (built). Each market ratio's SQL expression runs in the daily query, and names only the close and the bases (built, phase 5) |
| Input rules | Alternatives in order; a sum with a missing part; company rows replacing global; `none`; both bases; a statement reprint with no first print, which a KPI of the period's own documents gives; a KPI reprint and a KPI from a later document with none, a document that names its period counted as its own whenever it came out; a sum with a reprinted part with no first print; a first print in another currency not taken (built); a tagged figure read only beside a statement that prints no line at its amount, never for a period whose statement the tables lack; an alternative that must agree taken where it does, quarters following the year ends on both sides and the last year end after it; a quarter short of a material part of a sum with no sum; a `none` row bounded by years beside the global rows; a magnitude read without its sign; the loader's checks of `tagged` rows, `agrees_with` and bounded `none` rows (built, phase 3); TTM needs four consecutive quarters, also across a 53-week year; the share-count step across one and two splits |
| Share counts (built, phase 4) | A per-share figure and a count put across every split after their own print day, each basis on its own, a restated value on its restating filing's count; a cover count by class added up, a count tagged without a class beside them added as a class, a total beside them not; a count at a date ten times its weighted count refused for the next alternative; a weighted count in thousands read on shares by net income over EPS; a fourth quarter backed out of its year by days, refused far off the third quarter; a cover fact placed in its filing's own period by the KPI stage; the readers keep the cover's count and record their version; EPS growth and CAGR on one share count, per-share ratios, the net buyback rate |
| Ratio rules | Each kind of formula on a small frame (a margin, a return over an average, days over a 53-week year, growth and CAGR, ROIC's tax rate bounds, the cash conversion cycle, an amount and its currency); averages with a missing opening balance; zero and negative denominators; net cash kept; the two bases alone; two currencies (built) |
| Valuation bases (built, phase 5) | A base effective the day after a release; trailing twelve months as known, the year plus the year to date less the one before; a restated comparative falling back to the four quarters as first printed; an amendment effective the day after its filing, as known only; the restated basis reading the tables' figures from first publication; the EPS rule; a per-share figure filed before a split on today's count; a split's row from the provider's ex-date with the factor of its days, and a provider's split the filings do not show moving no close; a period going stale; dividends leaving for their successor a year on; a listing in another currency with no bases; the rows before the first bar; a row only where a base changes. `year_to_date_lines`: each filing's year to date and comparative, the concept dedup kept beside a partial one (Tesla), the printed line beside a rollup of it (Costco). The split list: a split both lists hold on the provider's date, a pair of two ratios, a provider's split after the first period left out and one before kept, a filings' split alone; factors as old over new of the splits after a day. Shuffled inputs give the same rows (a `SHUFFLE=` refresh) |
| Database (built, phase 5) | 0012 up and down; the daily query by day, week and year, a bucket taking its last bar; a day before the first base is null; a loss gives a null P/E, an equity at zero a null P/B; the base row's split factor read, not the price charts'; the basis; the window and the statistics; `latest` on each listing's last bar, a listing with no base; the latest TTM period ratio; the prices' `ratio_reads` hash moving with what the ratios read and not with a bar |
| API | `/ratios/catalog`; `/ratios/periods` defaults, `basis`, `components` and its input rows, 404 and 422 cases (built); the KPI page's reader leaves out the KPIs of category `input` (built, phase 3); `/ratios/` rows under columns with the bases in the window, `stats` and `basis`, the `ETag` moving with the bases and a 304, the refusals; `/ratios/latest` with its defaults and refusals; the catalog's market family (built, phase 5) |
| Architecture | The new layer; `statement_lines` keeps its columns; no ratios stage declares a statement table; `follows` selection |
| Known values | Apple's fiscal 2025 gross margin, ROE and year-end P/E against the figures its 10-K gives; Tesla's P/E across its 2022 split is continuous; a company with losses has no P/E in those quarters |

Guardrails: the refresh snapshot of every company equal before and after for every existing table (`make refresh-snapshot`, `make refresh-compare`), and a `SHUFFLE=` refresh equal to a plain one for the new tables.

## 12. Implementation phases

Each phase is one PR, green on `make all`.

1. **Inputs (built, 2026-12-26).** Migration 0012, `statement_lines` in `published.py`, `ratio-input-sources.csv` with its loader checks, the `ratio_inputs` stage, the `RATIOS` record with `follows`, diagnostic `21`'s coverage sections. The coverage table of section 4 is measured from `derived.ratio_inputs`, with the global concept lists tuned on the 21 companies. AGENTS.md gains the ratios group, its file, its tables and diagnostic `21` in this phase, not in phase 7. Decision 9 is built in this phase too: a reprint has no first print, and each basis takes its own alternative.
2. **Period ratios (built, 2026-12-26).** The catalog, the `period_ratios` stage (fundamentals only), `/ratios/catalog` and `/ratios/periods`, diagnostic `21`'s ratio sections. 34 ratios of section 3's first table for all 21 companies, 66,717 rows, with no new data; the per-share ratios, EPS growth and the net buyback rate move to phase 4.
3. **Debt (built, 2026-12-26).** `total_debt` is the sum of three inputs, each read once, else 0 where a balance sheet prints total assets and no debt:
   - `long_term_debt`: notes, bonds and term loans with their current portion, at carrying amount, from 17 balance sheet concepts, and the current portion the notes tag where no balance sheet line prints it, in an alternative that must agree with the maturity table;
   - `short_term_debt`: commercial paper, bank borrowings and lines of credit from six balance sheet concepts, else the commercial paper or short-term borrowings the notes tag;
   - `finance_lease_liabilities`: nine balance sheet concepts (an IFRS filer's lease liabilities among them, TSMC's), else the lease note's total, its current and noncurrent parts, before ASC 842 the capital leases' and their parts, else the undiscounted payments less the interest in them (Costco's fiscal 2022 and 2023). Always counted (decision 5).

   The notes' figures are 24 global KPIs of the new category `input` (decision 6), mapped from the `xbrl` documents; the KPI page, `17` and `19` leave them out. A ratio input reads one with the new source `tagged`, only in a period whose balance sheet the statement tables hold and only where none of its lines prints the amount, so the second tags of a printed amount (NVIDIA's, AMD's, Tesla's and Microsoft's) are never added. `agrees_with` holds the alternative to `debt_principal_net`, the maturity table (`debt_principal`) less the unamortized discount and costs (`debt_discount`), within 1%. A concept that spans two blocks is read in one, and a `none` row bounded by years takes the other out for those years (section 4). Company rows for Alphabet, Amazon, Tesla, Netflix, AMD and Broadcom, and the roll-forward's own concepts for Tesla, Amazon, Microsoft and AMD.

   Built otherwise than planned:
   - A quarter after the last year end follows that year end alone, where the plan wanted a year end on both sides: the current quarters could otherwise never take a part from the notes.
   - A quarter of a sum that lacks a material part has no figure (section 4). Amazon's 16 quarters of 2011-2017 and Costco's 28 of fiscal 2011-2027, whose 10-Qs fold their finance leases into other lines and tag none, have no total debt instead of one without leases. Tesla's 2015 10-Qs print their debt under two concepts of their own, now read: 2,509, 2,620 and 2,605 million where they read 0.
   - The roll-forward reads one input, `debt_net_issuance` (46 cash flow concepts), where the plan had `debt_issued` and `debt_repaid`, and a quarter only in a year whose four quarters add up to the year.

   Measured (2026-12-26, 2010-2025): total debt rose in 94 of 330 company-years at 12 companies and fell in none (section 4). Debt to equity, net debt to EBITDA and ROIC changed in 1,082 rows, 137 of them lost with the quarters above, and no other ratio changed: Microsoft's fiscal 2025 debt to equity is 0.26 where it was 0.13, Amazon's 2023 0.39 where it was 0.29. The five debt sections of `21` are in section 10. Proven by snapshots of every company before and after, and a shuffled refresh against a plain one.
4. **Share counts (built, 2026-12-27).** `dei:EntityCommonStockSharesOutstanding` kept by both tagged-fact readers, the company facts and the instance documents of all 21 companies read again (the instance documents record their reader's `VERSION`), cover facts placed in their filing's own period by the KPI stage, four global KPIs of category `input` (the cover's and the balance sheet's shares outstanding, interest expense, interest on debt) with 12 global mappings and two of companies' own (Alphabet's Class C, Palantir's Class F), the source `members`, the input `shares_outstanding` with `approximate`, the split step of section 5 on `effective_date`, trailing twelve months of per-share flows and weighted counts, and eight ratios: EPS growth, its 3- and 5-year CAGR, revenue, free cash flow, book value and tangible book value per share, and the net buyback rate. Interest coverage now reaches Apple, Alphabet, Microsoft and Moody's. `RATIOS.follows` gains `splits`.

   Built otherwise than planned:
   - A split divides the prints before its effective day, not before its first print on the new count (`by_date`): a filing made after a split restates for it (section 5).
   - A count tagged without a class beside class members is a class of its own (section 5); in every period the 21 companies tag both, it was.
   - Weighted counts are read on shares where the filer tagged them in thousands, and their fourth quarter is backed out of the year (section 5); a count at a date at another scale than the weighted one does not apply. The diagnostics found all three.

   Measured (2026-12-27): `ratio_inputs` 77,292 rows to 83,383, none lost; 2,349 changed, all share counts and diluted EPS (738 basic, 738 diluted, 873 EPS), put on today's share count: Apple's fiscal 2013 diluted EPS 1.42. `period_ratios` 66,580 to 77,479, every new row one of the eight ratios or interest coverage, no existing value changed; 332 approximate. The KPI tables gained only the four input KPIs' rows (4,195 quarters, 1,179 years); every other KPI row is unchanged but for its document cell's id, re-extracted. The statements' tables are unchanged. Proven by snapshots of every company before and after, and a shuffled refresh against a plain one.
5. **Valuation (built, 2026-12-27).** First the release rule of decision 10, for the four readers at once (the price charts' earnings markers, the IR documents' dates at ingest, the splits' fiscal places, `published_on`), with its fallbacks tuned for TSMC, Tesla's image letters and Costco's 16-week quarters, and a fallback for an IR document dated on its period's end (section 6, gap 11). Then `PRICES.publishes`, `year_to_date_lines` in `published.py`, the market inputs `price`, `market_cap` and `dividends_per_share`, the 17 market ratios at period ends, the `valuation_bases` stage on both bases (as known, restated), the daily query with `basis`, `GET /ratios/` and `/ratios/latest`, and the ingest's narrowed trigger. `RATIOS.follows` gains `prices`. The 19 USD filers; TSMC and ASML have a price and dividends and nothing over a market cap (phase 6). Tesla's company rows make its share repurchases 0 where its cash flow statement prints, since it has never bought its stock back.

   Built otherwise than planned:
   - A base takes effect on a calendar day, the day after its release, and a bar takes the latest base on or before its day: the stage reads no bar, and a new bar needs no row.
   - The two split lists are reconciled rather than a listing refused (section 5, rule 3), and the close takes the bases' splits, stored on each row, not the price charts' factors: S&P Global's spin-off had put its closes before July 2026 5.4% low beside its EPS.
   - A dividend leaves the trailing year on its successor's ex-date a year on, not after 365 days: a fixed year counted five payments or three for a day wherever an ex-date moved (section 8).
   - A period goes stale 465 days after its end, and a field carries over up to three quarters; the year to date stands only on the annual report's basis, and the filings' EPS only where it moved with net income (section 8).
   - `year_to_date_lines` takes the concept dedup kept and the printed row before a rollup of it, without which Costco's operating cash flow depended on row order.
   - The plausible-range check leaves earnings multiples out (section 10).

   Measured (2026-12-27): `ratio_inputs` 83,383 rows to 91,622, none lost: 4,197 dividends, 2,363 prices and 1,522 market caps, and Tesla's 157 repurchases; the release rule moved 5,251 rows' `published_on` (section 6, gap 11). `period_ratios` 77,479 to 101,609, every new row one of the 17 market ratios (P/E at 19 companies, TTM and yearly), no existing value changed. `valuation_bases` 4,827 rows for 19 listings. The statements', KPIs', splits' and prices' tables are unchanged. Proven by snapshots of every company before and after, and a shuffled refresh against a plain one.
6. **Foreign filers.** Daily exchange rates, `ordinary_per_unit`, the conversion in the query. TSM and ASML. ASML's 2007 consolidation (8 for 9, with a capital repayment) is before its first XBRL year and still puts its earlier closes on the new count, where its EPS as filed is not (section 5, rule 3): read it before ASML gets bases.
7. **Skills.** `AGENTS.md` and `README.md` were completed with phase 5. Left: diagnostic `21` in the review-company skill (how to read each section, and which rows are not defects), and a step in onboard-company (a new company's `ratio-input-sources.csv` rows, then `21` before the company is done).
8. **UI** in `~/Git/stonks-ui`: a ratios page per company from `/ratios/catalog`, period ratios drawn like KPI cards, and a valuation chart on the price chart's range buttons with the mean and band from `stats`.

Phases 1 to 3 needed nothing that was missing; phase 4 needed the cover's count, read again from EDGAR; phase 5 the prices pipeline's bars and actions. Phase 3 came before valuation, since enterprise value carries any error in debt, and phase 4 before it, since market cap carries any error in the count.

**The order of what is left** (2026-12-27):

1. **Phase 5 merged** (PR #139).
2. **Upstream fixes**, one PR, **built** (2026-12-27; what each became is section 6, "Fixed in the upstream fixes"). The figures section 6 listed as found while tuning and in phases 3 and 4, each fixed where it lives, not in ratio code, and checked with `21`:
   - Statements, by override rows (the fix-statements skill): Palantir's fourth quarter of 2020 diluted EPS, deleted by a `financial-rewrites.csv` row as Uber's fourth quarter of 2019 is, so the KPI's -0.08 applies; Tesla's fourth quarter of 2016 net income, read on one concept for the year and the nine months; Alphabet's 2012-2013 cost of revenue; the signs of Visa's fiscal 2012 fourth-quarter interest, AMD's fourth-quarter 2024 depreciation and Moody's second- and third-quarter 2013 repurchases; Palantir's option proceeds tagged as debt issued. Walmart's fiscal 2019 second-quarter bond issue, which the parser never stored, was to be a parser fix (the debug-pipeline-code skill); its 10-Q presents the concept only in its debt note, so it is left as it is.
   - KPIs, by mappings (the fix-kpis skill): Moody's printed total debt of 2006-2008 at its scale; Costco's dividends in the first and fourth quarters of fiscal 2013-2016; the three quarters derived below zero (NVIDIA's, Moody's and TSMC's); SoFi's printed total debt, read on its own definition or left unread with a note.
   - Ratio input rows: Meta's interest expense on one definition across its 10-Qs and 10-Ks; Amazon's 2010-2011 long-term debt from the notes, checked against the maturity table; Alphabet's diluted share count as its net income over its diluted EPS, `approximate` (gap 9); ASML's 2008 repurchases from the figure its 20-F prints (gap 14).
   - Left as they are: Netflix's fourth quarter of 2002 and second quarter of 2003, dated by their filings weeks after their releases (late, never early); the sign of a debt premium, until a filer tags one; Microsoft's fiscal 2020-2026 long-term debt under its maturity table, an unamortized discount it tags under no concept the mappings read.
3. **Phase 6**, so all 21 companies have market ratios.
4. **Folded balances** (gaps 12 and 13): intangibles, goodwill, receivables, payables and stock-based compensation where a face line folds them in, read from the notes' tags as global KPIs of category `input`, as phase 3 read the debt parts. It fills tangible book value, the receivable and payable turnovers and `sbc_to_revenue` at eight companies.
5. **Phase 7.**

Phase 8 can start in stonks-ui at any time after step 1. The forward ratios (forward P/E, PEG) wait on the estimates pipeline's `forward_bases` ([estimates.md](estimates.md), its phase 5), and are then one more input and two catalog rows. Decision 11 (section 13), the cash conversion cycle where a company holds no inventory, is the owner's and open.

## 13. Decisions for the owner

Each with the plan's default. The owner took every default on 2026-12-26, changed decisions 2 and 5 the same day, and took decisions 9 and 10, which tuning the inputs raised. Decision 11 is open.

| # | Decision | Default | Alternative |
| --- | --- | --- | --- |
| 1 | When a period's figures take effect on the daily series | The first trading day after the earnings release, else after the filing | The filing date always: stricter for balance sheet inputs a release may omit, later by days to weeks |
| 2 | Basis | **Changed by the owner (2026-12-26): daily ratios as known that day** (the last fiscal year plus the year to date less the prior year's as the latest filing reprints it; a restatement counts from its filing day), `basis=restated` as an option; period ratios on both bases (shown and as first printed) | The plan's first default: daily ratios as first printed, which sums quarters filed on two bases (S&P Global's 2013). Or as restated only, which reads restatements into days that did not know them |
| 3 | Share count for market cap | Shares outstanding, every class at the priced listing's close | The weighted diluted count: needs no new data, overstates by the dilution and lags buybacks |
| 4 | Cash in EV and net debt | Cash and current marketable securities | Add long-term marketable securities (Apple's net cash is mostly there) |
| 5 | Leases in debt | **Changed by the owner (2026-12-26): finance leases always count, wherever the balance sheet prints them**; operating lease liabilities left out. An IFRS filer's lease liabilities count, since IFRS 16 has no operating leases (TSMC) | The plan's first default: finance leases only where printed inside debt, which left out Microsoft's 66.6 billion and Amazon's 12.3 billion while counting Tesla's and Walmart's. Or operating leases too |
| 6 | New inputs from tagged facts (`shares_outstanding`, `interest_expense`, the debt parts of phase 3) | Global KPIs with a new category `input`, which the KPI page does not draw: the KPI pipeline already ranks prints, places periods and keeps sources | The ratios stage reads `document_cells` itself, repeating those rules |
| 7 | A narrow refresh pulling the ratios group in (`follows`) | Yes | Document it as one more step, like `STAGES=kpi` today |
| 8 | Ratios that are also KPIs (gross margin, operating margin, tax rate, revenue growth, free cash flow) | Both exist, compared in the diagnostic | The ratio reads the KPI and computes only what no KPI gives |
| 9 | A period whose value is a reprint (a statement figure first printed as a later filing's comparative, a KPI taken from one, a KPI from a later document) | **Taken by the owner (2026-12-26), built in phase 1: a reprint is no first print, and each basis takes the first alternative that applies to it on that basis**, so a reprinted period takes its first print from a KPI the period's own documents printed (Apple's first quarter of fiscal 2009: 11,880 million shown, 10,167 as first printed). The two bases of a row can then come from two alternatives, which `original_alternative` names | Take the first print from the next alternative and keep one alternative per period for both bases, by the value's; or give every reprint no first print and read no KPI for it, which drops each company's first year from the as-first-printed basis |
| 10 | The release that dates a period | **Taken by the owner (2026-12-26), built first in phase 5: one stricter rule for every reader**: the first 8-K or 6-K after the quarter's end whose own tables print a three-month figure of the quarter on a revenue, income or per-share row, else the first 8-K or 6-K, as today (section 6, gap 11) | A rule for the ratios alone, which would put a P/E step and the price chart's earnings marker on different days; or the first document the KPI tables read the quarter's revenue, net income or EPS from, exact by construction but unavailable to the ingest, which dates IR documents before the KPI refresh |
| 11 | The cash conversion cycle where a company holds no inventory (Uber, Meta, Visa, Mastercard, Moody's, Palantir, Netflix, SoFi: a `none` row) | No value: days inventory is no figure there (built in phase 2) | Days inventory as 0, as many providers show it, which gives those eight a cycle of days sales outstanding less days payable |

## 14. Risks and what is left out

- **Total debt** is the input most likely to be wrong per company. Since phase 3 the maturity table, which US GAAP requires of every filer with long-term debt, checks the long-term block where no total is tagged, and the cash flow roll-forward checks every year and most quarters with no total at all: 58 and 27 rows of `21` today, each explained or listed to read (section 10). A filer with no maturity table the mappings read (NVIDIA, TSMC; Netflix's holds interest) keeps the balance sheet's reading, checked only by the roll-forward and its printed total, if any. The notes' parts reach 14 companies; a part a filer folds into a wider line and tags under a concept the KPI mappings lack is still missed, and shows as a roll-forward gap or a total under the printed one.
- **A wrong split list** moves every P/E before it by the split's ratio. The closes and the bases read one list, the filings' splits on the provider's ex-dates (section 5), so the provider's list moves nothing a filing does not show after the company's first period; a split both sources miss, or one only the provider shows before the first period (ASML's 2007), is wrong on both sides alike. Diagnostic `20` lists every disagreement.
- **Release dates** read the releases' tables (decision 10), so a release whose tables the parser cannot date falls back to the first day that prints nothing of the quarter, else the first 8-K or 6-K. Of 1,757 quarters, 26 are still dated before the first document that printed their results, most of them where that reference is itself misdated; a stored IR report keeps its old date until the next network run of the IR ingest re-dates it.
- **First prints from a later alternative** (decision 9) can read another definition than the value: Costco's gross profit with and without membership fees (section 6, gap 14). The coverage section of `21` counts the rows whose two bases come from two alternatives.
- **Restated history.** The daily series is as known. A reader comparing it with a provider that reads restatements back sees differences on the days before a restatement, which `basis=restated` reproduces. A business discontinued in the middle of a year leaves a seam in the trailing twelve months until the company recasts its year (section 8).
- **Left out of version one:** forward ratios (their estimates are [estimates.md](estimates.md)'s), segment ratios, scores, sector-specific ratios, cross-company screens (one query per ratio over `period_ratios` is enough until a screen exists), calendar-quarter alignment across companies with different fiscal years, intraday ratios, benchmarks and relative valuation.
