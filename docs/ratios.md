# Ratios and derived metrics: design and implementation plan

Status (2026-12-26): phases 1 to 3 are built: the inputs (section 4, measured there), the `ratios` group and its record, the period ratios and their API, debt read as three blocks with the notes' parts, diagnostic `21`. Phases 4 to 8 are a plan. It builds on the statements and KPI pipelines and on the market prices of [market-data.md](market-data.md), whose phases 1 to 5 are merged. The owner took every default of section 13 (2026-12-26), then changed two the same day: finance leases always count as debt (decision 5), and daily ratios use the figures as known each day (decision 2). Phase 3, debt, was added after measuring `total_debt` against the notes. Section 12 lists the build order.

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
| What is stored for market ratios | Not the daily values. `derived.valuation_bases` holds one row per day on which a denominator changed (a period's results became known, a dividend went ex), about 300 rows a company. A day's ratio is its close times that row, computed in the query, exactly as `price_adjustments` gives an adjusted price. **A new bar needs no derived write.** |
| Sampling | The `/prices` rules unchanged ([sampling.py](../filings/market/prices/sampling.py)): range presets, `interval=auto` under `max_points`, a bucket's value is that of its last trading day. |
| Inputs | Read from what the pipelines publish, never from their tables: the statements' frames, the KPI tables, `stock_splits`, `price_adjustments`, `period_prices`. Which concept is which input is config: `ratio-input-sources.csv`, global with company rows. |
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
    pp["prices: period_prices"] --> per
    inp --> vb[valuation_bases]
    act["raw.price_actions (dividends)"] --> vb
    adj["prices: price_adjustments"] --> vb
    per --> apip["GET /ratios/periods"]
    vb --> apid["GET /ratios (daily, sampled)"]
    bars["raw.price_bars"] --> apid
    adj --> apid
    fx["core.usd_exchange_rates (daily, new)"] --> apid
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

`P` is the close on today's share count (as traded times `split_factor`), and every per-share base is on today's count too, so no ratio moves at a split. The bases a day divides by are those known that day (section 8).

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
| Dividend yield | the listing's dividends with an ex-date in the 365 days to the bar, on today's count, over `P`. From `raw.price_actions`, so it needs no filing |
| Buyback yield, shareholder yield | `share_repurchases (TTM) / market cap`; plus the dividend yield |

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
| Dividends per share, by ex-date | `raw.price_actions` | 21 listings | | | | Phase 5 |
| `shares_outstanding` (at a date) | the cover's count by class added up, else undimensioned, else the balance sheet's the same two ways, else the weighted basic count (`approximate`) | 21 | | | | Built in phase 4 (section 5). 1,597 periods: 1,400 from the cover, 50 from the balance sheet, 53 from the weighted basic count, and Visa's 94 from its weighted diluted count (a company row); 149 are `approximate`, those on a weighted count on either basis |

The quarters are the same, except that TSMC and ASML have no quarterly balance sheet (gap 4). The table holds 45,223 quarterly rows, 19,355 trailing twelve months and 12,717 years, from 1996 to fiscal 2027, built in about 22 seconds for the 21 companies (13 before phase 3). The first and last sections of diagnostic `21` print it per company.

A label reaches few companies (gross profit 11, capital expenditures 8, weighted diluted shares 9) where a list of concepts reaches nearly all, so inputs are read by concept.

`ratio-input-sources.csv`, in `global/` and per company, loaded like every override file ([override_files.py](../filings/core/override_files.py)) into `config.ratio_input_sources` (`derived.ratio_inputs` holds the figures):

`company_id,input,alternative,source,statement,concept,weight,required,from_year,to_year,agrees_with,note`

- `source` is `line` (a key of the statements' standard lines), `statement` (a concept on one of the five statements, `statement` naming it), `kpi` (a KPI key: the company's undimensioned series), `members` (a KPI key: the sum of its members on one axis per period, with a count tagged without a class beside them where it is a class of its own; a period whose members sit on two axes has none: the cover's shares outstanding by class, phase 4), `input` (another input, already resolved), `tagged` (a KPI of category `input`: a concept the period's own filing tags in its notes, read only in a period whose statement, named in `statement`, the tables hold, and only where none of that statement's lines prints the amount, so a part the balance sheet folds into a wider line is read and a second tag of a line it prints is not; a 10-Q's tag of the balance a year back, whose balance sheet no filing printed, is no part: Walmart's commercial paper of fiscal 2009 had given four quarters of 4,960 to 11,514 million of debt) or `none` (the input does not apply to this company: its ratios are absent and the diagnostics stay quiet). A `none` row bounded by `from_year` and `to_year` says so for those years only, and the global rows apply in the others: Tesla's finance leases from fiscal 2015 are inside its long-term debt lines.
- A period takes the first `alternative` (default 1) that applies to it: every `required` row has a figure there, at least one row has one, and all are in one currency. Its figure is the sum of its rows times `weight` (default 1), a row with no figure counting as zero. So `total_debt` is a sum of the parts a filer prints, and `gross_profit` the tagged line, else revenue less cost of revenue.
- `agrees_with` names an input the alternative's figure must agree with, within 1% (every row of the alternative names the same one): where it does not, the next alternative applies. `long_term_debt`'s first alternative adds the notes' current portion to the balance sheet's lines and must agree with `debt_principal_net`, the maturity table less the unamortized discount; its second is the balance sheet alone. A quarter whose own filing tags no reference takes the alternative where the year ends on both sides of it took it (a fourth quarter's year end is its own), and after the last year end where that one did.
- A quarter of a sum of inputs that lacks a part the year ends around it give at 5% of their sum or more, and whose sum falls nearer theirs less that part than whole, has no figure on that basis: the 10-Qs fold the part into another line, or only the 10-K's notes tag it. Amazon's 16 quarters of 2011-2017 and Costco's 28 of fiscal 2011-2027 have no total debt, where they had read it without their finance leases. A part that moves into another block keeps the quarter, since the sum keeps its size: AMD's 2026 10-Qs print inside long-term debt the 874 million its fiscal 2025 10-K printed as short-term debt. A fourth quarter is its year.
- A required row of weight 0 is a condition: the alternative gives 0 where that row prints. Total debt is 0 where a balance sheet prints total assets and no debt line, and dividends are 0 for the seven companies that never paid one.
- `from_year` and `to_year` bound a row by fiscal year: Visa tags interest expense negative until fiscal 2011 and from 2013 and positive in 2012, so its rows carry each weight for its years.
- A company's rows for an input replace the global rows for it, as everywhere else; a company that adds a concept restates the global ones beside it (Tesla's total debt).
- The loader refuses an input the catalog lacks, a `line` the statements do not publish, a `kpi` the KPI catalog lacks, an `input` row naming no input, a global `none` row, a `none` row beside other rows of its company and input, a statement that is not one of the five, and a company whose inputs read each other round a cycle. Diagnostic `18` lists a row whose concept or KPI no line of its company carries.

```csv
0,gross_profit,1,line,,gross_profit,,,,,
0,gross_profit,2,statement,Income Statement,us-gaap:GrossProfit,,,,,
0,gross_profit,4,input,,revenue,,True,,,Revenue less cost of revenue where no gross profit is tagged
0,gross_profit,4,input,,cost_of_revenue,-1,True,,,
0,total_debt,2,input,,total_assets,0,True,,,No debt line printed on a balance sheet that prints total assets
11,interest_expense,1,statement,Income Statement,us-gaap:InterestExpense,-1,,,2011,"Visa prints interest expense negative, as it adds into non-operating income"
21,current_assets,,none,,,,,,,SoFi's balance sheet is unclassified
```

Each row of `derived.ratio_inputs` quotes where its figure is from, as the KPI tables do: a statement figure its concept, filing and amount ("us-gaap:Revenues | 10-K FY 2020 less nine months (Q4) | 105"), with the restated figure and its filing where the bases differ; a KPI its own quote; a sum or a trailing twelve months each part with its URL ("= Q2 2020 = 10 (https://...) + ..."); a condition its note ("0: No debt line printed ...").

**What the statements publish for this.** A ratios stage may not read `quarterly_financials`. [published.py](../filings/refresh/published.py) has one more frame, `statement_lines`: every undimensioned line of the five statements per quarter and year, with fixed columns: `line`, `statement`, `concept`, `label`, `unit`, `value` (as the tables show it), `original_value` (as first printed), `calculated`, `reprint`, `filing_id`, `original_filing_id`, `period_end`, the fiscal keys and `period_months`. The lines of `standard_lines` are also given by their key in `line`, read as that frame reads them (net income the parent's, operating cash flow the continuing operations'), so `source=line` reads the same figure the KPI tables bind to. A balance sheet line is the balance at the period end. What a column of the statement tables means stays in that module; which concept is which input is the ratios' config.

Phase 5 adds a second frame, `year_to_date_lines`: per filing, for the flows a trailing twelve months reads, its year-to-date figure with its months and period end (a first quarter's is the quarter, a 10-K's the year) and the prior-year comparative the same filing prints beside it, with its period end, dated by the filing. `financial_facts_normalized` holds both already, the `value` and `comparative_value` of each year-to-date fact: S&P Global's third-quarter 2013 10-Q prints 3,625 million of revenue for the nine months beside 3,224 for 2012's, both without McGraw-Hill Education.

**Two bases.** Each input row carries `value` (as the statement tables show it, restated in a year that moved, else the figure filed) and `original_value` (as first printed; a KPI is a first print, the same on both). A sum and a trailing twelve months are taken on each basis alone, and are absent on a basis a part lacks. `period_ratios` is computed on both, like `/financials` serves both, so a ratio as first printed exists only where every input was first printed.

**A reprint is no first print** (decision 9). Three kinds of figure have a `value` and no `original_value`: a period the statements know only from a later filing's comparative (`reprint` in `statement_lines`: the year or two before the company's first XBRL filing, and a line a later filing printed first for an earlier period); a KPI the KPI tables took from such a comparative (source `reprint`); and a KPI printed in a later document than the period's own. A document that names the fiscal period it reports on (a periodic report's sections, most IR documents) is the period's own where it reports on that period, whenever it came out (TSMC's 20-F, filed in April). A document that names none (an EDGAR 8-K or 6-K) is the period's own where the fiscal quarter after the period had not yet ended when it came out, the KPI tables' own test. Each basis takes the first alternative that applies to it on that basis, so a reprinted period takes its first print from a KPI the period's own documents printed, where the input reads one. Apple's first quarter of fiscal 2009 is 11,880 million in `value`, as its fiscal 2010 10-Q reprinted it after the 2009 revenue recognition rules, and 10,167 million in `original_value`, as its release printed it. `original_source` and `original_alternative` say where the first print came from, and the quote names both prints. Two rules keep the bases from mixing: a part printed only as a reprint makes a sum unknown as first printed rather than zero, and a condition (a required row of weight 0) gives a period no figure on one basis where an earlier alternative gave it one on the other. Measured on the 21 companies (2026-12-26):

- 1,604 quarters, 816 years and 1,497 trailing twelve months have no first print; from 2010 on, 519, 243 and 659 (1% to 4% of the rows). Before, every row had one.
- 300 rows take their first print from another alternative than their value, 62 of them at another amount: Apple's fiscal 2008 and first half of 2009; Alphabet's third quarter of 2008, 1,346 million of net income where the reprint says 1,290; Walmart's fiscal 2009 revenue; Costco's fiscal 2009 gross profit (section 6, gap 14).
- No `value` changed. `valuation_bases` uses neither alone: its trailing twelve months are taken as known each day from the filings' years to date (section 8), with every period as shown as a second basis.

**Trailing twelve months** are the sum of four consecutive fiscal quarters in one currency, for currency flows only until phase 4 puts per-share figures and share counts on one share count (section 5).

**When a period was published.** `published_on` is the period's earnings release (the first EDGAR 8-K or 6-K within 100 days after the quarter's end, the prices' `releases`; one dated on or before the figure's own period end, which the calendar's estimate of a 53-week year can give, is passed over), else the day its own 10-Q, 10-K or 20-F was first filed, else the day its figure was printed. A year is published with its fourth quarter, a trailing twelve months with its last quarter. `printed_on` is the day of the document the first print is quoted from, else the value's. Decision 10 replaces the release rule before phase 5 (section 6, gap 11).

**Foreign filers.** TSM (TWD) and ASML (EUR) file 20-Fs: yearly statements, no quarterly ones. Their flows come from the KPI quarters their 6-Ks give (revenue, gross profit, operating income, net income, EPS, operating cash flow and capital expenditures, about 90 to 100 quarters each from 2001-2004), so margins and growth are quarterly. Their balance sheet inputs are yearly, so returns, leverage and liquidity are yearly, and a daily EV steps once a year. An input row carries its currency, and an alternative whose parts are in two currencies does not apply. TSMC's quarters are its releases' Taiwan-IFRS figures and its years the 20-F's IASB IFRS ones, which book the tax on unappropriated earnings in another year: four quarters of net income miss the year by 1 to 4% (2022: 1,016.5 billion in the releases, 993.3 in the 20-F). Diagnostic `21` lists those years.

## 5. Share counts and per-share figures

Three rules make every per-share ratio continuous across splits.

1. **A per-share input is put on today's share count** (built in phase 4, `on_todays_count` in [inputs.py](../filings/ratios/inputs.py)). The statements and KPIs keep per-share figures as first printed. A figure is divided by `new/old` of every applied split in the published `stock_splits` whose `effective_date` is after the day it was printed, and a share count is multiplied by it. The plan had the split's first print on the new count (`by_date`); the effective day is the line itself, since a filing made after a split restates its per-share figures and counts for it, earlier periods included (SEC Staff Accounting Bulletin Topic 4C), and one made before does not. Each basis takes the day of its own print: `original_value` the first print's (`printed_on`), `value` the filing it is shown from, so a year restated by a filing after the split is not divided again. Apple's fiscal 2013 diluted EPS of 39.75 becomes 39.75 / 7 / 4 = 1.42. A figure whose day is unknown keeps its value only where no split came after its period's end. The quote names each split it was put across. Trailing twelve months are taken after that step (four quarters in the period ratios; the last year plus the year to date less the year before's in the daily bases): a per-share flow sums its quarters and a weighted share count averages them, so a year that straddles a split adds like to like. The step runs after every input is resolved, so an input read from another (`shares_outstanding`'s fallback to `basic_shares`) is put across a split once.
2. **The price is put on today's count by `price_adjustments.split_factor`,** which the price chart already uses.
3. **The two split lists must agree.** Rule 1 reads the splits pipeline's list and rule 2 the provider's. A split in one and not the other makes every earlier P/E wrong by its ratio, so the `valuation_bases` stage refuses to write a listing whose applied splits differ from its price actions' (after the first XBRL filing, within 30 days), and the run reports it. Market-data.md plans the same comparison as diagnostic `20`.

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
| 5 | **Total debt is no line, and the balance sheet folds parts of it into other lines.** Long-term debt is tagged by 20 companies and short-term by 16, under a dozen concepts. Measured against the notes' own tags at year ends (2010-2026): phase 1's sum agrees with the filer's tagged total in most years at Apple, Microsoft, NVIDIA, Meta, Visa, Mastercard, S&P Global, Moody's, Broadcom, AMD, Costco and SoFi. It is short at Amazon every year, whose current portion of long-term debt is inside "Accrued expenses and other" (`us-gaap:LongTermDebtCurrent` in the notes, 8,494 million at the end of 2023), and at Alphabet from 2020 (999 million of current portion and 2,300 of commercial paper in 2024); Uber's 2024 is 15% short: its current portion, 1,150 million, sits in a wider line. Finance leases sit outside the debt lines at Microsoft (66.6 billion at fiscal 2026, more than its debt), Amazon (12.3 billion), Alphabet, Costco, Apple, Meta and Uber. The notes' totals are no source on their own: `us-gaap:LongTermDebt` is the carrying amount at Apple, Microsoft and Costco, the face value at Amazon, Alphabet and Uber, includes short-term debt at McGraw-Hill in 2011-2012, and at Netflix in 2017-2019 equals its maturity table, 14,873 million against 10,360 of debt, probably principal and interest. Filling parts from the notes without a check counts some twice: NVIDIA, AMD, Tesla and Microsoft tag a balance sheet amount again under a second concept | EV, leverage, ROIC | **Built in phase 3** (2026-12-26): three blocks read once each, the notes' parts used only where long-term debt then agrees with the maturity table within 1% and only where no balance sheet line prints them, finance leases always (decision 5), five checks in `21` that need no tagged total, and two that find leases counted twice (section 10). Amazon's 2023 is 79,064 million, Alphabet's 2024 15,859 and Microsoft's fiscal 2025 89,323; Uber's 2024 takes its notes' current portion of 1,150 million. The review found leases counted twice in six quarters, now fixed by company rows: Alphabet's 2024 10-Qs read the balance sheet line, which holds the noncurrent leases, and added the notes' leases beside it, 1,228, 1,238 and 297 million over the total of notes and leases they tag (they now read that total, as 2019-2023 did); Broadcom's fiscal 2025 10-Qs, 11, 7 and 7 million over their maturity table. Left: Amazon's 2010-2011 long-term debt, and the quarters of Amazon and Costco whose 10-Qs fold their finance leases, which have no total |
| 6 | **Interest expense is not on every face.** Measured before phase 4: 11 companies complete, 5 partial (Meta, Visa, Palantir, ASML, SoFi), 5 with none (Apple, Alphabet, Microsoft, Moody's, TSMC), which print it net or inside other income | Interest coverage | **Closed in phase 4** but for TSMC: two global KPIs of category `input` mapped from the `xbrl` documents (`tagged_interest_expense`: `InterestExpense`, from the 2024 taxonomy `InterestExpenseNonoperating`; `tagged_interest_expense_debt`: interest on debt or borrowings, Moody's), read by `tagged` rows where the income statement prints none. 15 complete, 5 partial (Apple tags none from fiscal 2024), TSMC none: its 20-F tags finance costs in TWD, yearly. Companies with interest coverage: 19 |
| 7 | **No estimates.** Only the company's own guidance (`kpi_guidance`) looks forward | Forward P/E, PEG | [estimates.md](estimates.md): analyst consensus from Yahoo kept day by day from 2026-12-26 (its phase 1), history from archived copies of Yahoo's page, fiscal years three to five from an agent skill; the forward ratios are its phase 5, read from the `forward_bases` it publishes |
| 8 | **Fundamentals start later than prices.** Prices reach 1980; balance sheets start with XBRL in 2008-2009; revenue, net income and EPS reach 1999-2002 through the documents | P/E and P/S before about 2000; EV and P/B before 2009 | Accept. A series starts where its inputs do |
| 9 | **Weighted share counts by class only** (Alphabet outside 2013-2015) | Alphabet's revenue and free cash flow per share | Open. Basic counts by class add up (each class's own shares), and the instances tag them; diluted counts by class do not, since Class A's diluted count holds Class B as converted. Alphabet's classes earn the same per share, so its diluted count is its net income over its diluted EPS, an `approximate` alternative; or a published sum of the class members where `without_summed_share_counts` in [rules/facts.py](../filings/refresh/rules/facts.py) already finds the classes earn alike |
| 10 | **Long-term marketable securities** are tagged apart by 5 companies; Apple holds most of its cash there | Net cash, EV | A decision (section 13): the conventional EV subtracts cash and current investments only |
| 11 | **The release a period is dated by is not always its results.** The rule takes the first EDGAR 8-K or 6-K within 100 days after the quarter's end, and Item 2.02 does not set a results release apart: Tesla files its deliveries releases under it. Measured against the first day an EDGAR document printed the quarter's revenue, net income or diluted EPS, over 1,755 quarters: 1,606 on the same day, 131 earlier, 18 later. The early ones are Tesla's 49 quarters from 2013 (the deliveries release, three to five weeks before the results letter), about 15 of ASML's (other 6-K releases), 5 of TSMC's (its monthly revenue report, a day before), Walmart's and Costco's monthly sales releases, preliminary releases (Apple's of January 2, 2019, NVIDIA's of August 8, 2022) and a few others. Visa's 2018-2021 quarters count as early but are its results releases; the KPI tables read Visa's figures from other documents. A period with no stored release takes its filing's date, and an IR document with no EDGAR release to date it keeps its feed's date, the quarter's end: 57 inputs of Moody's 2000-2002 and Netflix's second quarter of 2003 are published on their period's last day | The day a daily base takes effect: Tesla's P/E would take each quarter's EPS weeks before it was public. The price charts' earnings markers, the IR documents' dates and the splits' fiscal places read the same rule | Decision 10, before phase 5: for every reader, the first 8-K or 6-K after the quarter's end whose own tables print a three-month figure of the quarter on a revenue, income or per-share row, else the first 8-K or 6-K. Measured: 1,460 quarters on the same day, 1 early, none late, and 294 with no such document (all 100 of TSMC's, whose tables are not read with a three-month span; 34 of Tesla's letters, slide images; 30 of Costco's 16-week fourth quarters; releases in prose or images), which the fallback dates, 66 of them early. Those three are tuned in the same phase. A document dated on or before its period's end dates nothing |
| 12 | **Balances folded into other lines.** Amazon's, Netflix's, Walmart's, Costco's, Palantir's and TSMC's intangibles, the last four's goodwill, Netflix's receivables and Moody's payables are inside a wider face line | Tangible book value, the receivable and payable turnover of those companies | The notes' tags in the stored `xbrl` documents, as KPIs read by `source=kpi`, like gap 6 |
| 13 | **Stock-based compensation not on the face.** Walmart folds it into other operating activities; Mastercard's 2013-2016 cash flow tags a figure net of something else, left out by year bounds | Adjusted free cash flow, SBC to revenue | As gap 12 |
| 14 | **Alternatives that differ in definition.** An input's alternatives are meant to read one figure from several places, and some do not. Costco's gross profit is revenue less cost of revenue (membership fees in) from its statements and its own gross margin (membership fees out) from the KPI tables: 2,119 against 1,760 million in the first quarter of fiscal 2009. ASML's 2008 share repurchases read 0 from the statements' reprint and 87.6 million from the KPI | A ratio's trend across the first XBRL year: the series steps where the alternative changes, the first prints a year later than the values since decision 9 | Costco: **the statements' definition, taken by the owner (2026-12-26)**, membership fees in. Its company rows leave out the KPI alternative, so its gross profit starts with the statements in fiscal 2009, and diagnostic `21` shows its own gross margin 1.9 points below the ratio in every period. ASML's 2008 figure is still to check against its 20-F |

Not gaps, by nature: gross margin for companies with no cost of revenue (Visa, Mastercard, SoFi), liquidity and inventory ratios for SoFi, inventory ratios for the eight companies that hold none, dividends for the seven that never paid one (0, by a condition). A `none` row or a condition in `ratio-input-sources.csv` records each, with its note.

**Found while tuning the inputs** (statement and KPI figures the inputs read and diagnostic `21` lists; not fixed in phase 1, each one for the statement or KPI skills):

- Alphabet's cost of revenue is missing from the statements in 2012 and 2013.
- Costco's dividends are missing in the first and fourth quarters of fiscal 2013 to 2016.
- Visa's fiscal 2012 10-K tags interest expense as +29 where its 10-Qs tag net interest negative, so the statements' fourth quarter is 57 where about 1 was paid.
- AMD's fourth quarter of 2024 depreciation and amortization reads -1,638 as filed.
- Moody's second and third quarters of 2013 share repurchases are filed with the other sign.
- KPI quarters derived below zero: NVIDIA's second quarter of fiscal 2009 repurchases (-4,000, the half year less the first quarter), Moody's second quarter of 2001 (-0.5 million), TSMC's first quarter of 2005 (-26, a mapping's sign).
- Mastercard's third quarter of 2013 interest expense is -3 million as printed; S&P Global's 2008-2009 stock-based compensation and Visa's first quarter of fiscal 2011 net interest are genuine reversals.
- Four quarters that miss their year: KPI years before XBRL (Apple's fiscal 2008, restated by the 10-K/A; Microsoft's 2003 and 2005; Netflix's 2002 to 2008; AMD's 2008; S&P Global's 2003), TSMC's Taiwan-IFRS quarters beside its IASB IFRS years (section 4), ASML's KPI quarters beside its 20-F years, S&P Global's 2014 operating and pretax income.

**Found in phase 3** (statement, KPI and document figures the debt checks list; not fixed here):

- Moody's printed total debt is read at scale 1 in 2016 and 2018, from a principal column, and in 2006-2008.
- SoFi's printed total debt differs from the sum of its blocks in 23 of 25 periods (mean -4.5%, a spread of 17.7 points): a definition, not yet read.
- Palantir tags option-exercise proceeds as `ProceedsFromDebtNetOfIssuanceCosts` (507 million in its FY2021 10-K, labelled as options in FY2022), so its 2021 roll-forward is 505 million off.
- Walmart's fiscal 2019 second-quarter bond issue of 15,851 million was never stored by the parser (AGENTS.md), so that year's quarters miss their year and the roll-forward skips them.
- Amazon's 2010 and 2011 long-term debt (184 and 384 million) is inside other long-term liabilities; a company row reading the notes' `LongTermDebtNoncurrent` would need its own check against the maturity table.
- Microsoft's fiscal 2020-2026 long-term debt is 5 to 11% under its maturity table: the unamortized discount from its debt exchanges, which it tags under no concept the mappings read.
- AMD's IR workbooks print "Total debt" under bare year columns that no cell places; mapping 392 reads the rest.

**Found in phase 4** (statement figures the share checks list; not fixed here):

- Palantir's fourth quarter of 2020 diluted EPS is the year less nine months across its direct listing, 0.23, where it reported -0.08: neither the 10-K's tag nor the share counts reach it, so the subtraction stands. A `financial-rewrites.csv` delete would leave the KPI's -0.08, as Uber's fourth quarter of 2019 does.
- Tesla's fourth quarter of 2016 net income is `ProfitLoss` for the year less `NetIncomeLoss` for nine months, -219 million with SolarCity's noncontrolling interests in, where -121 million was attributable to common stockholders.
- NVIDIA's fiscal 2010 10-K to its second-quarter fiscal 2012 10-Q tag weighted share counts in thousands; the ratio inputs read them on shares (section 5), the statements keep them as filed.
- AMD's second-quarter 2012 10-Q cover tags 707,555,106 million shares; the count is refused for its scale and the balance sheet's applies.
- Meta's 10-Qs tag interest on debt alone (`InterestExpenseDebt`) and its 10-Ks the total, so 2023's four quarters are 420 million and its year 446.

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
  source          text      -- of value: 'statement', 'kpi', 'calculated' (a sum of rows, a condition, a TTM)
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

derived.valuation_bases     what a bar on or after effective_date is divided by (phase 5)
  company_id      int
  ticker_id       int
  basis           text             -- 'as_known', or 'restated' (every period as shown)
  effective_date  date
  fiscal_year, fiscal_quarter      -- the latest period known on that day
  currency        text             -- of the amounts below
  shares, eps_ttm, dividends_ttm   -- on today's share count
  revenue_ttm, net_income_ttm, ebit_ttm, ebitda_ttm, fcf_ttm, ocf_ttm, repurchases_ttm
  equity, tangible_equity, total_debt, cash_and_investments, noncontrolling_interest
  approximate     bool
  PRIMARY KEY (ticker_id, basis, effective_date)

core.usd_exchange_rates     existing; gains daily rows (gap 2, phase 6)
```

Notes:

- **Size.** Measured: 42 inputs, 77,292 input rows for 21 companies (3,680 a company), built in about 22 seconds; about 1.8 million at 500. `period_ratios` holds 66,580 rows. `valuation_bases`: about 70 quarters plus two rows per dividend (the ex-date and the day it leaves the trailing year), about 300 rows a company and basis.
- **Why `ratio_inputs` is stored.** It is the audit trail: a ratio's API response names its inputs and their documents from it, and the diagnostic reads coverage from it. Ratios are a few divisions away, and storing them keeps the API a plain read like `/kpis`.
- **Why `valuation_bases` is wide.** One row holds every base of a day, so the query looks the row up once per bar. A new market ratio from existing bases is a formula and no migration; a new base is a column, added to this revision while it is unmerged.
- **Values.** Inputs are exact `numeric` like the tables they come from. Ratios are floats, as the price factors are.
- **`effective_date` reads the other way round from `price_adjustments.ex_date`:** a base applies to bars on or after it, a factor to bars before it.

## 8. The stages and the refresh

The package `filings/ratios/` (a pipeline in [test_architecture.py](../tests/test_architecture.py)): the input catalog in [catalog.py](../filings/ratios/catalog.py), the rules in [inputs.py](../filings/ratios/inputs.py), the record `RATIOS` in [stages.py](../filings/ratios/stages.py), appended to `PIPELINES` after `PRICES`:

| Stage | Reads | Does |
| --- | --- | --- |
| `ratio_inputs` (built) | `statement_lines`, `quarterly_kpis`, `yearly_kpis`, `filings`, `source_documents`; config `ratio_input_sources`. Phase 4 adds `stock_splits` | Resolves each input per quarter and year by the config's alternatives, each basis by the first alternative that applies to it (decision 9); derives TTM rows; dates each period's publication (`published_on`). Phase 4 puts per-share figures and share counts on today's count |
| `period_ratios` (built) | `ratio_inputs`; phase 5 adds `period_prices` | Applies the catalog's formulas per granularity and basis, at every period an input has a row for ([period_ratios.py](../filings/ratios/period_ratios.py)); phase 5 adds the market ratios at each period's last close |
| `valuation_bases` (phase 5) | `ratio_inputs`, `year_to_date_lines`, `filings`, `price_actions`, `price_adjustments`, `price_bars` (dates only), `stock_splits` | One row per listing, basis and day a base changes: the first bar after each period's `published_on`, after each amendment (10-K/A, 10-Q/A) that changes a figure a base holds, each dividend's ex-date and the day 365 days after it |

For this `STATEMENTS` publishes `statement_lines`, and `year_to_date_lines` from phase 5; phase 5 makes `PRICES` declare `publishes=("price_adjustments", "period_prices")`. `KPIS` and `SPLITS` already publish what is read. `raw`, `core` and `docs` tables are sources any stage may read.

**When a period's figures take effect.** `published_on` is the date of the period's earnings release (the first EDGAR 8-K or 6-K within 100 days after the period end, `releases` in [periods.py](../filings/market/prices/periods.py)), else the date its 10-Q, 10-K or 20-F was filed. The base takes effect on the listing's first bar after that day, not on it, because most releases come out after the close and the stored date has no time. An amendment, which has no release, takes effect after its own filing date. Decision 10 makes the release rule stricter before phase 5, for every reader of it (section 6, gap 11).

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
| A new bar | `make prices-ingest` | No write for the daily series: the query reads the bar. The ingest already refreshes `prices` for the companies it changed, and `follows` brings `ratios` with it, which matters when the bar closed a fiscal period (a new `period_prices` row, so new period-end valuations) |
| A split or dividend | `make prices-ingest` | Same path: `price_adjustments` changes, then `valuation_bases` |
| A daily exchange rate | `make prices-ingest` | None: the query reads the rate |

A narrow statement refresh (`STAGES=quarterly_financials`) still leaves the KPI tables stale, as today, and the ratios it triggers are built on them; the `STAGES=kpi` that must follow rebuilds both. The guardrail in AGENTS.md becomes "statements, then KPIs, then ratios", with the last step automatic.

At 500 companies a daily `prices-ingest` would refresh every company's ratios for one new bar. The ingest knows what it changed, so it then passes `ratios` only for companies with a changed action or a fiscal period end between the old and the new last bar.

`isolated=True`: a failing ratios stage leaves its tables as they were and never blocks another group. A stage that reads a table a failed group of the same run was to build is not run either, and is listed with the failures (`_unbuilt` in [pipeline.py](../filings/refresh/pipeline.py)): with the KPI group failed, the ratios would have been built on the KPI tables of the run before. Ties are broken as everywhere (`ordering`): an input with two rows of one alternative on one period takes the first by label. A `SHUFFLE=` refresh equals a plain one for `ratio_inputs` (checked on the 21 companies).

## 9. The read path and the API

Daily ratios are one statement in `filings/db/ratios.py`, the `/prices` query with one more lookup:

```sql
WITH f AS MATERIALIZED (...),                      -- the listing's split factors, as in /prices
v AS MATERIALIZED (
  SELECT array_agg(effective_date ORDER BY effective_date) AS bounds,
         array_agg(eps_ttm ORDER BY effective_date) AS eps,
         array_agg(shares ORDER BY effective_date) AS shares, ...
  FROM derived.valuation_bases WHERE ticker_id = :id AND basis = :basis),
d AS MATERIALIZED (
  SELECT b.trade_date, date_trunc(:unit, b.trade_date::timestamp)::date AS bucket,
         b.close::float8 * coalesce(f.s[width_bucket(b.trade_date, f.bounds) + 1], 1) AS p,
         width_bucket(b.trade_date, v.bounds) AS i        -- bases on or before the day; 0: none yet
  FROM raw.price_bars b, f, v
  WHERE b.ticker_id = :id AND b.trade_date BETWEEN :start AND :end)
SELECT max(trade_date),
       (array_agg(p / nullif(greatest(v.eps[i], 0), 0) ORDER BY trade_date DESC))[1] AS pe,
       (array_agg(p * v.shares[i] ORDER BY trade_date DESC))[1] AS market_cap, ...
FROM d, v GROUP BY bucket ORDER BY bucket;
```

Only the ratios asked for are selected, each from an SQL expression the catalog holds beside its formula. For a foreign filer a third lookup of the same shape converts the bases by the day's rate. Budget, as for prices: under 25 ms in the database for any request.

| Endpoint | Returns |
| --- | --- |
| `GET /ratios/catalog` | Every ratio: key, label, category, family (`period` or `market`), unit (`percent`, `multiple`, `days`, `usd`, `usd_per_share`), granularities, the formula as text, its inputs, display order |
| `GET /ratios/?ticker=&ratios=pe,ev_ebitda` | Daily market ratios, sampled |
| `GET /ratios/periods?ticker=&granularity=` | Period ratios on the fiscal keys of `/kpis` and `/financials` |
| `GET /ratios/latest?tickers=` | Per ticker: the latest value of each market ratio and of each TTM period ratio. One query for a header or a watchlist, up to 100 tickers |

`GET /ratios/` takes the `/prices` parameters with the same meaning and defaults: `range` (`1w` to `all`, default `1y`), `start`, `end`, `interval` (`auto`, `1d`, `1w`, `1mo`, `3mo`, `1y`), `max_points`. `ratios` is required, up to 10 keys. `basis` is `as_known` (the default: the figures known each day) or `restated` (every period as shown, restatements read back). `stats=true` adds each ratio's minimum, maximum, mean and median over the window and the latest value's percentile in it.

```json
{
  "ticker": "AAPL", "requested": "AAPL", "company_id": 1, "currency": "USD", "basis": "as_known",
  "range": "5y", "start": "2021-12-27", "end": "2026-12-23", "interval": "1w",
  "columns": ["date", "pe", "ev_ebitda"],
  "rows": [["2021-12-31", 0.0, 0.0]],
  "bases": [{"effective_date": "2026-10-30", "fiscal_year": 2026, "fiscal_quarter": 4, "approximate": false}],
  "stats": {"pe": {"min": 0.0, "max": 0.0, "mean": 0.0, "median": 0.0, "percentile": 0.0}}
}
```

(Zeros are placeholders.) Rows are arrays under `columns`, as `/prices` serves bars, so one ECharts `dataset` can hold the price and the ratios. A null is a day with no base yet or a denominator at or below zero. `bases` lists the days inside the window on which a new period took effect, so the chart can mark the steps.

`GET /ratios/periods` (built, [api/ratios.py](../api/ratios.py)) takes `ticker`, `granularity` (`quarterly`, `ttm`, `yearly`, required), optional `ratios` (comma-separated; every ratio of the granularity by default), `fiscal_year_start`, `fiscal_year_end`, `basis` (`restated`, the default: the inputs as the statement tables show them; `original` returns every period as first printed and leaves out a period with no first print, as on `/financials`) and `components=true`. It returns one series per ratio with values, shaped like a `/kpis` series: `ratio`, `label`, `category`, `unit`, `granularity`, `basis`, and per period `fiscal_year`, `fiscal_quarter` (0 for a year), `period_end`, `value` (on the basis asked), `original_value` and `currency` (of an amount). With `components=true` each value adds its `numerator` and `denominator` on that basis and every input row it read: the input's key and label, its granularity and period (an average reads the balance a year before too), its value on the basis, `source`, `source_url`, `source_quote` and `source_link` from `ratio_inputs`, so a reader can follow any ratio to the documents. Phase 4 adds `approximate`.

`GET /ratios/catalog` (built) lists every ratio: `key`, `label`, `category`, `family` (`period`; `market` from phase 5), `unit`, `granularities`, `formula`, `inputs`, `display_order`, `description`.

Errors follow the existing routers: 404 for an unknown ticker or a company with no priced listing (daily only), 422 for an unknown ratio, a ratio asked at a granularity it is not computed for (`roe` quarterly), a period ratio asked of the daily endpoint or the reverse, and the `/prices` range errors. Responses carry an `ETag` built from the listing's price version, a digest of its `valuation_bases` rows and the resolved request, with `Cache-Control: max-age=60`.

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
- debt that moved unlike the debt issued less repaid (`debt_net_issuance`), by more than 10% of the larger balance and 500 million, on long- and short-term debt (leases come without cash): 28 rows, 11 years and 17 quarters, a quarter read only in a year whose four quarters of issues and repayments add up to the year's. Of 253 company-years, 212 are within 5% and 242 within the bounds. The rest are debt assumed in acquisitions (AMD's 2022 Xilinx notes, S&P Global's 2022 IHS Markit notes, Tesla's 2016 SolarCity, Broadcom's 2016 and 2024), Uber's 2019 conversions, leases inside Alphabet's debt line in 2019-2020 and leaving it in its fourth quarter of 2024 (2,785 million, as the FY2024 10-K reports them apart), and Palantir's 2021 option proceeds (section 6); Amazon's 2013 and nine of its quarters, Tesla's 2013 third and fourth quarters and SoFi's 2024 are still to read;
- long-term debt above `debt_principal_net` by the finance leases, or by the current or noncurrent part the lease note tags, within a million or 0.5%, in a period whose total debt adds the leases beside it: a debt line holds them and they count twice. 3 rows when it was written, Broadcom's fiscal 2025 10-Qs (the noncurrent leases, 11, 7 and 7 million), none since its company rows subtract them. Only a period with a maturity table is compared;
- total debt less short-term debt against the total of long-term debt and finance leases the debt note tags (`us-gaap:LongTermDebtAndCapitalLeaseObligationsIncludingCurrentMaturities`, Alphabet's alone), off by more than 1% and a million: 3 rows when it was written, Alphabet's 2024 10-Qs, none since they read that total;
- fair value outside 0.6 to 1.4 times long-term debt: 20 rows. Alphabet's 2013-2016 and S&P Global's 2011-2012 tag the fair value of all their notes beside a carrying amount without the current part the balance sheet prints as short-term debt; Tesla's 2013-2014 convertible notes trade far above or below their carrying amount; Visa's third quarter of fiscal 2016 (0) and Tesla's third quarter of 2013 (1.12 million) are tags at the wrong scale;
- interest expense outside 0.3% to 15% of average debt, yearly, where the average is over 100 million: 3 rows, Tesla's 2011 and 2012, whose interest was capitalized, and Alphabet's 2010 (0.29%: 5 million on commercial paper first issued that year), read from the notes since phase 4;
- `total_debt` as first printed more than 2% off the company's own printed total debt (the KPI `total_debt`, which the input never reads), per company: Netflix's 18 periods, AMD's 68, S&P Global's and Walmart's 2 agree; Moody's 4 of 61 are its prints read at scale 1 (section 6); SoFi's 23 of 25 are a definition.
- shares outstanding more than 10% off the period's weighted basic count, both on today's share count, the approximate ones left out (phase 4): 28 rows, all explained. Listings and mergers move the count at a date ahead of the weighted one (Tesla's 2010, Meta's 2012, Uber's 2019, Palantir's 2020 and SoFi's 2021 listings; Tesla's 2016, Broadcom's 2016 and 2023, AMD's 2022 and S&P Global's 2022 mergers; AMD's 2016 and SoFi's 2025 share issues), and Tesla's covers from its fourth quarter of 2025 count the 424 million restricted shares of its 2025 performance award, issued and unvested, which EPS does not;
- diluted EPS more than 5% and 3 cents off net income over diluted shares, both on today's count, each basis alone (phase 4): 40 rows. Definitions: preferred dividends (SoFi's 2020-2024, Broadcom's fiscal 2020), income allocated to participating securities before a listing (Meta's 2011, Uber's 2018 as restated), interest added back on convertible notes (AMD's fourth quarters of 2010 and 2020), a loss quarter's count (S&P Global's fourth quarter of 2014), and Tesla's fourth quarter of 2010, its year of listing. Two are statement figures (section 6): Palantir's fourth quarter of 2020 and Tesla's of 2016. Before the thousands and fourth-quarter rules it listed 57, NVIDIA's fiscal 2009 to 2012 among them.

The four-quarters section compares a weighted count's trailing twelve months, the mean of its quarters, with the year: with the fourth quarter backed out by days they agree within 1%, and none is listed. The input KPIs are left out of `17` and `19` (from phase 4 also of 17's flow and placement sections, which had listed them), and `18` checks a `tagged` row as it checks a `kpi` one.

Later phases add:

- market ratios outside a plausible range (a P/E above 1,000), which usually means a wrong scale or share count;
- a ratio that changes by more than a factor of three between neighbouring periods with no split or acquisition in its inputs;
- a daily base whose trailing twelve months as known differ from its four quarters' sum by more than 5% (a basis mixed in the quarters, or a year to date misread);
- listings whose applied splits differ from their price actions (the refusal of section 5);
- `approximate` values, counted per company;
- with decision 10 (phase 5): a period whose `published_on` is on or before its end, and one dated by the fallback rather than a release that prints the quarter.

## 11. Tests

No test touches the network. By level, in the style of the price tests:

| Level | Holds |
| --- | --- |
| Catalog | Every ratio has a formula, a unit, its inputs exist in the catalog and the global config, a combination's parts at its granularities, no trailing twelve months read of a balance; keys unique (built). Phase 5: each market ratio's SQL expression parses |
| Input rules | Alternatives in order; a sum with a missing part; company rows replacing global; `none`; both bases; a statement reprint with no first print, which a KPI of the period's own documents gives; a KPI reprint and a KPI from a later document with none, a document that names its period counted as its own whenever it came out; a sum with a reprinted part with no first print; a first print in another currency not taken (built); a tagged figure read only beside a statement that prints no line at its amount, never for a period whose statement the tables lack; an alternative that must agree taken where it does, quarters following the year ends on both sides and the last year end after it; a quarter short of a material part of a sum with no sum; a `none` row bounded by years beside the global rows; a magnitude read without its sign; the loader's checks of `tagged` rows, `agrees_with` and bounded `none` rows (built, phase 3); TTM needs four consecutive quarters, also across a 53-week year; the share-count step across one and two splits |
| Share counts (built, phase 4) | A per-share figure and a count put across every split after their own print day, each basis on its own, a restated value on its restating filing's count; a cover count by class added up, a count tagged without a class beside them added as a class, a total beside them not; a count at a date ten times its weighted count refused for the next alternative; a weighted count in thousands read on shares by net income over EPS; a fourth quarter backed out of its year by days, refused far off the third quarter; a cover fact placed in its filing's own period by the KPI stage; the readers keep the cover's count and record their version; EPS growth and CAGR on one share count, per-share ratios, the net buyback rate |
| Ratio rules | Each kind of formula on a small frame (a margin, a return over an average, days over a 53-week year, growth and CAGR, ROIC's tax rate bounds, the cash conversion cycle, an amount and its currency); averages with a missing opening balance; zero and negative denominators; net cash kept; the two bases alone; two currencies (built) |
| Valuation bases | A base effective the day after a release, after a filing where no release exists; trailing twelve months as known (S&P Global's third quarter of 2013: 4,851 million of revenue, not the 3,245 four quarters give), after a first quarter and after a 10-K; an amendment effective from its filing day; the restated basis reading a later restatement back; a dividend entering and leaving the trailing year; a split changing nothing; differing split lists refused; shuffled inputs give the same rows |
| Database | 0012 up and down; the daily query by day, week and month; a bucket that spans a new base; a day before the first base is null; a loss gives a null P/E |
| API | `/ratios/catalog`; `/ratios/periods` defaults, `basis`, `components` and its input rows, 404 and 422 cases (built); the KPI page's reader leaves out the KPIs of category `input` (built, phase 3). Phase 5: the `/prices` parameters, `stats`, `ETag` and 304 |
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
5. **Valuation.** First the release rule of decision 10, for the four readers at once (the price charts' earnings markers, the IR documents' dates at ingest, the splits' fiscal places, `published_on`), with its fallbacks tuned for TSMC, Tesla's image letters and Costco's 16-week quarters, and a fallback for an IR document dated on its period's end. Then `PRICES.publishes`, `year_to_date_lines` in `published.py`, the `valuation_bases` stage on both bases (as known, restated), the daily query with `basis`, `GET /ratios/` and `/ratios/latest`, the period-end market ratios, the ingest's narrowed trigger. The 19 USD filers.
6. **Foreign filers.** Daily exchange rates, `ordinary_per_unit`, the conversion in the query. TSM and ASML.
7. **Docs and skills.** The ratios section of `AGENTS.md` completed; endpoints in `README.md`; diagnostic `21` in review-company; a step in onboard-company.
8. **UI** in `~/Git/stonks-ui`.

Phases 1 to 3 needed nothing that was missing; phase 4 needed the cover's count, read again from EDGAR. Phase 3 came before valuation, since enterprise value carries any error in debt, and phase 4 before it, since market cap carries any error in the count.

## 13. Decisions for the owner

Each with the plan's default. The owner took every default on 2026-12-26, changed decisions 2 and 5 the same day, and took decisions 9 and 10, which tuning the inputs raised.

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
| 10 | The release that dates a period | **Taken by the owner (2026-12-26), built before phase 5: one stricter rule for every reader**: the first 8-K or 6-K after the quarter's end whose own tables print a three-month figure of the quarter on a revenue, income or per-share row, else the first 8-K or 6-K, as today (section 6, gap 11) | A rule for the ratios alone, which would put a P/E step and the price chart's earnings marker on different days; or the first document the KPI tables read the quarter's revenue, net income or EPS from, exact by construction but unavailable to the ingest, which dates IR documents before the KPI refresh |

## 14. Risks and what is left out

- **Total debt** is the input most likely to be wrong per company. Since phase 3 the maturity table, which US GAAP requires of every filer with long-term debt, checks the long-term block where no total is tagged, and the cash flow roll-forward checks every year and most quarters with no total at all: 58 and 27 rows of `21` today, each explained or listed to read (section 10). A filer with no maturity table the mappings read (NVIDIA, TSMC; Netflix's holds interest) keeps the balance sheet's reading, checked only by the roll-forward and its printed total, if any. The notes' parts reach 14 companies; a part a filer folds into a wider line and tags under a concept the KPI mappings lack is still missed, and shows as a roll-forward gap or a total under the printed one.
- **A wrong split list** moves every P/E before it by the split's ratio. The stage refuses rather than writes, so the symptom is a missing series and a named cause.
- **Release dates** are the first 8-K or 6-K after a period end until decision 10 is built, and 131 of 1,755 quarters measured were dated before their results (Tesla's deliveries releases, monthly sales releases, preliminary releases). Under decision 10 one was early; the 294 quarters no release prints keep today's rule, 66 of them early, until their fallbacks are tuned.
- **First prints from a later alternative** (decision 9) can read another definition than the value: Costco's gross profit with and without membership fees (section 6, gap 14). The coverage section of `21` counts the rows whose two bases come from two alternatives.
- **Restated history.** The daily series is as known. A reader comparing it with a provider that reads restatements back sees differences on the days before a restatement, which `basis=restated` reproduces. A business discontinued in the middle of a year leaves a seam in the trailing twelve months until the company recasts its year (section 8).
- **Left out of version one:** forward ratios (their estimates are [estimates.md](estimates.md)'s), segment ratios, scores, sector-specific ratios, cross-company screens (one query per ratio over `period_ratios` is enough until a screen exists), calendar-quarter alignment across companies with different fiscal years, intraday ratios, benchmarks and relative valuation.
