# KPI leftovers, 2026-12-20

What is still open after the KPI work of 2026-12-13 to 2026-12-20: the
completeness diagnostic (19), the per-company override files, the four
company passes (Walmart, TSMC, Uber, Microsoft), the parser and diagnostic
fixes, and the KPI page's colour slots. Everything in that work is merged
(stonks-ai #90 to #102, stonks-ui #15 to #17).

Each item says what to do, where the evidence is, and whether it waits on a
decision. Re-check an item before acting on it: other sessions keep working
on the same companies, and an item may have been closed since this was
written.

A companion document, [kpi-leftovers-2026-12-tsla-meta-googl-avgo-amzn.md](kpi-leftovers-2026-12-tsla-meta-googl-avgo-amzn.md),
written the same day by the session that reviewed Tesla, Meta, Alphabet,
Broadcom and Amazon, lists that work's leftovers (#100 to #104). Read both.
This one covers Walmart, TSMC, Uber and Microsoft, and the items that touch
every company.

## Starting a session

- **Do not run `make documents-extract` yet.** The companion document's
  Housekeeping item 1 explains why: the database holds cells from parser
  versions 36, 37 and 38, from several branches, and extracting with
  main's version now would overwrite some of them. A mapping written
  against today's cells (the Netflix item in 2.3, for example) may need
  checking again after the re-extract.
- Its "Starting a new session" section has the rest of the setup: back up
  the `review` schema first, where the model key comes from, and
  `make typecheck` before pushing.

- Main is clean apart from uncommitted edits in five files in the main
  checkout, mostly `filings/parsers/doc_tables/` (196 lines). They come from
  another session, not from this work. Find out whose they are before you
  touch the parser.
- The API runs current code: it accepts the `member` reject reason.
- Tools for a company: `make diagnose COMPANY_IDS=<id> FILES=17,19`,
  `make kpi-grid COMPANY_ID=<id>`, `make chart-audit TICKERS=<T>` (it now
  checks the KPI page too), and the open issues with
  `curl "http://localhost:8000/admin/issues/?ticker=<T>&status=open"`.
- Skills: `fix-kpis` for mappings, manual facts and completeness;
  `review-kpi-proposals` for model runs; `fix-segments` and
  `fix-statements` for the statement side.
- Paid model runs (`make kpi-propose`) need the owner's approval for any
  batch of $0.20 or more.

## 1. Decisions for the owner

Each decision has options, the recommended one first, and what it unblocks.
Answer by code, for example "D1 A, D4 C, D15 B". Counts are from the
database on 2026-12-20 or 21.

Decisions raised by other sessions are in the companion documents, not
repeated here: S&P Global's ETF AUM basis (issue 85), Moody's recurring
revenue growth (419), Costco's warehouse openings (410) and special
dividends (412), SoFi's Lending revenue per product (374), and reading
walled IR sites through the Wayback reader (issue 310, which also fills
TSMC's 2019-2021 wafer shipments and 2010-2012 cash flows) are in
[kpi-leftovers-2026-12-20-12-companies.md](kpi-leftovers-2026-12-20-12-companies.md),
section 2.

### New KPIs and catalog changes

**D1. TSMC wafer shipments in 8-inch equivalents (issue 182).** TSMC
printed "Wafer Shipment (kpcs 8 inch-equiv.)" in 110 cells of 22
documents, 2004-2010, then moved to 12-inch equivalents. `wafer_shipments`
is on the 12-inch basis, so the older prints are rejected as another basis
and the series starts late.

- **A (recommended).** A TSMC key `wafer_shipments_8inch` and one mapping
  of that row. Cost: a catalog row, a mapping, a refresh. The page shows
  two series that do not join.
- **B.** Convert the 8-inch figures to 12-inch (divide by 2.25) onto
  `wafer_shipments`. One series, but every value is a calculation, not a
  print, which breaks "every value names its document".
- **C.** Leave them out. The series starts in 2011.

**D2. More TSMC KPIs from its management reports.** Printed and not read:
revenue share by geography (381 cells, 31 documents, 2003-2026), capacity
utilization (47 cells, 14 documents, 2003-2009), shares by application and
customer type (2003-2012), older technology node shares.

- **A (recommended).** Geography shares only: the longest series, a
  member split of one TSMC key, mapped.
- **B.** All four, each a TSMC key and mappings.
- **C.** None.

**D3. A global R&D expense KPI.** Every company prints R&D, and no key
reads it. A global key changes every company's prompts, so golden
documents must be labelled for it first (AGENTS.md, "The global catalog"),
then a measured eval round and a model run per company.

- **A (recommended).** Defer. R&D is a statement line, so the statements
  page already shows it where filers tag it.
- **B.** Add it now: golden labels, an eval round (about $0.05), then the
  re-runs, about $0.15-0.25 a company.

**D4. Walmart segment operating margin, FY2011-FY2024.** The MD&A prints
"Operating income as a percentage of net sales" for each segment (975
cells, 60 documents). The statement-bound `operating_margin` by segment
exists only from FY2025, and it divides by total revenues: FY2025 reads
Walmart U.S. 5.14%, International 4.46%, Sam's Club 2.6%. On net sales each
reads a little higher.

- **A (recommended).** A Walmart key on net sales
  (`segment_operating_margin_net_sales`), mapped for FY2011 on. Two
  series, each on one basis.
- **B.** Map the net sales prints onto `operating_margin`. One series, but
  its basis changes in FY2025, which the page does not show.
- **C.** Leave it out. Segment margins start in FY2025.

**D5. Walmart capital expenditures by segment.** Releases print Total U.S.
and Walmart International only, from FY2014, and the MD&A from FY2022.

- **A (recommended).** Leave it out: two members of three, no Sam's Club.
- **B.** Map them as members of `capital_expenditures`. The split will not
  add up to the company.

**D6. Walmart retail square feet.** "Retail square feet" at period end is
printed in 864 cells of 66 documents, FY2011-FY2027, by segment. No key
exists.

- **A.** A Walmart key `retail_square_feet` (a stock), mapped, by segment.
- **B.** Leave it out; store counts are already on the page.

No recommendation: it depends on whether you want footprint beside
store counts.

**D7. Walmart "Total U.S." comparable sales.** Printed beside the
segments' comps in 1,072 cells of 147 documents, 2004-2025. Nothing reads
it today.

- **A (recommended).** Map it as the member "Total U.S." of
  `comparable_sales_growth`. It sits beside Walmart U.S. and Sam's Club
  and is not their sum, so it must not be in a breakdown.
- **B.** Leave it out.

**D8. Walmart net sales and membership income growth.** 19 lists 64
quarters printed as change columns on "Net sales" and "Membership and
other income". You ruled that revenue means total revenues, so these are
not `revenue_growth`.

- **A (recommended).** Dismiss them as not the KPI (one `gap` issue,
  cause `not_a_defect`), so 19 stops listing them.
- **B.** A Walmart key `net_sales_growth`, mapped.

**D9. Walmart's `comparable_sales_growth_with_fuel` description still says
"not yet mapped".** Editing a description changes Walmart's prompts, so
the next Walmart run asks every document again.

- **A (recommended).** Fix it in the same change as the next Walmart model
  run (D15).
- **B.** Fix it now; the next run pays for it either way.

**D10. Uber's 2026 segment operating income.** It adds up to non-GAAP
operating income, not to GAAP income from operations. Mappings 516-519
file it on `non_gaap_operating_income` by segment.

- **A (recommended).** Keep it so.
- **B.** A new key for segment operating income. Clearer name, one more
  series.

**D11. An Uber segment margin key.** Segment operating income over Gross
Bookings (8.0% for Mobility in Q3 2026). No table prints it (0 cells), so
it would come from prose only, through a model run.

- **A (recommended).** Leave it out. The page can show the two series it
  divides.
- **B.** Add the key and a model run (a few cents, KPIs narrowed).

**D12. Uber `non_gaap_take_rate`, the take rate on adjusted net revenue.**
11 take-rate facts are rejected: 4 as other basis, which points at this
key, 4 as part, 2 as not a fact, 1 as another KPI.

- **A (recommended).** Leave the rejects; 4 facts are not a series.
- **B.** Add the key and re-run take rate (a few cents).

### Segments in the model's prompts

**D13. Old segments in the model's segment list.** The Microsoft agent
mapped the fiscal 2003-2009 divisions (Client, MSN, Server and Tools and
others), so they are now in the segment list every Microsoft prompt shows.
Short names like "Client" and "MSN" can match modern prose. Issue 26 is
the same problem at Alphabet: before the 2015 reorganization "Google" was
the company, and the segment rule files those figures on the Google
segment.

- **A (recommended).** List a member only for documents in the years it
  reported (`filings/kpis/segments.py`), before the next Microsoft or
  Alphabet model run. A code change for every company, proven by
  `kpi-eval` on the golden set.
- **B.** Remove Microsoft's old divisions from the list; their tables stay
  mapped. No prose for them.
- **C.** Leave it; review catches the misfilings.

Blocks the Microsoft runs in D15 (R11).

### KPI page

**D14. Cuts wider than the palette.** `make chart-audit` lists five cuts
with more members reporting at once than the page's eight colours, so the
members that stopped soonest are left out: Alphabet revenue by product,
2019-2020 (10 at once, both timelines); Amazon organic revenue growth by
product (9); SoFi total products (10-11, both timelines).

- **A (recommended).** Leave it. Five cuts, a few periods each, and
  nothing wrong with the data.
- **B.** A larger palette in stonks-ui (`MAX_SERIES` in
  `src/components/kpis/kpi-model.ts`, plus colours that stay distinct in
  light and dark). Every cut fits; twelve colours are harder to tell
  apart.
- **C.** Fold the smallest members into "Other" past eight. Every period
  adds up; the folded members lose their own bars.

### Paid model runs

**D15. Which model runs to approve.** None has run. Each goes through
`review-kpi-proposals` after it runs. Costs are estimates from past runs:
a whole company's run cost $0.16 (Netflix) to $0.23 (Moody's) uncached, and
a run narrowed to a few KPIs a few cents.

| # | Company | Run | Why | Estimate |
|---|---|---|---|---|
| R1 | Uber, Netflix, Palantir, Tesla | `make kpi-propose COMPANY_IDS=<id>` | Required by AGENTS.md after a segment change: PR #99 added their segment-measure segments to the model's segment list. | $0.60-0.90 for the four |
| R2 | Walmart | `KPIS=gross_margin` on transcripts, all years | Issue 119: no Q4 gross margin in any year; the calls state it. | < $0.05 |
| R3 | Walmart | `KPIS=effective_tax_rate` on MD&A, FY2014-FY2018 | Issue 120: 16 quarters, prose only. | < $0.02 |
| R4 | Walmart | `KPIS=gross_profit,operating_expenses,non_gaap_operating_income` on transcripts, FY2010-FY2016 | Segment figures the calls state. | < $0.05 |
| R5 | Walmart | `KPIS=customer_count` | 12 quarters missing inside the series. | < $0.05 |
| R6 | TSMC | `KPIS=revenue_growth,gross_margin,operating_margin,customer_count` on the 2005-2010 releases | Stored since #94. | < $0.03 |
| R7 | TSMC | `KPIS=eps_diluted,gross_margin,operating_margin,revenue_growth,revenue_usd_growth,advanced_technology_revenue_share` on the Q4 releases and decks, 2011-2026 | Full-year figures. Where a table prints the quarter, the model sees only forward-looking sentences, so most year results never reach it until the 2.1 item on that rule is fixed. | < $0.05 |
| R8 | Uber | `KPIS=adjusted_ebitda_margin`, 2019-2026 releases and remarks | Prose only, company and segments. | < $0.05 |
| R9 | Uber | `KPIS=members,monthly_trips_per_mapc,monthly_trips_per_mapc_growth`, 2021-2026 remarks and transcripts | Prose only. | < $0.05 |
| R10 | Uber | `KPIS=free_cash_flow`, 2019-2021 | The first table print is the Q1 2022 release. | < $0.02 |
| R11 | Microsoft | `KPIS=revenue_growth,operating_income,revenue` on the FY2003-FY2009 releases | Segment growth in prose for the old divisions. Decide D13 first. | < $0.05 |
| R12 | Microsoft | `TYPES=mdna KPIS=revenue_growth,organic_revenue_growth,azure_revenue_growth,office_365_commercial_revenue_growth,dynamics_365_revenue_growth,search_revenue_ex_tac_growth,windows_oem_revenue_growth,xbox_content_and_services_revenue_growth` | 10-K MD&A years for the "years missing" rows. | < $0.05 |
| R13 | Microsoft | `KPIS=effective_tax_rate` on the FY2004-FY2008 releases | Prose only. | < $0.02 |

- **A (recommended).** R1 to R6 and R8 to R10 now, about $1.0-1.3 in all.
  R7 after the forward-looking rule is fixed, R11 to R13 after D13.
- **B.** R1 only, the runs AGENTS.md requires, about $0.60-0.90.
- **C.** The narrowed runs only (R2 to R13), about $0.40, and R1 later.
- **D.** None for now.

Each run's facts take a review pass (`review-kpi-proposals`): R1 is a
whole company's facts four times over, the rest tens of facts each.

## 2. Work that needs no decision

### 2.1 Code and parser

| Item | Where | Evidence |
|---|---|---|
| Microsoft's fiscal 2008 segment years rank a later 10-K's reprint as the year as filed. `yearly_financials` gives them an `original_value` from the FY2010 10-K (filing 13378), so the KPI reads it as `statement`, above the FY2008 release. Entertainment and Devices Division revenue shows 8,502 million, against 8,140 printed; Microsoft Business Division operating income 11,681, against quarters adding to 12,364. It should rank as a reprint. | Statement side: the yearly stage or `refresh/published.py` | Checked 2026-12-20: still 8,502, source `statement`. |
| Alphabet's Q3 2013 non-GAAP operating margin reads 27.3% from a column headed GAAP; it should be 29.2%. The fix changes a global mapping. | `migrations/data/global/kpi-mappings.csv`; the fix-kpis casebook describes it | Checked 2026-12-20: still 27.3. Refresh every company after a global load. |
| TSMC parser items, not confirmed fixed: the 20-F MD&A repeats the last year in US$ under the same header, read as NT$; "% of sales" columns in 2002-2010 tables and the 2026 IFRS statements parse as amounts; the 2026 release statements are tagged usd although they are NT$; headers that run the year into the currency ("12 months ended Dec. 31 \| 2002 NTD") are not placed; the current-quarter column of "Summary:" tables has an empty header. | `filings/parsers/doc_tables/` | TSMC agent report. Check 17 for TSMC first. |
| Uber: the Q2 2019 10-Q exhibit heads its columns "Three Months Ended June 30," with the year on another row, so Q2 2018's tax rate is never placed (issue 226). A bare "2019" under a six-month group is read as fiscal 2019; mappings 251, 254, 258, 259 and 500 work around it. | Parser | Issue 226 |
| The model sees only forward-looking sentences in a document whose table already prints the KPI for the quarter, so year results stated in prose never reach it (TSMC's full-year EPS and margins). | `filings/kpis/llm.py`; a measured change through `improve-kpi-extraction` | TSMC agent report |
| A pre-XBRL 10-K that EDGAR dates off a year end is placed in no period, so Walmart's fiscal 2009 10-K is not stored (issue 511; NVIDIA's fiscal 2008 is the same case). | `_before_xbrl` in `filings/scripts/documents.py` | Issue 511 |
| The prose tier drops nine-month figures, so AMD's pre-XBRL Q3 and Q4 operating cash flow stay empty (issue 496). | `filings/kpis/clauses.py` | Issue 496 |
| `kpi-propose` requests are cut off at `KPI_LLM_MAX_TOKENS` (1500) on long candidate lists (issue 87). | `filings/kpis/llm.py` | Issue 87 |
| Microsoft's segment and company operating margin before fiscal 2010 could be computed from the table anchors, and gross margin FY2008-2012 from the company facts' gross profit. | KPI stages | Microsoft agent report |

### 2.2 Statement side

- TSMC's cash flow line is "Net cash generated by operating activities". A
  concept override (`ifrs-full:CashFlowsFromUsedInOperatingActivities` to
  "Operating Cash Flow") would bind `operating_cash_flow` to the statements
  for 2017-2025; table mappings fill those years for now. (`fix-statements`)

### 2.3 Mappings and manual facts

| Company | Item |
|---|---|
| Netflix | The 2009-2012 10-Q segment revenue tables carry their real titles since #96, and 19 lists the quarters they print. The Domestic, DVD and International series hold 4 to 7 quarters of 2009-2012 today. Map them. |
| Microsoft | The fiscal 2015 Q1 10-Q labels its row "Total D&C revenue", which no mapping reads. A mapping there would make manual fact 400002 unneeded. |
| Microsoft | Employees for FY2026: the 10-K says "approximately 223,000"; the model answered 223 and the check dropped it (issue 513). A manual fact fills it. |
| Microsoft | Not yet checked against the documents: `windows_oem_revenue_growth` FY2025, `xbox_live_monthly_active_users`, `linkedin_sessions_growth`, and the late starts of `microsoft_cloud_revenue`, `commercial_remaining_performance_obligations` and `free_cash_flow`. |
| Walmart | Ticket and traffic for Q1 FY2016: the Q1 FY2017 release prints the Walmart U.S. and Sam's Club tables under one title with no corner cell, and mappings 113 and 115 leave it out on purpose. |
| Walmart | Company eCommerce growth FY2018-FY2023: 33 quarters missing inside the series. The review document says they are not printed, but nobody has checked each one. |
| SoFi, S&P Global | Growth leads 19 listed: SoFi FY2025, S&P Global Ratings Q2 2023. |

### 2.4 Explain and dismiss

These are not defects in the pipeline. Each needs a dismissed issue, cause
`not_a_defect`, naming the documents checked, so 17 and 19 stop listing
them.

- Microsoft "Devices and Consumer (FY2013-FY2015)" revenue growth: no
  year figure for 2014 or 2015 beside four quarters. The 10-Ks print no
  yearly change for that segment.
- 17's "flows whose quarters miss the year":
  - Microsoft FY2003 segments: the year is the 10-K's pre-restatement
    print, and two quarters are later reprints;
  - Microsoft FY2004 Server and Tools: $2 million apart;
  - Uber 2020 segments: the 2020 restatement;
  - Netflix 2007 and 2008: Netflix restated quarters within those years.
- An accepted prose fact: Microsoft's FY2004 Q3 operating expenses of $7.9
  billion include cost of revenue. Reject it (reason `another kpi`).

### 2.5 Open issues

147 issues are open (2026-12-20), almost all `kpi`:

| Company | Open | | Company | Open |
|---|---|---|---|---|
| 1 Apple | 3 | | 12 Mastercard | 5 |
| 2 Alphabet | 5 | | 13 S&P Global | 16 |
| 3 Amazon | 5 | | 14 Broadcom | 1 |
| 4 Microsoft | 4 | | 15 Walmart | 16 |
| 5 Tesla | 6 | | 16 Moody's | 20 |
| 6 Uber | 3 | | 17 Costco | 6 |
| 7 Netflix | 3 | | 18 Palantir | 2 |
| 8 NVIDIA | 13 | | 19 TSMC | 4 |
| 9 Meta | 6 | | 20 ASML | 6 |
| 10 AMD | 5 | | 21 SoFi | 10 |
| 11 Visa | 8 | | | |

Most `bad_value` issues are extractor patterns found in review: a fix in
the model tier (`improve-kpi-extraction`), then a re-run. `00` lists each
company's issues beside the value the tables hold today.

## 3. Baseline: 19 on 2026-12-20

Rows per company and section, from
`make diagnose COMPANY_IDS=1,...,21 FILES=19`. Two sections hit the
runner's 200-row cap, so their counts are low for the later companies: run
each company alone for the full list.

| Co | Short of span* | Splits stop | Table rows | Cells unread | Segment rows | Rejected facts* | Segments lacking | Years missing | Guidance stopped |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 49 | 1 | 2 | 1 | 1 | 7 | 7 | 9 | 1 |
| 2 | 52 | 7 | 8 | 6 | 2 | 7 | 5 | 7 | 1 |
| 3 | 12 | 0 | 22 | 5 | 11 | 2 | 0 | 9 | 1 |
| 4 | 44 | 0 | 3 | 15 | 12 | 13 | 0 | 15 | 0 |
| 5 | 31 | 0 | 12 | 2 | 0 | 3 | 0 | 3 | 5 |
| 6 | 12 | 3 | 0 | 0 | 2 | 10 | 4 | 13 | 0 |
| 7 | | 8 | 41 | 16 | 3 | 19 | 1 | 15 | 8 |
| 8 | | 0 | 1 | 0 | 3 | 5 | 1 | 4 | 1 |
| 9 | | 0 | 4 | 6 | 2 | 0 | 0 | 1 | 0 |
| 10 | | 0 | 11 | 33 | 6 | 21 | 1 | 3 | 3 |
| 11 | | 0 | 6 | 2 | 1 | 14 | 1 | 7 | 0 |
| 12 | | 0 | 11 | 1 | 0 | 5 | 0 | 1 | 0 |
| 13 | | 0 | 23 | 15 | 10 | 30 | 6 | 6 | 1 |
| 14 | | 0 | 2 | 1 | 10 | 1 | 0 | 1 | 0 |
| 15 | | 2 | 4 | 2 | 7 | 40 | 6 | 14 | 3 |
| 16 | | 2 | 7 | 15 | 4 | 23 | 0 | 3 | 2 |
| 17 | | 0 | 0 | 3 | 2 | | 1 | 1 | 1 |
| 18 | | 1 | 0 | 0 | 0 | | 0 | 2 | 0 |
| 19 | | 0 | 2 | 1 | 0 | | 0 | 5 | 0 |
| 20 | | 4 | 29 | 3 | 0 | | 1 | 2 | 4 |
| 21 | | 0 | 5 | 0 | 0 | | 0 | 1 | 0 |

\* Capped at 200 rows: "Short of span" stops after company 6, "Rejected facts" after company 16.

Netflix, S&P Global, AMD, ASML and Amazon have the most table leads (table
rows, cells unread, segment rows). Those are mappings, the cheapest fills.

## 4. Housekeeping

- Other worktrees exist and are not part of this work:
  `stonks-ai-meta` (`fix/meta-q3-2012-eps-sign`), `stonks-ai-pp`
  (`feature/prior-periods`), `stonks-ai-pp2` (`exp/partial-year-moves`), and
  two detached ones under `/private/tmp`, one marked prunable.
- The agents' before-and-after diagnostic dumps were in the session's
  scratch folder under `/private/tmp`, which a reboot clears. Do not rely
  on them.
