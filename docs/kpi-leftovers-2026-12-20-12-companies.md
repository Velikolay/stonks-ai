# KPI leftovers after PRs #105 and #106 (2026-12-20)

What is still open after the KPI work of December 19-20, 2026, written so that a
new session can pick it up without the conversation that produced it. Those
two days covered `/fix-kpis` for AAPL, NVDA, AMD, V, MA, MCO, COST, PLTR,
SOFI, ASML, TSM and SPGI (PR #105), then four general rules that replaced 407
of the 515 manual facts it had added (PR #106). Both are merged into main
(`3f4878f`).

The doc is in five parts:

1. [State to start from](#1-state-to-start-from)
2. [Decisions for the owner](#2-decisions-for-the-owner): lettered options, cross-cutting first, then per company, and an answer sheet
3. [Engineering work that needs no decision](#3-engineering-work-that-needs-no-decision)
4. [Open data issues](#4-open-data-issues)
5. [Housekeeping](#5-housekeeping)

A suggested order is at the end.

Two other sessions wrote leftovers lists the same day:
[kpi-leftovers-2026-12-20-wmt-tsm-uber-msft.md](kpi-leftovers-2026-12-20-wmt-tsm-uber-msft.md) (Walmart, TSMC,
Uber, Microsoft, PRs #90 to #102) and
[kpi-leftovers-2026-12-tsla-meta-googl-avgo-amzn.md](kpi-leftovers-2026-12-tsla-meta-googl-avgo-amzn.md) (Tesla, Meta, Alphabet,
Broadcom, Amazon, #100 to #104). Some items overlap, TSMC's especially; read
all three before deciding.

## 1. State to start from

- **Code:** main at `3f4878f`, `PARSER_VERSION` 44.
- **Local database (`rag_db`):** already rebuilt on exactly that code. All 21
  companies are re-extracted at parser 44 and refreshed, so nothing needs
  re-running here.
- **Session result:**
  - +15,685 quarterly KPI rows, from 43,739 to 59,424;
  - +3,961 yearly rows, from 10,594 to 14,555;
  - +46 company × KPI series;
  - +9 KPI definitions net.
- **Another database** needs these steps once:

  ```bash
  make overrides-load COMPANY_IDS=0
  make overrides-load COMPANY_IDS=1,9,11,13,14,15,17,19
  make documents-ingest SOURCES=mdna     # stores each 10-K's and 20-F's employees section
  make documents-extract
  make refresh
  ```

- **Review backups:**
  - `backups/review-20261219-174043.dump`, taken before the session;
  - `backups/review-20261220-045255.dump`, taken after the PR #105 merge.

  The decisions made since then are only in the live `review` schema, so
  run `make review-backup DEST=backups` before anything risky.
- **Open data issues:** 147, of which 64 were filed in this session (section 4).

## 2. Decisions for the owner

**How to answer.** Each decision has lettered options; ★ marks the
recommendation of the agents that did the work. Reply with codes, for
example `D1 B, D3 A, D7a A, AAPL-1 A`, or fill in the
[answer sheet](#23-answer-sheet) at the end of this section. A decision
about what a KPI means is yours alone; the work each option implies is
named in it, so the session that takes your answers can start at once.

After answering, record each decision in the user memory
`kpi-owner-decisions-2026-12` and delete it from
`kpi-open-decisions-2026-12-20`.

### 2.1 Cross-cutting (these change several companies)

D1, D3, D5 and D7 change the most.

#### D1. MD&A as a default source for the model

**Today.** `kpi-propose` asks the model about transcripts, remarks, letters,
commentary, releases and report pages (`PROSE_TYPES` in
`filings/scripts/kpi_propose.py`), not the 10-Q and 10-K MD&A sections.
Four agents ran MD&A by hand:

| Company | Cost | Accepted | What it filled |
| --- | --- | --- | --- |
| Mastercard | $0.05 | 199 of 230 | 2 slot groups: 2009 cross-border growth, Q3 2016 organic growth; the rest second sources |
| S&P Global | $0.04 | 54 | segment facts |
| SoFi | — | 45 | mostly already in tables; loan platform volumes the releases do not print |
| NVIDIA | $0.08 | part of 1,013 | MD&A-only figures before XBRL |

Its rejects are mostly one kind: six- and nine-month figures filed as the
quarter (issues 418, 422, 466), and amounts in thousands with no scale
in the sentence (408).

- **A.** Add `mdna` to the default types now. Every company's next run asks
  its MD&A, about $0.05 a company, with more rejects to review until the
  period-span fix lands.
- **B ★.** Add it after the period-span extractor fix (section 3.1, first
  row) is measured on the golden set.
- **C.** Keep it opt-in (`TYPES=mdna` on a run), for companies whose gaps
  only the MD&A fills.

#### D2. Keep the PDF supplement parser

**Today.** `filings/parsers/doc_tables/pdf.py`, merged in #105, reads the
tables of operational data supplements (document type `supplement`) from
where their glyphs sit. It adds the `pdfminer.six` dependency. Only
mappings that name document type `supplement` read its cells. Visa's
supplements are the only copy of its operating data from FY2018, and the
623 Visa growth quarters of issue 465 come from them.

- **A ★.** Keep it.
- **B.** Remove it and the dependency. Visa loses its FY2018-on volume and
  growth by region and by credit and debit.

#### D3. Per-share flows summed across a stock split

**Today.** `dividends_per_share` is a flow since #106: a quarter is its
year to date less the quarters before, and a year the sum of its
quarters. The KPI stages cannot see split dates (`stock_splits` runs after
them and `filing_splits` is a statement table), so:

- a derived quarter below zero, or exactly zero between two non-zero
  quarters, is dropped. Apple FY2020 Q4, Mastercard 2013 Q4, Walmart FY2024
  Q4 and Moody's 2010 Q4 stay empty;
- a split that leaves a positive remainder still passes, and a year summed
  across a split mixes two share counts: Visa FY2015 reads 1.20.

Options:

- **A ★ (later).** Publish a split frame from `filing_splits` in
  `filings/refresh/published.py`, and put per-share amounts on one share
  count before subtracting or summing. That fills the four empty Q4s and
  fixes Visa FY2015. It is a new KPI read of statement data, which needs
  your yes under your standing rule.
- **B.** Leave it as is, and file the split years as dismissed issues that
  name the split.
- **C.** Derive no quarter or year whose components straddle a split. Visa
  FY2015 goes empty instead of wrong; the four Q4s stay empty.

#### D4. Read IR sites through the Internet Archive

**Today.** TSMC's and ASML's IR sites refuse an identified client. The
`wayback` reader exists, and its rows in `ir-sources.csv` are commented
out until you decide. For TSMC (issue 310) it would fill:

- 2019 Q3 to 2021 Q4 wafer shipments, operating expenses and cash flows,
  whose EDGAR decks are images;
- the platform revenue shares where the deck text holds no figures;
- US$ capex as spent, 2004-2026, printed only in the management reports
  and transcripts.

ASML's agent found no remaining ASML gap it would fill.

- **A ★.** TSMC only.
- **B.** TSMC and ASML.
- **C.** Neither. The TSMC gaps become dismissed `gap` issues ("not on
  EDGAR").

#### D5. A rounded first print against a finer print of the same figure

**Today.** Within a slot, the source rank wins first (a table beats
prose, whatever its date), then the first print. Three cases:

| Case | Shown today | The other print |
| --- | --- | --- |
| Netflix paid memberships 2013-2018 | letter 94.36M (first) | 10-Q 94.363M |
| Broadcom FY2009 Q2 and Q3 gross margin | a 2010 10-Q table's 30 and 39 | the release prose's 30.2 and 38.8 (first) |
| ASML quarters | deck 524 (first) | release 523.6 |

- **A.** Keep today's rule.
- **B ★ (the agents lean this way).** Where two prints agree within the
  coarser one's rounding, the finer one wins, whatever its rank or date:
  94.363M, 30.2 and 38.8, 523.6. Prints that disagree beyond rounding
  keep today's rule.
- **C.** As B, but only within one source rank. Netflix and ASML change;
  Broadcom stays 30 and 39, since a table still beats prose.

#### D6. A period's own print against a later reprint that differs

**Today.** Two cases where a later document's figure won over the
period's own:

- **ASML Q1 2003 backlog:** that quarter's release says €870M in prose, and
  a 2004 table reprints 889. A table outranks prose, so 889 is shown.
- **TSMC FY2013:** a rule merged in #105 now reads the FY2015 20-F's IFRS
  comparative column for 2013. Net income moved from 188,147, as first
  filed, to 183,850; operating income from 209,429 (the sum of the
  quarters) to 210,069.

- **A ★ (your standing first-print rule).** A document of the period beats
  a reprint, whatever its rank: ASML 870, and TSMC FY2013 back to its own
  documents' figures. Code: a rank step in the KPI normalization stage.
- **B.** Keep today's ranking: 889 and 183,850.
- **C.** ASML as A, and TSMC FY2013 as B, on the IFRS basis of the later
  years.

#### D7. Employees rules (four separate choices)

**D7a. Which print wins for a year's headcount.** Uber 2020 shows a deck's
19K (printed first) beside the 10-K's 22,800, and S&P Global 2019 a
release's 23,000 beside 22,500.
- **A ★.** The 10-K's or 20-F's year-end count wins.
- **B.** The first print wins, as for every other KPI.

**D7b. Pre-XBRL reports dated just off a year end.** `_before_xbrl` in
`filings/scripts/documents.py` places a 10-K filed before the first XBRL
filing only when its report date is exactly a year end. NVIDIA FY2008
(issue 510) and Walmart FY2009 (511) miss it by days, so their employees
sections and MD&A are not stored.
- **A ★.** Accept a report date within 7 days of a year end.
- **B.** Keep the exact match, and add those two years as manual facts.

**D7c. The `employees` document type** (each 10-K's and 20-F's headcount
section) is read by default, for the employees KPI alone.
- **A ★.** Keep it as built.
- **B.** Also ask it about every other KPI.
- **C.** Make it opt-in.

**D7d. Floors beside exact counts.** Apple's Q1-Q3 releases say "more than
100,000 employees" beside the 10-K's exact year-end counts, which draws a
sawtooth.
- **A ★.** Reject a floor wherever the year has an exact count, for every
  company (a check in the KPI stage or the extractor).
- **B.** Keep the floors.
- **C.** Reject floors everywhere, even where a series has nothing else.

#### D8. Nine-month flows from prose

**Today.** `filings/kpis/clauses.py` drops a nine-month figure. Before
XBRL, the 10-Qs state operating cash flow only year to date, so AMD's Q3
and Q4 of 2001-2006 and 2008 stay empty (issue 496). NVIDIA (382) and
Moody's (418, 506) lose figures the same way.
- **A ★.** Keep a flow's nine months as a year-to-date fact, so Q3 is the
  nine months less the half and Q4 the year less the nine months. This
  needs a measured golden-set round, since filing a nine-month figure as
  the quarter is today's commonest model error.
- **B.** Keep dropping them, and file those quarters as dismissed gaps.

#### D9. Parser rules for change columns

Each is checked against every company's stored documents before and after.

| Code | Rule | Where | A | B | C |
| --- | --- | --- | --- | --- | --- |
| D9a | "% Change \| '25 vs '24" is the change to the later year, on percent cells only | SPGI issue 343; about 16,000 cells at 11 companies | **★ yes** | no | |
| D9b | The 10-K's "2014 \| Change \| 2013 \| Change \| 2012": each change is to the year on its left | Apple issue 395 | **★ yes** | no | |
| D9c | "Y/Y" and "YoY" dated like "Year/Year Change"; today they stay plain changes | NVIDIA, Meta, TSMC | yes now | **★ measure on NVIDIA, Meta and TSMC first** | no |
| D9d | "Percent Increase (Decrease) \| 2013" is the change to that year | Mastercard | **★ yes** | no | |
| D9e | "adjust" in `_OTHER` makes "As Adjusted" columns kind `other`, so only mappings with `column_kind` `other` read them | Mastercard's question | **★ review which companies' "As Adjusted" columns are a non-GAAP basis and which are a restatement, then decide** | leave it | |

#### D10. Columns that name a measure under a dated title

**Today.** A header such as "2026 | Diluted EPS | Three Months" stays
undated, so that a member column never reads as the line. That leaves S&P
Global's adjusted EPS tables of 2017-2026 and its 2008-2016 "Reported vs.
Performance" tables unread (issue 342).
- **A ★.** Date such columns where the title names a single span.
- **B.** Leave the rule, and fill S&P Global by manual facts.

#### D11. Global rows the agents proposed but did not write

Each changes every company. A change to a global KPI's quote pattern
re-asks every golden document, so label those first
(`improve-kpi-extraction`). Answer per row: **A ★ yes** (measured), **B
no**, or **C** as a company row only.

| Code | Row | Raised by | Effect |
| --- | --- | --- | --- |
| D11a | Read EUR and other ISO currency units in company facts (`UNITS` in `filings/documents/xbrl_facts.py`) | ASML | ASML's and TSMC's tagged capex, buybacks and gross profit reach the global xbrl mappings |
| D11b | Narrow the `net_interest_income` description to lenders | ASML (issue 364) | Stops non-lenders' interest income being proposed as it; every prompt changes |
| D11c | Widen global mapping 328 to `adjusted operating (income\|profit)`, plus an adjusted operating margin row | S&P Global | Reads "adjusted operating profit" rows at every company |
| D11d | Global mappings 6, 7 and 8: allow `( \(loss\))?`, "net loss" and `( %)?` | AMD | Reads loss years' and percent-marked anchor rows |
| D11e | A capex mapping on `us-gaap:PaymentsToAcquireProductiveAssets` (document type xbrl), beside global mapping 76 | Visa | Capex for filers that tag that concept |
| D11f | Add "warehouse" to the `comparable_sales_growth` quote pattern | Costco | Costco's warehouse comparable sales in prose |
| D11g | Add `\bemploys\b` to the employees quote pattern | Moody's | "Moody's employs about ..." sentences reach the model |
| D11h | `us-gaap:CostsAndExpenses` as operating expenses for filers with no cost of revenue | Moody's (a company row for now) | Operating expenses for such filers |

#### D12. `17`'s "no stored release" counts IR page documents

**Today.** S&P Global's Q4 2016 is listed as having no release, though its
release came from an IR page.
- **A ★.** Count `ir` documents of release types.
- **B.** Leave it.

#### D13. A process rule for manual facts

This session's 515 manual rows came mostly from four patterns, and one
general rule each could read them (PR #106 replaced 407).
- **A ★.** Add to `fix-kpis`: a run that would write more than about 10
  manual rows with `method` `pattern` files an issue for a general fix
  instead.
- **B.** No rule.

### 2.2 Per company

★ marks the recommendation. "Built" means the agent already did it, so
answer only to keep it or undo it. A new KPI is a definition and mappings
in the company's folder; a new segment member changes the segment list
the model is shown, so a `kpi-propose` re-ask follows (a model run).

| Code | Question | Context | Options |
| --- | --- | --- | --- |
| AAPL-1 | Retail store count KPI | The MD&A prints the store count | **A ★** add a company KPI · B no |
| AAPL-2 | Capex basis (built) | Capex is the cash purchase of PP&E, as the definition says | **A ★** keep · B capex incurred (accrual) |
| NVDA-1 | DSO aggregation (built) | `days_sales_outstanding` changed from rate to stock, so its year is its Q4 | **A ★** keep · B back to rate (no year) |
| NVDA-2 | Revenue growth by market platform | Its own series beside the company's | **A ★** keep · B drop |
| NVDA-3 | Capex basis | Purchases of PP&E plus intangibles, as NVIDIA reports it, not the PP&E tag alone | **A ★** PP&E plus intangibles · B PP&E only |
| AMD-1 | 2009 basis (built) | 2009 read on the consolidated basis, not the Product Company's (before the Foundry spin-off) | **A ★** consolidated · B Product Company |
| AMD-2 | Capex before XBRL, 2002-2007 | The releases print only "capital additions" | **A ★** read capital additions as capex · B leave the gap |
| AMD-3 | Graphics 2010-2014 | The statements put Graphics' figures under EESC, and Computing Solutions under Computing and Graphics | **A ★** separate members (a statements fix through `fix-segments`, then a KPI refresh and a re-ask) · B leave it |
| AMD-4 | 2006 revenue growth | Stated only excluding Memory Products | **A ★** file it as organic growth · B as reported · C drop it |
| V-1 | Non-GAAP with no special items | A quarter with no special items prints no non-GAAP figure | **A ★** leave it empty · B take the GAAP figure as a calculated non-GAAP value |
| MA-1 | Adjusted growth keys | Growth of GDV (gross dollar volume), purchase volume, switched and cross-border transactions adjusted for the EU regulation, Venezuela and the like is rejected today as "other basis" | **A ★** company `non_gaap_*` growth keys, from tables and prose · B keep rejecting |
| MA-2 | GDV growth in US dollars | Printed beside the local-currency growth | **A ★** add a key · B no |
| MA-3 | Payment network and value-added services growth | Prose only so far | **A ★** defer until a release table prints them · B add now |
| MA-4 | Member names | Product members "Credit and charge" and "Debit", regions as Mastercard names them | **A ★** keep · B rename |
| MA-5 | `mastercard_cards` (to 2016) beside `cards` | Two different counts | **A ★** keep both · B merge |
| SPGI-1 | ETF AUM before Q2 2013 (issue 85) | Printed as S&P's own figure beside the combined one | **A ★** as printed · B start the series at Q2 2013 |
| SPGI-2 | 2017 operating margin guidance, 44.5-45.5% (issue 424) | On the adjusted basis; stored on neither key | A a manual fact on `non_gaap_operating_margin` · **B ★** an extractor fix, measured, with A if it fails · C leave it |
| MCO-1 | `ma_recurring_revenue_share` (issue 99) | Filed as a company row | **A ★** keep the company row · B the MA member |
| MCO-2 | MIS lines of business (CFG, SFG, FIG, PPIF) and MA's older lines | Not in the catalog | **A ★** add them, then a re-ask (model run) · B no |
| MCO-3 | Moody's KMV, 2002-2007 | Today under MA | **A ★** its own member · B leave it |
| MCO-4 | MIS before 2008 | Old basis, research included | **A ★** keep as reported, with a break at 2008, and MIS operating income for 2007 from the reorganization table · B start MIS at 2008 |
| MCO-5 | `recurring_revenue_growth` by line (issue 419) | Printed by line | **A ★** add · B no |
| COST-1 | Warehouse count by country | The sentence cells already hold the UK, Mexico, Japan, Korea, Taiwan, Australia, Spain, France, Iceland, China, NZ and Sweden; only U.S. and Canada are mapped | **A ★** Geographical members of `warehouse_count` · B no |
| COST-2 | The FY2009 Q4 release | Missing from the store | **A ★** ingest it · B no |
| COST-3 | Special dividends (issue 412) | Quarters show the regular dividend (FY2021 Q1 0.70), while the 10-K's year includes the special (FY2021 12.98, FY2024 19.36), so the quarters miss the year. FY2013 Q2 already shows 7.275 with its $7 special | **A ★ (dividends agent)** specials in the quarter declared: manual 10.70 (FY2021 Q1) and 16.02 (FY2024), so the quarters add up · B regular only in quarters, the mismatch dismissed as explained (Costco's agent; FY2013 Q2 then loses its special too) · C a `special_dividends_per_share` KPI, regular only in `dividends_per_share` |
| COST-4 | New KPIs | Warehouse openings (guidance and actuals), membership fee growth, net sales growth | **A ★** all three · B name the ones you want |
| COST-5 | Renewal rate for U.S. & Canada | Printed beside the worldwide rate | **A ★** a segment member · B no |
| COST-6 | Monthly sales releases | On the Q4 Inc feed only, retail months | **A ★** don't ingest · B ingest |
| COST-7 | `gross_margin` | Costco's figure is a share of net sales, not of total revenue | **A ★** keep it, and say so in the definition · B recompute it on total revenue |
| PLTR-1 | `free_cash_flow_margin` (built) | Adjusted FCF margin, printed every quarter, read from tables | **A ★** keep · B drop |
| PLTR-2 | Billings | A deck-only non-GAAP measure | **A ★** not now · B add |
| PLTR-3 | US commercial customer count growth | The only form printed after Q2 2024 | **A ★** a company growth KPI · B no |
| PLTR-4 | CEO letters on palantir.com | Rendered by JavaScript, not ingested | **A ★** leave them out · B a rendering fetcher (new source code) |
| SOFI-1 | `lending_revenue_per_product`, GAAP and adjusted (issue 374) | Printed from Q3 2026 | **A ★** add · B no |
| SOFI-2 | Tier 1 leverage and total capital ratios | Beside CET1 in the 10-Q tables | **A ★** add · B no |
| SOFI-3 | Fee-based revenue split | Low value | **A ★** skip · B add |
| ASML-1 | "Excluding EUV" bookings and backlog, 2010-2014 (issue 72) | The tables print them every quarter | **A ★** a twin key · B no |
| ASML-2 | Capex from Q2 2025 | Printed only in the deck, as PP&E plus intangibles, within 0.5% of the plain figure (Q4 2024: 706 against 704) | **A ★** map it, with its basis in the definition · B leave the gap |
| TSM-1 | Wafer shipments 2003-2012 (issue 182) | Counted in 8-inch equivalents, today's series in 12-inch | **A ★** a key of its own, `wafer_shipments_8inch` · B convert into the current series · C leave them out |
| TSM-2 | The six `*_revenue_share` KPIs | One KPI per platform today | **A ★** one `revenue_share` KPI on a Platform axis, keeping Others · B keep six |
| TSM-3 | Revenue share by technology | Parser 44 reads the technology pies from Q2 2020 | **A ★** not now · B add, like TSM-2 |
| GOOGL-1 | Employees from the release sentences | Mappings drafted: company, Google, Motorola Mobile. Q1-Q3 2014 move to the first print including Motorola (49,829, 52,069, 55,030), and each member gains 8 quarters | **A ★** map them · B keep the 10-K counts only |
| GOOGL-2 | Other Bets as a segment | Raised by Costco's agent | **A ★** yes · B no |
| MSFT-1 | FY2026 employees (issue 513) | The model read 223 for 223,000. The agent's note said 228,000, but the quote in the issue says 223,000; check the 10-K | **A ★** a manual fact with the 10-K's figure, and the scale class in 3.1 · B wait for the extractor fix |
| TSLA-1 | FY2016 employees | Printed only as two parts | **A ★** keep the gap · B sum the two parts |

### 2.3 Answer sheet

Copy this into the next session, with a letter after each code.
Leave a line blank to defer it.

```text
D1  D2  D3  D4  D5  D6
D7a D7b D7c D7d D8
D9a D9b D9c D9d D9e D10
D11a D11b D11c D11d D11e D11f D11g D11h D12 D13

AAPL-1 AAPL-2  NVDA-1 NVDA-2 NVDA-3  AMD-1 AMD-2 AMD-3 AMD-4  V-1
MA-1 MA-2 MA-3 MA-4 MA-5  SPGI-1 SPGI-2
MCO-1 MCO-2 MCO-3 MCO-4 MCO-5
COST-1 COST-2 COST-3 COST-4 COST-5 COST-6 COST-7
PLTR-1 PLTR-2 PLTR-3 PLTR-4  SOFI-1 SOFI-2 SOFI-3
ASML-1 ASML-2  TSM-1 TSM-2 TSM-3  GOOGL-1 GOOGL-2  MSFT-1  TSLA-1
```

## 3. Engineering work that needs no decision

### 3.1 Extractor fixes (`improve-kpi-extraction`, measured on the golden set)

The open `bad_value` issues of this session group into a few error classes.
Fix by class, not by issue, and label a failing document into `dev` first.

| Class | Issues | Example |
| --- | --- | --- |
| Six-month, nine-month or year-to-date figure filed as the quarter, or a period too long or short | MCO 418, 506; NVDA 381, 382; COST 409; SPGI 422; V 466, 497; SOFI 376 | "first half and nine months of 2022" as Q2 and Q3 |
| A segment's or line's figure filed as the company's, or two segments combined | MCO 417, 504; SPGI 421; SOFI 375, 377; V 499, 500 | "Ratings: 4th Quarter, 2020: Revenue increased 7%" as the company's |
| Another basis (constant currency, excluding an item, GAAP and non-GAAP crossed) | MCO 420, 503; COST 411; V 498; SOFI 378; ASML 359; AMD 360 | "Excluding the impact from unfavorable changes in FX ..., MIS revenue grew 8%" |
| A heading after its bullets, or two columns interleaved in deck text | MCO 503; PLTR 318, 319; AMD 360; NVDA 368 | the outlook title printed after its table |
| Floors, cumulative totals, plans, changes read as levels | NVDA 372, 383; SPGI 423; AMD 362; COST 410; SOFI 379; NVDA 384 | "exceeded $31 billion", "To date, we have repurchased" |
| Result and guidance confused, or an outlook recalled from a quarter earlier | AMD 361; NVDA 370; MCO 505 | Q3's actual filed as Q4 guidance |
| Sequential growth as year-over-year growth | NVDA 369 | "up 5 to 7 percent over the second quarter" |
| Scale and ranges | COST 408 (thousands with no scale in the sentence); MSFT 513 (223 for 223,000); SOFI 373 (range crossing into EPS); MCO 505 (range cut mid-way) | |
| Another KPI, or not a fact | ASML 358, 364; NVDA 371, 385; V 501 | EUV units inside bookings filed as EUV systems sold |

### 3.2 Parser and document fixes (`debug-pipeline-code`; check against every company's stored documents)

- **COST 432:** the MD&A states "(amounts in millions ...)" once under Item 2, and the last scale carries to the later tables. Gross profit dollars from FY2009 read at the wrong scale.
- **MA:** 39 cells never placed. These are Q1 10-Q MD&A tables whose year row the HTML grid misaligns.
- **TSMC:** the 20-F's US$ translation column reads as a second print of the year. The values are right, since NT$ prints first. Recorded as open in the casebook.
- **AMD:** Client and Gaming Q1 2024 has a header with no span, so the cell is not placed.
- **ASML:** from Q2 2025 the US GAAP supplements are image slides, and the slide reader can't parse their hidden text's header ("Three months ended Six months ended ...").
- **SPGI 512:** the employees section rule finds no Item 1 bounds in McGraw-Hill's FY2004 10-K. "Item 1." and "Item 2." are bare lines, and the line after each is not the item's title.
- **From the manual-facts plan, not started:**
  - Palantir's PDF decks: broken glyph spacing ("clos e d 78 d e a l s"), and figures printed as tiles ("US Commercial Total Contract Value $286M"). 37 manual rows stay because of this. Measure it before building.
  - Visa's non-GAAP tax rate: read the basis from the call's opening remarks, as is already done for constant currency. 17 manual rows. First check that the calls state the basis up front.
  - Small parser cases: a change column beside a single year column; a "Ratio" column; ASML's EUV and backlog figures, which the model sees and misses. These leave 13 manual rows at MA, V, SoFi and ASML.

### 3.3 Quick mapping and data items (no model spend)

- **TSMC 514, employees:** its 20-F Item 6.D headcount table is stored with cells, but nothing maps it. Proposed row: `19,employees,total,,employees,,,1,,,,period`. Check it against the header of `kpi-mappings.csv` and take the next id in TSMC's block.
- **Issue 341** (Mastercard employees, "only FY2014") is filled now (2002-2025 from the employees sections). Close it through the API.
- **Employees documents stored before the `cut()` fix** (fa59dd5) may hold stray text from before the section. Re-download them with `--override` (`SOURCES=mdna`). Their facts are already decided.
- **The 108 manual rows that stay:**
  - Visa's 37 dividend rows: its tags carry the quarterly rate, not a running total.
  - TSMC 1900151 and 1900159.
  - Costco 1700010-1700011 (an undated plain-text exhibit).
  - The 71 in 3.2.

  Delete each one once the pipeline reproduces it; `scripts/manual_facts_audit.py --offline` is the check.
- **Gaps the agents found the documents do not fill**, to file as dismissed `gap` issues where not yet filed:
  - NVIDIA: buybacks FY2010-12 and FY2021, FCF Q1-Q2 FY2012, FY2009 Q3-Q4 non-GAAP (images), Q3 FY2020 (misnumbered exhibit), FY2020 segment operating income;
  - Palantir: adjusted EBITDA margin Q1 2021, customer count growth Q2 2022 and FY2025;
  - Mastercard: organic growth 2009 Q2 and Q4, 2011 Q1, 2016 Q3, FY2014; opex 2005 Q4 and 2006 Q1; operating margin 2006 Q1 and Q3; tax rate 2007 Q4;
  - ASML: EUV systems recognized 2014-2017 and 2019;
  - TSMC: 2010 Q2-2012 Q2 cash flows.

  The NVIDIA agent dismissed none.

### 3.4 Skill updates (`update-pipeline-skills`)

- Add D13, once decided, to `fix-kpis`'s "Proposed rows and manual facts".
- Add the four general rules (slide text, place counts, employees sections,
  dividends as a flow) to the `fix-kpis` casebook if their "Docs:" commits did
  not already cover them: check `references/casebook.md`.

## 4. Open data issues

147 open. Read them with `make diagnose COMPANY_IDS=<id> FILES=00`, or
`GET /admin/issues/?ticker=<T>&status=open`.

**Filed this session (64):**

| Company | Issues |
| --- | --- |
| AAPL | 395 (revenue growth Q4s FY2019-25, see D9b), 403 (Retail operating income FY2008 as filed against the first print) |
| AMD | 360, 361, 362, 363, 496 (see D8) |
| ASML | 358, 359, 364 |
| COST | 408, 409, 410, 411, 412 (specials), 432 (MD&A scale) |
| MA | 341 (filled, close it) |
| MCO | 417, 418, 419, 420, 433, 503, 504, 505, 506 |
| MSFT | 513 |
| NVDA | 368, 369, 370, 371, 372, 381, 382, 383, 384, 385, 510 |
| PLTR | 318, 319 |
| SOFI | 373, 374, 375, 376, 377, 378, 379 |
| SPGI | 342, 343, 421, 422, 423, 424, 512 |
| TSM | 310 (Wayback), 514 (employees mapping) |
| V | 466, 497, 498, 499, 500, 501, 502 (the Oct 2023 call's 11% against the 10-Q's 12%) |
| WMT | 511 |

**Older, from before this session (83):** AAPL 45; AMZN 47, 48, 299-301;
ASML 71-73; AVGO 66; GOOG 25-28, 276; MA 24 (statement), 61, 62, 65; MCO
88-92, 94-98, 108; META 54-56, 294-296; MSFT 30, 106, 107; NFLX 33, 42, 43;
NVDA 31, 44; SOFI 77, 78, 109; SPGI 79-87; TSLA 50, 53, 231-234; TSM 67, 182;
UBER 224-226; V 6; WMT 34, 37-40, 100-104, 110-112, 119, 120. Some may have been
fixed by this session's rules. Re-read each against the current tables (`00`
prints today's value beside the reported one), and close the ones that hold.

## 5. Housekeeping

- **Worktrees** (all merged; remove them once nothing in them is needed):
  - `/Users/nikolayivanov/Git/stonks-ai-wt/`: the 12 tickers, `merge`, `gen-slides`, `gen-lists`, `gen-employees`, `gen-divflow` and `gen-merge`;
  - scratch worktrees under `/private/tmp/claude-501/s/553020025416/scratchpad/`: `merge/trees/*`, `{cost,ma,nvda,spgi,gen-merge}/base`;
  - `git worktree prune` for the ones marked prunable.

  Each has a `venv` symlink to the main checkout's `venv`.
- **Branches:**
  - local: `kpi/fix-{aapl,nvda,amd,v,ma,spgi,mco,cost,pltr,tsm,asml,sofi}`, `kpi/gen-{slides,lists,employees,divflow}`, `kpi/fix-12-companies`, `kpi/manual-facts-general`;
  - remote: `kpi/fix-12-companies` and `kpi/manual-facts-general`, both merged.

  `kpi/annual-prints-as-filed` and `kpi/fix-kpis-wmt-tsm-uber-msft` are older and not from this session.
- **Disclosure:** during the PR #106 merge, `pkill -f filings.scripts.kpi_eval`
  ran once. It would also have stopped a `kpi-eval` another session had running
  at that moment. Re-run any that stopped then.
- **Scratch files** worth keeping before the scratch folder is cleared: none
  beyond the review backup, which is already copied into `backups/`. The agents' reports and
  before/after comparisons are in
  `/private/tmp/claude-501/s/553020025416/scratchpad/` (`reports/`,
  `merge/kpicmp2/`, `gen-merge/kpicmp44/`).

## Suggested order

1. Answer section 2 in one round, with the answer sheet (2.3). D1, D3, D5 and D7 change the most.
2. Do the decision-free quick items: 3.3 and closing issue 341.
3. Run the parser rules D9 and D10, then a rebuild:
   `documents-extract`, a plain `refresh`, then `diagnose 17,19`.
4. Run the extractor rounds by class (3.1), period span first, since D1 depends on it.
5. Then the per-company KPI definitions (2.2) and any re-asks they need
   (model runs: ask before a batch of $0.20 or more).
