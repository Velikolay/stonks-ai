# KPI backlog after the December 2026 work

Every decision from the three leftovers lists of 2026-12-20 is answered here,
and the work it leaves is listed by the skill that does it. A session picks
up a section of the queue without the conversation that wrote it.

The three lists themselves are in git, unchanged, at commit `b742e5f`:

- `docs/kpi-leftovers-2026-12-20-12-companies.md` (AAPL, NVDA, AMD, V, MA,
  MCO, COST, PLTR, SOFI, ASML, TSM, SPGI; PRs #105 and #106);
- `docs/kpi-leftovers-2026-12-20-wmt-tsm-uber-msft.md` (PRs #90 to #102);
- `docs/kpi-leftovers-2026-12-tsla-meta-googl-avgo-amzn.md` (PRs #100 to
  #104).

Each code below (`12co D5`, `wmt D4`, `tsla A7`) names the list and the item
in it, where its evidence, issue numbers and costs are. Read the item there
before acting on it, and re-check it against today's tables: other sessions
work on the same companies.

## 1. State on 2026-12-21

- Main at `3f4878f`, `PARSER_VERSION` 44, and every company extracted at 44.
  The warning in the Tesla/Meta list (`tsla D1`) that the database mixes
  parser versions 36 to 38 is out of date.
- Review backup taken before this session: `backups/review-20261221-114104.dump`.
- Open issues: 140, after the closures in section 2.
- Worktrees and merged branches are removed. Six unmerged branches remain:
  `feature/document-sources-and-pilot-tuning`,
  `feature/kpi-review-proposals`, `feature/kpi-review-segments-splits`,
  `fix/half-years-beside-calculated-quarters`,
  `fix/segment-profit-cost-review` and `split-concept-normalization`.

## 2. Done on 2026-12-21

| Item | What |
| --- | --- |
| Issues 341, 294, 299, 301, 50 | Resolved after checking today's tables: Mastercard employees 2002-2025; Meta FY2013-14 employees (the quarters before Q2 2015 were never printed); Amazon International and AWS growth, 97 and 51 quarters; Amazon RPO, Q1 2018 to Q3 2026; Tesla deliveries and production, Q4 2012 to Q3 2026 |
| Issue 234 | Left open: Tesla's operational counts are filled from the deck text, but locations stop at Q3 2020, solar at Q4 2023 and the mobile service fleet at Q3 2025, besides the 2021-2023 holes (`tsla A6`) |
| Issue 514 | TSMC employees, mapping 1900493: the 20-F Item 6.D Total row, 2000-2025 |
| Issue 513 | Microsoft FY2026 employees, manual fact 400006: 223,000, as its 10-K prints. The 228,000 in the 12-company list was wrong |
| Issues 516-523 | Dismissed as explained: Amazon's two FCF-less TTM measures ended at Q4 2024 (`tsla A24 b`); Microsoft's Devices and Consumer yearly growth; and `17`'s quarters that miss the year for Microsoft's FY2003 segments and FY2004 Server and Tools, Uber's 2020 revenue and Netflix's 2007 and 2008 (`wmt 2.4`). The `17` ones carry their fiscal year, so `19` keeps checking the series |
| Prose fact 191 | Rejected, `another kpi`: Microsoft's FY2004 Q3 operating expenses of $7.9 billion include cost of revenue |
| Tesla "days of sales" (`tsla A4`) | Settled from the documents: the Q1 2020 letter, the first to say "days of supply", reprints 2019's quarters at the figures printed as "days of sales" (30, 18, 17, 11). It is one measure renamed |
| Model runs `wmt` R2-R6, R8, R9 and `tsla A6` (4.7) | 9 runs, 334 requests, under $0.05 in all (each run printed $0.00). Only 10 facts came through the checks: 9 accepted, 1 rejected (`part`). Most of what the gaps lacked was dropped by the checks or never shown to the model, so the slots the documents do state went in as 11 manual facts, and each pattern is an issue for 4.5 (524-528, 533, 534, 538). R10 asked nothing: Uber printed no free cash flow before 2021 (issue 536, dismissed) |
| Filled | Tesla energy storage 2021 from the 10-Q year-to-date sentences (500013-500016); Walmart FY2013 Q4 gross margin (1500156) and FY2020 Q3 weekly customers (1500157); Walmart Q1 effective tax rates FY2016-FY2018 (prose); TSMC revenue growth Q1-Q3 2005 (1900160-1900162) and Q2 2005 operating margin (1900163); Uber's Q2 2021 adjusted EBITDA margin (600001) |
| Dismissed as not printed | Tesla's Supercharger stations and connectors, mobile service fleet and locations for Q1-Q3 2021 and Q1 2022, which only the slide images print (529-532, `tsla A6 b`); Uber's member counts in the quarters it gave none (535), free cash flow before 2021 (536), and the company margin for Q3 2021 and before Q4 2020 (537); TSMC's Q1 2005 operating margin (539) |
| 4.1 mappings: AAPL, NVDA, AMD, MA | Apple `store_count` from the MD&A Retail table, FY2011 to Q4 FY2014 (100425); its Q4 FY2018 dividends were already read by 100405. NVIDIA's capex definition names the PP&E-plus-intangibles basis. AMD capital additions as capex where a span is placed (1000137-1000138) and 2006 growth excluding Memory Products as organic (manual 1000001-1000004). Mastercard `gross_dollar_volume_growth_usd` (1200142-1200151) and four adjusted `non_gaap_` growth keys (prose only, re-ask) |
| 4.1 mappings: MCO, COST, PLTR | Moody's KMV member 2000-2007, revenue and growth by line of business 2000-2026, recurring revenue growth by line (1600450-1600510; issue 419 resolved); the new members join Moody's prompts (re-ask). Costco warehouses by country (1700362-1700373, manual 1700073-1700077), the FY2021 and FY2024 specials (manual 1700012-1700013; issue 412 resolved), the U.S. and Canada renewal rate (manual 1700014-1700072), `net_sales_growth` and `membership_fee_growth` with golden labels, the `gross_margin` description. Palantir `us_commercial_customer_count_growth` (prose, re-ask) |
| 4.1 mappings: SOFI, SPGI, ASML, GOOGL | SoFi lending revenue per product, GAAP and adjusted, and its tier 1 leverage and total capital ratios (2100241-2100246; issue 374 resolved); S&P Global Ratings Q4 2023 growth (1300425). ASML bookings and backlog excluding EUV as twin keys to Q3 2014 (2000184-2000195; issue 72 resolved) and deck capex from Q2 2025 (2000196). Alphabet employees from the release sentences (200199-200202), Google other 2015-2019 on its own member (200203), the EC-fine rows ignored (200204) |
| 4.1 mappings: META, AVGO, AMZN, NFLX, MSFT | Meta `capital_expenditures_including_finance_leases` (900049, 18 golden facts relabelled) and the Reality Labs 2026-2027 loss outlook (manual 900001-900002). Broadcom FY2024 growth excluding VMware as organic (manual 1400001-1400003). Amazon's capex description. Netflix's 2010-2012 10-Q segment revenue tables (700375-700379). Microsoft "Total D&C revenue" (400604, manual 400002 deleted) and manual 400007-400019 for Windows OEM, Xbox Live MAU, LinkedIn sessions, Microsoft Cloud revenue and commercial RPO; open issues 545-548 for what only the pre-FY2022 transcripts would hold |
| 4.1 mappings: TSM, WMT | TSMC one `revenue_share` key on Platform (with Others) and Geographical, Q4 2001-Q1 2010 and from 2Q20 (1900488-1900499), `wafer_shipments_8inch` (1900500, manual 1900164-1900167; issue 182 resolved), the 2002-2005 statements' YoY column as revenue growth (1900501). Walmart `retail_square_feet` by segment (1500428-1500431, manual 1500158-1500161, ignore 1500427), `segment_operating_margin_net_sales` (1500432-1500434; issue 552 dismissed, no Q4 printed), Total U.S. comparable sales with and without fuel (1500425-1500426; issue 551). Walmart's net sales growth leads no longer show in `19`; ticket and traffic Q1 FY2016 were already filled; company eCommerce growth FY2018-FY2023 checked quarter by quarter, issue 550 left open |
| 4.1 mappings: TSLA, Uber | Tesla `non_gaap_net_income_ex_sbc_and_lease` and `non_gaap_eps_diluted_ex_sbc_and_lease` for Q1 2013 to Q2 2016 (500240-500241, the main keys on 500283-500284, ignore 500285; golden 2014 letters relabelled; 27 old-basis prose facts rejected `other basis`; issues 553-556 dismissed); the February 2014 28% target on the ex-SBC margin key (manual 500017, the GAAP placement rejected); `days_of_supply` from Q2 2018 with the 2019 "days of sales" (500279; 558); `active_fsd_subscriptions` (500282; 557); the update's diluted EPS rows, non-GAAP from Q3 2020 and GAAP fourth quarters (500286-500287). Uber's new unmapped label is "Adjustment to redeemable non-controlling interests", a reconciling line of the non-GAAP net income table since Q1 2026: no KPI, nothing mapped |
| Re-asks of the 4.1 keys (4.7) | Alphabet whole company (174 requests, $0.05): 96 proposed, 75 accepted, 21 rejected `part` (Google Inc.'s figures on the Google segment, the Google segment's UK; issue 559, as 26 and 27). Costco `net_sales_growth`, `membership_fee_growth`, `gross_margin` (98, $0.01): 124 proposed, all net sales growth, 113 accepted, 5 `another kpi` (comparable warehouse basis), 6 `period` (monthly sales); `net_sales_growth` now Q4 FY2003 to Q1 FY2027 (missing Q2 FY2007 and Q4 FY2004, whose releases state the growth only excluding the returns reserve or under EITF 03-10, and Q4 FY2009, whose release is not stored) and FY2003-FY2026 (FY2009 from mapping 1700374, the 10-K MD&A's 'Net sales increase (decrease)' row), with manual 1700078-1700080 for Q3 FY2003-FY2005, which the pre-XBRL calendar dropped (565, 566), and 1700081 for Q4 FY2005, which the model missed; `membership_fee_growth` is still empty, stated only in the MD&A (564). Meta both capex keys (98, $0.02): 176 proposed, 175 accepted, 1 `not a fact` (an analyst's question); `capital_expenditures_including_finance_leases` now Q1 2019 to Q3 2026 with 87 guidance issues; the 107 accepted `capital_expenditures` facts from FY2019 (90 guidance, 17 fourth quarters, all on the headline basis) rejected `another kpi`, and its Q4s now come from the statements. Mastercard four adjusted growth keys (38, $0.01): 61 proposed with Palantir's, 46 Mastercard: 37 accepted, 7 `period`, 2 `part`; GDV Q3 2016-Q1 2023 (8 quarters, with manual 1200008), purchase volume Q3 2016-Q2 2017, switched transactions Q1 2018-Q1 2023, cross-border FY2016 only (561, 562, 569; issue 62 resolved). Palantir `us_commercial_customer_count_growth` (23, $0.00): 15 proposed and accepted, Q2 2022-Q2 2024; the later quarters are deck tiles (567). Tesla (10), ASML (5) and Amazon (5) capex and basis keys: nothing new came through the checks (their series are the 4.1 mappings'); Amazon's dropped capex outlook showed its shareholder letters dated a year late (560). Tesla days of supply Q4 2020-Q1 2022 dismissed as image-only (568) |
| Alphabet call documents (section 2 of the 2026-12-21 owner decisions; `tsla D5`) | `ir-sources.csv`: the `wayback` row on (`abc.xyz/assets/*`) and a `template` row for the CEO's remarks on blog.google (type `remarks`, from 2024). Stored: 35 call transcripts, Q2 2016 to Q2 2025 (the archive holds none for Q3 2016 and Q2 2018 and nothing after October 2025), and 10 remarks, Q1 2024 and Q3 2024 to Q3 2026 (Q2 2024 and earlier are not under the template). Code: `ir.py` reads each archived file from its capture as made, query string included (the 2018 Q3 transcript exists only under `?cache=`), and asks the CDX listing up to four times with a three-minute timeout; `text.py` drops zero-width spaces from PDF text (the Q2 2019 transcript set two between every word). `kpi-propose --types transcript,remarks`: 89 extraction requests, 402 with the verifier, $0.03; 272 proposed, 250 accepted, 22 rejected (13 `other basis`, the figures excluding the EC fines and the 2017 tax law, as `tsla A14 c`; 4 `part`, G Suite customers, AI Mode DAU, Play devices, YouTube users; 2 `not a fact`; 1 `period`; 1 `member`; 1 `other basis`, the Q4 2024 buybacks of $15 billion where the cash flow says 15,551). Series: operating expenses Q1 2017 to Q2 2025 (44 quarters to 75; issue 276 stays open for Q3 2025 on and 2018 Q2, 2019 Q3, 2021 Q3), segment revenue growth (Google Cloud 6 to 22 quarters, Google Services 6 to 22, YouTube ads 5 new), TAC rate to Q2 2020, Cloud backlog Q2 2025 to Q3 2026 (6), Gemini app MAU 4 to 5, YouTube Music and Premium 1 to 3, capital expenditure guidance 3 to 8 issues (2025's $75, $85 and $91-93 billion, 2026's $175-185 billion). Q4 2025 Cloud backlog, $240 billion, is manual fact 200175 from the blog post (issue 575). Issues 575-577 |
| Costco `membership_fee_growth` over the MD&A (4.7, issue 564 resolved) | `--types mdna --kpis membership_fee_growth`: 98 requests, $0.02; 121 proposed, 105 accepted, 9 `other basis` (excluding the FY2007 deferred-fee adjustment, the FY2009 litigation charge or foreign currency), 7 `period` (the 10-K's year filed as Q4, issue 572). Manual 1700082-1700085 for FY2016, FY2018, Q1 FY2004 and Q2 FY2026 (issues 572, 573). Now Q1 FY2003 to Q1 FY2027, every first to third quarter (72), and FY2003-FY2026; fourth quarters are never printed (574, dismissed) |
| Manual facts the pipeline now reproduces (4.6) | 71 manual rows deleted, each slot checked before and after a refresh (same value and source): no slot emptied or changed. Costco renewal rate, U.S. and Canada (`--types mdna --kpis renewal_rate`: 98 requests, $0.01; 72 proposed, 72 accepted, U.S. and Canada and worldwide): 46 of 1700014-1700072 deleted, 22 quarters and FY2009 added; 10 stay (issue 599). Walmart: a company `gross_margin` row, the global one with "gross profit rates?" added (`--types transcript --kpis gross_margin`: 33 requests, $0.00; 2 proposed and accepted, Q4 FY2013 and the new Q4 FY2014, 23.9); 1500156 deleted; issue 525 resolved. Uber: a third alternative, "adjusted ebitda" within 120 characters of "margin as a percentage of gross bookings" (`--kpis adjusted_ebitda_margin`: 113 requests, $0.00; 2 proposed and accepted, Q1 and Q2 2021); 600001 deleted; issue 533 resolved. `manual_facts_audit.py`, live, on 1, 3-6, 8-10, 12-15 and 17-21 (450 requests, $0.06): 19 found at slot and value, written from the cached whole-catalog answers and reviewed (18 accepted, Tesla's Q3 2021 storage rejected `period`), and deleted: Microsoft 400007, 400008, 400011-400014, 400017; Tesla 500005; Mastercard 1200008; Walmart 1500155; Costco 1700044, 1700058, 1700064, 1700082, 1700083; Palantir 1800032-1800033; TSMC 1900163. A table now prints, at the same value, TSMC 1900161 and 1900164-1900166, and Tesla's FY2021 storage (500016, 3.992 GWh, already the slot's value): deleted. Alphabet, read only (121 requests, $0.03): 53 paid clicks and CPC growth rows "found", all as the company figure where the rows sit on `Property` "Aggregate" (56 such rows), so none is reproduced on its member; nothing else found. Moody's holds no manual rows. Golden sets named wmt: 198 right, 22 wrong before; 198 and 24 after (issue 600); uber unchanged, 182 and 1 |
| Moody's whole-company re-ask (4.7, after the 4.1 KMV member and lines of business) | 990 extraction requests, 812 of them new (the dry run's count; the rest cached), 1,814 model calls with the verifier, $0.22 (one request cut off at 4,000 tokens twice, an outlook table of 2017; asked again, it answered). 343 proposed, 5 guidance accepted by rule; of the 338 reviewed, 300 accepted and 38 rejected: 18 `member` (2002-2007 "financial institutions and sovereigns" growth filed on Financial Institutions), 11 `part` (corporate finance and organic MA or RD&A growth on MIS or the company; four Professional Services headcounts from deck overviews), 4 `period`, 2 `second value` (a 180 bp currency effect as organic growth), 2 `other basis`, 1 `not a fact`. Series: Moody's KMV revenue 22 to 24 quarters (2002-2007 whole) and KMV revenue growth new, Q3 2003-Q3 2006 (6); revenue growth by line 52 to 59 quarters for FIG, PPIF and Structured Finance (SF from Q1 2005), ERS 29 to 32, PS 32 to 35, RD&A 41 to 43; organic growth by line from Q3 2015 for SF, FIG, PPIF and PS (one to two quarters each) and from Q4 2015 for ERS; MA organic growth from Q3 2008. Line revenue was already whole from the 4.1 tables. Left: the prompt lists 15 segments, latest first, so FISR and Public Finance are cut and Corporate Finance is never listed (`_NOT_A_SEGMENT` matches "corporate"): FISR and Public Finance growth stay empty and Corporate Finance growth has no prose (issue 584, for 4.5 item 2). The 2006-2007 text releases' "Three Months Ended Year Ended" headers read the year as a quarter (585), and two IR files of 2012 and 2013 Q3 are swapped (586). Smaller patterns are in issue 587. The 11 `19` rows for MA-only measures on MIS lines are dismissed (588-598). MIS 2007 operating income was left alone (owner question) |
| Alphabet call KPIs (4.7a) | Four company keys, `count` and `stock`, each figure the call or release states for the quarter it reports on, a floor ("over", "surpassed", "+") accepted where no exact print exists (the 2026-12-13 ruling): `waymo_paid_rides_per_week` Q2 2024 to Q1 2026 (6 quarters, 50,000 to 500,000), `youtube_shorts_daily_views` Q4 2020 to Q2 2025 (12, 3.5 to 200 billion), `youtube_shorts_monthly_users` Q2 2022 to Q4 2023 (5, 1.5 and 2 billion), `ai_overviews_monthly_users` Q1-Q2 2025 (2, 1.5 and 2 billion). Golden: `alphabet-calls` (13 transcripts and remarks, dev) and the new keys on `alphabet-milestones`; dev 100% precision, calls recall 74% (14 of 19), milestones 15 of 16 to 17 of 18, `alphabet-2004-2014` unchanged. `kpi-propose --kpis` the four, default types: 26 extraction requests, 68 with the verifier, under $0.01; 28 proposed, all accepted. Manual 200176-200179 for the four slots the extractor drops (issues 582, 583). Gaps not printed dismissed (578-581). Cloud deals over $1 billion and AI Mode users left out (4.7a) |
| Global rows (`12co D11` b-h, `tsla A27`, `tsla A28` a; 4.1) | Branch `kpi/global-rows`. Golden labels first: 141 facts from the documents alone (cash and marketable securities 124, advertising revenue 8, free cash flow margin 9; comparatives, Microsoft's online advertising and Palantir's table-only adjusted margin optional); the `employs` and comparable-warehouse sentences and SoFi's net interest income were already labelled. **Definitions:** `net_interest_income` narrowed to lenders (b); "warehouse" and "comparable ... basis" in `comparable_sales_growth` (f), so Costco's identical company row went; `\bemploys\b` in `employees` (g), so Moody's company row went; new global `advertising_revenue`, `cash_and_marketable_securities` (stock) and `free_cash_flow_margin` (A27), and Meta's `advertising_revenue` row went (the global one adds "revenue from advertising", Meta's 2012-2015 wording; mapping 900033 stays); Netflix's and Walmart's company rows and AMD's and Palantir's margin rows stay, their bases being their own. **Mappings:** 328 reads adjusted operating profit and leaves out pro forma tables (c; S&P Global's Q1 2022 pro forma tax-rate table had given 1,388), 86 reads "adjusted operating income margin"; 6, 7 and 8 read the loss and "%" forms (d), so AMD 1000102-1000103 went; 368 `PaymentsToAcquireProductiveAssets` (e), so Amazon 300251, NVIDIA 800033 and Visa 1100416 went, and SoFi gains capex 2019-2026; 369 (XBRL) and 372 (table rows) for cash and marketable securities; 370 free cash flow margin, so AMD 1000100 went; 3 leaves out non-GAAP, adjusted, excluding and pro forma rows (A28); 87 leaves out columns headed GAAP or Segment, so Alphabet's Q3 2013 non-GAAP operating margin is 29.2, not 27.3. **h not done:** of the 11 filers that tag `us-gaap:CostsAndExpenses`, 7 include cost of revenue in it (Alphabet, Microsoft, Netflix, AMD, Meta, Uber, S&P Global; 286 slots would be wrong), and a mapping cannot test for a cost of revenue line, so Moody's company row 1600441 stays. **A28:** `17`'s anchor section is the same 17 rows before and after; the narrowing drops only Moody's four 2011-2012 "excluding Legacy Tax Matters" prints (duplicates). Tesla 500240 stays: its rows ('Net income (loss) (Non-GAAP)', 2013-2016) never matched mapping 3, and it maps the ex-SBC-and-lease basis; 500283 reads the '- Non-GAAP' rows into `non_gaap_net_income` and stays too. **Data:** statements unchanged; quarterly KPIs +812 rows, yearly +227, guidance unchanged, nothing removed: cash and marketable securities for Apple, Alphabet, Amazon, Microsoft, Tesla, Netflix, NVIDIA, AMD, Mastercard, S&P Global and ASML, Costco `warehouse_openings` (company key, table-only, fiscal 2004-2021, by segment from fiscal 2013), SoFi capex, Apple's and S&P Global's capex now from the productive-assets tag at the same values, Alphabet's Gemini MAU and API tokens as stocks (FY2025 750 million and 10 billion, where the average gave no year). An advertising table row was tried and dropped: Alphabet's MD&A percent and annual columns read as quarters. Issues 601-605: 602 resolved (AMD's headline total with long-term securities for 2011-2013, mappings 1000139-1000141; the global description now says the KPI is the printed total, long-term securities in where the headline counts them), 604 resolved (Netflix's printed total stands, restricted cash included from Q3 2024, mapping 700380), 605 open for 4.3's advertising item. **Measured** (dev, production, `SINCE=2008`, DeepSeek; baseline on the catalog before the change, $0.18 for its four runs, then dev production after, $0.15): precision 97.5% to 97.3%, recall 83.8% to 83.4% on the larger golden set (1,406 to 1,436 facts; on the new labels the baseline's recall is 82.0%), right 1,178 to 1,197, wrong 40 to 44; 41 facts fixed (21 cash and marketable securities, both Broadcom free cash flow margins, the rest answers that moved) and 26 broken, none on a changed row: answers moving with every prompt (Uber's segment margins skipped, Tesla's 2016 deliveries and S&P Global's 2009 EPS range read as second values). Then, approved: dev model-only 98.2% / 88.5% to 98.1% / 88.5% (right 3,242 to 3,305, wrong 86 to 92, golden 3,662 to 3,733; $0.20); test production 97.2% / 90.3% to 96.5% / 88.5% (right 325 to 324, wrong 12 to 15; $0.04); test model-only 98.3% / 93.3% to 98.4% / 93.6% (right 981 to 1,009, wrong 26 to 25; $0.07); one request each in the model-only runs fails on every try. The new keys kept no wrong fact anywhere: cash and marketable securities 55 of 67 required facts on dev model-only, 19 of 28 in production, 23 of 25 and 4 of 6 on test; advertising revenue 5 of 5 and 2 of 2; free cash flow margin 2 of 2 on dev. Broken on a changed row: three employees facts (Walmart FY2023 filed as FY, Walmart Q4 FY2011 1.4 million as a second value, Moody's 2011 headcount filed as FY2011), all boilerplate sentences the old patterns already showed. The cash description's last edit (the printed-total sentence) came after scoring. **Re-ask:** not run (see 4.7) |
| 4.2 parser and document code (2026-12-22) | Branch `parser/backlog-4-2`, `PARSER_VERSION` 45, `RESULTS_TEXT_VERSION` 6. **Done:** change columns D9a-D9d and `tsla B6` (Meta, Alphabet, Amazon, Broadcom), measure columns under a dated title (D10, issue 342 resolved), ISO currencies in company facts (D11a), a statement's lone dash as zero (B3, issue 300 resolved), "A +/- B" outlook ranges (B4), earnings exhibits under other 8-K items (B5), pre-XBRL 10-Ks listed with their filing date (D7b, issues 510 and 511 resolved), Costco's MD&A scale (issue 432 resolved; gross profit from tables FY2006-2026), S&P Global's FY2004 Item 1 (issue 512 resolved), Costco's 52-week pre-XBRL quarter ends (issue 565 resolved), Amazon's letters dated by their own year (issue 47 resolved), releases that open on the results they announced (`tsla B10`: Amazon Q4 2002, Moody's Q1 and Q2 2003), `17` counting an IR copy of an EDGAR release, plain-text tables headed by a rule of dashes and "March 31, 2004 and 2003" (S&P Global's Q1 2004), and no stock split where a share count stood still (Microsoft's SFAS 123 reprint had read as 4-for-3). **Closing run:** every company re-extracted, full refresh; statement tables equal to the baseline; quarterly KPIs +267 rows, yearly +347, guidance +100 (Broadcom's ranges). Two company ignores the new documents needed: Walmart 1500424 (the January 2009 recast 8-K's net sales) and TSMC 1900301 (its Q1 2006 unconsolidated summary). **Manual facts deleted:** AMD 1000002-1000004, Costco 1700010-1700011 and 1700073-1700077, TSMC 1900160 and 1900162 (found by the audit); Costco 1700078-1700080 became accepted prose facts. **Left:** issue 226's fourth quarters (done 2026-12-23, next row); Costco 1700081 stays manual; Mastercard 1200004-1200007 are reproduced by prose accepted before this branch and keep their table quote, which no mapping reads; ASML's image-only supplements need OCR; Amazon's Q4 2002 release is stored but plain text, so it gives no table cells; `tsla B9` changes no mapped figure; Mastercard's Q3 2020 nine-month table (doc 4268) stays undated; Palantir's decks and Visa's tax-rate preface were not measured (the audit finds none of their manual rows reproduced) |
| 4.2 follow-ups (2026-12-23) | **Done:** Amazon's shareholder letters re-proposed on their redated years (issue 47; 47 facts, 44 accepted, 3 rejected; `SINCE=1997`, since the 1997-1999 letters now sit before the default 2000); a segment name the PDF text breaks with spaces ("A WS") is joined before the name and part checks (`_with_initialisms_joined`), which gave AWS revenue 2023-2025 and its 2025 growth from the letters; from the code review of PR #111, a 52/53-week filer's third quarter counted from the year end before, an item heading with no scale ending the last one's, the AWS join refused only between two words in capitals, and the 8-K gap rule from 2011 only. Issue 226: the effective tax rate is the provision over income before tax from the statements where no document prints one, ranked after every print (`RATE_BASES`, PR #113): Uber's Q4 2018-2023, and 378 quarters and 43 years at every company. `17`'s unplaced mapped rows and `19`'s unread cells hashed (PR #114): the scorecard runs in under 3 minutes, where `17` alone ran over 50 |
| 4.5.1 period span (2026-12-22) | Branch `extractor/backlog-4-5`. A flow's figure the model files as the quarter but states for six or nine months, year to date, "through the third quarter" or 36 weeks moves to that span (`on_own_span`; nine months a `period_months` 9 fact, as manual rows are); a rate's longer span is dropped; a 10-K MD&A's Q4 is its year (`on_year`); "three and six months" gives the quarter its own figure (issue 524's class: Walmart's Q2 FY2016 tax rate); GWh is no scale (528). Golden: 70 nine-month and half-year labels from the documents (48 dev, 22 test) and four issue documents in dev (`r45-period-span`); `kpi-eval` gained the period `9M`. Baseline re-asked on main (f6c0005 had edited a KPI description; $0.44). Dev model-only 3,306 right and 92 wrong before, 3,337 and 91 after (32 fixed, 0 broken); production 1,191 and 41, 1,194 and 40; test model-only 1,004 and 28, 1,015 and 28; production unchanged (329 and 14). MD&A is now a default `kpi-propose` type (`12co D1 B`). **Manual facts deleted:** Microsoft 400010, Tesla 500014-500015, now accepted prose facts (91325-91327), slots unchanged after the refresh. **Left:** the Walmart tax rates of issue 524 and the 2021 MWh figure of 528 wait for their re-asks (4.7); five nine-month cash flow and buyback figures the model passes over (Netflix, Moody's, Visa, Mastercard) and Netflix's nine-month net additions, which the verifier calls a part |
| 4.5.2 segments by year (2026-12-22) | `wmt D13` A: the prompt lists the segments of the year a document reports on, from the first year a member's revenue is reported to the year after its last (`segment_members` publishes `first_revenue_year`; `CompanySegments.of_year`). Microsoft's 2003-2009 divisions leave its modern prompts, Alphabet's "Google" its pre-2010 ones (issue 26's cause; the misfiled facts were rejected). Batch $0.36 (every prompt whose list changed). Dev model-only 3,337 right and 91 wrong before, 3,327 and 78 after; production 1,194 and 40, 1,193 and 39; test model-only 1,015 and 28 both; production 329 and 14, 322 and 15 (seven skips in seven documents). A fiscal 2012 Microsoft document also lists Commercial and Devices and Consumer, which the fiscal 2014 10-K reprints back to 2012. R1 and R11-R13 are unblocked |
| 4.5.3 other error classes (2026-12-22) | Checks only, no prompt change (model cost under $0.02, all for new golden documents and the audit): two cuts in one sentence (`with_listed_cuts`, 599), MWh in a GWh KPI (528), number words (582), "new" before a name in the verifier (583), an editorial label (575), "excluding" a named business as organic (Broadcom company row; AMD's sentence is skipped by the model, so no row), a weekly frequency as `customer_count` (526), no bullets' heading for a sentence outside them (527), a slide title at the end of its page or run on after the page before (600), the base year of a guidance, a recalled outlook (370), a range in words (384), "over the second quarter" as sequential (369), "a 4.8 percent benefit" (371), cumulative totals (383), "new warehouses" (410). Dev model-only 3,327 right and 78 wrong to 3,372 and 77, production 1,193 and 39 to 1,230 and 37 (37 new golden facts in sets `r45-two-cuts`, `r45-excluding-business`, `r45-mwh`, `r45-editors-note`, and Walmart's weekly customers); test model-only 1,015 and 28 both, production 322 right both, wrong 15 to 16. Manual facts deleted, each slot checked before and after a refresh: Costco 1700019, 1700033, 1700037, 1700048, 1700053, 1700057, 1700059, 1700062; Alphabet 200176, 200177, 200179; Broadcom 1400001-1400003; Walmart 1500157 (item 4 C1's); no slot emptied or changed, and Costco's 10-K year-end rates gained 18 year slots, both cuts. Walmart's FY2010-FY2013 weekly customers (526, R5a re-run, $0.01): 22 floors accepted, 13 quarters filled. Stay: Costco 1700042 (the whole-catalog prompt skips the sentence) and 1700056 (now found as the year, not its Q4 slot); Alphabet 200175 (the backlog sentence names no Cloud) and 200178 (a verbless fragment with no small word, which a rule cannot tell from a table row); AMD 1000001 (skipped); TSMC 538 (a model skip: needs an example). Not done: 411 (local-currency comps: "local currency" as an organic basis would drop Mastercard's local-currency volume growth), 424, 534, and the 12co 3.1 issues 358-364, 372-379, 408, 417-423, 466, 497-506 |
| 4.5.4 `tsla C` items (2026-12-23) | C1: the verifier reads revenue, income and sales as one line's words and "total", "worldwide", "global" as the whole (573); C2: "for the quarters ended ..." names quarters, so "0%" is kept (it was `year_as_quarter`, not grounding); C3: Tesla's `vehicle_production` and `vehicle_deliveries` patterns read "produce" and "deliver" (company rows), and "factory" is a neutral word; the segments by year of 4.5.2 already keep Model 3/Y off 2014's prompts; C4: prose prints of one day rank by document type, a release first, unless the winner is a finer same-day print rounded (`_finest_of_the_day`; a KPI refresh of every company moved 24 quarterly and 8 yearly values, each read: Meta's capex to the release's two decimals, S&P Global's ETF AUM kept at the slides' billions, Microsoft's FY2024 growth 15% to 16% as reported, Visa's Q4 2008 capex 92 to 93, deck against call, unresolved); C5: `revenue_growth` held to GAAP under a non-GAAP section (66). Model cost $0.01. Dev model-only 3,372 right and 77 wrong to 3,395 and 76, production 1,230 and 37 to 1,252 and 37 (21 new golden facts: `r45-tesla-models`, `r45-verifier-words`, `r45-zero-percent`, and the Q2 2014 production guidance draw6 lacked); test model-only 1,015 to 1,016 right, production 322 to 323, wrong unchanged. Manual facts deleted, slots checked before and after: Costco 1700085, Alphabet 200173 and 200174, Tesla 500008; one slot moved, Alphabet's Q4 2019 tax rate, and is back at the call's 0.3% after C4. Stay: Costco 1700084 (skipped), Tesla 500009 (the verifier reads "produced at the Fremont factory" as a place) |
| 4.5.5-4.5.7 forward-looking rule, cut-off, golden labels (2026-12-23) | Item 5 (`wmt 2.1`): in a Q4 document a KPI whose quarter a table prints and whose year none does keeps its year sentences, and its year result is no longer dropped as the table's (`open_years`); "exiting the year with" is the Q4 rate (`exit_rate`). Item 6 (87): a request cut off twice is asked again in halves (the 4,000-token default was already in). Item 7 (`tsla C8`): Meta's golden documents already label `total_expenses`, `non_gaap_total_expenses` and the widened `ad_impressions_growth`; Amazon prints `seller_unit_mix` in table rows only, which prose labels leave out, so no label changed. Model cost under $0.01. Dev model-only 3,395 right and 76 wrong to 3,395 and 75; production 1,252 and 37 to 1,255 and 36 (5 year facts now scored, 3 found); test (`tsla C7`) model-only 1,016 and 28 both, production 323 and 16 to 326 and 16 (4 year facts now scored). Unblocks R7 (4.7) |
| 4.5.8 | Done 2026-12-23, from the 4.7 review: a pair of spans before its figures (issue 607) and the span heading over a sentence (606). Dev 8 fixed, 0 broken in both modes; test unchanged. The 10-K's prior-year heading stays open (608) |
| 4.5.9 | Done 2026-12-23, from the global re-ask review: a "respectively" pair of days (issue 616) and a bare dollar amount at its section's scale (617). Dev 2 fixed, 0 broken; test +1 right in each mode |
| 4.5.10 | Done 2026-12-23, from the Moody's re-ask (issue 584: "Corporate Finance" is a segment, f9c1197): a table's header set as a line is a span heading (issue 774). Moody's re-ask $0.28, 982 facts decided (909 accepted, 73 rejected); dev production 1 wrong fewer on the new golden set `r47-span-line`, nothing else moved. Then a line named inside a named segment ("Within MIS, global corporate finance revenue ... increased 73%") is the line's, in the checks and the verifier (issue 780): golden set `r47-named-line` 1 fixed in each mode, dev and test unchanged; only Moody's moved (169 facts, all accepted; Corporate Finance growth gains 2009-2013's fourth quarters, Structured Finance its 2002-2009 quarters). Open: 775-779 (comparative year, segment sections on the company, MA bullets as guidance, About Moody's headcount, line initials) |
| Diagnostic 19 pass, MSFT, TSLA, UBER, NFLX, PLTR, TSM (2026-12-23, PR #112) | Six company agents (9407da6), then the owner's decisions (29fae35: cash and marketable securities without investments, Azure's "over 100%" as a floor, Roadster deliveries as Tesla's deliveries before Q4 2012, TSMC's annual report revenue note). `19` for the six fell from about 514 rows to 269; every row left is a dismissed or open issue. Manual facts: Tesla 9 to 14 rows (Roadster deliveries 2011 Q2-2012 Q3, ex-credits automotive margin 2021 Q2-Q4, issue 729), Palantir 35 to 38 (Q3 2022 net dollar retention, Q4 2020 and Q4 2022 segment growth, issue 635); 500008, 500014-500015, 1800029-1800030 freed |
| Diagnostic 19 follow-ups (2026-12-23, PR #112) | Parser: change columns headed "Inc./(Dec.)", after each later year, "2023 to 2024 % Change", a basis with a footnote mark, TSMC's yearly "YoY" (issues 662, 691, 692); Microsoft's reconciliations dated by their rows (663); slide tables of amount/share pairs, two-period highlights, day headers, short rows; MD&A item numbers in a cell of their own (Palantir's three missing sections, 633). KPI stages (096f66c): margins from the KPI series where the statements give none (944 slots at 20 companies), inner quarters from a half year or nine months (152 quarters), a split's total within its members' rounding (Netflix, 766); a KPI refresh of all 21 companies added 1,096 slots, lost none, changed 15. Mappings: Microsoft's constant-currency growth FY2018-2023 (3845be8), Uber's 10-K segment growth (ed5898f), TSMC's deck cash and capex, Tesla's hidden key metrics (4616bec). Global patterns ("on a non-GAAP basis" gross margin, Treasury securities in cash, operating loss) and a re-ask of those two KPIs at every company and Uber's trips per MAPC: $0.10, 224 facts, 199 accepted. `19` fixes for dismissed issues and missing keys |
| Issues 772, 773 (2026-12-23, PR #112) | 772 (f22c190): an IR report takes the quarter its headline names where the feed files it under another; of 2,386 stored IR documents only Moody's four swapped moved, and 2013's guidance no longer reads as 2012's (586, its duplicate, closed). 773 (8834437): Palantir's MD&A gross profit, 2019 Q1-Q2 |
| Review fixes (78bed30, PR #112) | Seven findings of a code review of the KPI checks and stages, each with a regression test: an inner quarter's period end, `_rounds_to`'s cap (figures of 10 or more only), segment slots after the move onto the year, mixed-case organic words, spelled "hundred", nine months in the verifier, a moved year to date the tables print. Golden set and a KPI refresh of all 21 companies unchanged |
| Left open | Issue 119 (Walmart's calls state the Q4 gross margin only for FY2011, FY2013 and FY2014, and the change in basis points otherwise); 120 (11 Q2 and Q3 tax rates, issue 524); 234 (the later stops, 4.6); Walmart's FY2010-FY2013 weekly customers (526) |

## 3. Decisions

The owner accepted every recommendation (★) of the three lists on
2026-12-21, except where this section says otherwise. The table records
what each one decides, so a session need not reopen the lists to know the
answer.

### 3.1 The answers that differ from a ★ or had none

| Code | Decision |
| --- | --- |
| `12co D3` | **C now, A later.** Derive no per-share quarter or year whose components straddle a stock split: Visa FY2015 dividends go empty instead of 1.20. The published split frame (A) is approved as the follow-up, through `refresh/published.py` |
| `12co COST-3` | **A.** Costco's specials go in the quarter declared: manual facts 10.70 (FY2021 Q1) and 16.02 (FY2024), matching FY2013 Q2's 7.275 |
| `wmt D6` | **Add `retail_square_feet`.** A Walmart stock KPI by segment, from the tables (864 cells, FY2011-FY2027) |
| `tsla A4` | **a**, from the documents (section 2): widen mapping 500279 to read "days of sales" |
| `tsla A10` | **c.** Meta's figures excluding one-time charges stay out, as Alphabet's excluding the EC fine (`tsla A14 c`); an ignore mapping each, so `19` stops listing them |
| `tsla A20` | **a.** Amazon's 2015-2016 cash flow statements were filed net of incentives, and the gross line is filed only from the FY2017 10-K, so c would put two years on a reprint. Keep capex as printed, with the basis in the description |
| `wmt D15` | **Narrowed runs now, whole-company runs later.** Approved: R2 to R6 and R8 to R10 (about $0.35), and `tsla A6` if its estimate is under $0.20. R1 (Uber, Netflix, Palantir and Tesla, whole company) waits for the extractor rounds of section 4.5 and `wmt D13`, so their facts are proposed and reviewed once. R7 waits for the forward-looking rule; R11 to R13 wait for `wmt D13` |
| `12co MSFT-1` | Done (section 2) |
| `12co TSLA-1` | Done before: issue 509 dismissed |
| Alphabet AI Mode users (2026-12-21) | **No KPI.** The 2026 figure counts AI Mode and AI Overviews merged, so it continues no series |
| Walmart weekly customers FY2010-FY2013 (2026-12-21) | The releases' "served customers and members more than 200 million times per week" is weekly `customer_count`, a floor (4.5 item 3, issue 526) |
| Alphabet Gemini app MAU and API tokens per minute (2026-12-21) | `stock`, not `average`, like the other call keys |
| Costco warehouse openings (2026-12-21) | Gross, as the MD&A's preopening tables print them (fiscal 2006-2021), relocations included |

### 3.2 Accepted as recommended

Cross-cutting, from the 12-company list:

- **D1 B:** MD&A becomes a default `kpi-propose` type once the period-span
  fix (4.5) is measured.
- **D2 A:** keep the PDF supplement parser.
- **D4 A:** read TSMC's IR site through the Wayback reader; ASML stays off.
- **D5 B:** where two prints agree within the coarser one's rounding, the
  finer one wins, whatever its rank or date.
- **D6 A:** a document of the period beats a later reprint, whatever its
  rank: ASML Q1 2003 backlog 870, and TSMC FY2013 back to its own
  documents' figures.
- **D7:**
  - a: a 10-K's or 20-F's year-end headcount beats an earlier print;
  - b: `_before_xbrl` accepts a report date within 7 days of a year end;
  - c: the `employees` type stays read for the employees KPI alone;
  - d: reject a floor wherever the year has an exact count, for every
    company.
- **D8 A:** keep a flow's nine months as a year-to-date fact (a measured
  round).
- **D9:**
  - a, b, d: yes;
  - c: measure "Y/Y" and "YoY" on NVIDIA, Meta and TSMC first;
  - e: review which companies' "As Adjusted" columns are a non-GAAP basis
    and which a restatement, then bring the rule back for a decision.
- **D10 A**, **D11 a-h A**, **D12 A**, **D13 A**. Each global row is
  measured, and its golden documents are labelled first where it changes
  prompts.

Per company, from the 12-company list. Each is option A, except SPGI-2 B:
an extractor fix, measured, with a manual fact if it fails.

- **AAPL:** retail store count KPI; keep capex as cash purchases.
- **NVDA:** keep DSO as a stock; keep growth by market platform; capex is
  PP&E plus intangibles.
- **AMD:**
  - 2009 on the consolidated basis;
  - capital additions as capex for 2002-2007;
  - Graphics as its own member, a statements fix and then a re-ask;
  - 2006 growth excluding Memory as organic growth.
- **V:** a quarter with no special items has no non-GAAP figure.
- **MA:**
  - company `non_gaap_*` growth keys;
  - a key for GDV growth in US dollars;
  - payment network growth deferred until a table prints it;
  - keep the member names, and keep `mastercard_cards` beside `cards`.
- **SPGI:** ETF AUM as printed.
- **MCO:**
  - keep `ma_recurring_revenue_share` as a company row;
  - add MIS and MA lines of business, then a re-ask;
  - KMV as its own member;
  - MIS before 2008 as reported, with a break;
  - `recurring_revenue_growth` by line.
- **COST:**
  - warehouses by country as Geographical members;
  - ingest the FY2009 Q4 release;
  - add warehouse openings, membership fee growth and net sales growth;
  - U.S. & Canada renewal rate as a member;
  - no monthly sales releases;
  - keep `gross_margin` on net sales, and say so in the description.
- **PLTR:**
  - keep `free_cash_flow_margin`;
  - no billings;
  - a US commercial customer growth KPI;
  - no CEO letters.
- **SOFI:** add `lending_revenue_per_product` and the Tier 1 leverage and
  total capital ratios; skip the fee-based split.
- **ASML:** "excluding EUV" twin keys; capex from the deck, from Q2 2025.
- **TSM:**
  - `wafer_shipments_8inch`, the same as `wmt D1 A`;
  - one `revenue_share` KPI on a Platform axis, keeping Others;
  - no technology shares for now.
- **GOOGL:** employees from the release sentences; Other Bets as a segment.

Walmart, TSMC, Uber and Microsoft list:

- **D1 A:** the same as TSM-1.
- **D2 A:** TSMC revenue share by geography only.
- **D3 A:** no R&D KPI for now.
- **D4 A:** `segment_operating_margin_net_sales`, from FY2011.
- **D5 A:** no Walmart capex by segment.
- **D7 A:** "Total U.S." comparable sales as a member, in no breakdown.
- **D8 A:** dismiss the net sales and membership growth leads.
- **D9 A:** fix the `comparable_sales_growth_with_fuel` description in the
  next Walmart run.
- **D10 A:** Uber's 2026 segment operating income stays on
  `non_gaap_operating_income`.
- **D11 A** and **D12 A:** no Uber segment margin, and no non-GAAP take
  rate.
- **D13 A:** the model is shown a segment only for documents of the years
  it reported. This comes before the Microsoft and Alphabet runs.
- **D14 A:** leave the palette at eight.

Tesla, Meta, Alphabet, Broadcom and Amazon list:

- **Tesla:**
  - A1 b: `non_gaap_net_income_ex_sbc_and_lease` and its EPS twin to Q2
    2016;
  - A2 a: the 28% guidance moves to the margin excluding stock-based
    compensation;
  - A3 a: automotive margin as printed, with its break;
  - A5 a: `fsd_subscriptions`;
  - A6 a, then b.
- **Meta:**
  - A7 a: DAU and MAU years are Q4's;
  - A8 a: a headline capex key beside `capital_expenditures`;
  - A9 a: buybacks as cash paid;
  - A11 b: ads-delivered and impressions growth split at 2019;
  - A12 b: no mobile KPIs;
  - A13 a: Reality Labs operating income guidance.
- **Alphabet:**
  - A14 c: an ignore mapping;
  - A15 a: `NetIncomeLoss`;
  - A16 a: "Google other (2015-2019)" as a member.
- **Broadcom:** A17 a: non-GAAP revenue only where it differs; A18 a: growth
  excluding VMware as organic growth, in a Broadcom row.
- **Amazon:**
  - A19 a: operating expenses as printed;
  - A21 a: product groups as revenue members, after A23;
  - A22 d: no further retail KPIs;
  - A23 a: the segments move to Business Segment;
  - A24 b: done;
  - A25 a: the MD&A guidance repeats stay accepted, deduplicated in code
    (C6);
  - A26 c: no OpenAI or Anthropic commitments.
- **Global:**
  - A27: yes to `advertising_revenue`, cash and marketable securities, and
    free cash flow margin; no to operating income growth excluding FX and
    to `non_gaap_gross_profit`;
  - A28 a: narrow global mapping 3 to leave out non-GAAP rows.

## 4. Work queue

Order: 4.1 first (no model spend, no code), then 4.2 to 4.4 with one
re-extract and a full refresh at the end of the parser work, then 4.5, and
the model runs of 4.7 as each one's blocker clears. Ask before any model
batch of $0.20 or more, and refresh without `STAGES=` after any statement
change.

### 4.0 What is left, sized on 2026-12-24

Measured on the database at `9436d4d` (171 open issues; `17` and `19` run
for all 21 companies with no row limit). In order of value for the work:

| # | Item | Size | Cost |
| --- | --- | --- | --- |
| 1 | ~~One guidance issue per KPI, cut, period and range (4.3)~~ Done 2026-12-24 (4.3) | 3,801 of 9,498 `kpi_guidance` rows repeat an issue of the same KPI, cut, period and range issued within 7 days, at 19 companies: NVIDIA 1,658, Moody's 710, Walmart 474, SoFi 455, Visa 441, Netflix 409, S&P Global 236, Meta 228, Amazon 201, TSMC 199 | Stage code only |
| 2 | ~~The cached re-asks of 4.9~~ Done 2026-12-25 | 176 facts at 12 companies today's checks would add, never proposed; Netflix; `wmt` R2, R3, R5, R8. Written from the cache alone (the other prompts changed since 12-20 and were not asked, about 7,000 requests): 158 facts at 11 companies, 138 accepted, 20 rejected (11 `member`, Alphabet's aggregate clicks, issue 25; 4 `part`; 4 `period`, issue 783; 1 `other basis`). Netflix asked ($0.09): 147 facts, 125 accepted (17 hedged floors), 22 rejected (9 `another kpi`, issue 612; 5 `period`, issue 786). Alphabet's TAC rate from the 10-Q and 10-K MD&A ($0.01): 37 facts, all accepted, so its years run 2002-2025 and its quarters 2020-2026 but Q4. R2, R5 and R8 had nothing new. Issues 783-789 | $0.10 |
| 3 | `17` reads dismissed `gap` issues (4.4, `tsla B2`) | 2,059 or more of the 5,393 "Missing quarters inside a KPI series" rows (38%) are in series a dismissed `gap` issue explains | A SQL change |
| 4 | Microsoft MD&A re-asks (665, 667) | Effective tax rate FY2005-FY2009, 14 quarters; Microsoft Cloud gross margin FY2021 Q1-Q3 | One `--types mdna` run |
| 5 | Slots filled from a later document that restated the period (4.3) | 242 rows: Mastercard 78, Moody's 50, Microsoft 23, Visa 22, Alphabet 20 | An owner rule, then stage code |
| 6 | Deck chart tiles (4.9 parser: 630-632, 693) | Palantir's commercial customer count stops at Q4 2021 (about 19 quarters), its customer growth lacks Q1-Q3 2026 and segment growth two Q4s; Uber's segment margins from 2025 | Parser, uncertain; manual facts may be cheaper |
| 7 | Statement anchors (4.4) | Meta's and Tesla's Q4 2016 net income (`B8`), the last anchor miss at each; Microsoft's FY2008 segment years ranked as filed from a later 10-K (8,502 against 8,140). `17`'s anchor section: 17 rows, 9 of them S&P Global's | A full refresh and `chart-audit` each |
| 8 | Palantir's remaining deal value (634), Microsoft's 10-K segment years (664) | About 12 year ends; about 9 segment years | A mapping or re-ask each |

Low value, or only as a side effect:

- The about 110 open `bad_value` issues that are extractor patterns: their
  facts were rejected, so today's tables are right, and a fix helps later
  runs only. Choose by `19`'s "Rejected facts in slots the KPI lacks" (255
  rows: Moody's 57, Walmart 37, S&P Global 26, AMD 21, Microsoft 19), where
  the rejection left a hole.
- `17`'s "KPI prints that disagree", 18,616 rows: Visa 3,822 and Mastercard
  5,287 (Visa's organic payments volume growth alone 1,782); 4,007 are
  prints a year or more later, kept second by design. A filter would make it
  readable; it fixes no figure.
- `12co D3 C`: one wrong figure, Visa's FY2015 dividends (1.20, calculated).
- AMD Graphics, Amazon's segments to Business Segment and TSMC's operating
  cash flow override: the series exist, on another member or axis or from
  tables. Amazon's matters as the blocker of its product groups (A21).
- ASML's image supplements (OCR), Amazon's Q4 2002 plain-text release,
  Mastercard's Q3 2020 nine months, `tsla B9`: one document each.

Found done or gone: `17`'s print rounding (`tsla B1`, 7619861, 2026-12-20)
and IR copies of releases (`12co D12`, a587036); `12co D7a` (one slot left,
Moody's, within 2%: the finer-print rule settled the rest); the
`extractor/backlog-4-5` branch (PR #118 merged). Alphabet's Other Bets
already has revenue and operating income for 48 quarters, 2014-2026, so
check what `12co GOOGL-2` still lacks before working on it.

### 4.1 Mappings, definitions and manual facts (`fix-kpis`)

These are cheap and touch one company each. Where an item adds a segment
member or changes a definition's words, a re-ask follows (4.7).

- ~~**AAPL:** retail store count KPI.~~
- ~~**NVDA:** capex as PP&E plus intangibles.~~
- ~~**AMD:** capital additions as capex, 2002-2007; 2006 growth as organic.~~ The 2006 growth excluding Memory Products went in as organic (manual 1000001-1000004), per the decision.
- ~~**MA:** adjusted growth keys; GDV growth in US dollars.~~ The adjusted keys are prose only: re-ask, 38 requests.
- **MCO:** ~~KMV as its own member~~; MIS 2007 operating income from the
  reorganization table (open: the documents print three figures, owner
  question); ~~`recurring_revenue_growth` by line~~; ~~the new lines of
  business~~, whose re-ask is 4.7 (812 requests, about $0.12).
- **COST:**
  - ~~warehouses by country, from cells already stored~~;
  - ~~manual facts for the specials (`12co COST-3`, issue 412)~~;
  - ~~warehouse openings~~ (done 2026-12-21: gross, `warehouse_openings`, table-only; was the owner question: gross openings including relocations, as the MD&A's preopening tables print them for 2006-2021, or net new warehouses; the releases' "plans to open N more" are rest-of-year plans), ~~membership fee growth and net sales growth~~;
  - ~~the U.S. & Canada renewal rate member~~;
  - ~~the `gross_margin` description~~;
  - ingest the FY2009 Q4 release (open: neither EDGAR nor the IR feed holds it;
    dismiss issue 571 as not stored).
- ~~**PLTR:** US commercial customer count growth.~~
- ~~**SOFI:** lending revenue per product, GAAP and adjusted (issue 374);
  Tier 1 leverage and total capital ratios.~~
- ~~**ASML:** "excluding EUV" bookings and backlog (issue 72); capex from Q2
  2025.~~ Owner question: Q1-Q3 2010 first prints are on the pre-2011 definition.
- **TSM:**
  - ~~`wafer_shipments_8inch` (issue 182)~~;
  - ~~the six `*_revenue_share` KPIs folded into `revenue_share` on Platform~~;
  - ~~revenue share by geography (`wmt D2`)~~.
- **GOOGL:**
  - ~~employees from the release sentences~~;
  - ~~"Google other (2015-2019)"~~;
  - ~~an ignore mapping for the EC fine rows~~;
  - ~~the Q3 2013 non-GAAP margin read from a GAAP column, a global mapping:
    refresh every company after~~: mapping 87's column pattern, 29.2 (section 2);
  - ~~Q4 2025 Cloud backlog (`tsla D5`)~~: manual fact 200175, from the CEO's remarks on blog.google (section 2).
- **WMT:**
  - ~~`retail_square_feet`~~;
  - ~~`segment_operating_margin_net_sales`~~;
  - ~~"Total U.S." comparable sales~~;
  - ~~dismiss the net sales growth leads~~;
  - ~~ticket and traffic for Q1 FY2016~~;
  - ~~eCommerce growth FY2018-FY2023, each missing quarter checked~~.
- **TSLA:**
  - ~~`non_gaap_*_ex_sbc_and_lease` for 2013 to Q2 2016~~;
  - ~~move the February 2014 guidance~~;
  - ~~widen mapping 500279~~;
  - ~~`fsd_subscriptions`~~.
- **META:**
  - ~~headline capex key~~;
  - split `ad_impressions_growth` at 2019 (open, owner question: the 10-Q MD&A already counts ads across Meta's products from Q1 2018, and "Family of Apps" wording starts in 2021-2022, so 2019 is not where the measure changes);
  - ~~Reality Labs outlook as segment guidance~~;
  - ~~an ignore mapping for the one-time rows~~: Meta prints those figures in prose only, so no table row needs one.
- ~~**AVGO:** organic growth excluding acquisitions, in a Broadcom row.~~
- **AMZN:** product groups as revenue members, after A23 (open, waits for
  A23 in 4.4); ~~capex description for 2016-2017~~.
- ~~**NFLX:** the 2009-2012 10-Q segment revenue tables (`wmt 2.3`).~~
- **MSFT:**
  - ~~a mapping for "Total D&C revenue", so manual fact 400002 can go~~;
  - ~~check the unchecked series listed in `wmt 2.3`~~.
- ~~**SoFi and S&P Global:** the growth leads `19` lists (`wmt 2.3`).~~
- ~~**Apple:** Q4 2018 "Cash dividends declared per share" (`tsla D6`).~~
- ~~**Uber:** the new unmapped label in `17` (`tsla D6`).~~
- ~~**Global rows (`12co D11`, `tsla A27`, `tsla A28`):** label the golden
  documents first for any row that changes prompts (`improve-kpi-extraction`),
  then load `COMPANY_IDS=0` and refresh every company.~~ Done 2026-12-21
  (section 2), D11h left as Moody's company row; the re-ask is 4.7.

### 4.2 Parser and document code (`debug-pipeline-code`)

Done 2026-12-22 and 2026-12-23 (section 2), issue 226's fourth quarters
included, except ASML's image supplements, Mastercard's Q3 2020 nine months,
Amazon's Q4 2002 table cells, `tsla B9` (it changes no mapped figure) and the
two items measured first.

Check each change against every company's stored documents, raise
`PARSER_VERSION`, and do one `make documents-extract` and a full
`make refresh` when the batch is merged.

- ~~**Change columns:** `12co D9a`, `D9b` and `D9d`; measure `D9c` first;
  `tsla B6` (Meta segment growth, Alphabet regional and 10-Q overview,
  Amazon bare years, Broadcom).~~
- ~~**Measure columns under a dated title** (`12co D10`, issue 342).~~
- ~~**EUR and other ISO units in company facts** (`12co D11a`).~~
- ~~**A lone dash is zero** in a statement table (`tsla B3`, issue 300).~~
- ~~**Outlook ranges "A +/- B"** (`tsla B4`).~~
- ~~**An earnings exhibit under an 8-K without Item 2.02** (`tsla B5`).~~
- ~~**A pre-XBRL 10-K within 7 days of a year end** (`12co D7b`, issues 510 and
  511), then `make documents-ingest SOURCES=mdna` for NVIDIA and Walmart.~~
- **Smaller cases:**
  - `12co 3.2`: ~~Costco's MD&A scale (issue 432), Mastercard's Q1 10-Q grid,
    AMD Q1 2024~~, ASML's image supplements (open: they need OCR), ~~S&P
    Global's FY2004 Item 1 (issue 512)~~;
  - ~~`wmt 2.1`: the TSMC and Uber header cases (issue 226)~~;
  - `tsla B9` (left: it changes no mapped figure) and ~~`tsla B10`~~.
- **Manual facts each frees** (end with the audit and the deletions; done 2026-12-22):
  - ~~undated "Q1-06 vs Q1-05" change columns: AMD 1000002-1000004~~;
  - ~~place counts in a plain-text release whose tables print no date, dated
    by the release's own fiscal quarter, keeping the monthly-sales rule:
    Costco 1700073-1700077, and 1700010-1700011 from the same sentence~~;
  - pre-XBRL quarter ends for a 12/12/12/16-week retailer (565): ~~Costco
    1700078-1700080~~ (accepted prose facts now); 1700081 stays manual.
- **Measured first:**
  - Palantir's PDF decks (glyph spacing and figure tiles, 37 manual rows);
  - the Visa tax-rate preface basis (17 manual rows).

### 4.3 KPI stage code (`fix-kpis`; prove each change with `make refresh-snapshot`/`refresh-compare`)

- **No per-share derivation across a split** (`12co D3 C`; on 2026-12-24
  Visa's FY2015 dividends still read 1.20, calculated): the frame of
  split dates comes later. Until it does, the stage can only see a split
  where a quarter derives at zero or below. So find out first whether the
  `stock-split-overrides` pins and the per-share prints themselves give
  enough to detect one, without a statement read.
- ~~**The finer print wins within rounding** (`12co D5 B`).~~
- ~~**A period's own document beats a later reprint** (`12co D6 A`).~~
  Done 2026-12-24, one change (`_finest_print`, `_with_own_period` in
  `normalized.py`; `_adds_up` in `periods.py`), proved by a KPI refresh of
  every company against a snapshot of main and a `SHUFFLE=` refresh:
  statements unchanged; 774 slots at 18 companies moved to a finer print
  (Netflix's 10-Q memberships to the thousand, ASML's statements to the
  tenth, S&P Global's 2019 headcount to the 10-K's 22,500, which is also
  `D7a`'s answer there), 40 at 12 to the period's own print (ASML's Q1 2003
  backlog 870, Moody's 2007 MIS operating income 1,105.4, Costco's FY2006
  gross margin, Visa's constant-dollar growth as first stated), 210 kept
  their value under their own document's quote. A cell's precision is its
  printed digits; workbook floats of more than four decimals never lead,
  and a print of no more digits is no finer (Netflix's 2003 EPS, halved by
  its split). `17`'s disagreeing prints gained 27 rows at Microsoft, AMD
  and Visa: the reprints now set beside the first prints.
  **Owner question:** the rule lets a call's loose figure beat an exact
  later print. Visa's cards are printed a quarter late in the operating
  supplement, so the calls' "we've got 2.2 billion", "over 2.1 billion"
  and "access to these 3 billion cards" (fiscal 2013 Q4, 2014 Q3, 2016 Q4)
  now beat 2,188, 2,298 and 3,121 million, and AMD's Q1 2002 net loss is
  "$9 million" from a cash flow sentence instead of 9,163 thousand from
  the next year's release. Reject those prose facts (they were accepted
  when a table outranked them), or let an own print yield to a later one
  it truncates ("over", "approximately")?
  **Decided 2026-12-24, both:** a round prose figure its sentence hedges
  yields to the finest unhedged print within 5% on the hedge's side
  (`_exact_for_hedged`; Visa's 2013 cards, Walmart's two store counts,
  Tesla's 2012 and 2019 deliveries), and the loose figures with no hedge
  were rejected (Visa's 2014 and 2016 cards, AMD's Q1 2002 net loss,
  Alphabet's Q3 2006 tax rate of 29% beside 29.5%). The same pass found
  six prose facts on another basis that the later tables had hidden,
  rejected as `other basis` with issues 781 (AMD's 2011-2012 non-GAAP
  operating expenses under the GAAP key) and 782 (S&P Global's adjusted
  tax rate excluding unconsolidated subsidiaries; its 2022 quarters still
  show it, an open question).
  **Still open:**
  - A slot no document of its period printed is filled from a later
    document, which may stand on another basis than the period's other
    figures: 611 slots where that document restated a sibling of the KPI
    beyond rounding, 239 of them by 5% or more, which `17` now lists
    ("KPI slots filled from a later document that restated the period";
    242 rows on 2026-12-24, 78 of them Mastercard's, 50 Moody's).
  - The extractor counts a later document's table print as the quarter's
    print (`table_values` in `kpi_propose.py`), so it shows the model only
    forward-looking sentences of the period's own documents there: 3,013
    company quarters at all 21 companies, for KPIs the model is asked
    about. ASML's Q1 2003 "87 units" was never shown (a manual fact now,
    `2000005`). **Done 2026-12-24** (`kpi/own-prints-in-extractor`):
    `table_values` counts only the period's own prints. Measured with the
    model unreachable, the change makes 2,342 prompts no run made (2,261
    uncached, about 14 million prompt tokens, $0.70-1.50 with the
    verifier); of 196 slots of the same shape already resolved, 90% gave
    the figure the later table printed. The owner chose no whole re-ask:
    future runs read the sentences, and only the own documents of the nine
    slots `17` flags at the company level were asked again.
- ~~**A 10-K's headcount wins** (`12co D7a`).~~ On 2026-12-24 one slot was
  left where a 10-K's year-end count loses (Moody's, within 2%): the
  finer-print rule settled the rest.
- **No floors beside an exact count** (`12co D7d`): the hedge rule of
  2026-12-24 covers round floors within 5%; check what is left.
- **One guidance issue per KPI, cut, period and range** issued within a few
  days, keeping the EDGAR copy (`tsla C6`, `A25`). Done 2026-12-24 on
  `kpi/guidance-dedup` (`_one_per_cycle` in `guidance.py`): by report cycle,
  not a fixed window, since the 10-Q's MD&A repeats the release up to 45
  days later. 3,958 of 9,498 rows removed at 19 companies (NVIDIA 1,084,
  Moody's 572, Netflix 397, SoFi 283, Walmart 273, Visa 264); the latest
  range of all 3,836 series unchanged, 334 now dated by the outlook's first
  statement, and series with several latest rows 1,395 to 75. Statements and
  KPI periods unchanged; a `SHUFFLE=` refresh compares equal.
  `kpi-propose` read `kpi_guidance` for the guidance each document's own
  forecast columns print, and lost 263 of those 1,331 keys in 67 documents
  (NVIDIA 249); from 2026-12-25 it reads them from the stage's own reading
  of the cells (`guidance.table_forecasts`), all 1,331 back.
- **Advertising revenue from the revenue members** (owner decision
  2026-12-21, issue 605): `advertising_revenue` is the statements' revenue
  member, with documents filling the periods the statements lack: Alphabet's
  Google advertising, Amazon's advertising services, Meta's advertising. It
  needs a published frame of revenue by a named member in
  `filings/refresh/published.py` (KPI code reads no statement table) and a
  per-company row naming the member. Until then the series is Meta's
  reconciliation table (mapping 900033) and prose.

### 4.4 Diagnostics and statements

- **`17`:**
  - ~~allow a print's own rounding (`tsla B1`)~~: done 2026-12-20, 7619861;
  - read dismissed `gap` issues as `19` does (`tsla B2`): 2,059 or more of
    the 5,393 missing-quarter rows on 2026-12-24;
  - ~~count IR documents of release types (`12co D12`, `tsla B10`)~~: done
    in a587036.
- **`19`:** the false positives in `tsla B10`; the splits that stop
  (`tsla D4`: 41 then, 23 on 2026-12-24, Alphabet 8).
- **Statements (`fix-segments`, `fix-statements`):**
  - AMD Graphics 2010-2014 (`12co AMD-3`);
  - Amazon's segments onto Business Segment (`tsla A23`);
  - Q4 2016 net income at Meta and Tesla (`tsla B8`);
  - Microsoft's fiscal 2008 segment years ranked as filed from a later
    10-K (`wmt 2.1`);
  - TSMC's operating cash flow concept override (`wmt 2.2`);
  - Alphabet's Other Bets as a segment (`12co GOOGL-2`; its revenue and
    operating income already run 2014-2026 on Product, so check what is
    missing first).

  Each is a full refresh with `make chart-audit`, and a re-ask where
  segments change.

### 4.5 Extractor rounds (`improve-kpi-extraction`, measured on the golden set)

In this order, since later items and the whole-company runs depend on the
first:

1. **Done 2026-12-22** (section 1). **Period span** (`12co 3.1` first row, `12co D8`): six- and nine-month
   figures filed as the quarter, and keeping a flow's nine months as a
   year-to-date fact. This unblocks `12co D1`, MD&A as a default type.
   Frees manual Microsoft 400010 (the FY2019 10-K's year filed as Q4) and
   Tesla 500014-500015 (2021 storage year to date, 528; 500015 came back
   as Q3 alone, rejected `period`). Microsoft 400007, 400011-400014 and
   400017, Tesla 500016 and Costco 1700082-1700083 went on 2026-12-21
   (section 2). End the fix with the audit and the deletions.
2. **Done 2026-12-22** (section 1). **Segments by year in the prompt** (`wmt D13`). This unblocks R1, R11 to
   R13 and Alphabet's issue 26.
3. **Done in part 2026-12-22** (section 1, row 4.5.3; what stays is listed there). **The other error classes in `12co 3.1`:** segment or line filed as the
   company's, another basis, a heading after its bullets, floors and
   cumulative totals, result against guidance, sequential growth, scale and
   ranges (including Microsoft's 223), another KPI. Also SPGI-2 (issue 424).
   The 4.7 runs of 2026-12-21 add these, each an issue with its sentences:
   - the three-month figure dropped beside "three and six months" (524, under
     item 1);
   - ~~quote patterns too narrow: Walmart's "gross profit rate" (525), and
     Uber's 80-character margin window (533)~~: done 2026-12-21 (section 2);
     the Walmart row files a segment's deck rate as the company's (600);
   - two cuts in one sentence ("91% in the U.S. and Canada and 88%
     worldwide"), answered for one cut only, and a 10-K's year-end rate
     filed as Q4 (599): frees Costco 1700019, 1700033, 1700037, 1700042,
     1700048, 1700053, 1700056, 1700057, 1700059 and 1700062;
   - Alphabet's call documents: an Editor's Note read as a label and a
     backlog sentence that does not name Cloud (575), frees 200175;
     numbers in words (582), 200177 and 200179; a verbless fragment the
     verifier calls a change (583), 200176 and 200178;
   - organic growth "excluding <a named business>" (Memory Products,
     VMware): frees AMD 1000001 and Broadcom 1400001-1400003;
   - the counted-noun check: "200 million times per week" (526), and Uber One
     "users" (534); the owner ruled on 2026-12-21 that Walmart's FY2010-FY2013
     "served customers and members more than 200 million times per week" is
     weekly `customer_count`, a floor, so the model's figure stands once the
     check lets it through;
   - a heading from the section above (527) and qualifiers "We've" and
     "Membership" (534);
   - GWh and MWh read as a scale, and year-to-date "through the second
     quarter" (528);
   - a decline given as a positive figure, "decreases ... to be 3.2%", left
     unanswered, and a quarter's comparative in the next release ("from 30.4%
     in second quarter") (538): frees TSMC 1900160 and 1900162 (1900161
     and 1900163 went on 2026-12-21: a table prints Q2 2005's growth, and
     the model now finds the 30.4%).
4. **Done 2026-12-23** (section 1, row 4.5.4; what stays is listed there). **The `tsla C` items:**
   - C1: the verifier's "part" and "another measure", and a heading from
     the section above: frees Costco 1700084-1700085 (573) and Walmart
     1500157 (527); Mastercard 1200008 (561) went on 2026-12-21, found by
     the whole-catalog prompt in the MD&A;
   - C2: "0%" grounding;
   - C3: Tesla 2013-2015 models;
   - C4: a release beats a same-day transcript;
   - C5: a non-GAAP heading sets the basis.
5. **Done 2026-12-23** (row 4.5.5-4.5.7). **The forward-looking rule** (`wmt 2.1`): year results in prose where a
   table prints the quarter. This unblocks R7.
6. **Done 2026-12-23.** **Token cut-off** on long candidate lists (issue 87).
7. **Done 2026-12-23.** **Golden labels and the test split:** label Meta's and Amazon's new keys
   (`tsla C8`), then score the test split (`tsla C7`, a model run).
8. **Done 2026-12-23** (rows 4.5.8-4.5.10). **Fixes the 4.7 reviews found:** span
   headings and pairs (606, 607), "respectively" days and a section's scale
   (616, 617), Moody's Corporate Finance as a segment (584), span lines (774),
   a line inside a named segment (780). What they leave is section 4.9.

### 4.6 Data hygiene

- **Issue 234's remainder:** the 2021-2022 holes are closed (`tsla A6`,
  section 2). Check the later stops (locations from Q3 2020, solar from Q4 2023, mobile fleet from
  Q3 2025) against the decks.
- **Gaps the agents found the documents do not fill** (`12co 3.3`): NVIDIA,
  Palantir, Mastercard, ASML and TSMC. Dismiss each as a series-level `gap`
  issue only after naming the documents checked.
- **The 83 issues filed before December 19** (`12co 4`): re-read each with
  `make diagnose FILES=00`, and close the ones today's tables fix. 57 were
  still open on 2026-12-24.
- **Employees documents stored before the `cut()` fix:** re-download with
  `--override` (`SOURCES=mdna`).
- ~~**The 108 manual rows that remain** and the 8 of the Tesla/Meta review:
  delete each one the pipeline reproduces~~: done 2026-12-21 (section 2).
  What frees the rest is under each item above. Besides:
  - stay manual: Costco 1700012-1700013 (`12co COST-3`), Tesla 500017
    (`tsla A2`) and 500013 (the 10-Q prints "445 GWh"; the row stores
    0.445), Walmart 1500158-1500161 (FY2011 square feet, the scale only in
    a footnote), TSMC 1900151 (moved, not new), Meta 900001-900002 (the
    sentences say "Reality Labs losses", which `operating_income`'s pattern
    does not match, so they are never candidates; a pattern for "losses"
    would match every loss sentence);
  - investigate with `kpi-eval`, no cause recorded: Microsoft 400009 (the
    model answers nothing), 400015 (dropped, "a full-year figure taken for
    a quarter"), 400016 (dropped, "the number is Customers"), 400018 and
    400019 (the 10-K's RPO sentence is no candidate). 400008 went on
    2026-12-21;
  - Alphabet (2) and Moody's (16), listed only: see section 2.

### 4.7 Model runs (`review-kpi-proposals`; each run's facts reviewed after)

| Run | Status |
| --- | --- |
| `wmt` R2-R6, R8-R10 | Done 2026-12-21 (section 2). R2, R3, R5 and R8 want a re-run once 4.5 fixes the checks they hit, and those re-runs cost nothing (the answers are cached): R3 after item 1 (issue 524); R5a after the counted-noun check (526); R2 after a Walmart `gross_margin` pattern for "gross profit rate" (525); R8 after a wider Uber margin pattern (533) |
| `tsla A6`: Tesla's 2021-2023 operational counts from the MD&A | Done 2026-12-21: the MD&A states only storage and solar deployed. Storage is filled by manual facts (528), and the counts are dismissed (529-532) |
| `wmt` R1: Uber, Netflix, Palantir and Tesla, whole company | Done 2026-12-23, $0.34: 826 new facts (Uber 207, Netflix 279, Palantir 46, Tesla 295), 686 accepted (46 by rule), 141 rejected. Patterns filed as issues 607, 609-612, 614, 615; 607 fixed in round 4.5.8 |
| `wmt` R7: TSMC's full-year figures | Done 2026-12-23, $0.01: 5 new facts, all accepted |
| `wmt` R11-R13: Microsoft | Done 2026-12-23, $0.10: 429 new facts (R11 55, R12 368, R13 6), 330 accepted, 99 rejected, 81 of them [period]: six- and nine-month rates under the 10-Qs' span headings (issue 606, fixed in round 4.5.8) and the 10-Ks' prior-year sections (608, open) |
| Re-asks after new segments or lines: ~~MCO lines of business~~ (done 2026-12-21, section 2), AMD Graphics, Amazon's segments, Alphabet's Other Bets, Google employees members | After their 4.1 or 4.4 item; estimate and ask at $0.20 or more |
| Re-asks the 4.1 work of 2026-12-21 unblocked | Done 2026-12-21 except Moody's and TSMC (section 2): Alphabet, Costco, Meta, Mastercard, Palantir, Tesla, ASML and Amazon, 451 extraction requests, $0.09. Moody's whole company done 2026-12-21 (812 new extraction requests, 1,814 calls with the verifier, $0.22; section 2). TSMC whole company done 2026-12-23 (209 uncached extraction requests, 292 calls with the verifier, $0.03): 44 proposed, 2 guidance accepted by rule, 41 accepted on review (the 20-F MD&A's advanced-technology shares, NT$ capex 2018-2020, US$ capex guidance 2016-2026, customer counts, US$ revenue, wafer shipments), 1 rejected `kind` (3Q12 actual net sales filed as 4Q12 guidance, issue 619). Manual 1900167 stays: the model files the 2003 sentence on `wafer_shipments`, not `wafer_shipments_8inch`. Costco `membership_fee_growth` over the MD&A done 2026-12-21 (section 2) |
| Whole-company re-ask after the global rows of 2026-12-21 (section 2) | Every company's prompt changed (three global KPIs, the `net_interest_income` description; Alphabet's two stock keys). Dry run with the model unreachable, extraction requests not cached: AAPL 96, GOOGL 262, AMZN 329, MSFT 380, TSLA 204, UBER 253, NFLX 425, NVDA 456, META 259, AMD 266, V 715, MA 367, SPGI 545, AVGO 82, WMT 802, MCO 804, COST 120, PLTR 85, TSM 210, ASML 354, SOFI 269: 7,283 in all, about $2.00 with the verifier at the Moody's rate ($0.22 for 812). Fold it into R1 and the 4.5 rounds rather than running it alone, since those change the same prompts **Replaced 2026-12-23 by a narrowed run** (owner: no full re-ask): the three new keys only (`--kpis cash_and_marketable_securities,advertising_revenue,free_cash_flow_margin`) at the 16 companies no whole-company run had re-asked since (all but Uber, Netflix, Palantir, Tesla and Moody's): 1,178 extraction requests, 1,948 with the verifier, $0.12, 517 new facts. Facts already decided keep their decisions under the old prompts |
| Moody's after issue 584 (Corporate Finance as a segment) | Done 2026-12-23 and 2026-12-24, $0.33: 982 facts (909 accepted, 73 rejected), then 25 (19, 6) and, from the cache after 780, 169 (all accepted). Corporate Finance revenue growth 2002-2026, Structured Finance 2002-2009; FISR and Public Finance 2001-2007. PR #118 |

### 4.7a KPI candidates from Alphabet's calls

Figures the stored transcripts and remarks state often that no KPI held.
Added on 2026-12-21 at the owner's request (section 2), with golden labels
(`alphabet-calls`, dev):

- ~~Waymo paid rides per week~~: `waymo_paid_rides_per_week`;
- ~~YouTube Shorts daily views and logged-in users~~: two keys,
  `youtube_shorts_daily_views` and `youtube_shorts_monthly_users`, since the
  calls state them as two measures, often in one sentence;
- ~~AI Overviews monthly users~~: `ai_overviews_monthly_users`.

Left out, since the documents state no series:

- Google Cloud deals over $1 billion: no call or release prints a count.
  They say "several" (2020, 2024), "65% growth in the number of deals over a
  billion dollars" (2021), "the same number ... that we did in all of 2024"
  (H1 2025), "more ... through Q3 than in the previous two years combined"
  (Q3 2025), "surpassed the previous three years combined" (2025) and
  "multiple" (Q1 2026): comparisons, not quarter figures.
- AI Mode users: one daily figure (Q3 2025 remarks, "over 75 million daily
  active users", rejected as a `part` of `daily_active_users`) and two
  monthly ones, "over 100 million monthly active users in the U.S. and
  India" (Q2 2025) and "surpassed 1 billion monthly active users" (Q2 2026
  remarks, after AI Mode and AI Overviews were made one experience). No
  consistent measure; an `ai_mode_monthly_active_users` key would hold two
  quarters a year apart, the owner's call.

### 4.9 Follow-ups from the 4.5 and 4.7 work (2026-12-24)

What the extractor rounds, the 4.7 reviews and the completeness pass left.
Each is an open issue with its cause and the fix to try in its note.

**Extractor rounds** (`improve-kpi-extraction`; checks only unless said, so
measured from the cache):

- Moody's: a 10-Q sentence that names the comparison year ("from $274.4
  million in 2006") still takes its span heading (775, about 20 rejections);
  the MIS and MA sections of the MD&A filed on the company (776, 15); a Q4
  release's MA bullets filed as company guidance (777); the "About Moody's"
  headcount filed on the year of the revenue it cites (778); lines named by
  their initials, CFG, FIG, PPIF, DS (779; production unaffected, the tables
  print them).
- Microsoft's 10-K prior-year sections, "Fiscal Year N-1 Compared with
  Fiscal Year N-2" (608): the heading rule dropped accepted facts too, so it
  needs the section's end found first.
- A page break inside a sentence hides its dates (618, Costco): join a
  sentence across page furniture.
- TSMC's deck summary slide: 3Q12's actual net sales filed as 4Q12 guidance
  (619).
- Model misses now held by manual facts, to delete once found: Palantir's Q4
  2022 segment growth bullets (635, 1800041-1800042); Tesla's Q1 2015
  Supercharger locations, Q4 2017 mobile service fleet, Q4 2016 storage
  deployed (725, 727, 728); Microsoft's 10-Q segment growth in prose
  (666), effective tax rates FY2005-FY2009 (665) and Microsoft Cloud gross
  margin FY2021 Q1-Q3 (667), the last two a re-ask of the MD&A.
- Wrong measures the model files: Uber's take rate on Adjusted Net Revenue
  (609) and segment margins of revenue (614), Netflix's total net additions
  as paid ones (612), Microsoft's OEM channel revenue as Windows OEM (613),
  Tesla's deliveries without leases (611) and Gigafactory contributions as
  capex guidance (615). Netflix's ARM keys now start in 2012 (610).

**Parser** (`debug-pipeline-code`): figures printed only as deck chart text
or tiles: Palantir's customer counts and growth from 2022 (630, 632), its
segment growth in Q4 2024 and Q4 2025 (631), Uber's segment margins from
2025 (693). Palantir's remaining deal value by segment in every 10-K MD&A
(634), and Microsoft's 10-K segment table years from FY2021 (664).

**Re-asks** (`review-kpi-proposals`; each under the $0.50 the owner approved
for partial re-asks, dry run first):

- Netflix: issue 780's fix adds one fact, and 420 of its requests are
  uncached since earlier rounds changed its prompts (about $0.05).
- Twelve companies hold facts today's checks would add that were never
  proposed, from earlier rounds' check changes: Alphabet 44, Microsoft 21,
  Amazon 20, Costco 20, SoFi 17, S&P Global 14, NVIDIA 13, Walmart 11,
  Netflix 6, AMD 5, Uber 3, Broadcom 2 (cached dry run, 2026-12-24).
- `wmt` R2, R3, R5 and R8 (4.7): the re-runs after the 4.5 fixes they waited
  for, from the cache.
- The 4.7 re-asks after new segments or lines (AMD Graphics, Amazon's
  segments, Alphabet's Other Bets, Google employees members).

**Data gaps left** (`fix-kpis`): Moody's Corporate Finance and Structured
Finance growth lack most fourth quarters from 2014, and FISR and Public
Finance some 2001-2007 quarters; Netflix's segment ARM growth lacks every
Q4, 2014-2018 (737); Microsoft's commercial bookings growth is printed in
three quarters of 25 (670).

**Owner question:** Moody's MIS revenue follows the statements, which
include intersegment revenue until about 2017 (637.6 million in Q3 2016,
where the release says 612.3) and give external revenue after (696 million
in Q3 2023, beside eliminations). Keep it on the statements' basis, or read
external revenue throughout, which needs a mapping for the years before
2017?

**Housekeeping:** ~~the remote branch `extractor/backlog-4-5`~~ (gone, PR
#118 merged); casebook entries for this session's wrong proposals (span lines, a line
inside a named segment, initials) belong in 4.8.

### 4.8 Skills (`update-pipeline-skills`)

- Add `12co D13` to `fix-kpis`'s "Proposed rows and manual facts": a run that
  would write more than about 10 manual rows by pattern files an issue for a
  general fix instead.
- Add casebook entries `12co 3.4` and `tsla D7`, where the merged "Docs:"
  commits did not already.
- `12co D13` was not followed for Costco's renewal rates: 59 rows by
  pattern (1700014-1700072) went in on PR #108's branch where an issue was
  due. The MD&A run freed 46 on 2026-12-21; the rest is issue 599.
- Proposed check, not built: `seed_overrides` warns when one change adds
  more than 10 manual rows of one KPI with `method` `pattern`, against the
  rows the database holds for that company, naming the KPI and the rule.
