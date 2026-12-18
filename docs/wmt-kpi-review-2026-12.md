# Walmart KPI review, December 2026

Findings from three rounds of review of Walmart's KPI pages (company 15,
WMT), 2026-12-16 to 2026-12-17, and what was done about each. Every fix is
merged (PRs #84–#89). The figures below are from the database after the
last refresh on 2026-12-17.

Walmart's fiscal year ends on January 31 and is named after the calendar
year it ends in: FY2027 runs from February 2026 to January 2027, and Q3
FY2027 is the quarter ended October 31, 2026.

## Summary

- **23 questions raised:** 11 in round 1, 8 in round 2 and 4 in round 3, plus the further findings below. Most were real gaps, now filled. Five were correct data that only looked odd (round 1, items 1, 2, 6 and 9; round 2, item 5). What is still open is a data issue with its cause written down.
- **Most gaps had three causes:**
  1. **Release tables that no mapping read,** or that the parser read wrongly: percent-change columns, "flat" cells, segment tables named only in their corner cell, rows shifted under the wrong header.
  2. **Segment figures from prose filed on the company,** then rejected in review as parts. This happened in PDF releases and decks, whose headings get lost, and on calls, where a segment is named once and then left implied.
  3. **KPI segment series that never read the statements.** Segment operating income and revenue came only from prose.
- **Reach:** most fixes are general code (the table parser, the extractor's heading and segment rules, the IR ingest, a published statements frame). Each was checked on every company. Walmart's mappings and one new KPI are Walmart's own.

## Round 1: the first 11 questions

| # | Finding | Cause | Action | PR |
| --- | --- | --- | --- | --- |
| 1 | Diluted EPS results run to Q3 FY2027, but GAAP EPS guidance appears only in a few years | Not a defect. Q3 FY2027 was reported on 2026-11-19. From FY2020 Walmart guides adjusted EPS only, which is on the Non-GAAP EPS chart. | Explained. Three adjusted guidance rows were found filed as GAAP. Adjusted EPS guidance that the calls give as plain "EPS" is entered as manual facts 149–152 (issues 9 and 34). | — |
| 2 | Q3 FY2027 shows on every metric | Not a defect: it's Walmart's latest reported quarter (see the fiscal calendar above). | Explained. | — |
| 3 | Walmart U.S. average ticket missing for Q1 FY2025 | The release prints the value as the word "flat", and the parser read only numbers. | The parser reads "flat" (and "—%") as 0%. It also filled transactions for Q1 FY2023. | #84 |
| 4 | Comp sales, ticket, transactions, advertising and membership growth start in FY2023–FY2024 | Comp sales, ticket and transactions come only from tables. Before FY2024, both segments' tables are titled "Segment results", and the segment is named only in the corner cell. Advertising and membership growth were segment figures filed on the company. | The parser adds the corner cell to the table's title, and rows printed one column off their headers move back under them. Mappings 110–115 now give every quarter from FY2016 for Walmart U.S. and Sam's Club: 165 quarters and 12 years added. The extractor fixes (below) filled advertising and membership growth. | #87 |
| 5 | Non-GAAP operating income missing in the last 3 quarters | The series was sparse (7 quarters in 13 years). An ignore row kept out every "adjusted operating income" table row, and the reconciliation table's "Consolidated" column wasn't mapped. | Mappings 375–376 read the reconciliation table. A later fix also dates tables that stack the quarter over the year to date. The company series now runs from Q4 FY2020, missing only Q1 FY2021, Q1 and Q3 FY2022 and Q1 FY2023. | #84, #87 |
| 6 | Advertising growth "By Product" shows an odd split ("Q4 advertising business grew 10%...") | Not a defect: a real Walmart International figure. "Product" is the axis Walmart's statements put its segments on. | Explained. The split is filled by the extractor fixes (round 2, item 2). | — |
| 7 | eCommerce growth by segment has gaps | 161 segment bullets were filed on the company and rejected as parts. In PDF releases a segment's table, its name and its bullets run into one line, so no heading was found. | Fixed over several rounds (see the extractor fixes below). Segments now: Walmart U.S. every quarter from Q1 FY2017, Sam's Club every quarter from Q1 FY2019, International from Q1 FY2022 with 3 quarters missing (issue 111). | #86–#88 |
| 8 | Segment operating income inconsistent | It came only from prose (12 quarters in 22 years). The statements hold it every quarter, but the KPI pipeline didn't read them. | Owner decision: statements first, prose as a lower-priority source for earlier years. New published frame `segment_lines`. Walmart U.S. every quarter from Q1 FY2010; International and Sam's Club from FY2010 too, with prose before that. | #89 |
| 9 | Quarterly tax rate guidance rare after FY2023 | Not a defect: since FY2023 Walmart guides the full-year rate only. | Explained. Yearly guidance runs FY2010–FY2027 (119 issues). | — |
| 10 | No yearly capex guidance after FY2022 | From FY2023 Walmart states capex guidance as a share of net sales, which the dollar KPI can't hold. The 10-K MD&A's dollar guidance wasn't accepted either. | Owner decision: new KPI `capex_percent_of_net_sales` (FY2023, FY2025–FY2027). The dollar guidance from the 10-K MD&A is accepted, so dollar guidance now covers FY2010–FY2027 (all but FY2015), each year with its actual. | #89 |
| 11 | Yearly gaps in revenue growth and retail units | Revenue growth: rates are never derived, and the income statement's "Percent Change" column was undated, so nothing read it. Retail units: only rounded boilerplate ("more than 10,500 stores"). | The parser dates a change column beside two dated columns a year apart, and mapping 374 reads it: quarterly revenue growth from Q1 FY2013, yearly from FY2013. Store counts come from the MD&A's exact unit counts (mappings 380–383), for the company and each segment, which replace the rounded boilerplate. The company series runs every quarter from Q4 FY2009. | #84, #87 |

## Round 2: eight more items

| # | Finding | Cause | Action | PR |
| --- | --- | --- | --- | --- |
| 1 | eCommerce growth gaps for International and Sam's Club | Same as round 1, item 7, plus one figure dropped as a part. | Fixed the check. Sam's Club now has no missing quarter. International misses Q2–Q4 FY2023, where Walmart's own footnote is garbled (issue 111). | #88, #89 |
| 2 | Advertising growth gaps for Walmart U.S. and Sam's Club | **Walmart U.S.:** the releases call it "Walmart Connect", which nothing ties to the segment, and the decks lose the slide's segment title. **Sam's Club:** Walmart printed it only in FY2024 and once in FY2026. **International:** Q3 FY2024's 4% was dropped as a part. | International is complete from Q1 FY2024 (manual fact 155 for Q3 FY2024's 4%). Walmart U.S. has 6 quarters. A "Walmart Connect" alias was parked by the owner (issue 110). Sam's Club's gaps are real. | #87–#89 |
| 3 | Operating expenses: one company data point, Walmart U.S. missing | Neither the release income statement nor the segment tables were mapped. | The company's operating expenses come from the release tables: 97 quarters, every one from Q1 FY2003. Each segment's comes from the segment tables, from Q1 FY2024. A $29.7B proposal for Q3 FY2027 was Walmart U.S.'s figure and was rejected. | #89 |
| 4 | Gross profit: only two segment data points | The segment tables weren't mapped. | Gross profit for each segment and the company, every quarter from Q1 FY2024. | #89 |
| 5 | Non-GAAP operating expenses: two data points | Walmart doesn't report the measure. | Its three proposals were rejected. | — |
| 6 | Yearly capex missing after FY2022 | See round 1, item 10. | `capex_percent_of_net_sales`, and dollar guidance accepted from the 10-K MD&A. | #89 |
| 7 | Yearly operating expenses: one data point | See item 3. | Yearly company operating expenses now run 24 years. | #89 |
| 8 | Yearly membership fee growth: one company point (FY2024), one Sam's Club point | A rate's year is never derived from its quarters, and Walmart almost never states full-year growth. | Owner decision: leave it as Walmart states it. Sam's Club's stated FY2022 and FY2023 figures are filed on the company (issue 112). | — |

## Round 3: four more items

| # | Finding | Cause | Action | PR |
| --- | --- | --- | --- | --- |
| 1 | Non-GAAP operating income by segment: one data point | The reconciliation table's segment columns weren't mapped. | Mappings 393–395. Walmart U.S. has 19 quarters (from Q4 FY2020), International 12 (from Q4 FY2020) and Sam's Club 9 (from Q2 FY2025). Each equals GAAP segment operating income plus Walmart's adjustments. | #89 |
| 2 | Membership fee growth by product: only Sam's Club | Walmart U.S. never gives a figure ("Walmart+ fee revenue up double-digits"). International's deck figures, from Q4 FY2025, are filed on the company. | Explained. International's figures are open as issue 112. | — |
| 3 | Segment operating income barely exists | See round 1, item 8. | `segment_lines`. | #89 |
| 4 | Yearly membership growth: one point | See round 2, item 8. | Left as stated. | — |

## Further findings during the work

| Finding | Cause | Action | PR |
| --- | --- | --- | --- |
| Sam's Club membership fee growth had 3 periods | Three checks dropped the bullets: the statements' "Sam's Club U.S." holds a non-breaking space; a segment heading over the sentence wasn't counted; "US" without stops read as a region. | All three fixed. Sam's Club now has a figure every quarter from Q1 FY2024, plus older quarters from calls (44 quarters from FY2012, 17 missing). A Q4 FY2024 figure of 20% was the company's and was removed. | #87 |
| Full-year advertising revenue and organic growth missing for FY2024–FY2025 | The quarter's last bullet ran into the "Full Year Highlights" heading, so the heading read as a segment's. The advertising pattern was also too narrow. | A heading on its own line takes nothing from the line before, and the pattern was widened. Advertising revenue for FY2024 ($3.4B) and FY2025 ($4.4B), and organic growth for FY2024 (5.5%), are filled. | #87 |
| Organic growth for FY2020 | The "Key results" table's constant-currency column wasn't read. | Mapping 384 gives Q4 FY2020, FY2020 and Q4 FY2022. Organic growth now runs every quarter from Q1 FY2016. | #87 |
| A bullet ending in names ("led by Walmex, China and Flipkart") read as a heading, or as the document's title | The heading walk stopped at the bullet's tail. | That kind of bullet is skipped. Later review fix: a bullet that is only a name ("•Sam's Club U.S.") still heads its sub-bullets. | #87, #89 |
| Calls name a segment once and then leave it implied | No look-back. | A segment named in the 1,200 characters before the sentence counts, unless something since names another line or the whole company. 54 transcript facts were labelled into the golden set. | #88 |
| Deck slide titles lost | A PDF deck runs its title into the bullets. | A slide's title heads its bullets: 276 Walmart deck bullets gained their segment title. Lower-case titles remain open (issue 100). | #88 |
| FY27 Q3 IR documents dated 2026-12-05 instead of 2026-11-19 | Walmart's site moved every file under a new cache-busting folder. The ingest stored all 298 IR documents a second time and gave them that day's date. | The ingest treats such a URL as the same document, and an undated document keeps its first date. The 298 copies were deleted, after a backup to a CSV. | #87 |
| The verifier read capex guidance as net sales growth | One flattened outlook line prints 3.5% twice. | The verifier and the checks both read the copy of the number nearest the KPI's words. | #89 |
| AMD's Data Center operating income for Q4 2024 read 3,242 million (1,157 reported), found while checking the new segment lines | AMD's Q1 2023 to Q3 2024 10-Qs tag Data Center, Client and Gaming under each other's names. | Fact overrides 216–218 for operating income. The revenue overrides 54–56 were rebounded by filing, which also fixed 2022's revenue. | #89 |
| A segment chart with one member had no legend | The KPI card showed a legend only for several series. | A split view always names its series (stonks-ui `feature/kpi-page-coverage`, pushed; no PR yet). | stonks-ui |

## Changes that apply to other companies

These are general, and each was checked by refreshing every company and comparing snapshots:

- **Table parser:**
  - "flat" reads as 0%.
  - Percent-change columns are dated (#84, #85).
  - Corner cells name a table, and shifted rows move back under their headers (#87).
  - A span line over bare years dates its block. This corrected about 190 first-quarter cells at eight companies; Moody's 2011 free cash flow went from 612.7 to 735.6 million (#87).
- **Revenue growth mappings:** Apple (377), S&P Global (378) and Uber (379) now read revenue growth from their own tables (#85).
- **Extractor:**
  - A segment's name between a PDF table and its bullets is their heading (#86).
  - Headings ending in "U.S.", segment short names and the non-breaking space fix (#87).
  - Deck slide titles, and a call's segment named just before (#88).
  - The number nearest the KPI's words (#89).
- **Statements frame `segment_lines` (#89):** segment revenue and operating income from the statements for every company. That added about 5,800 segment quarters at 13 companies. It leaves out bookkeeping members such as Alphabet's "Operating Segments" and S&P Global's equity income.
- **AMD:** its 2022–2024 segment revenue and operating income are uncrossed (#89).

## Owner decisions taken

- **Revenue is total revenues;** net sales growth is not `revenue_growth`.
- **Segment operating income and revenue** come from the statements first; tables and prose fill earlier years.
- **New KPI `capex_percent_of_net_sales`** for Walmart's capex guidance from FY2023.
- **Yearly membership fee growth** stays as Walmart states it; it isn't computed from the 10-K's membership fees.
- **The "Walmart Connect" alias** for Walmart U.S. advertising is parked.
- **PDF reader:** stays on pypdf. pdfplumber tested level, and PyMuPDF's AGPL licence wasn't taken up.

## Still open

| Issue | Gap | Why it's open |
| --- | --- | --- |
| 110 | Walmart U.S. advertising growth: 6 quarters present, 7 missing between Q1 FY2024 and Q3 FY2027 | Needs the parked "Walmart Connect" alias and a small Walmart re-run (about $0.05). |
| 111 | International eCommerce growth, Q2–Q4 FY2023 | Walmart's reported-basis footnote is garbled in its own filings. |
| 112 | International membership fee growth (deck slides, from Q4 FY2025); Sam's Club's FY2022 and FY2023 full-year figures | Filed on the company. Fixing it means showing the model the slide's segment, a variant measured once and not kept. |
| 103 | Sam's Club membership growth before FY2024 on calls (17 quarters still missing) | The speaker's section names the segment, beyond what the look-back rule reaches. |
| 100, 101, 104, 37, 38 | Deck slides: lower-case titles, Walmex's own Sam's Club stores, single markets filed on the segment | Measured rules so far reach only part of this. The release copies fill most of those quarters. |
| 39, 40 | Full-year highlights filed as Q4; prior-year figures under "guidance is based on" filed as guidance | These are caught in review. A heading rule has nothing to read in most cases. |
| 34 | Adjusted EPS guidance given as plain "EPS" on calls | Covered by manual facts. |

Other known gaps with no source to fill them:
- **Company eCommerce growth FY2018–FY2023:** Walmart stated only the segments' figures then. 33 quarters are missing between FY2014 and FY2027.
- **Adjusted operating income before Q4 FY2020:** the releases print no reconciliation.
- **Sam's Club advertising growth from FY2025:** the releases count advertisers instead.
- **Segment store counts for Q1–Q3 FY2010 to FY2011:** the 10-Q tables don't name the segment.

Manual facts 153–155 hold three figures the extractor still can't reach:
- Sam's Club eCommerce growth for Q3 FY2023, which a call states without naming Sam's Club;
- International eCommerce growth for Q1 FY2023, stated as "flat" in prose;
- International advertising growth for Q3 FY2024.

## Coverage now (quarterly, company 15)

| KPI | Series | Quarters | From | Missing inside |
| --- | --- | --- | --- | --- |
| Comparable sales growth | Walmart U.S. / Sam's Club | 46 / 47 | Q1 FY2016 | 0 / 0 |
| Average ticket growth | Walmart U.S. / Sam's Club | 46 / 46 | Q1 FY2016 | 0 / 0 |
| Revenue growth | Company | 58 | Q1 FY2013 | 1 |
| Organic revenue growth | Company | 45 | Q1 FY2016 | 0 |
| Operating income | Walmart U.S. / International / Sam's Club | 70 / 72 / 76 | FY2010 (statements); earlier from prose | 0 / 26 / 17 (in the prose years) |
| Non-GAAP operating income | Company / Walmart U.S. / International / Sam's Club | 25 / 19 / 12 / 9 | FY2014 / Q4 FY2020 / Q4 FY2020 / Q2 FY2025 | 27 / 9 / 13 / 0 from Q2 FY2025 |
| Operating expenses | Company | 97 | Q1 FY2003 | 0 |
| Gross profit, operating expenses | Each segment | 12 | Q1 FY2024 | 0 |
| eCommerce growth | Walmart U.S. / Sam's Club / International | 40 / 35 / 20 | FY2017 / FY2019 / FY2022 | 0 / 0 / 3 |
| Advertising growth | Company / International / Walmart U.S. / Sam's Club | 19 / 14 / 6 / 4 | FY2023 / FY2024 / FY2024 / FY2024 | 0 / 0 / 7 / 5 |
| Membership fee growth | Company / Sam's Club | 9 / 44 | FY2025 / FY2012 | 0 / 17 |
| Store count | Company / each segment | 72 / 66 | FY2009 | 0 / 6 |

Two cells above contain stray early points. Walmart U.S. gross profit and International operating expenses each have one FY2013 figure from prose, which is why the database reports 44 and 46 missing quarters for them; the table counts from FY2024. The early non-GAAP operating income point for Sam's Club (FY2010) is one of these too.
