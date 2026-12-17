# KPI casebook

Symptoms met while mapping and reviewing KPIs, their cause, and the fix or
the reason it stays. Find the row before writing anything; add one when a
task met something new (see `update-pipeline-skills`).

Contents: [Tables that cannot be mapped](#tables-that-cannot-be-mapped) ·
[Mappings that read the wrong row](#mappings-that-read-the-wrong-row) ·
[Sources not stored](#sources-not-stored) ·
[Wrong proposals found in review](#wrong-proposals-found-in-review) ·
[Prints the statement figure outvotes](#prints-the-statement-figure-outvotes)

## Tables that cannot be mapped

Each is a parser or schema limit, found during the December 2026 catalog
pass and left for `debug-pipeline-code`. The KPIs they hold are model-only
until fixed.

| What shows | Cause | Fix |
| --- | --- | --- |
| A table puts the segment or region in the row and the measure in the column header (GDV, transactions, cards; units beside revenue) | Mappings match `row_label` and path only, never the column header (Visa operating data 2008-2020, Mastercard operating performance, Apple supplement units, Moody's rated issuance beside revenue change) | A mapping with `column_pattern` (mappings 334-360 for Visa's volume, payments volume and cards with credit/debit and regions; global 361-366 for reconciliations laid out across). Mastercard operating performance, Apple units and Moody's issuance are still to map |
| A table's second block (the year under the quarters) reads the first column group as the company, or loses its measure names | The parser kept only the row naming a period in a header that starts mid-table, and dropped the rows under it (Moody's "MIS / MA / Eliminations / Consolidated" under "Year Ended", Visa's reconciliation measures under the twelve months) | Fixed in `cells._classify` (parser v14): header-like rows right under a mid-table period header are that header's too |
| Every cell of a release table has no period | The period is only in the table title or lead-in: Tesla production and deliveries releases ("Q4 2020"), Costco's "16 Weeks" comparable sales, Microsoft's constant-currency reconciliation ("Percentage Change Y/Y" columns parsed as `change`), S&P Global's 10-Q billed issuance ("Three Months | 2026"; only its 10-K years are placed) | Parser: take the period from the title, the lead-in, or the release's own period |
| A deck yields no `document_cells` | Laid-out text, not `<table>` (Tesla's update decks from Q3 2019) | Parser: a deck reader, or ingest the deck's PDF tables |
| Year-to-date cells stored as quarters | "Two quarters ended", "Three Fiscal Quarters Ended" read as 3 months (Broadcom, about 8,000 cells; its mapped adjusted EBITDA loses Q3 FY2026) | Parser: read those headers as 6 and 9 months |
| Half-year columns beside quarters | ASML's six-month IFRS report columns have no span read (`period_months` null) | Parser: read the span |
| A trailing-twelve-months header read as a fiscal year | Walmart's "Trailing Twelve Months / Ended / 2023" (Q1 FY2024 to Q1 FY2025) | Parser; until then those ROI prints disagree in `17` |
| The prior year's Q1 placed as a full fiscal year | The Q1 release's "Three Months Ended March 31," row is read as the table title, leaving bare-year columns (SoFi 2023-2026, about 2,400 cells across 9 companies) | Parser: `_inner_title` and `ended_on` in `filings/parsers/doc_tables/` |
| Two columns of one period with different values | Constant and nominal growth under the same header (Visa's detailed KEY BUSINESS DRIVERS), beside a summary table whose path differs only in case | Unmappable for now: patterns are case-insensitive in the stage (Python `re.I`) and in `17` (Postgres `~*`), and no inline case flag works in both (`(?-i:...)` makes `17` fail). A pattern must compile in both engines. Prose-only until a `column_pattern` exists |
| A growth KPI has only the years a sentence states, though the income statement prints the change | A plain "Percent Change" column beside the two years had kind `change` and no period (Walmart's statements of income from FY2013) | Fixed in the parser v16 (`_year_over_year` in `cells.py`): the column is `yoy` on the later year; map the row with `column_kind` `yoy` (mapping 374, Walmart `revenue_growth`). v17 reads a change column with no header group as the table's one group (S&P Global's first quarters, mapping 378; Apple's 10-Q MD&A, mapping 377; Uber's MD&A highlights, mapping 379, whose 10-Ks give its only yearly growth). Restrict the mapping to the consolidated table with `path_pattern`: segment and product tables print the same row label with a change beside it (Apple's "Net sales" per region) |
| One quarter of a rate missing while its neighbours print | The release prints "flat" instead of 0.0% (Walmart U.S. average ticket, Q1 FY2025) | Fixed in the parser v16: "flat" reads as 0%; "approximately flat" too, via the "approximately" prefix (Moody's guidance tables, no mapping reads them) |
| A non-GAAP total is ignored with its segments | A company `ignore` row on the label keeps the segments' columns out of a table that names the segment only in the column header (Walmart's "Adjusted operating income", ignore 331) | A mapping before it with `column_pattern` on the consolidated column, which must also require a span word: a bare-year header ("Consolidated \| 2026") reads as a fiscal year (mappings 375-376) |
| PDF tables | PDFs are read as prose only (TSMC's Management Report: platform shares, wafer shipments) | Parser, or the HTML twin when one exists |

## Mappings that read the wrong row

| What shows | Cause | Fix |
| --- | --- | --- |
| A company KPI dips for some quarters to a segment's value | The row label repeats in a segment table, and `^ >` paths let it through (SoFi `total_products` 2021, mapping 41) | Narrow `path_pattern` to the company table (`^ > company metrics$`) |
| Company revenue before XBRL equals a segment's | Segment blocks name the segment only on their first row; the plain "Total net revenue" rows pass the global `^ >` path (SoFi 2019-2020) | Open: a company `ignore` row for segment tables, or a parser change keeping the section |
| A subsidiary's or acquisition's table read as the company's | An 8-K exhibit about another entity (Uber Eats India, 2020-01-20) | A company `ignore` mapping bounded to that table |
| An anchor misses XBRL after an MD&A ingest | A later 10-Q's MD&A reprints a prior-year quarter restated, and no earlier print of that quarter is mapped (Microsoft's Q3 FY2017 net income, 5,486 against 4,801 filed: the FY2018 10-Qs recast FY2017 for ASC 606) | Explained as a restatement, naming the 10-Q |
| Counts 1,000 or 1,000,000 times too large | Printed in full inside a table whose scale line is for dollars (SoFi members, Amazon and AMD headcount, ASML payroll FTEs) | `scale` 1 on the mapping |
| A series jumps about 1,000x for a quarter or two | A footnote mark "(b)" in a table read as billions, so the table's own "(in thousands)" lead-in, carried from the grid above, was not applied (Google's 2006 non-GAAP reconciliations) | Fixed in the parser: a bare abbreviation scales only in capitals. Find others with a lag query over `quarterly_kpis` for ratios between 300 and 3,000 |
| Half-year or nine-month totals kept as a quarter | "Two Fiscal Quarters Ended" was read as three months (Broadcom) | Fixed in the parser (`months_of`) |
| Dollar KPIs of a few dozen | A "(As a percentage of net revenue)" column whose cells print no "%" read as dollars (Broadcom) | Fixed in the parser: the header marks the column percent |
| A point-in-time ratio or a trailing-twelve-month figure has only year-end values | A `rate` needs a span; a reading at a date (SoFi's CET1 ratio) or a TTM figure at each quarter end (Walmart's ROI and ROA) has none | Define it `stock`: a reading at the period end, whose year is its fourth quarter. The prompt prints aggregation, so this re-asks that company's requests |

## Sources not stored

| KPI family | Where it lives | Fix |
| --- | --- | --- |
| Key metrics in 10-K/10-Q MD&A (Meta ARPU, Palantir customer count, S&P billed issuance) | `mdna` documents | `make documents-ingest COMPANY_IDS=<ids> SOURCES=mdna` |
| Said only on earnings calls (Broadcom backlog and VMware ARR, Apple paid subscriptions before 2023) | Transcripts | An IR transcript source, where the company publishes one |
| TSMC releases before 2023 | The body of a 6-K described only as "FORM 6-K", after a cover page | Fixed: a 6-K whose only document is its body is kept when the text after the cover's signature reads like results (`reads_like_results` in `filings/documents/edgar.py`); rejected 6-Ks are downloaded again on every run, about 1,300 for TSMC |
| A 20-F filer's MD&A | Item 5, Operating and Financial Review | Read since December 2026 (`mdna.py`); ASML's integrated reports from about 2020 have no Item 5 heading and stay out |
| Transcripts and data files on an IR site not on Q4's feed | A results page that links every quarter's files, or one URL per quarter | An `ir-sources.csv` row of kind `links` (pattern on the file URLs; Walmart, AMD) or `template` (`{year}`, `{quarter}`; Microsoft). Dry-run `ir.page_links` on the saved page first and check every file's type and period |
| An IR site that refuses an identified client (Alphabet, Tesla, Broadcom, TSMC, ASML) | Cloudflare or Akamai | Nothing that poses as a browser. Check the feed path and the files' CDN host alone first: Costco's pages are walled and its feed is not. The `wayback` kind reads the Internet Archive's copies; its rows are commented out pending the owner's decision |

## Wrong proposals found in review

From the December 2026 review of Netflix, Visa, Uber and Walmart (about
6,800 prose facts, 12% rejected). Counted by `review.kpi_fact_decisions`
reason.

| Symptom | Cause | Fix |
| --- | --- | --- |
| A company's old measure filed under its successor's key (Netflix's 2003-2010 "subscribers" as `paid_memberships`, `paid_net_additions`, `total_memberships`; paid net adds after 2018 as `total_net_additions`) | The key's era was only in its description, which the model ignores | `from_year`/`to_year` on the definition: a document is asked only about keys whose years include the year it reports on (or the year after the last), and a fact outside them is dropped (`in_years`, `KpiSpec.holds`) |
| An unmarked growth rate in a call or prepared remarks is the constant-currency one (Uber's "Revenue was $3.2 billion, down 15%"; reported was 16%) | A preface states the basis once: "All comparisons are year over year and on a constant currency basis, unless otherwise noted" (Uber 2020-2026, Microsoft's CFO) | Fixed: `llm.preface_basis`; such a rate names the `organic_*` KPI and is not the reported one, unless its own sentence notes a basis |
| Constant-currency guidance accepted as reported growth (Walmart FY2025-FY2027 sales guidance) | The basis closes the sentence after a comma and covers both figures: "net sales to increase 3.5% to 4.5% and operating income to grow 3.0% to 4.5%, in constant currency" | Fixed: a comma-set-off closing basis is every figure's (`_CLOSING`). A basis stated only in the next sentence ("..., all in constant currency") is still missed |
| Visa's payments volume, total volume or cards a quarter late (82 facts) | Releases before about FY2017 print the quarter before the one they report on. The date is in the sentence ("for the three months ended June 30, 2015, on which fiscal fourth quarter service revenue is recognized, was 11% ... at $1.3 trillion") or in the list's lead-in ("as measured by business activity through June 30, 2009, include:") | Fixed for both: `dated_elsewhere` reads past a figure that names no other period, and dates a list item by its lead-in. 2008-2009 headline bullets that print no date stay a reviewer's call |
| Every in-the-quarter figure of an IR document a quarter late | The Q4 Inc feed's `ReportDate` was a later release's (Visa's fiscal Q3 2008 to Q2 2009 reports) and no XBRL filing gives those quarters an end | Fixed: the quarter's end is estimated from the company's year ends (`FiscalCalendar.period_end_of`) and the document dated by the next EDGAR earnings release; `make documents-ingest SOURCES=ir` re-dates stored documents |
| A global KPI duplicating a company series (Uber's MAPCs as `monthly_active_users`) | The global key's words name the company's own table KPI | A company row of the global key with an empty `quote_pattern` (table-only) |
| Segment figures with no member (Walmart U.S., International, Sam's Club growth: 236 rejected as parts) | Prose facts carry `axis`/`member` but the model never assigns one | Open: the largest recall gain left for Walmart |
| Adjusted EPS guidance as GAAP `eps_diluted` (Walmart from FY2019; Visa's calls from FY2024 Q3) | Calls say "EPS" for the adjusted figure the release labels | Open |
| A margin "of Gross Bookings" as `non_gaap_operating_margin` (Uber 2026) | Another denominator | Open: a margin's denominator other than revenue is another basis |
| Split-adjusted and as-filed EPS in one series (Netflix 2004, 2015, 2025) | First print wins | Open: a split adjustment in the KPI stage |
| A prior-year per-share comparative on the post-split count filed as that year's print (Alphabet's FY2014 releases: 2013 GAAP EPS 4.95 against 9.90 first printed) | A split falls between the period and the document; nothing checks it | Rejected `other basis`; open: drop such a comparative when `stock_splits` has a split between them (issue 28) |
| The company filed as a segment of the same name (Alphabet's "Google employed ..." and "Google reported revenues" before 2015 on member Google) | The segment list holds Google for every year, though before the reorganisation Google was the company | Rejected `part`; open: list a member only for its segment years (issue 26) |
| A segment's regional figure filed as the company's (Alphabet's "Google revenues from the United Kingdom", Q2 2012-Q2 2013, Motorola excluded) | The region names the cut; the segment qualifier is missed | Rejected `part` (issue 27) |
| A figure on its own axis filed on the company line (Alphabet's aggregate paid clicks and CPC, 2006-2014, against a key that means Google websites) | The model can write only the company or a statement segment; `Property` is neither | Rejected `another kpi`; the series stays as `pattern` rows in `kpi-manual-facts.csv` (issue 25) |
| Capex "including principal payments on PP&E" as `capital_expenditures` (NVIDIA's decks) | The parenthetical changes the basis and no clause reads it | Rejected `other basis`; open (issue 31) |
| Two sentences: "For 2026, we forecast revenue of $50.7B-$51.7B. This represents 12%-14% growth (or 11%-13% F/X neutral growth)" never shown (Netflix's annual ranges, manual facts until 2026-12-11) | The measure is in the sentence before | Fixed: `llm.referred_to`; a "This represents/equates/implies" sentence is read with the one before for a KPI that one does not name alone |
| "Underlying EPS" guidance filed as GAAP (Walmart FY2014) | No non-GAAP word in the pattern | Fixed: `underlying\d? (diluted )?(eps\|earnings per share)` in the global `non_gaap_eps_diluted` pattern |
| Walmart's net sales growth, reported and in constant currency, accepted as `revenue_growth` and `organic_revenue_growth` (265 facts, issue 35) | The company `revenue` row (15, 17) left net sales out, but the growth keys kept the global pattern, which names `net sales` and `sales`; reviewers then accepted them | Company rows for both growth keys whose pattern names revenue only. A company row that narrows a measure narrows its growth and organic twins in the same change |
| A month after the quarter filed as the quarter (Visa calls: "In April, processed transactions posted growth of 12%"; issue 36) | The call reports the quarter, then the month to date; nothing marks the later period | Open. Try: a sentence opening on a month or "Through <date>" after the period's end states a later period |
| A segment slide's figure filed as the company's (Walmart decks: Walmart U.S. advertising and comp sales; International country eCommerce bullets; issues 37, 38) | The segment is named only in the slide title, which the segment check does not read | Open. Try: a deck page's title as the heading `segment_unnamed` reads |
| Next quarter's outlook bullet filed as the full year (NVIDIA Q1 FY25 commentary; issue 41) | Full-year sentences sit inside the quarter's outlook list | Open |
| The figures a guidance is "based on" filed as guidance (Walmart decks; issue 40) | "guidance is based on the following FY26 figures" reads as forward-looking | Open. The same figures as actuals of their own period are right |
| A floor proposed where an exact print exists ("surpassed $1 billion" beside $1,030M; Netflix, Visa, Walmart, Uber; issue 42) | Floors pass the number check | Open. Try: drop a floor or ceiling where the tables print the slot |
| Split-adjusted EPS reprints proposed for their own periods (Netflix 2003, NVIDIA FY2006-2007, Alphabet 2013; issues 28, 43, 44) | A later document reprints earlier quarters on the new share count | Rejected as `other basis` (per-share figures as first printed). Try: a per-share proposal for a period before a split in `stock_splits`, from a document after it |

From the review of 2026-12-12 (14 companies: Apple, Amazon, Tesla, Meta,
AMD, Mastercard, S&P Global, Broadcom, Moody's, Costco, Palantir, TSMC,
ASML, SoFi; 14,240 prose facts, 7% rejected). New kinds only; the floors,
split reprints, segment slides and recast comparatives above recurred at
most of them.

| Symptom | Cause | Fix |
| --- | --- | --- |
| A year-to-date bullet filed as the quarter, a Q4 bullet as the full year (Moody's 2017-2026, about 50 facts; Mastercard's "year-to-date results" block; S&P Global's six- and nine-month free cash flow; issues 61, 80, 88) | The release prints two columns of bullets under "Second Quarter 2022 \| Year-to-Date 2022" or "Fourth Quarter \| Full Year", and the column heading never reaches the sentence the model sees | Rejected `period` (a flow's six months that match the half stay). Fixed for the EDGAR HTML releases, Q2 2022 to Q4 2025: the table is read one column after another (`_period_columns_in_turn` in `filings/documents/text.py`), and a result under a column for more than a quarter is dropped (`column_span`); dev fixed 4 facts in the Q2 2022 release. Open: the IR site's PDF copies, whose page is one line with both columns under one header, and the older releases' year-to-date paragraphs |
| A segment's section bullets, line of business or slide figure filed as the company's, though the prompt lists the segments (S&P Global's segment margins and organic growth, 64; Moody's MIS, MA, CFG, SFG, PPIF bullets, 62; issues 79, 89) | Mostly not a heading: in PDF text, which has no line breaks, the segment is named inline before the paragraph ("Now let's turn to S&P Dow Jones Indices. … Adjusted operating margin declined to 61.6%"); a heading the setting finds already drops the figure. A line below a segment named in lower case ("Structured finance revenue") passed the qualifier walk | Rejected `part`. Lines: fixed, a line the statements split by before the mention is a part (`_line_before`; 12 rejected facts, 0 accepted). The inline segment stays open: "the last segment named before the figure" would move 2,026 accepted company figures to fix 170 within 300 characters, so only the model can read it (show it the sentences before, a measured round) |
| After the Moody's rename to the statements' long names, "Revenue for MIS … up 19%" dropped as "the segment is not named" (2026-12-13) | The model's segment list took the new names, and the name checks wanted them in the sentence; 400 accepted Moody's facts name only MIS or MA | Fixed: a segment's labels as filed that the statements renamed name it too (`other_names`, `with_member_names`) |
| The GAAP margin filed under the adjusted key on a slide (Moody's 2013-2017; issue 90) | The slide prints "43.4%" then "» Adjusted Operating Margin 45.0%"; the label follows the value it does not belong to | Rejected `other basis`. Open |
| Guidance from an outlook table or slide that is adjusted unless a row says GAAP, filed under GAAP keys (S&P Global 2008, 2012-2014, 2026; issue 82) | The basis is in the table's title or lead-in | Rejected `other basis`. Open |
| Growth against a pro forma or recast period accepted as reported or organic (S&P Global: excluding OSTTRA, divestitures, Dow Jones Indexes, pro forma 1Q 2022; about 40 facts; issue 83) | `pro_forma_growth` reads the number's clause only; S&P prints "pro forma" in the paragraph lead-in or slide title | Rejected `other basis`. Open: widen the check to the lead-in |
| Adjusted free cash flow under `free_cash_flow` where the company has `adjusted_free_cash_flow` (S&P Global; issue 81) | Both patterns match "free cash flow" | Rejected `other basis`. Open: keep "adjusted" out of the global pattern for a company with the twin |
| Cumulative repurchases since a program's start or a listing filed as the period's (Moody's since 2000, ASML program-to-date; issues 73, 91) | "has repurchased $X since" passes as the period's flow | Rejected `period`. Open |
| A sequential rate filed under a year-over-year key (AMD guidance "an increase of approximately 4% sequentially"; issue 57) | The word is in the guidance clause, after the figure | Rejected `another kpi`. Open |
| The GAAP half of "GAAP ... and non-GAAP ..." filed under the non-GAAP key, and the GAAP ETR under `non_gaap_effective_tax_rate` (AMD, S&P Global; issues 58, 84) | The pair's check reads "respectively" only | Rejected `other basis`. Open |
| A local-currency headline under a dollar key (TSMC's NT$ revenue as `revenue_usd`; issue 67), MWh under a GWh key (Tesla Q1 2022 storage, 846; issue 52) | The unit word next to the figure is not compared with the KPI's unit | Rejected. Open: a unit check in `proposals.py` |
| A per-share range read at its table's scale (Moody's FY2021 EPS guidance 11.65-11.85 stored as 11.65 trillion), a worded range ("high-single-digit decrease") stored as a point (issue 94) | The range parser applies the table's billions to a per-share cell, and a word range reaches a number | Rejected `not a fact`. Open: parser |
| One segment under two member labels (Moody's MIS and Moody's Investors Service, MA and Moody's Analytics in `quarterly_kpis`; issue 93) | The filings label the segments MIS and MA and a dimension override renames them on the statements, but mappings 127-128 and the model's answers (from the segment list, which took the KPI tables' MIS) kept the label as filed | Fixed in the KPI refresh: a member that is a statement member's label as filed reads under the statements' name ([members.py](../../../../filings/kpis/stages/members.py)). Owner chose the statements' long names |
| Two `kpi-propose` requests that fail on every retry (S&P Global) | The answer is cut off at `KPI_LLM_MAX_TOKENS`, 1500 by default, on a long candidate list (issue 87) | The default is now 4000; re-run the company. The failure names the limit ("answer cut off at N tokens") |
| A segment's figure filed as the company's where the sentence names the segment by its short name before the KPI (Moody's "Organic MA revenue was $545 million, up 10%", 2017-2021; issue 95) | The line-of-business check reads the statements' line names, not a segment's other names (MIS, MA) | Rejected `part`. Open |
| Bullets under a segment heading filed as the company's, and year-to-date bullets as the quarter, in the IR site's PDF copies of a two-column release (Moody's Q2 2022 to Q4 2025; issue 96) | A PDF page is one line: no heading and no column break reaches the checks. The EDGAR HTML copy of the same release is read column by column | Rejected `part` and `period`. Open |
| A deck's outlook value given to the label after it (Moody's 2015-2017: "» Operating Margin • Approximately 43% » Adjusted Operating Margin • Approximately 46%"; issue 97) | The deck prints each value before the next label, and the model pairs a figure with the label that follows | Rejected `another kpi`. Open |
| Cumulative buybacks since the listing filed as the quarter's (Moody's "Since becoming a public company in September 2000 and through June 30, 2004 ... $1.1 billion"; issue 98) | The span "since" opens is not read as a period | Rejected `period`. Open |

From the Walmart re-run of 2026-12-16, after the PDF segment-heading fix
(192 facts, 22 rejected; issues 100-102):

| Symptom | Cause | Fix |
| --- | --- | --- |
| A Walmex bullet filed on Sam's Club (decks FY27 Q2 and Q3: "In Mexico, comp sales grew 1.6%, led by Sam's Club • eCommerce growth of 16.2%", where the release gives Sam's Club 30%; issue 101) | Sam's Club is also a Walmex format, named in the bullet before; the Walmex slide title does not reach the sentence | Rejected `part`. Open |
| A full-year highlight filed as Q4 ("Full-year highlights … Walmart U.S. eCommerce sales grew 12% and 23% on a two-year stack", FY22 and FY23 HTML releases; issue 102) | The "Full-year highlights" heading is not read as the period; the PDF copies of the same releases got the year | Rejected `period`. Open |
| A segment slide's bullet still filed on the company (decks: "Sam's Club - quarterly financial highlights Sales • eCommerce sales increased approximately 28%", "31% growth in Walmart Connect advertising"; issue 100) | The lower-case slide title runs into the bullets; the PDF heading rule reads only a short name after a table's figures | Rejected `part`. Open, as issues 37-38 |

## Segment figures from prose (2026-12-07)

The model tier now proposes a segment's figure on the statements' member
(Walmart U.S., Sam's Club, Uber's Mobility, Microsoft's Intelligent Cloud)
instead of skipping it. Review such a fact as any other: the quote must
name the segment, and the member must be the one the statements use.
A KPI defined as one segment's measure already (SoFi's
`technology_platform_accounts`) is the company series: reject a proposal
that also puts it on that segment's member (reason `part`).

## Prints the statement figure outvotes

A KPI bound to a statement line shows the statement figure even where every
document print of the slot differs from it by more than 0.5%. The December
2026 check of all 21 companies found 270 such periods: 232 margins and 38
other lines. Read a row of `17`'s "KPI prints that disagree" against this
table before treating it as a defect.

| What shows | Cause | Fix |
| --- | --- | --- |
| A margin a few hundredths off every print (Alphabet's 26.69% beside "27%", Amazon's 3.42% beside "3.4%") | The release prints the margin rounded to a whole or a tenth of a percent; the KPI is the statement lines' own ratio. 227 of the 232 margins | None: the statement margin is right |
| A figure a few tenths of a percent off a prose print (Microsoft's 3,122 million net income beside "$3.1 billion", Netflix's Q4 cash flows, Uber's, Visa's) | A letter or call rounds to tenths of a billion. 20 periods | None |
| A quarter or year shown below a later document's print (Microsoft's FY2017 Q2-Q3 net income, 5,200 and 4,801 against 6,267 and 5,486; Apple's Q4 FY2009 EPS, 1.82 against 2.77; S&P Global's 2011, 2013 and 2014 first-quarter revenue) | A later 10-Q, 10-K or release reprinted the period restated (ASC 606, a split-adjusted or restated 10-K, a recast). The KPI is the figure first printed. 9 periods | None: explain it naming the reprint |
| A year read restated while the releases print the old basis (S&P Global's 2012 net income, quarters and year) | The year's 10-K left out McGraw-Hill Education and the 10-Qs did not, so the KPI reads the year as the statements show it (`_years_off_their_quarters`). 4 periods | None: by rule |
| Operating cash flow below the company-facts figure (AMD's FY2025, 6,493 against 7,709 million) | The KPI reads continuing operations where a filing tags them apart, as the release headlines it | None: by design |
| A quarter differs from the filing's own tag (Netflix's Q2 2010 operating cash flow, 62.0 against 60.3 million) | The 10-Q tags its quarter on a revised first quarter; the statements derive the six months less the first quarter as filed, and keep 60.3 as `restated_value` | None. The only such cash flow quarter in the 21 companies |
| A calculated fourth quarter a little off the company's own print (Alphabet's Q4 2012 operating income, 3,432 against 3,394 in its release and its 2012 10-K's quarterly table; Amazon's Q4 2012 net income, 98 against 97; S&P Global's Q4 2013 net income, 172 against 171) | The year less nine months mixes a basis change (Alphabet's Motorola home business) or rounding; a calculated quarter gives way only where every print is more than 2% off | Left as is: three quarters, all before 2014. A rule that ranked the year's own 10-K table or release print above a calculated Q4 would fix them; recent years' calculated Q4s match the releases exactly, so it was not made |
| An annual margin off every print by a point or more (Alphabet's FY2018 and FY2021-2023 operating margin, 19.24% beside 20%, 30.55% beside 30-32%) and Broadcom's Q2 FY2020 gross margin (55.54% beside 55%) | Not checked: the prints may be a segment's margin or a quarter's placed on the year | Open: read the documents behind those cells |
