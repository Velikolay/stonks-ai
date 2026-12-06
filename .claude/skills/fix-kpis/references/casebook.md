# KPI casebook

Symptoms met while mapping and reviewing KPIs, their cause, and the fix or
the reason it stays. Find the row before writing anything; add one when a
task met something new (see `update-pipeline-skills`).

Contents: [Tables that cannot be mapped](#tables-that-cannot-be-mapped) ·
[Mappings that read the wrong row](#mappings-that-read-the-wrong-row) ·
[Sources not stored](#sources-not-stored)

## Tables that cannot be mapped

Each is a parser or schema limit, found during the December 2026 catalog
pass and left for `debug-pipeline-code`. The KPIs they hold are model-only
until fixed.

| What shows | Cause | Fix |
| --- | --- | --- |
| A table puts the segment or region in the row and the measure in the column header (GDV, transactions, cards; units beside revenue) | Mappings match `row_label` and path only, never the column header (Visa operating data 2008-2020, Mastercard operating performance, Apple supplement units, Moody's rated issuance beside revenue change) | Schema: a `column_pattern` on `kpi-mappings.csv`. Unlocks about 20 years of Visa and Mastercard splits |
| Every cell of a release table has no period | The period is only in the table title or lead-in: Tesla production and deliveries releases ("Q4 2020"), Costco's "16 Weeks" comparable sales, Microsoft's constant-currency reconciliation ("Percentage Change Y/Y" columns parsed as `change`), S&P Global's 10-Q billed issuance ("Three Months | 2026"; only its 10-K years are placed) | Parser: take the period from the title, the lead-in, or the release's own period |
| A deck yields no `document_cells` | Laid-out text, not `<table>` (Tesla's update decks from Q3 2019) | Parser: a deck reader, or ingest the deck's PDF tables |
| Year-to-date cells stored as quarters | "Two quarters ended", "Three Fiscal Quarters Ended" read as 3 months (Broadcom, about 8,000 cells; its mapped adjusted EBITDA loses Q3 FY2026) | Parser: read those headers as 6 and 9 months |
| Half-year columns beside quarters | ASML's six-month IFRS report columns have no span read (`period_months` null) | Parser: read the span |
| A trailing-twelve-months header read as a fiscal year | Walmart's "Trailing Twelve Months / Ended / 2023" (Q1 FY2024 to Q1 FY2025) | Parser; until then those ROI prints disagree in `17` |
| The prior year's Q1 placed as a full fiscal year | The Q1 release's "Three Months Ended March 31," row is read as the table title, leaving bare-year columns (SoFi 2023-2026, about 2,400 cells across 9 companies) | Parser: `_inner_title` and `ended_on` in `filings/parsers/doc_tables/` |
| Two columns of one period with different values | Constant and nominal growth under the same header (Visa's detailed KEY BUSINESS DRIVERS), beside a summary table whose path differs only in case | Unmappable for now: patterns are case-insensitive in the stage (Python `re.I`) and in `17` (Postgres `~*`), and no inline case flag works in both (`(?-i:...)` makes `17` fail). A pattern must compile in both engines. Prose-only until a `column_pattern` exists |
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
