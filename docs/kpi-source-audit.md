# KPI source audit

What each source gives for the 21 companies in `migrations/data/company-ids.csv`, sampled in November 2026. Companion to [kpi-pipeline.md](kpi-pipeline.md).

How it was gathered:

- **EDGAR**: every 8-K with Item 2.02 (or legacy Item 12), every 8-K with Item 7.01 within 3 days of one, and every 6-K for TSMC and ASML. Each filing's index page was read: about 3,900 filings.
- **EDGAR content**: one release per three years and the latest four were opened, 344 exhibits in all, and checked for format, tables, images, outlook text and non-GAAP terms.
- **IR sites**: spot checks of one recent period and one about five years back per company.
- **Confidence**: claims marked UNVERIFIED in the agents' notes are left out or flagged here.

## What each source can be relied on for

| Source | Reliable for | Not reliable for |
| --- | --- | --- |
| 8-K Exhibit 99.1 (release) | Every quarter for every US filer, from 2003 or the IPO; at least four a year with no gaps. Non-GAAP reconciliations, FCF, constant currency, and the KPIs the company headlines. Written guidance where the company gives it | Guidance given only on the call; KPIs moved to slides; anything before 2003 |
| 8-K EX-99.2 and later | Decks or supplements for a few companies, often for a limited span only (table below) | Most companies stopped furnishing decks around 2016-2019 |
| 6-K (TSMC, ASML) | ASML's releases from 2002. TSMC's results as exhibits from about 2019 | TSMC before 2019: results seem to sit in the main 6-K document (UNVERIFIED) |
| 10-Q / 10-K MD&A | KPIs the SEC makes companies define (Alphabet's paid clicks, RPO, Uber's trips, Netflix's year-end memberships) | Not sampled in this audit |
| IR transcripts | Text of the call for 9 of 21 companies over a long history (table below) | Apple, Mastercard, Tesla, Broadcom, Costco and Palantir post none |
| IR decks, workbooks and supplements | KPIs not in the release: Visa and Mastercard operational data, Microsoft metrics, Walmart comp sheets, TSMC management report, ASML results workbook | History rarely goes further back than the IR site's redesigns; several are image-only |
| Webcast audio and video | Amazon posts call audio files (Q1 2020 to Q4 2025); others stream on YouTube or event platforms | Most replays expire: Apple's after about 2 weeks, Visa and Mastercard after 30 days |
| Wayback Machine | Old IR pages and PDFs (Alphabet's transcripts back to 2016, read since 2026-12-21; Tesla and Broadcom, whose sites block bots) | A site's CDX listing takes 30 seconds or more and often answers 503 (`ir.py` asks four times); some files are captured only under a query string; patchy for PDFs |

Release formats are HTML throughout, except S&P Global's 2004-2006 and Moody's 2006-2008 releases, which are plain text with ASCII tables. All 20 US-filer releases sampled from 2003 on contain tables; the median per release ranges from 3 (Apple) to 39 (Visa).

## Per company

**Transcript** is what the company posts itself. **Guidance** is where its numbers are written down.

| Company | EDGAR release from | Extra EDGAR exhibits | Transcript on IR site | Guidance | IR site access |
| --- | --- | --- | --- | --- | --- |
| Apple | 2003 | EX-99.2 data summary (units) 2003-2018 | None | Release until Q1 FY20; spoken only since | Q4 Inc; release on Apple Newsroom |
| Alphabet | 2004 | EX-99.2 financial tables 2007-2018 | Stored from the Internet Archive (`wayback` row): 35 call transcripts, Q2 2016 to Q2 2025, none archived for Q3 2016 and Q2 2018, and no capture after October 2025; the CEO's prepared remarks from blog.google (`template` row, type `remarks`), Q1 2024 and Q3 2024 to Q3 2026, the only call document after Q2 2025. A Q1 2020 post at another URL repeats that quarter's transcript and is not read | None numeric; capex range spoken (in the transcripts and remarks: 8 capex guidance issues 2025-2026) | Q4 Inc since 2025; abc.xyz refuses this client, blog.google answers it |
| Amazon | 2003 | EX-99.2 non-GAAP information 2003-now | Intermittent (Q3 2023 to Q1 2024 seen); call MP3 files Q1 2020 to Q4 2025 | Release ("Guidance" section) | Q4 Inc; file names unguessable |
| Microsoft | 2003 | None of note | FY10 Q1 to now, HTML and Word | Release until about FY10; spoken since, so in the transcript and an Outlook file | Custom; `curl` 403, a browser works |
| Tesla | 2010 | None; Exhibit 99.1 is the update deck | None; YouTube video | Deck "Outlook", qualitative only now | Blocks bots; Wayback only |
| Uber | 2019 | None | Q1 2019 to now, plus prepared remarks from Q2 2021 | Release, next quarter | Q4 Inc |
| Netflix | 2003 | Exhibit 99.1 is the shareholder letter from 2011 | Q1 2010 to now | Letter forecast table | Q4 Inc |
| NVIDIA | 2003 | EX-99.2 CFO commentary 2009-now | From Q1 FY26 (May 2025) only | Release and CFO commentary | Q4 Inc |
| Meta | 2012 | None | Q2 2018 to now, plus follow-up call | Release "CFO Outlook Commentary" | Q4 Inc |
| AMD | 2003 | EX-99.2 supplement 2011-now | Q4 2023 to now | Release (revenue and gross margin); opex and tax spoken only | Plain HTML, works with `curl` |
| Visa | 2008 | EX-99.2 slides 2008-2019 | Q4 FY08 to now | Deck "Financial Outlook" from FY23; spoken only before | Q4 Inc |
| Mastercard | 2006 | EX-99.2 slides 2006-2016, image-only | None | Deck "Looking Ahead" slide, figures are an image | Q4 Inc |
| S&P Global | 2004 | None of note | Prepared remarks 2011 to Q3 2017 only | Release "Outlook" table | Q4 Inc; supplemental PDF image-only |
| Broadcom | 2009 | None of note | None; audio replay one year | Release "Business Outlook", next quarter | Blocks bots; Wayback or EDGAR |
| Walmart | 2003 | EX-99.2 earnings presentation 2008-now | FY10 Q1 to now; gap FY18 Q4 to FY20 Q4 | Release and deck | Custom; works with `curl` |
| Moody's | 2003 | None of note | Prepared remarks Q1 2020 to now; full transcript Q3 2026 only | Release guidance table | Q4 Inc |
| Costco | 2003 | EX-99.2 from 2024 (image-heavy) | None; live webcast only | None | Q4 Inc behind Cloudflare; feed works |
| Palantir | 2020 | None | None; YouTube video from Q2 2023 | Release "Outlook" | Custom front end over Q4 feed; works |
| TSMC | 6-K, exhibits from about 2019 | Presentation as EX-99.2 | 2002 to now | Release, next quarter | Cloudflare; a browser works |
| ASML | 6-K, 2002 | Several exhibits per 6-K | 2021 to now (call script, then transcript) | Release, next quarter and full year | Blocks bots; Wayback or EDGAR |
| SoFi | 2021 | None | Q2 2021 to now | Release "Guidance and Outlook" | Q4 Inc |

### KPI sources outside the release

| Company | Source | KPIs |
| --- | --- | --- |
| Visa | Operational Performance Data PDF, FY08 to now | Volume, transactions, accounts and cards by region |
| Mastercard | Supplemental Operational Performance Data PDF, 2006 to now | Gross dollar volume, purchase volume, cards, transactions by region |
| Microsoft | Metrics page and workbook, FY10 to now | Azure growth, Microsoft Cloud, commercial bookings, RPO, seat growth, Xbox, search ex-TAC |
| Walmart | 13-week comparable sales and unit-count PDFs | Comps by segment, stores and square footage |
| Costco | Monthly sales releases, June 2000 to now (not on EDGAR) | Comparable sales by region, with and without gas and FX |
| TSMC | Management report, from about 2002 | Revenue by node, platform and region; wafer shipments |
| ASML | Results workbook (XLSX), 2021 to now | Systems sold by technology, installed-base sales, sales by region |
| Netflix | Financial workbook, 2011 to now | Regional revenue and memberships, FX-neutral revenue |
| S&P Global | Monthly metrics workbook, 2023 to now | Billed issuance, exchange-traded derivatives volume |
| Moody's | Revenue workbooks, 2023 to now | MIS revenue components, Moody's Analytics revenue by line |
| Palantir | Business update deck | Net dollar retention, customer counts, RPO |
| NVIDIA | Revenue trend PDF, about FY16 to now | Revenue by market platform |

### Breaks a series must carry

| Company | Break |
| --- | --- |
| Apple | Unit sales end Q4 FY18; release guidance ends Q1 FY20 |
| Netflix | Paid memberships and ARM end Q4 2024; paid-net-add guidance ends Q4 2022 |
| Meta | Facebook DAU and MAU and Family MAP end around Q4 2023; Family DAP continues |
| NVIDIA | Market platforms redefined in Q1 FY27; non-GAAP includes stock compensation from Q1 FY27; history recast |
| Microsoft | New segments from FY27 Q1, prior periods recast |
| Uber | Adjusted EBITDA no longer a key measure in 2026; non-GAAP operating income and EPS added |
| Broadcom | Adjusted EBITDA dropped from results and guidance in Q3 FY26 |
| ASML | Quarterly net bookings end Q4 2025 |
| S&P Global | Segments recast July 2026 |
| Tesla | EBITDA and capex definitions recast Q1 2025; numeric delivery growth target dropped |
| Visa | Outlook slide only from FY23 |

## What this changes in the design

1. **Guidance that exists only on the call** is the hard gap:
   - Apple since 2020.
   - AMD's opex and tax rate.
   - Visa before FY23.
   - Mastercard: its slide is an image.
   - Costco's membership and traffic figures.

   Apple's replay lasts two weeks and nobody posts a transcript, so Apple's history is unrecoverable from public data. Capturing it going forward needs the recurring Whisper job. Amazon's MP3 files back to 2020 make its history transcribable now.
2. **IR fetching needs a browser-like client, not plain `requests`.**
   - **Q4 Inc sites:** most of these companies use it. One adapter reads the `/feed/FinancialReport.svc/GetFinancialReportList` JSON, which lists every document with its type.
   - **Bot walls:** Cloudflare (Costco, TSMC), Akamai (Broadcom, ASML) and Tesla's site reject `curl`. Playwright moves from optional to needed for these, with the Wayback Machine's raw `id_` copies as the fallback.
3. **Workbooks are the best machine-readable KPI source**, ahead of PDFs (Microsoft, Netflix, ASML, S&P Global, Moody's, Meta). Reading XLSX needs `openpyxl`, which should become a direct dependency.
4. **Image-only documents** (Mastercard slides, S&P Global's supplemental, Costco's EX-99.2 since 2024) need the vision model or OCR. They are few enough to treat as exceptions.
5. **EDGAR stays the backbone.** Releases are complete from 2003 for every US filer, so the first milestone (release tables through to `quarterly_kpis`) is unaffected. Two parser cases appear: S&P Global's and Moody's plain-text releases from 2004-2008, and TSMC's main-document 6-Ks before 2019.
6. **Definition breaks are common:** 11 of 21 companies have one in the last few years. Versioned KPI keys are needed from the first milestone, not later.

## Left unverified

- Which KPIs are in 10-Q and 10-K MD&A; this audit did not open any.
- TSMC's 6-Ks before 2019.
- Whether Tesla's production and deliveries releases, Costco's monthly sales and Uber's supplemental are on EDGAR.
- How long most webcast replays stay up.

The raw audit files were written to the session's scratchpad (`audit/index.jsonl`, `audit/content.jsonl`, `audit/summary.txt`), which a reboot clears.
