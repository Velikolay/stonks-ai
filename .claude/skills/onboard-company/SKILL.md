---
name: onboard-company
description: Add a new company (or a batch of tickers) to the SEC filings pipeline end to end. It covers pinning its id, ingesting its full 10-K/10-Q/20-F XBRL history, normalizing statements, aligning segments, pricing it, ingesting documents to extract and review KPIs, and checking its ratio inputs, until every stop condition holds. Use it whenever the user wants to add, onboard, load, backfill or "bring in" a ticker or a list of tickers, mentions a company that isn't in migrations/data/company-ids.csv yet, or asks how to get a new company to clean charts and KPIs, even if they only say "ingest XYZ".
---

# Onboard a company

Takes a ticker that isn't in the database yet to clean statements, segment
charts, KPIs and ratios. This skill orders the phases and holds the checkpoints. The
specialist skills do the fixing. AGENTS.md describes what ingest, the parser
and each refresh stage do. Paths are relative to the repository root.

## Before you start

- `.env` has `DATABASE_URL` and `EDGAR_IDENTITY` ("Name email"). SEC
  fair-access rules reject unidentified traffic. `make docker-up` (or
  `make db-start`) and `make db-init` on a fresh database.
- Back up before a bulk load: `make docker-backup`.
- Check that the ticker isn't already there:
  `grep -i ',<TICKER>,' migrations/data/company-ids.csv`.

## Phase 1: Pin the id and ingest the full history

1. Add a row to `migrations/data/company-ids.csv` (`company_id,ticker,name`)
   with the next free id. Overrides key on that id, and ingest and migration
   0002 both read this file, so a fresh database lands the company on the
   same id. Add every ticker that shares the CIK (Alphabet's GOOGL, GOOG)
   under the same id. The company's override files go in
   `migrations/data/companies/<first ticker, lower case>/`, one per table,
   each with the header of the same file in another company's folder;
   rows that carry `id` take it from the company's block, `company_id ×
   100,000` up (AGENTS.md, Override cookbook).
2. Ingest **without** `LIMIT`:

   ```bash
   make ingest TICKERS=<T>                 # FORMS=20-F for a foreign private issuer
   ```

   A partial history breaks comparative-value chaining and invents gaps and
   disjoint series that look like normalization bugs. A foreign private
   issuer files a 20-F annual report and no 10-Qs (TSMC and ASML do), so its
   quarters come only from the KPI documents.
3. Read the ingest summary. The process exits non-zero if a ticker, a
   filing or the refresh failed, and the summary lists each failed and
   partial accession. A failed filing was not stored (its XBRL could not be
   read), so the next `make ingest` tries it again; re-run once for a
   transient EDGAR error. A partial one was stored without the statements
   that raised: debug-pipeline-code. Check what the log says about:
   - fiscal periods corrected against the year ends (normal, but read them);
   - an earlier CIK attached (Alphabet picks up Google Inc.);
   - shell filings (`filings.is_shell`, a de-SPAC like SoFi). The refresh
     skips them; confirm the company's own history starts where you expect.
4. `make diagnose COMPANY_IDS=<id> FILES=01` and confirm there are no
   missing 10-K years and no filings without facts. EDGAR carries XBRL from
   about 2009, so "full history" means everything tagged. A filing in
   "Filings that produced no facts" read cleanly and held no statements: a
   10-K/A that amends Part III only is the usual one and is expected. Any
   other (a 10-K, 10-Q or 20-F) is a parser or source problem; open its
   `public_url` before moving on.
5. Check the company's stock splits. The refresh finds them in the
   filings' reprints (`derived.filing_splits`, which Q4 EPS reads), and
   after `make documents-ingest`, `make documents-extract` and a plain
   `make refresh COMPANY_IDS=<id>`, in the releases' tables and sentences too
   (`derived.stock_splits`, which the KPI charts mark). Nothing needs
   recording when the sources agree. `11`'s "Stock splits whose sources
   disagree" must list nothing for the company; each conflict and its fix
   is in fix-statements' reading-diagnostics. A `pin` row in
   the company's `stock-split-overrides.csv` gives a split its
   announcement's date and quote, a `delete` row vetoes one; then `make
   overrides-load COMPANY_IDS=<id>` and a full `make refresh COMPANY_IDS=<id>`, since
   `STAGES=splits` does not rebuild the statements' `filing_splits`.
6. Price it. Prices read only the ticker and the filings' fiscal calendar,
   so they need none of the later phases. `make prices-ingest
   COMPANY_IDS=<id>` stores the first ticker's whole daily history in one
   request and refreshes the company's `prices` group. The schedule does
   the same on its next run, since a listing never fetched is always
   asked. A depositary share (an ADS) stands for some number of the
   company's shares, whatever `20` lists, the first ticker included (TSMC's
   TSM): give the listing a `price-listings.csv` row (`priced` true) whose
   `ordinary_per_unit` gives that number, quoting in its `note` the
   document that states it (TSMC's ADS is five shares, from its Q2 2010
   release), or every market cap and per-share ratio is off by that factor
   and no diagnostic says so. The ingest copies it to `raw.price_series` on
   each run, so run `make prices-ingest COMPANY_IDS=<id>` again after
   adding the row. Then read `make diagnose COMPANY_IDS=<id>
   FILES=20` (docs/market-data.md, section 12) and settle each row:
   - **No priced listing**: the provider does not know the first ticker
     (a foreign listing, a class suffix). Add the ticker that trades to
     `company-ids.csv` under the same id, and a `price-listings.csv` row
     in the company's folder pricing it (`priced` true), with the first
     ticker's row at `priced` false. A second listing to price beside the
     first (another share class) is a `priced` true row alone.
   - **Trading days a listing in another currency than its company's
     reports has no exchange rate for**: `make prices-ingest` stores the
     daily USD rates of every currency a priced listing needs (the ECB,
     through Frankfurter, for every currency it publishes, the euro
     among them; the Federal Reserve's H.10 for the Taiwan dollar; Yahoo
     otherwise), so a row means a source failed: read the run's log and
     run it again.
   - **A split only the filings show**, with no move in the bars: the
     provider applies it to its prices without listing it. Add a
     `price-splits.csv` row quoting the document that states it (ASML's
     77-for-100 of 2012); the next run fetches the history again.
   - **A split only the provider shows**: explained when the company's
     documents say why (S&P Global's 2026 spin-off, which Yahoo lists as a
     1057:1000 split; Alphabet's 2014 class distribution at 1998:1000).
   - **A close that moves more than 40%**: check the date against the
     company's releases and the news. A real move is explained. A split the
     provider neither lists nor applies has no override shape yet (a
     `price-splits.csv` row would convert prices that are already as
     traded): report it to the user.
   - **Prices in a shell period**: a de-SPAC's bars before the merger are
     the SPAC's (SoFi's through March 2021). They are explained for now;
     whether such prices should start at the company's first own period is
     still an open decision for the user.
   - **`failed` or `conflict`**: AGENTS.md, Daily prices.
7. Store its analyst consensus. Like prices, the estimates need only the
   ticker and the fiscal calendar.

   ```bash
   make estimates-capture-pull                         # the bucket's capture files to this copy (skip where no bucket is set up)
   make estimates-import COMPANY_IDS=<id>              # the capture's days of the company, from the capture's first night
   make estimates-ingest COMPANY_IDS=<id> BACKFILL=1   # today's consensus, Yahoo's quarterly record, the archived pages
   make diagnose COMPANY_IDS=<id> FILES=22
   ```

   The import reads the days the nightly capture kept of the company, by
   its CIK, before it was onboarded (docs/estimates.md, section 18.7); a
   company the capture never asked gets nothing from it and a
   `never asked by the capture` line. Add it to
   `migrations/data/estimates-universe.csv` as `onboarded` if it is not
   there, so the capture keeps asking it.

   The backfill reads at most one archived page a week from 2003 and can
   take most of an hour for a large company (Apple's: 48 minutes). It is
   safe to stop and run again, since it reads only the weeks left. A
   company that traded under another ticker before (Meta as FB) needs
   `archive-symbols.csv` in its folder first, with each former symbol's
   dates, or its earlier pages are never asked for (docs/estimates.md,
   decision Z). Then
   source the years past the provider's two and the long-term growth rate
   with the `source-consensus-estimates` skill. In `22`, a listing with no
   series or a `failed` one is read as AGENTS.md, Analyst estimates, says.
   The basis of the provider's actuals (GAAP or adjusted) needs the KPI
   tables, so read `22`'s "Quarters whose actual follows neither EPS
   series of the company" again after phase 4.

## Phase 2: Statements

Follow `fix-statements` until its stop condition holds. Start with `01` and
`02`. Most of a new company's findings are raw labels and false chains, and
a global concept row written now also fixes the next company.

## Phase 3: Segments

Once the statements hold, follow `fix-segments` for the company: find
revenue's segment axis, bring profit and cost lines onto it, then read the
chart period by period with `16` and `make chart-audit TICKERS=<T>`
(start the API first; see `review-company`, step 1).

## Phase 4: Documents and KPIs

Start this phase only when phases 2 and 3 hold. The KPIs are built on the
statements: the KPI refresh reads the statement figures (revenue, margins,
EPS, cash flow, and the anchors that check the documents' prints and set
the scale of tables that print none), and `kpi-propose` shows the model the
statements' segments and checks its figures against the KPI tables. KPIs
built on statements that are still being fixed are built on the wrong
figures, and proposals made before the segments are aligned name the wrong
segments.

If a statement or segment fix lands after this phase started:

- refresh without `STAGES=` (`make refresh COMPANY_IDS=<id>` rebuilds the
  statements, then the KPIs), and read `17` again;
- if the fix changed a segment axis, a member or a member's name, re-run
  `kpi-propose` for the company after asking the user, then review what it
  proposed.

```bash
make documents-ingest COMPANY_IDS=<id>     # SOURCES=edgar,mdna,xbrl,ir
make documents-extract COMPANY_IDS=<id>
make overrides-load COMPANY_IDS=<id> && make refresh COMPANY_IDS=<id>   # no STAGES=, see below
make diagnose COMPANY_IDS=<id> FILES=17
```

The refresh after the documents is a plain one. Besides the KPIs, the
statements read one documents input, the fourth-quarter EPS each 10-K
tagged (from EDGAR's company facts), and the refresh `make ingest` ran in
phase 1 had no documents yet. `STAGES=kpi` would leave the company's
statements on the derived Q4 EPS. Read the statement diagnostics again
too, since those quarters can move by a cent or more.

1. If the company publishes IR documents beyond EDGAR, add its source to
   `migrations/data/companies/<ticker>/ir-sources.csv`.
2. `17`'s coverage shows which quarters have a release, letter, MD&A or
   transcript. Map the table KPIs first (`fix-kpis`): table cells are exact
   and need no model.
3. Before the bulk model run, label three to five of the company's
   documents, spread across eras, into the golden set's `dev` split and score
   them (`improve-kpi-extraction`). That way, its first errors are measured
   rather than guessed.
4. Bulk extraction: `make kpi-propose COMPANY_IDS=<id>`, set up and
   counted as `review-kpi-proposals` step 1 says (model settings, the dry
   run, the cost). Confirm with the user before starting it. On the local
   model it can run for hours: on a laptop run it under `caffeinate -ims`
   on AC power.
5. Accept the guidance a rule allows: `make kpi-accept COMPANY_IDS=<id>`
   lists it, `WRITE=1` accepts it. The rest is reviewed: every
   fact, with `review-kpi-proposals` (triage, grouped review,
   data issues, extractor fixes, gaps), or by the user on the KPI page with
   `?review=1` when the facts are few. Send
   errors of a new kind through `improve-kpi-extraction`. Run
   `make review-backup DEST=<dir>` once the review is done: decisions live
   only in the database.
6. Estimates against the KPIs: the plain refresh above rebuilds the
   estimates group on the KPI tables, so `make diagnose COMPANY_IDS=<id>
   FILES=22` now says which EPS series the provider's actuals follow.
   A quarter that follows neither is read as docs/estimates.md, section 10,
   says.
7. Completeness: run `fix-kpis`'s completeness pass (`make diagnose
   COMPANY_IDS=<id> FILES=19` and `make kpi-grid COMPANY_ID=<id>`) and read the latest
   release and one release per era against the KPI page. Every series
   short of the company's span, every segment a split KPI lacks, every
   year missing beside four quarters and every guidance series that stops
   is filled, or recorded as a dismissed `gap` issue naming the
   documents. A new company is the cheapest time to find these, before
   the owner has to.

## Phase 5: Ratios

The ratios read the statements, the KPIs, the splits and the prices, so
they come last, and the plain refresh of phase 4 has already built them.
The global rows of `ratio-input-sources.csv` read each input by concept, so
most of a new company's inputs resolve without a row of its own; what
`21` lists is what they did not reach.

```bash
make diagnose COMPANY_IDS=<id> FILES=18,21
```

1. **Inputs a company resolves in no period**: search the company's
   statement lines and its `xbrl` documents' tags for the figure. Write a
   row in `migrations/data/companies/<ticker>/ratio-input-sources.csv`
   (the header of the global file) reading the concept or KPI it prints,
   restating the global alternatives beside it, since a company's rows for
   an input replace the global ones. Where the input does not apply (an
   unclassified balance sheet, no inventory, no cost of revenue at a bank
   or a payments network), a `none` row with a `note` that says why
   (SoFi's, Visa's).
2. **Total debt**: read the debt sections. A new filer's balance sheet
   may fold its current portion, short-term borrowings or finance leases
   into wider lines, which the notes' tags fill; a block counted twice
   (leases inside a debt line) needs a company row
   ([review-company's reading-ratios.md](../review-company/references/reading-ratios.md),
   Debt).
3. **Every other section**, read as that reference says: fix upstream
   what is a statement or KPI figure, write the row for what is a choice
   of line, and explain the rest naming the filing.
4. **Check one recent year by hand** against the 10-K: `gross_margin`,
   `operating_margin`, `roe`, `debt_to_equity` and `pe` at the year's last
   close, from `derived.period_ratios` (`original_value` is the year as
   first printed, with the two figures it divides beside it). A ratio off
   where its inputs are right is a formula, and a finding for every
   company.
5. After each edit, load, refresh and read `18` and `21` again. An edit to
   `ratio-input-sources.csv` alone needs only `STAGES=ratios`, as the
   reference's "Changing an input row" says; a statement or KPI fix needs
   a plain `make refresh COMPANY_IDS=<id>`, which rebuilds the statements,
   the KPIs and then the ratios.

## Checkpoints with the user

Stop and ask before:

- a global override (`company_id = 0`) that changes rows of companies
  already clean;
- what a KPI means (paid vs total memberships, whether table guidance
  counts, adjusted variants). These decisions are the user's, and they go
  in the catalog for good;
- a multi-hour model run, or a re-ingest with `--override` of companies
  already done;
- re-proposing a company's KPIs after a segment change (see Phase 4).

## Done

The company is done when `review-company`'s stop condition holds for it
(its `21` clause included) and `fix-kpis`'s stop condition holds for it. Report it in the same form as
`review-company` step 7: fixed (override ids) and explained (filing and
period).

## Batches

Prefer global overrides. A row with `company_id = 0` and `is_global = true`
applies everywhere, so the same effort that fixes one company fixes them
all. Fall back to a company-specific row only when the concept is genuinely
proprietary to that filer.

Ingest in batches of roughly 20 to 50 tickers from a `TICKERS_FILE`, and
diagnose after each batch. Problems cluster by industry and filing agent, so
a batch usually turns up a handful of new concepts that then apply to every
company after it.

Refresh and diagnose narrowly while iterating: `make refresh COMPANY_IDS=1,2`
and `make diagnose COMPANY_IDS=1,2`. A full refresh tells you nothing extra
when you are testing one override, and the plain target's `LIMIT 50` pages
belong to other companies. A logic change is the exception: refresh
everything and compare snapshots, whose scorecard counts every query per
company.

Back up before bulk re-ingestion with `make docker-backup`. Re-ingesting
with `--override` deletes and reinserts facts, and the derived tables
follow.

## Keep this skill current

If onboarding needed a step this skill doesn't list (a new filer type, a
form, a source, a checkpoint the user wanted), invoke `update-pipeline-skills`
before closing the task.
