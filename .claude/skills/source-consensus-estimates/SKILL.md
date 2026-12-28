---
name: source-consensus-estimates
description: Source the analyst consensus the estimates provider does not serve from public pages into a company's manual-estimates.csv. That means fiscal years past the provider's two (years 3 to 5), the long-term EPS growth rate PEG divides by, and the next years where the provider fails for a listing. It covers `make estimates-due`, reading WallStreetZen and Finviz with `make estimates-pages`, the anchor check against the provider's consensus of the same day, recording rows with URL, day and quote, loading them, and diagnostic 22. Use it whenever `make estimates-due` or `22` lists a listing, after onboarding a company's prices and estimates, after a company's earnings release, when a user asks for estimates more than two years out, a long-term growth rate, or a missing forward P/E or PEG, or when the provider has failed for a listing for days.
---

# Source consensus estimates

Yahoo, the estimates provider, serves the consensus for two fiscal years
and two quarters. The years past them and a long-term growth rate come
from public pages, read by this skill into the company's
`migrations/data/companies/<ticker>/manual-estimates.csv`. The refresh
places those rows as origin `manual` beside the provider's
([docs/estimates.md](../../../docs/estimates.md), section 11). Paths are
relative to the repository root.

A row records what one page printed on one day, with its URL and the
printed words. The rows are history: a new reading is new rows, and old
rows are never edited to the new figures. Delete a row only when it was
wrong on the day it was written.

## Before you start

- The listing is priced, and today's consensus is stored: `make
  estimates-ingest COMPANY_IDS=<id>` has run today (the daily agent runs it
  at 06:15). The anchors are the provider's consensus of the day you read
  the pages, so read them after that run.
- `GET /admin/estimates/status` (or `22`) shows each series' status. A
  listing whose series is `failed` goes to [When the provider
  fails](#when-the-provider-fails).
- Edit only the files of the companies you were asked about.

## Procedure

1. **What is due.** `make estimates-due` (`COMPANY_IDS=` to narrow) lists
   each listing to read and why:
   - `never read`: no page was ever recorded for it;
   - `read before the last results`: its latest rows are older than the
     company's last results, so the years have rolled;
   - `read over 100 days ago`;
   - `provider failing for 3 days`.

   It also prints the provider's years, the far years recorded and
   whether a long-term rate is. A listing that no free page covers stays
   on the list after every reading: check
   [references/sources.md](references/sources.md) before spending time on
   it.
2. **Read the pages, without writing.** `make estimates-pages
   TICKERS=<T>` fetches WallStreetZen's forecast page and Finviz's quote
   page (cached for the day under `logs/estimate-pages/`), places their
   figures on the company's fiscal periods, and prints a report:
   - `anchor`: a figure for a period the provider also has, with the
     provider's figure and how far apart they are;
   - `far`: a fiscal year past the provider's two;
   - `rate`: Finviz's EPS growth for the next five years;
   - `not read`: why a page, a metric or a figure was left out;
   - the rows `WRITE=1` would append.

   A metric is read from a page only where its figures for both of the
   provider's years agree with the provider's within 5% (EPS) or 3%
   (revenue). A page that misses is on another basis, another currency or
   another day, and nothing of that metric is read from it, its far years
   included. Finviz's rate is read only where every Finviz EPS figure set
   against the provider's agrees with it.
3. **Judge the report.**
   - Read each quote: it names the metric and the year the row is put on.
   - Compare the listing with its entry in
     [references/sources.md](references/sources.md). A site that read
     before and reads nothing now, a far year that is gone, a figure far
     from last time's with no release between: find out why before
     writing.
   - A `not read` line is no failure of yours. The rule left the figure
     out, and it stays out. Do not record it by hand.
4. **Write.** `make estimates-pages TICKERS=<T> WRITE=1` appends the rows,
   each with the next id of the company's block (`company_id × 100,000`),
   and skips a row already in the file. The anchors are written too: they
   record which consensus the page was on, and `22` checks them later.
5. **Load and check.**

   ```bash
   make overrides-check COMPANY_IDS=<id> TABLES=manual_estimates
   make overrides-load COMPANY_IDS=<id> TABLES=manual_estimates
   make refresh COMPANY_IDS=<id> STAGES=estimates
   make diagnose COMPANY_IDS=<id> FILES=22
   ```

   - In `22`, "Manual estimates off the provider consensus of their day"
     must have no row for the company.
   - The listing should be gone from "Listings the agent should source",
     unless sources.md says no page covers it.
   - `GET /estimates/?ticker=<T>` serves the far years with origin
     `manual`, and the long-term rate.
   - An anchor row does not show there: the provider's own row of the day
     covers its period and wins, as it should.
6. **Report** for each listing: the far years and the rate recorded, with
   their figures, and what was not read and why, in one line each.
7. **Record what was new** in [references/sources.md](references/sources.md)
   through the update-pipeline-skills skill. That covers a site that
   changed, a listing that reads differently, and a page that prints more
   years.

## Rows by hand

The reader covers WallStreetZen and Finviz. Write a row by hand only for
a page it does not read that prints more than they do (a year 4 or 5), or
in the fallback below. Each row must hold:

| Column | Value |
| --- | --- |
| `id` | The next id of the company's block, after every row in the file |
| `company_id`, `ticker` | From `migrations/data/company-ids.csv` |
| `as_of` | The day you read the page |
| `metric` | `eps`, `revenue` or `eps_growth_long_term` |
| `fiscal_year`, `fiscal_quarter` | The company's fiscal year, as the provider names it, with quarter `0` for a year. Both are blank for a growth rate |
| `mean`, `low`, `high`, `analysts` | As printed. Revenue in whole currency units (539000000000), and a rate as a fraction (0.0856 for 8.56%) |
| `currency` | The page's ISO currency; blank for a rate |
| `source` | The site, lower case (`marketscreener`) |
| `source_url`, `quote` | The page, and its words for the figure, verbatim |
| `note` | The anchors: "anchors fiscal 2027 +2.1%, fiscal 2028 +1.2% against yahoo of the same day" |

Record that page's figures for the provider's two years too, as their own
rows, and only where both agree within 5% (EPS) or 3% (revenue). A page's
year labels may be a year off the company's fiscal years (WallStreetZen
labels Microsoft's and Visa's a year early). The anchors decide which year
a label is, never the label alone.

## When the provider fails

The reader sets the pages against the last stored consensus that is no
more than 120 days old. Their rows for the provider's two years are then
the consensus on the days the provider has no figure for, so a normal
reading is the fallback. Do it once a listing has failed for three days,
and again after each further week.

With no stored consensus in 120 days there is no anchor, and the reader
reads nothing. Then open Yahoo's analysis page for the ticker in a
browser. Record its periods by hand with `source` `yahoo` where a second
page prints the same two years within the tolerance. Name that page and
its figures in the note. With no second page, record nothing.

## Never

- Extrapolate a year, or work a rate out of two years. A year no page
  prints stays empty.
- Record a figure the reader left out, or a page whose anchors miss.
- Edit or delete a row because the consensus has moved since. Write new
  rows.
- Write `raw.estimate_*` or `derived.consensus_estimates`. The CSV and
  `make overrides-load` are the only way in.
- Edit another company's folder or `global/`.

## Done when

- `make estimates-due` no longer lists the listing, or sources.md says no
  free page covers it and today's report confirms that;
- `22` shows no manual row off its anchor for the company;
- the report to the user names each listing's far years and rate, and
  what was left out.
