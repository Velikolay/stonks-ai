---
name: fix-segments
description: Align and fix segment, product and geographic splits in the SEC filings pipeline so the stacked charts add up. That means every segment line on revenue's axis, reconciling members, breakdowns, earlier presentations, and single periods that look wrong (a member missing or negative for one quarter, a remainder, members over the line). Use it for diagnostics 13 to 16, `make chart-audit` output, dimension-normalization and dimension-breakdown overrides, and whenever a user says a segment, region or product chart looks wrong, has a gap or a gray bar, even for a single quarter.
---

# Fix segments

A segment chart is right when every line the segment note reports (revenue,
cost of revenue, the ASU 2023-07 segment expenses, segment profit) sits on
the same normalized axis with the same member labels, and the members add up
to the line in every year the filing says they do. Revenue usually gets
there by itself. The other lines do not, because filers tag them on other
axes and leave the corporate and elimination pieces on
`ConsolidationItemsAxis`.

AGENTS.md has the rules this depends on: Breakdowns, Dedup and Quarterly
derivation under Stage reference, and the dimension CSVs in the Override
cookbook. Start this pass once the company's statements hold
(`fix-statements`). Paths are relative to the repository root.

## Tools

- `make diagnose COMPANY_IDS=<id> FILES=13,14,15,16`: what each query's
  rows mean is in [references/reading-diagnostics.md](references/reading-diagnostics.md).
- `make chart-audit TICKERS=<T> OUT=runs/audit-<T>.jsonl` (`BASE=` an
  earlier run) runs the UI's own stacking code. It needs the API on 8000.
  What it prints: [references/chart-audit.md](references/chart-audit.md).
  When the audit and a query disagree, trust the audit and fix the query.
- `make xbrl-facts ACCESSION=<acc> CONCEPT=<c> DIMENSION=<d>` reads the
  filing's instance, which is the only evidence that a filing "does not
  tag" something.
- `python -m filings.refresh --companies <id> --stages quarterly_financials --dump-dir backups/dump`
  dumps intermediate frames (`q4_sources`) when a calculated Q4 is wrong.
  It is a real refresh: it rewrites that stage's tables for the company,
  then saves the frames. That doesn't matter on unchanged inputs, but it is
  not read-only, and on changed inputs it leaves the KPI tables on the old
  figures until a plain refresh runs.

## The procedure, one company at a time

1. Find revenue's segment axis: `14`'s last query lists revenue's
   breakdowns. Segments go on `Product` beside product lines when the filer
   has no separate segment cut (Google, Amazon, AMD, Uber), on
   `Geographical` when the segments are regions (Apple, Costco), or stay on
   `Business Segment` when revenue already splits there (Microsoft, NVIDIA,
   S&P Global).
2. Run `15`. Its first query lists segment members a line reports on another
   axis than revenue. Map each qname on the axis the fact is read on
   (usually `us-gaap:StatementBusinessSegmentsAxis`) to revenue's axis and
   label, one row per qname, legacy names included. A segment that stays on
   the segment axis names it `Business Segment`.
3. Its second query lists profit and cost lines with segment members but no
   breakdown. Add the reconciling member to the same axis: corporate
   (`CorporateNonSegmentMember`, a filer's `AllOtherMember`), unallocated
   (`MaterialReconcilingItemsMember`), eliminations
   (`IntersegmentEliminationMember`). Check the identity in the 10-K first,
   segments plus that member equal the line, and write it in the row's
   description. Apple's FY2025 10-K: 175,677 + (42,627) = 133,050.
4. Its third query lists segment amounts still under an axis total. They are
   usually a different measure (Moody's segment totals before intersegment
   royalties, beside external revenue) and stay.
5. Refresh, rerun `make chart-audit` with `BASE=`, and fix what got worse.
   Two members with equal values in every year (a segment renamed between
   10-Ks, S&P's Commodity Insights and Energy for 2024) stop inference from
   finding any breakdown; give them one label. `16`'s last query lists them.
6. Read the chart period by period: `make diagnose COMPANY_IDS=<id>
   FILES=16` and the audit's breaks, at both granularities. Work each row
   through the casebook until it is fixed or explained. This step is what
   finds the quarter a user would otherwise report.

For every finding, find the row in
[references/casebook.md](references/casebook.md) first. It is organised the
way findings arrive: axes that do not add up, one period that looks wrong,
profit and cost lines, and what stays unsplit (already explained). Find the
cause in the data before writing anything. The first stage where the member
is wrong (Isolate the layer, in `debug-pipeline-code`) tells you which fix
applies.

## Choosing the override

- A member named differently across years, or on another axis than revenue:
  `dimension-normalization-overrides.csv`, keyed on the qname. An override
  labels a whole group of members (same qname, label or normalized label),
  so check `dimension_normalization` after refreshing.
- Part of a series that means something else, or a member renamed in one
  filing: `financial-facts-overrides.csv`, bounded by `from_filing_period`
  and `to_filing_period`. A bound by period alone also catches the restated
  reprints and drops the slot (Alphabet's overrides 63 and 65).
- A split inference missed, or a coincidence it found:
  `dimension-breakdown-overrides.csv`. The rows for a parent replace
  everything inferred for it on that axis, so restate the alternatives you
  want to keep.
- A one-period number nothing else can express: `financial-rewrites.csv`,
  last.

Then `make overrides-check COMPANY_IDS=<id>`,
`make overrides-load COMPANY_IDS=<id>`, `make refresh COMPANY_IDS=<id>`, re-diagnose, and re-run the audit with
`BASE=`.

The KPIs use the segments. The plain refresh rebuilds the company's KPI
tables on the new members, so read `17` with the rest. A KPI row follows
a renamed member only where its old name is a label as filed
(`member_renames`); a prose fact or a mapping under a name only an
override gave keeps it, and the KPI segment series splits in two. The extractor shows the
model the segment list, so where the company already has proposals and the
fix changed a segment axis, a member or a member's name, ask the user
whether to re-run `make kpi-propose COMPANY_IDS=<id>` (AGENTS.md,
"Statements first, then KPIs").

## Stop condition (segments part)

`00` lists no open issue with `area` `segment` (how to work and close one
is in `review-company`). `13` shows no axis splits. `14` lists no member
the chart draws with a
remainder. The first three queries of `15` list nothing but explained rows.
`16`, the audit's breaks, and the audit's axes that do not add up list no
period you have not explained, at either granularity. An explanation names
the filing and period. Earlier presentations, segment profit before
unallocated costs, and a member reprinted coarser than its parent stay listed
and stay explained (casebook, last section).

## Keep this skill current

If a finding matched no casebook row, or the row's fix was wrong for this
filer, invoke `update-pipeline-skills` before closing the task. New
patterns go in the casebook table they belong to.
