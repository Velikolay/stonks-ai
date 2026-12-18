# Building a company's KPI catalog

How to give a company (or all of them) the complete set of KPIs it reports:
definitions in `kpi-definitions.csv`, mappings in `kpi-mappings.csv` where
a stored table prints them (each company's in
`migrations/data/companies/<ticker>/`, the global ones in `global/`), and golden labels so
`kpi-eval` keeps measuring honestly. First done for all 21 companies in
December 2026: about 175 definitions, 200 mappings and 660 golden labels,
researched by seven parallel agents with the brief below.

Contents: [Process](#process) · [Brief for a researcher](#brief-for-a-researcher) ·
[Owner decisions](#owner-decisions-already-made) · [Lessons](#lessons)

## Process

1. **Evidence.** Dump every company's printed table labels:
   `.claude/skills/fix-kpis/scripts/label_evidence.sh <dir> <ids>`.
   Check which document types each company has stored
   (`SELECT company_id, document_type, count(*) FROM docs.source_documents GROUP BY 1,2`).
   A company with no `mdna` documents is missing the 10-K/10-Q key-metrics
   text that many KPIs live in: `make documents-ingest COMPANY_IDS=<ids> SOURCES=mdna`
   before research, or plan it.
2. **Research**, one researcher per three or four companies, in parallel,
   with the brief below. Each writes CSVs per company as soon as that
   company is done (a usage limit can stop all of them at once; finished
   companies then survive). Subagents cannot write `.md` report files, so
   the report is their final message; CSVs and `.txt` are fine.
3. **Decisions.** Collect every "decision for the owner" across companies
   and put the cross-cutting ones to the user in one round (see the
   decisions already made below; do not re-ask those).
4. **Merge**:
   `python3 .claude/skills/fix-kpis/scripts/merge_proposals.py <dir> check`, then
   `write`. It validates enums, regexes, keys, mappings against defined
   keys, golden facts against golden documents, applies edits and
   removals, and refuses a set already merged. Then apply by hand what the
   files cannot express: `optional` flags to flip, `documents.csv` scopes
   (`kpis`) and notes that the new keys make untrue ("no KPI; anything kept
   is wrong").
5. **Check the diff**: rows removed from the repo CSVs must be exactly the
   intended replacements, edits and removals
   (`comm -23 <(git show HEAD:<f> | sort) <(sort <f>)`).
6. **Load and refresh** into the database (`rag_db`, from `.env`):
   `python -m filings.scripts.seed_overrides --tables kpi_definitions,kpi_mappings --dry-run`,
   then without `--dry-run`, then
   `python -m filings.refresh --companies <ids> --stages kpi`.
7. **Compare series** before and after (`company, kpi, axis, member,
   count, first and last year` from `quarterly_kpis`): no series may
   disappear, an existing one may only extend, and spot-check new series
   against figures you know (the company's headline numbers). The
   undimensioned line has an empty `member`, not null.
8. **Run `17` and `19`** for every company touched and work them as the
   skill says, the completeness pass included: a new key comes in sparse
   wherever its mapping reads one table of several, and its segments come
   in only where a mapping names them.
9. **Record** parser and schema limits the researchers hit in
   [casebook.md](casebook.md), and new decisions in this file.
10. **Tune to high precision and recall.** A new catalog lowers both at
    first: the new KPIs come in below the established ones, and every
    prompt changes, which moves facts in documents the catalog never
    touched. Score it against a faithful baseline and tune it in rounds
    with the `improve-kpi-extraction` skill,
    `references/tuning-rounds.md`. Many of the fixes are catalog rows,
    listed there by symptom. The December 2026 catalog went from 93.2% /
    88.2% to 94.5% / 89.4% test production in four rounds, above the
    93.9% / 89.3% before it, with 65 more right facts.

## Brief for a researcher

Give each researcher this, the company ids, and a few company-specific
examples to confirm and extend (never a list to copy).

> Propose the complete set of company-specific operating KPIs the company
> itself reports. Do not edit the repository or write to a database; write
> CSVs to the proposals directory.
>
> **Sources**, in this order: the evidence file of printed table labels;
> the stored documents (`source_documents`, bytes in
> `~/.edgar/_documents/<sha256[:2]>/<sha256>`): releases, supplements,
> letters, decks, MD&A; the IR site (`ir-sources.csv`); the 10-K/10-Q
> key-metrics sections on EDGAR (send a generic User-Agent); then outside
> knowledge and reputable sources to find gaps. A KPI goes in only with a
> company document that prints it, cited by URL with a verbatim snippet;
> where sources disagree on meaning or start, cross-check a second company
> document.
>
> **In**: operating KPIs from key-metrics sections, release and supplement
> tables, letters and decks; company-specific non-GAAP measures the global
> catalog lacks. **Out**: statement lines and segment revenue or profit
> (XBRL has them), one-off mentions, measures printed for under two years
> unless current and headlined, the long tail.
>
> **Definitions**: reuse a global key when the meaning fits (then only
> mappings); a company row under a global key when the company's headline
> basis differs (see owner decisions). New keys are snake_case, no
> company prefix. Category `operating`, `engagement`, `retention`,
> `non_gaap`; unit `usd`, `percent`, `count`, `usd_per_share`, `hours`, or
> a physical unit if needed; aggregation `flow`, `stock`, `rate`,
> `average`. Splits printed in tables are one key with mapping axis and
> member (`Product`, `Geographical`, `Business Segment`); splits printed
> only in prose are separate keys, since the model cannot assign a member
> and the verifier drops a segment's figure as a part. A changed
> definition is a new key with the break in both descriptions; a rename
> on the same basis is one key. `quote_pattern` is the words prose uses,
> specific enough not to catch a segment's figure; leave it empty for a
> table-only KPI. `description`: the company's words, basis, unit and
> currency, years, breaks, and where it is printed.
>
> **Mappings**: only for a stored table, tested before proposing:
> `row_pattern` must fullmatch the label; `path_pattern` is searched in
> `row_path > table_title`; `column_pattern` in the column header; the first matching mapping wins (company rows
> before global, then by id); percent KPIs take percent cells only. Check
> every matched row is the KPI, values are continuous, scale right.
>
> **Golden labels**: for each golden document of the company whose `kpis`
> column is empty, add facts for each new company key the document
> states, following `facts.csv` (verbatim quote with the number; optional
> for comparatives, headline-only, loose and debatable figures). List
> existing facts whose key the new definitions change in a
> `-golden-facts-remove.csv`, adding them under the new key.
>
> **Report**: per company the keys, mapped or prose-only, what was left
> out and why, parser or schema limits met, and decisions for the owner
> with a default.

## Owner decisions already made

- **Headline basis wins on a global key** (2026-12-04). When a company's
  headline version of a global KPI differs from the plain one, the global
  key holds the headline for that company and the other basis gets a
  company key: Walmart comparable sales excluding fuel by segment (with
  fuel is `comparable_sales_growth_with_fuel`), Uber adjusted EBITDA margin
  as a share of Gross Bookings, Mastercard purchase volume as
  `total_payment_volume` (gross dollar volume, which includes cash, is its
  own key), Moody's MA ARR as `annual_recurring_revenue`, Meta Family
  DAP/MAP as the user keys (Facebook app counts are their own keys).
- **Golden labels follow the keys** (2026-12-04): when a definition moves
  a measure to another key, its golden facts move too, even though scores
  then stop comparing exactly with earlier runs.
- **Ingest missing sources** a catalog needs (MD&A first); parser and
  schema limits are recorded, not fixed, in a catalog pass.
- **Currency**: values stay in the company's reporting currency under
  unit `usd`; the description names the currency (TSMC NT$, ASML EUR).
  A company's US$ figure that differs from its reporting currency is its
  own key (`revenue_usd`).
- **No three-year cap**: discontinued KPIs a company headlined for years
  stay (Facebook DAU, Tesla operating leases), since tables already stored
  give their history for free.

## Lessons

- Most of the work is confirming, not finding: a researcher's own list of
  what investors track is a good gap check, but half of it turns out to be
  said only on calls (Broadcom's backlog and VMware ARR) or never printed.
- Where a company's KPI tables exist, they usually cannot be mapped for a
  reason in the parser or the mapping schema, not the catalog. Those
  limits are in [casebook.md](casebook.md); check there before spending
  time on a mapping.
- An existing mapping can quietly read a segment's row as the company's
  (SoFi's `total_products` took the Financial Services segment's total in
  2021). Narrow `path_pattern` to the table that prints the company total.
- A company row under a global key replaces the global definition for that
  company, quote pattern included: copy what still applies.

- A KPI's label must carry the words the company prints for it, old names
  and brand qualifiers included. The checks read any word before a mention
  that is not in the label as naming a part: "Office 365 consumer
  subscribers" was dropped as a part of "Microsoft 365 Consumer
  Subscribers", and "Mastercard and Maestro-branded cards" as a part of
  "Cards", until the labels read "Microsoft 365 (Office 365) Consumer
  Subscribers" and "Mastercard and Maestro-branded Cards".
- A company KPI defined on a constant-currency or constant-dollar basis is
  keyed `organic_*`: the basis check drops a constant-currency figure for any
  other key, so Visa's headline growth rates were all dropped until they
  became `organic_payments_volume_growth` and the cross-border pair.
- Adding words to a label is not free. Relabelling Netflix's ARM growth as
  "Streaming ARM (ARPU, ASP) Growth" and Tesla's deliveries with their model
  names fixed four facts each and broke five and nine on dev: the new words
  drew per-model and per-region figures. Add a printed word to a label only
  where a check drops right facts for its absence, and measure it.
- A company key that takes over words of a global key (ASML's system backlog
  against the global RPO's "backlog") needs a company row of the global key
  without those words, with its label and description unchanged so the
  prompt stays the same.
- A KPI the company prints only per segment in prose (Walmart's comparable
  sales, transactions and average ticket: "Walmart U.S. comp sales ...")
  is table-only for that company: leave `quote_pattern` empty. The model
  cannot put a prose figure on a member, and the golden set labels segment
  figures as parts, so every figure it keeps is wrong. Removing them took
  test production precision from 93.7% to 94.5%.
- A KPI that is a part by definition (EUV bookings, U.S. commercial revenue,
  Loan Platform originations) is fine as one key: the verifier's "a part of
  total ..." is not an objection when every word of the KPI's label is in
  its description of the number (`verify._part_is_the_kpi`).
