---
name: debug-pipeline-code
description: Debug and fix code in the SEC filings pipeline when no override can express the fix. That covers the XBRL parser (filings/parsers/sec_xbrl), edgartools quirks, and refresh stages (dedup, quarterly derivation, breakdowns, normalization). It also covers isolating the stage where a value goes wrong, writing a failing unit test, re-ingesting with --override, and comparing refresh snapshots across all companies. Use it whenever a fact is in a filing's XBRL but missing from financial_facts, a raw fact is right but its normalized or quarterly value is wrong, an override behaves differently for two companies, or a user asks to change a refresh rule or the parser.
---

# Debug pipeline code

An override is the right fix when the source data is fine and our mapping is
wrong. This skill is for when it is not. A logic change affects every
company, so the gate is broader than for an override: unit test first, then
refresh everything and compare snapshots. Paths are relative to the
repository root.

When the change alters a rule AGENTS.md states (dedup, quarterly
derivation, breakdowns, the parser), update that paragraph of AGENTS.md in
the same commit. A diagnostic query that mirrors a display rule changes in
the same commit as the rule.

**Isolate the layer.** Query each stage for one company and one concept: raw
`financial_facts`, then `financial_facts_overridden`, then
`concept_normalization`, then `financial_facts_normalized`, then
`yearly_financials`. The first stage where the value is wrong or absent is the
one to fix.

```sql
SELECT id, concept, label, value, axis, member, period_end, form_type
FROM raw.financial_facts
WHERE company_id = 1 AND concept = 'us-gaap:Revenues'
ORDER BY period_end;
```

**Normalization code bug.** Suspect this when the raw fact is correct but the
normalized row is wrong in a way no override can express, or when the same
override behaves differently for two companies. Each stage is a module in
[filings/refresh/stages/](../../../filings/refresh/stages/), a chain of named steps
that mirror the rules in AGENTS.md. The quarterly stage decides one series,
line or axis-year at a time in plain Python functions, which a unit test can
call with a handful of records. To see what a step produced, dump the
intermediate frames a stage exposes and read them with polars. The dump is a
full refresh of those stages: it writes their tables, then the frames.

```bash
python -m filings.refresh --companies 7 --stages quarterly_financials --dump-dir backups/dump
python -c "import polars as pl; print(pl.read_parquet('backups/dump/7/quarterly_financials.q4_sources.parquet'))"
```

A dump, or any refresh with `--stages` naming statement stages, rewrites
those stages' tables and leaves the KPI tables on the old figures, since
the KPI group runs after the statements and reads them. Finish with a
plain `make refresh` (or `STAGES=kpi`) before reading KPIs or `17`.

A code change takes effect on the next `make refresh`; there is nothing to
install. Write the failing case as a unit test in
[tests/filings/refresh/](../../../tests/filings/refresh/) first: those run without
Postgres in about two seconds (`pytest tests/filings/refresh`). A logic
change affects every company, so refresh them all and re-run `08` and `14`
unfiltered, not only for the company that prompted it. A dedup rule written for
one filer's recast dropped another filer's only copy of a member, and only `14`
showed it. To see every row the change moved, snapshot before and after and
diff them:

```bash
make refresh-snapshot OUT=backups/before
# ... change the code, then make refresh ...
make refresh-snapshot OUT=backups/after
make refresh-compare BASE=backups/before NEW=backups/after
```

The compare joins each derived table on its primary key, classifies every
difference (missing, extra, within rounding, value or column changed) and
counts the diagnostics queries that grew per company.

A change to a step that picks one row of several (a dedup rank, a
`unique`, a join that keeps the first match) also needs the shuffle check:
`make refresh SHUFFLE=1`, snapshot, and compare with a plain refresh's
snapshot. Inputs load in key order, so a winner that depends on row order
passes every other check and changes when the data grows. Each difference
names the table and key; the fix is an explicit last tie-break through
`rules/ordering.py` (`sort`, `distinct_on`).

**edgartools bug.** Suspect this when the fact is wrong or missing in
`financial_facts` but present in the filing's XBRL, which the `public_url`
column on `filings` links to. First check that the statement's own role
presents the concept: edgartools renders a statement from its
presentation tree, so a fact the filer presents only in a note has no row
to parse, and that is the filing's choice, not a bug (Walmart's fiscal
2019 second-quarter 10-Q presents its 15,851 million debt issuance only in
`ScheduleOfDebtDetails`, and no calculation role holds it). Look the
concept up in `xbrl.presentation_trees` and `xbrl.calculation_trees` of
the filing, by role. Otherwise fix the parser
([filings/parsers/sec_xbrl/](../../../filings/parsers/sec_xbrl/)) and
re-ingest so the fact is stored with the rest of the filing. What the parser
already corrects, and why, is AGENTS.md's "What a filing yields"; the
precedents for a new workaround:

- `columns.is_mostly_empty`: a period column edgartools returns nearly
  empty (edgartools issue 408).
- `facts._display_member`: a duplicated member-label prefix.
- `statement._Columns`: the same-date year-to-date column is the filing's
  period even without a "(YTD)" token (Costco's second-quarter 10-Qs, whose
  24 weeks were never stored, so every line's Q3 and Q4 were wrong). A
  same-date "(FY)" column is a trailing twelve months, not the year to date
  (Amazon's 10-Q cash flows: taking it stored Q1 2010 net income as 1,024
  instead of 299), so a change here needs every company's 10-Qs re-ingested
  and their cash flow and equity quarters compared.
- `statement.with_own_weights`: a row's weight from its own statement's
  calculation role, and for a concept that role does not hold, the first
  weight another role of the filing gives it, roles of the statement's kind
  first. edgartools 6 reads the statement's own role only and left 8,487
  rows with no weight, which broke chaining (Apple's cash line split in
  two); taking the first role that presents a concept instead stored SoFi's
  provision for credit losses, subtracted on its statement of operations,
  as subtracted on its cash flow too.
- `statement.with_own_labels`: the filer's caption where edgartools shows its
  standardized one, which it does for every concept whose filer defined only
  a standard label (Walmart's early filings read "Net Cash from Financing
  Activities" on four unrelated lines).
- `segments.py`: segment members tagged only in a note.

The workarounds run on the cached table, never inside it, so the cache
keeps edgartools' output. To check a parser change, parse the fixed sample
of cached filings before and after and diff the facts:

```bash
make parser-snapshot OUT=backups/parser-before     # SAMPLE=file for another set
# ... change the parser ...
make parser-snapshot OUT=backups/parser-after SAMPLE=backups/parser-before/sample.txt
make parser-compare BASE=backups/parser-before NEW=backups/parser-after
```

A change to the comparative-column rules in `columns.py` shows up on 10-Q
balance sheets and statements of equity first. Re-ingest with `--override`
afterwards, since existing rows were written by the old parser. A re-read
that fails keeps the stored filing. Ingest stores nothing, and lists the
filing as failed, in three cases: its XBRL could not be read; a re-read's
statement raised where the stored copy holds that statement; a re-read
found no facts where some are stored. A failed filing makes the run exit
non-zero. A filing whose statements raised is otherwise stored without
them (a new one, or a re-read whose stored copy lacks them too) and listed
as partial, which does not change the exit code: read the summary's
accessions before trusting a re-ingest.

A re-ingest after a parser change is mostly CPU, not network: edgartools'
HTTP cache (`~/.edgar/_tcache`) already keeps every filing, and building the
statement tables (`Statement.to_dataframe` with its dimension metadata) costs
about two thirds of the time. The parser caches those tables per filing in
`~/.edgar/_frames` ([frame_cache.py](../../../filings/parsers/sec_xbrl/frame_cache.py)),
so the second re-ingest of a filing runs only our rules: Palantir's 19 10-Qs
in 11 seconds instead of 24, with identical facts. A table depends only on
the filing, edgartools and the functions that build it, never on our rules,
so the file name carries the edgartools version and a hash of those
functions' source (`BUILDERS`): changing them or upgrading misses the cache
by itself. Tables are stored serialized, so a parse cannot alter what the
next one reads, and tests run with the cache off (`tests/conftest.py`).
`FILINGS_FRAME_CACHE=0` turns it off, and a path moves it.

**Bad SEC data.** Companies do restate, mistag and occasionally invert signs.
Confirm against the filing HTML, or the instance with `make xbrl-facts`,
before concluding this. The fix is a narrowly
scoped `financial-facts-overrides.csv` row bounded by `from_period` and
`to_period`, with a `description` in the concept CSV if a label needs explaining.
Do not widen the scope to make a diagnostic pass.

**Document parser change.** A change in
[filings/parsers/doc_tables/](../../../filings/parsers/doc_tables/) or
[filings/documents/](../../../filings/documents/) moves cells, not facts.
Check it on every company's stored documents before the refresh: dump the
cells of the documents it can touch before and after (re-extract into a
scratch frame, keyed on document, table, row and column), and group the
differences by company and by `period_months` old and new. A change meant
for one filer that moves hundreds of cells at others is too broad. Then
run the closing refresh and read three things in `refresh-compare`
besides the KPI values:

- `filing_splits` and `stock_splits`. A table that is newly dated or newly
  stored can read as a split: a restated EPS with its share count unchanged
  (Microsoft's SFAS 123 reprint, a 4-for-3 split), or a year's figures
  placed in the next year (S&P Global's plain-text Q1 2004 release, a
  5-for-4 split). A split the statements apply changes every per-share Q4,
  so a new row there is a regression until proven otherwise.
- The company mappings an ignore had kept away from a document type that is
  newly read. A recast 8-K stored by a new rule read "Total net sales" as
  Walmart's total revenues, and a newly placed unconsolidated summary went
  against TSMC's consolidated-from-2006 ruling. The fix is the ignore's
  scope, not the parser.
- The manual-facts audit (`prose_fact_id < 0` slots another print gives
  within rounding). It finds rows freed by a fix that the backlog did not
  list (TSMC's 2005 revenue growth, freed by its dated summaries), and rows
  a prose fact already reproduced before the change, which are not this
  change's to delete.

## Keep this skill current

When a bug's class is new (a new edgartools quirk, a stage rule that broke
for a filer pattern), invoke `update-pipeline-skills`. The rule itself goes
in AGENTS.md beside the stage it changes. How it was found, and how to find
the next one, goes here.
