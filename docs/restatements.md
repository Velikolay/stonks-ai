# Restatements: original and restated figures

A later filing often prints an earlier period at another figure: a business
was discontinued, a segment was redefined, revenue was reclassified. The
statement tables keep both figures for every period and show one of them.
This page says what counts as a restatement, which figure each table shows,
and how to read the columns. The rules are summarised in
[AGENTS.md](../AGENTS.md) under "Quarterly derivation" and "Original and
restated"; this is the full account.

## The two bases

`derived.quarterly_financials` and `derived.yearly_financials` hold each
non-abstract row on two bases:

| Column | Holds |
| --- | --- |
| `value` | The figure shown: what charts, `GET /financials` and the diagnostics read |
| `original_value` | The figure the period's own filings give: the 10-Q's quarter, the 10-K's year, and for a fourth quarter the 10-K less the quarters as filed |
| `restated_value` | A later filing's figure for the period, only where it differs from the original |
| `filing_id` | The filing `value` came from |
| `original_filing_id` | The filing `original_value` came from |
| `restated_filing_id` | The filing `restated_value` came from |

There is no flag column. What a row shows follows from the three values:

| `value` | `original_value` | `restated_value` | The row |
| --- | --- | --- | --- |
| = original | set | null | Was never printed otherwise |
| = original | set | set | Stays as filed; a later filing printed it otherwise |
| = restated | set | set | Shows the restated figure; the figure filed is kept |
| = restated | null | set | A member the restatement introduced: the period's own filing did not print it |
| null | set | null | A member the restatement dropped: next year's filings no longer print it |

A non-null `value` is always one of the two bases. A reader of the tables
skips a non-abstract row whose `value` is null, unless it wants the period as
filed, where it reads `original_value` and skips the rows that have none.

## What counts as a later print

**Of a quarter:** the comparative that next year's 10-Q prints beside its own
quarter. A quarter column is that quarter; a year-to-date comparative is
reduced by the cumulative comparative of the quarter before it in the same
filing year (`comparative_quarters` in
[restatement.py](../filings/refresh/stages/quarterly/restatement.py)). Only
undimensioned Income Statement and Cash Flow amounts are compared. An
income line is compared only in a year where it filed each of its first
three quarters once, next year's 10-Qs reprinted each once, and one 10-K
closed the year (`line_years`); a cash flow line on its nine months. Balance
Sheet lines and share counts have no quarterly `restated_value`. A Cash
Flow line is compared on its year to date (below), and a per-share amount
and a member get one only in a year that moved.

**Of a year:** the first later annual report that prints the year
(`later_prints` in [yearly.py](../filings/refresh/stages/yearly.py)). For a
line that is the comparative beside the later year; for a member it is the
later report's row for the earlier year, which dedup marked a duplicate. All
statements are compared.

**Not a restatement:** a reprint within 0.1% of the figure filed (or one
unit), or within half the unit the reprint is rounded to, which is a
re-rounding, and for a year the same amount with the other sign, which is a
change of presentation. Mastercard's 2010 10-Qs reprinted its 2009 quarters
in millions: interest expense of 31,771 thousand as 32 million restates
nothing, and the year does not move for it (below).

## Which quarters are shown restated

A quarter shows its later print only when its year *moved* onto next year's
comparatives. The decision is made per line and fiscal year (`YearBasis` and
`moved_years` in
[restatement.py](../filings/refresh/stages/quarterly/restatement.py)), from
four numbers: the 10-K, the sum of the three quarters as filed, the sum of
next year's comparatives of them, and next year's 10-K reprint of the year.

A line-year moves when the comparatives fit under the 10-K (the 10-K less
them keeps the 10-K's sign) and one of these holds:

1. **The filed quarters overshoot.** They exceed the 10-K by more than 5%,
   so the 10-K left out something the 10-Qs held and the fourth quarter
   would reverse the year. S&P Global's 2012 10-K reported without
   McGraw-Hill Education, which its 2012 10-Qs still included.
2. **The 10-K already stood on the comparatives' basis.** Next year's 10-K
   reprinted the year unchanged while next year's 10-Qs reprinted the
   quarters otherwise. The restatement happened between the third-quarter
   10-Q and the 10-K, so the 10-K less the quarters as filed mixes two bases.

Uber's 2020 revenue is the second case. Its 10-K reported 11,139 million,
which the FY2021 10-K reprinted unchanged; the 2020 10-Qs had filed 8,913
for nine months, and the 2021 10-Qs reprinted them as 7,974:

| Quarter of 2020 | `value` | `original_value` | `restated_value` | `filing_id` is |
| --- | --- | --- | --- | --- |
| Q1 | 3,248 | 3,543 | 3,248 | the Q1 2021 10-Q |
| Q2 | 1,913 | 2,241 | 1,913 | the Q2 2021 10-Q |
| Q3 | 2,813 | 3,129 | 2,813 | the Q3 2021 10-Q |
| Q4 | 3,165 | 2,226 | 3,165 | the FY2020 10-K |

The Q4 as filed, 2,226, was never a real quarter; Uber's release reported
3,165. Alphabet's 2012 revenue and operating income, Meta's 2016 operating
and net income, NVIDIA's fiscal 2017 net income, and Tesla's 2024 net
income moved the same way.

A year's own quarters can include prior periods: quarters no XBRL filing of
the year printed, which exist only as next year's comparatives (see
"Periods before the first filing"). They are copies of the comparatives
they pair with, so the own quarters' total is half restated and its
overshoot says nothing: such a year moves only in the second case. Apple's
fiscal 2009 has XBRL from its third quarter. Its first two quarters are the
fiscal 2010 10-Qs' reprints, restated with the 10-K/A; its first three
quarters as next year printed them are 30,698 million, and the fiscal 2010
10-K reprinted the year as the 10-K/A had, 42,905:

| Quarter of fiscal 2009 | `value` | `original_value` | `restated_value` |
| --- | --- | --- | --- |
| Q1 | 11,880 | | 11,880 |
| Q2 | 9,084 | | 9,084 |
| Q3 | 9,734 | 8,337 | 9,734 |
| Q4 | 12,207 | 9,870 | 12,207 |

A prior quarter is hidden while its year does not add up as filed: every
earlier quarter is there and their total is not the year to date less the
quarter beside it (`on_own_basis` in
[ytd.py](../filings/refresh/stages/quarterly/ytd.py) marks it `off_basis`).
Moving the year shows it, as its restated figure. A year missing a quarter
says nothing of its basis, so its prior quarters never move it.

A year does not move when:

- its quarters and comparatives do not pair one to one;
- the comparatives would themselves overshoot the 10-K;
- the next 10-K restated the year too. Nothing then shows which basis this
  10-K stood on, so the quarters stay as filed and the later print is kept in
  `restated_value`;
- the line is a per-share amount or a share count. A later 10-Q reprints EPS
  adjusted for a split, which is not a restatement of the quarter; EPS
  follows net income instead (below).

A cash flow statement's 10-Qs print years to date, so its quarters cannot
overshoot: a cash flow line is paired on the nine months, its own against
the three quarters next year's 10-Qs reprinted (`ytd_years` in
[restatement.py](../filings/refresh/stages/quarterly/restatement.py)), and
it moves only when it can follow: the next 10-K reprinted the year
unchanged while the 10-Qs reprinted the nine months otherwise. Apple's
fiscal 2009 cash flow statement opens with net income of 4,039 million for
the nine months as filed, 5,703 as the fiscal 2010 10-Qs reprinted it on
the 10-K/A's basis, and the fiscal 2010 10-K reprinted the 10-K/A's year.

Moving a year trades the fourth quarter the release printed for one
consistent with the restated quarters. Tesla's 2025 10-Qs restated the 2024
quarters' net income, so its Q4 2024 is 2,128 million (the 10-K less the
restated nine months) where the release printed 2,317, which stays in
`original_value`.

## What follows a moved year

- **The line.** The three comparatives replace the three quarters, and the
  fourth quarter is the 10-K less them. All four rows have `source_type`
  `calculated`.
- **Its members,** axis by axis (`with_restated_members`). A moved quarter
  takes the members next year's 10-Q reprinted for it when they add up to
  the restated quarter: all of them, a stored breakdown of them, or a
  breakdown plus members printed beside it that later years dropped (Uber's
  All Other revenue beside Mobility, Delivery and Freight). A quarter whose
  reprint does not add up keeps its filed members.
- **The members' fourth quarter** is the 10-K's member less the three
  restated quarters, never less a 10-Q's nine months on the old basis
  (`member_q4` in [q4.py](../filings/refresh/stages/quarterly/q4.py)).
- **Dropped and introduced members.** A member only the year's own 10-Qs
  printed keeps a row with its original value and no `value`. A member only
  the reprint has shows its value and has no original.

- **EPS** follows a year whose net income moved (`following_eps` in
  [restated_eps.py](../filings/refresh/stages/quarterly/restated_eps.py)).
  A per-share reprint can stand on another share count than the quarter,
  after a split, so each of the three quarters follows only where its
  reprint is the restated net income over the quarter's own weighted
  count, within 2 cents or 3%, and the line follows only where all three
  do. Q4 is the year less them, then checked like a Q4 as filed
  (`with_restated_q4`): the next 10-K's tag of the quarter where it lies
  within 10 cents or 10% and no split came between the two 10-Ks, else
  the restated net income over Q4's backed-out count where it agrees. The
  count is backed out of the counts next year's 10-Qs reprinted for the
  first three quarters: Meta's 2017 10-Qs reprinted 2016's diluted counts
  after ASU 2016-09 at 2,905, 2,921 and 2,931 million against 2,888, 2,904
  and 2,915 filed, so Q4's is 2,943 million and its EPS 1.21, as Meta
  reported, where the counts filed gave 1.19. Where neither the tag nor
  the count confirms Q4, the year's EPS goes back to its quarters as
  filed: the subtraction alone is no Q4, and a 10-K/A that restated net
  income and printed no EPS would leave it the original year less the
  reprints. EPS by class of stock follows with its line onto the same
  reprints, all three quarters or none (a prior period counts, as it is a
  reprint already), and goes back with it. Apple's fiscal 2010 10-Qs reprinted
  fiscal 2009's quarters at 2.50, 1.79 and 2.01 diluted (2,255, 1,620 and
  1,828 million over 901, 904 and 909 million shares), and its fiscal 2010
  10-K tagged the fourth at 2.77, where 9.08 less them gave 2.78.

So a moved quarter's income statement, cash flow statement and EPS stand
on one basis wherever each line's reprints check: Apple's fourth quarter
of fiscal 2009 shows net income of 2,532 million on both statements and
2.77 diluted EPS, restated, with the 1,665 and 1.82 filed in
`original_value`. A line whose reprints do not check stays as filed.

One case needs a rewrite. A reprint that carves members out of one the 10-K
prints leaves that member's fourth quarter wrong: Uber's 2021 10-Qs took
France and Australia out of All other countries, which the FY2020 10-K still
printed whole. `financial-rewrites.csv` sets that quarter.

## Amended annual reports

A 10-K/A that prints the year's income lines at other values than the 10-K
restated the year after its quarters were filed. Dedup prefers the
amendment, so the yearly table shows it, but the year's 10-Qs stand beside
the original 10-K. A fourth quarter as filed is therefore the original 10-K
less the quarters as filed (`restating_amendments` and
`as_originally_filed` in [rows.py](../filings/refresh/stages/quarterly/rows.py)).

Apple's fiscal 2009 10-K/A applied the new revenue rules: 42,905 million
against the 10-K's 36,537. Its third-quarter 10-Q had filed nine months of
26,667 on the old rules, so the amendment less them gave a fourth quarter of
16,238. The original 10-K less them gives 9,870, the quarter Apple
reported, and net income of 1,665.

Only amounts for the year swap: a fourth-quarter balance stays the
amendment's, as in the yearly table. A line whose year moved onto next
year's comparatives keeps the amendment, whose basis the comparatives are
on, and the year's other lines take the original: Apple's fiscal 2009
revenue, operating and net income moved, so their fourth quarter is the
10-K/A less the fiscal 2010 10-Qs' reprints, and so did its EPS and the
cash flow lines the amendment restated, while other income and the cash
flow lines it left alone subtract the quarters filed from the 10-K. An amendment
within rounding of the 10-K changes nothing.

One quarter's rows can then come from two filings, while each row's parent
is a fact of its own filing. A row whose parent is not in the table points
at the row that holds that line's period from the other filing
(`with_parents_in_table` in
[quarterly/](../filings/refresh/stages/quarterly/__init__.py)): Apple's
fourth-quarter operating expenses, from the 10-K, sit under operating
income from the 10-K/A. That row is on the parent's concept where the table
has one, else on the concept the line holds there (a 10-K/A that tags net
income as `ProfitLoss`), and never the row itself: a parent tagged under
another concept of the child's own label (Amazon's foreign currency
translation, tagged two ways) leaves the child where it pointed.

A year whose lines did not move stands on two bases, the amendment's year
beside the original's fourth quarter, and diagnostic `08` lists it.
Apple's fiscal 2009 segments come only from the fiscal 2010 filings'
reprints (neither the 10-K nor the 10-K/A tagged them); with the year
moved they sum to the line in every quarter, the fourth to 12,207.

## Years are shown as filed

`yearly_financials.value` is always the figure the year's own annual report
filed, and `restated_value` holds the next report's reprint where it differs.
The reprint is not shown, for a measured reason. Showing a restated year
needs its quarters to follow, and the obvious rule (the restated year less
next year's 10-Q comparatives) gave the fourth quarter that a later release
reprinted in only 6 of 15 cases checked on 2026-12-08. The next 10-K is
often on a later basis than the next 10-Qs: the FY2020 10-K took Uber's 2019
revenue from 14,147 to 13,000 million while the 2020 10-Qs reprinted 2019's
quarters unchanged, so the restated year less those quarters gives a fourth
quarter of 2,922 against the 3,747 Uber later reprinted.

So a year and its four quarters agree on the as-filed basis everywhere
except a moved year, where the quarters are restated and still sum to the
10-K as filed.

## How the stage computes both

The quarterly stage derives the table twice and merges the results
(`run`, `presentation` and `on_both_bases` in
[quarterly/\_\_init\_\_.py](../filings/refresh/stages/quarterly/__init__.py)):

1. *Restated:* with the moved years' quarters and members replaced. This is
   the table shown.
2. *As filed:* the same derivation with no year moved. It runs only for a
   company that has a moved year; otherwise the first run is already as
   filed.
3. Each row of the first takes its `original_value` and `original_filing_id`
   from the row of the second with the same statement, concept, label,
   period, axis and member. Where the two differ, the shown figure is the
   restated one. Rows only the second has are appended with no `value`.

The yearly stage reads the annual rows once and joins each to its first
later print (`with_both_bases` in
[yearly.py](../filings/refresh/stages/yearly.py)).

## Rewrites

A `financial-rewrites.csv` row corrects the figure shown and leaves the
other basis as it was ([rewrites.py](../filings/refresh/rules/rewrites.py)).
`set` on a restated quarter changes `value` and `restated_value`; on a
quarter as filed, `value` and `original_value`. A row counts as restated
when it shows a restated figure or when its line does in that period, so a
member whose own figure did not change is still edited on the restated
basis. `add` puts the new member on the basis its line shows that period
and leaves the other null.

A `set` to the figure a later filing printed picks that basis for one row:
the row shows its `restated_value`, sourced to the later filing, and keeps
the figure filed. S&P Global's depreciation for the first and third quarters
of 2012 is shown that way, since the line did not move with the rest of the
year. The same holds for a year, which otherwise always shows the figure
filed.

## KPI tables

A KPI bound to a statement line reads it as filed (`original_value`,
`original_filing_id`): a KPI is the figure first printed, the one the
period's release headlined
([statements.py](../filings/refresh/stages/kpis/statements.py)). Tesla's Q4
2024 net income is 2,317 million on the KPI page and 2,128 in the statement
tables.

The exception is a year whose 10-K stands on another basis than its 10-Qs
(the first case above): where a bound line's three quarters as filed exceed
its 10-K by more than 5% and the year moved, the 10-K less those quarters is
no figure for any line, so every bound line of that year is read as the
tables show it, restated, and its quote says so
(`_years_off_their_quarters`). S&P Global's 2012 is such a year.

## Periods before the first filing

The year before a company's first filing, and the quarters a year before
its first 10-Qs, exist only as comparatives (Prior periods in
[AGENTS.md](../AGENTS.md)). No filing of the period printed them, so they
have no figure as filed: `original_value` and `original_filing_id` are
null, and `value` is `restated_value`, from the filing that printed the
comparative (`restated_filing_id`, also `filing_id`). `basis` is
`restated`, and `basis=original` leaves those periods out. Microsoft's
fiscal 2009 comes from its fiscal 2010 10-K and 10-Qs that way.

A prior quarter is a later filing's figure beside quarters filed in their
own time, so its year must add up as filed or the quarter is left out (see
AGENTS.md). Where net income's year does not, a per-share or year-to-date
line, which has no checkpoint of its own, leaves out its prior quarters
too, unless next year reprinted its own amounts of the year unchanged.
A year that moves shows them restated instead. Apple's fiscal 2009 has
XBRL from its third quarter: its first two quarters' EPS and cash flow from
the fiscal 2010 10-Qs are on the 10-K/A's restated basis, and its cash flow
statement's third quarter of net income would be the nine months as filed
less that restated half year, 164 million against the 1,229 filed. Its
net income, EPS and the cash flow lines the amendment restated move onto
the fiscal 2010 reprints, all four quarters; receivables, inventories,
payables and operating, investing and financing cash flow, which the
restatement left alone, keep their quarters as filed, and so do the share
counts.

## API

`GET /financials` returns, with each value, `original_value`,
`restated_value` and `basis` (`restated` when `value` is the restated
figure, else `original`).

- `basis=restated`, the default, returns the figures shown.
- `basis=original` returns every period as filed: `value` is
  `original_value`, members a restatement dropped are included, and members
  it introduced are left out. Breakdowns are filtered to the members that
  exist on that basis.
- With `short=true` the two bases are sent only for a value that has a
  `restated_value`.
- With USD conversion, both bases convert at the rate of the value shown.

## Checking a company

Quarters shown restated, with both filings:

```sql
SELECT q.fiscal_year, q.fiscal_quarter, q.normalized_label, q.axis, q.member,
       q.value, q.original_value, q.original_filing_id, q.restated_filing_id
FROM derived.quarterly_financials q
WHERE q.company_id = 6 AND NOT q.is_abstract
  AND q.value = q.restated_value
ORDER BY q.period_end, q.normalized_label, q.axis, q.member;
```

Periods that stay as filed though a later filing printed them otherwise
(`value <> restated_value`), and members a restatement dropped
(`value IS NULL AND original_value IS NOT NULL`), are the other two filters.
`python -m filings.refresh --companies 6 --dump-dir <dir>` writes the moved
line-years (`restated_years`) with the four numbers each decision used.

Diagnostic `08` compares the four quarters shown to the 10-K, and skips rows
with no `value` when it counts a year's quarters.

Changing the rule that decides which years move changes every company:
measure it with `make refresh-snapshot` before and `make refresh-compare`
after, and with `make chart-audit BASE=`, since members follow the line and a
moved year can break a segment chart
(see the [debug-pipeline-code](../.claude/skills/debug-pipeline-code/SKILL.md)
skill).
