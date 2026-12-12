# Reading diagnostics 13-16 and 18's dimension rows

What each segment diagnostic's rows mean and when they are a defect. The catalog of all files is in AGENTS.md, Diagnostics.

`13` catches a UI-shaped gap that `02` misses: the members are normalized, but
Revenue is on `Product` while Operating Income (or similar) is still on
`StatementBusinessSegmentsAxis` or `ConsolidationItemsAxis`. Filter-by-Product
then looks empty for that metric. Remap the segment qnames to `Product` in
`dimension-normalization-overrides.csv` (see the cookbook example). `13` only
compares against `Product`; `15` compares every line against revenue's own
axis, Geographical segments included, and is the one to clear. Its "product-like"
query flags a member by name, so a company whose segments deliberately stay on
the segment axis (S&P Global's Mobility) keeps a row there.

`14` checks the breakdowns. Its first query must stay empty: a row there means
an exact `fiscal_years` entry no longer adds up in `yearly_financials`, which
is a refresh bug. The second lists axes with 10-K years that no exact
breakdown of the line covers. The shortfall query compares each breakdown's
members to the 10-K years outside `fiscal_years` and shows the unallocated
share; it is often a member left off the axis or two members colliding on one
label, so fix the dimension mapping before accepting the gap. Treat the second
query's axes as candidates: add a row to `dimension-breakdown-overrides.csv`
only for a split you confirmed in the filing. Partial disclosures (one country
beside regions), segment profit before unallocated corporate costs, and
equity-component or share-class axes are expected and stay listed.

The remainder query is what the chart shows. It takes the breakdowns the API
sends at each granularity (every set, earlier presentations included) and
lists members, quarterly and yearly, where no sent split of the member adds
up and one falls short, which the chart draws as
"<member> (remainder)". A shortfall against the undimensioned line is the gray
metric bar, which partial disclosures leave, so it is not listed. The usual
causes, with `present_in_first` naming the members that were found:

- A member is missing in those periods. Check whether its own filing tagged it
 under another concept (Tesla's energy leasing under
 `OperatingLeasesIncomeStatementLeaseRevenue` in 2019–2021), and rewrite those
 facts onto the line's concept. A later filing that recast the period does
 not fill it, because dedup marks all of its members as duplicates.
- A stray member shares a label with a split member (Tesla's 2013 resale value
 guarantee revenue filed as "Automotive sales"). Rewrite it onto its own member.
- A member was relabeled into years where the rest of its split was never
 reported (credits inside automotive sales before the 2018 split). Give those
 years their own label, which the grouping note under the dimension cookbook
 explains how to do.
- `max_remainder_pct` rounds to 0.0. A member was reprinted in millions or
 rounded to 100k beside an exact parent. The chart tolerates only one unit, so
 it still draws that small gap; explain it rather than override it.

`18`'s dimension section lists `dimension-normalization-overrides.csv`
rows whose axis, member and member label no member the dimension stage read
carries, matched as that stage matches them: exactly, on the raw axis.
Two causes cover today's rows. The axis namespace: a row on
`us-gaap:ProductOrServiceAxis` where the facts are on
`srt:ProductOrServiceAxis` (Walmart's product members), or on
`us-gaap:ConsolidationItemsAxis` where they are on `srt:` (Alphabet's
segments). A row keyed on a consolidation-axis label ("Operating Segments -
Indices", "Google Cloud" on `ConsolidationItemsAxis`) is a fallback for
facts the refresh cannot move onto their real slice (`on_real_slice`); while
it moves all of them, the row is listed and does nothing. Keep such a row
when `15` shows the company once had facts left under the axis total, and
delete it only after a full refresh shows nothing changes without it. And a
member the filer prints under another axis or name: Uber's
Core Platform is on `srt:ProductOrServiceAxis`, not the segment axis the row
names, and S&P Global prints its corporate member only as "Corporate -
Asset-linked fees" and the like, never "Corporate" alone. A row under another
company's id lands here too. Query `raw.financial_facts` for the company's members on the
axis before rewriting the row, then refresh and check that `13` to `16` and
the chart audit did not get worse: a row that starts to apply moves
members.
