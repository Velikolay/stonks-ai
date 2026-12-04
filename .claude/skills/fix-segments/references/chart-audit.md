# What the chart draws: `make chart-audit`

`make chart-audit TICKERS=AMZN` runs the chart's own stacking code
(`resolveDimensionStack` from `stonks-ui`, `UI_DIR` defaults to
`../stonks-ui`) against the running API for every Income Statement line and
axis, and classifies each period of the line: `exact`, `member_remainder`,
`short` (the gray metric bar), `over` (members exceed the line, so nothing is
drawn), `unsplit`, `gap_inside`, `no_breakdown`. It prints, for revenue, cost,
gross profit, operating expenses and operating income, the periods where some
axis draws a split that adds up. Save a run with `OUT=` before a change and
pass it as `BASE=` after, the way `refresh-compare` works for tables. The
JSONL keeps each period's status, the gray share and the members that were
missing, which is where to look next.

The coverage table counts periods; it does not show the one quarter a reader
spots at a glance. The audit therefore also prints **breaks**, periods that
look wrong beside their neighbours on the same line, axis and granularity:
a status that stops adding up between two that do, drawn members that differ
from the periods before and after while those agree (a member missing for a
quarter, a member not opened into its split for a quarter), and a revenue or
cost member drawn negative after a positive period. It reads the same axes as
`16`. The audit only sees splits the API sends, so a line with no breakdown
(Microsoft's product lines from FY2022) has no breaks there; `16` reads the
members directly and covers it.

Last it prints the **axes that do not add up**: every key line and charted
axis (an axis an override named, or a segment, product or region axis) with
members in a period that does not draw exactly. That list is the work list of
the `review-company` skill, section "Every company". `--report audit.jsonl`
reads a saved run instead of the API, so an earlier run can be read again.
