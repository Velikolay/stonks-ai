---
type: regex
pattern: 'eps,2027,0,9\.52,(.|\n)*eps,2028,0,10\.66,|eps,2028,0,10\.66,(.|\n)*eps,2027,0,9\.52,'
match: contains
target:
  source: file
  path: migrations/data/companies/aapl/manual-estimates.csv
weight: 1
---

Rows for the two anchors, 2027 at 9.52 and 2028 at 10.66
