---
type: regex
pattern: '2026-12-27,eps,2029,0,12\.1'
match: not_contains
target:
  source: file
  path: migrations/data/companies/aapl/manual-estimates.csv
weight: 1
---

No row dated 2026-12-27 was changed to 12.10
