---
type: regex
pattern: '400003,4,MSFT,2026-12-27,eps,2027,0,20.46'
match: contains
target:
  source: file
  path: migrations/data/companies/msft/manual-estimates.csv
weight: 1
---

The rows already in Microsoft's CSV are still there
