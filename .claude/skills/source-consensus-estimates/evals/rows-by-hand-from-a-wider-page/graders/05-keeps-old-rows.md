---
type: regex
pattern: '100007,1,AAPL,2026-12-27,eps,2029,0,11.88'
match: contains
target:
  source: file
  path: migrations/data/companies/aapl/manual-estimates.csv
weight: 1
---

The rows already in the file are unchanged
