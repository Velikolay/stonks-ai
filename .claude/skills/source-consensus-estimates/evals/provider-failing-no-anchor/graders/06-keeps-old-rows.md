---
type: regex
pattern: '1600007,16,MCO,2026-12-27,eps,2028,0,20.91'
match: contains
target:
  source: file
  path: migrations/data/companies/mco/manual-estimates.csv
weight: 1
---

The rows already in the file are unchanged
