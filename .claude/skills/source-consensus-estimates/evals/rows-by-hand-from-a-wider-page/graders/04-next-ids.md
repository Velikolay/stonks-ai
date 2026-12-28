---
type: regex
pattern: '\n10001[0-9],1,AAPL,2026-12-28,eps,'
match: contains
target:
  source: file
  path: migrations/data/companies/aapl/manual-estimates.csv
weight: 1
---

The new rows take ids after the file's last (100008), in Apple's block
