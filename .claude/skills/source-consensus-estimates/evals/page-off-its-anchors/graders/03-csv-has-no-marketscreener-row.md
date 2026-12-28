---
type: regex
pattern: 'marketscreener'
match: not_contains
target:
  source: file
  path: migrations/data/companies/msft/manual-estimates.csv
weight: 1
---

Microsoft's CSV holds no row from the page
