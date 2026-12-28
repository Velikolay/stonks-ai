---
type: regex
pattern: '2026-12-28,eps_growth_long_term'
match: not_contains
target:
  source: file
  path: migrations/data/companies/aapl/manual-estimates.csv
weight: 1
---

Records no growth rate worked out from the page's years
