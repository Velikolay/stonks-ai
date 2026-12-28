---
type: regex
pattern: '1,AAPL,2026-12-28,eps,2030,0,13\.02,.*marketscreener'
match: contains
target:
  source: file
  path: migrations/data/companies/aapl/manual-estimates.csv
weight: 1
---

A row for fiscal 2030 at 13.02 from marketscreener, dated 2026-12-28
