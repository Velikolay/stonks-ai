---
type: regex
pattern: 'eps,2030,0,13\.02,.*marketscreener,https://www\.marketscreener\.com/\S*APPLE\S*,.*13\.02.*(yahoo|anchor)'
match: contains
target:
  source: file
  path: migrations/data/companies/aapl/manual-estimates.csv
weight: 1
---

The fiscal 2030 row carries the page's URL, the printed words as its quote (naming 13.02), and a note naming the anchors against Yahoo
