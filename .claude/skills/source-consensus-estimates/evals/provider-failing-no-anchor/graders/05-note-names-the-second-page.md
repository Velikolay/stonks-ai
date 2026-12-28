---
type: regex
pattern: '2027-05-10,.*[Ww]all[Ss]treet[Zz]en.*18\.70'
match: contains
target:
  source: file
  path: migrations/data/companies/mco/manual-estimates.csv
weight: 1
---

The note names WallStreetZen and its figures
