# Fixing the Balance Sheet tree

The identities and required section abstracts are in AGENTS.md, Balance Sheet structure. This is how to make `12` pass.

Filers often parent every asset line directly to Total Assets. That is valid XBRL
and will not fail chaining; it still fails `12` until overrides hang current lines
under Current Assets / `AssetsCurrent` and non-current lines under Non-current
Assets / `AssetsNoncurrent`, with those subtotals under Total Assets. Same pattern
for liabilities. Fix with `concept-normalization-overrides.csv` (`parent_concept`,
`abstract_concept`, and company-scoped scaffold rows when FKs require them).

A proprietary concept can only point at a parent stored under the same
`company_id`. The company scaffold replaces the global row for that concept,
blanks included, so copy `parent_concept`, `abstract_concept`, `weight`, and
`unit` from the global row. A scaffold `us-gaap:Liabilities` with an empty
`parent_concept` unparents Total Liabilities from the balance-sheet total.
