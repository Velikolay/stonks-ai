"""What every pipeline shares and none owns (AGENTS.md, "Layers").

- :mod:`.schemas`: the registry of every table the refresh reads or writes,
  with its schema, key and company filter.
- :mod:`.db`: loading a company's rows into polars and replacing them.
- :mod:`.inputs`: :class:`~.inputs.CompanyData`, the frames one company's
  stages read, and the published frames built from them.
- :mod:`.ids`: deterministic row ids.
- :mod:`.periods`: a company's fiscal calendar from its ``filings`` rows.
- :mod:`.override_files`: where the override CSVs live, one per table and
  owner, and each company's block of ids.
- :mod:`.locks`: the advisory lock a load and a refresh hold per company.

Core imports nothing else in ``filings`` but the other core modules.
"""
