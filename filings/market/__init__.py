"""Market data: the sources of figures that are not a company's own filings.

Today the USD exchange rates a foreign filer's statements convert by
(``rates``), downloaded and stored by ``make ingest`` (``store``). Prices
and other market series join here, each as a source the pipelines read
through ``core`` tables, never through this package's network code.
"""
