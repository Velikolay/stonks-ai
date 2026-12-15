"""Stock splits from each source on its own, merged with the overrides.

- :mod:`.reprints`: a later filing reprints a period's EPS and weighted
  share counts at the split's ratio;
- :mod:`.releases`: the same reprints in the earnings releases' tables;
- :mod:`.text`: the sentence that states a split;
- :mod:`.evidence`: what each source shows, in one form;
- :mod:`.resolve`: one list from every source and
  ``stock-split-overrides.csv``, with the conflicts diagnostic ``11`` lists.

The statements' ``filing_splits`` stage is :mod:`filings.refresh.stages.splits`;
the splits pipeline's ``document_splits`` and ``stock_splits`` are
:mod:`.stages`, and the rows both write are :mod:`.rows`.
"""
