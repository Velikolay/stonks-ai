"""Who files with a registry, as the registry itself describes them.

A source package: :mod:`.submissions` reads a registrant's profile from
EDGAR's submissions file (name, kind, SIC code, fiscal year end, former
names), which ``make entities-ingest`` and ``make ingest`` store in
``core.registrants`` and ``core.registrant_names``. The entity graph
(:mod:`filings.graph`) reads them: a company's industry and every name it
filed under. See docs/entity-graph.md.
"""
