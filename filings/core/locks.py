"""The advisory lock one company's config and derived rows are written under.

``pg_advisory_lock(COMPANY_LOCK, company_id)``: ``make overrides-load``
holds it on each company it writes until it commits, the refresh while it
reads, computes and writes one company (:func:`filings.core.db.company_lock`),
and the admin API while it picks a new override's id. A load and a refresh
of one company, or two of either, take turns; other companies never wait.
Kept apart from :mod:`.db` so the database layer takes it without polars.
"""

COMPANY_LOCK = 20_261_218
