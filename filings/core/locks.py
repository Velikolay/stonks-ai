"""The advisory locks config and derived rows are written under.

``pg_advisory_lock(COMPANY_LOCK, company_id)``: ``make overrides-load``
holds it on each company it writes until it commits, and the refresh while
it reads, computes and writes one company
(:func:`filings.core.db.company_lock`). A load and a refresh of one
company, or two of either, take turns; other companies never wait.

``pg_advisory_xact_lock(OVERRIDE_LOCK, company_id)``: a load holds it too,
after the company's own, and the admin API while it picks a new override's
id and inserts it. The API waits for a load of the company, never for a
refresh, which takes minutes.

``pg_advisory_xact_lock(TABLE_LOCK, hashtext(name))``: held by a load on a table that
loads of several companies share: moving its id sequence, or creating or
reshaping ``config.override_loads``.

``pg_try_advisory_lock(PRICES_LOCK)``: held by ``make prices-ingest`` for
its whole run (:meth:`filings.db.prices.PriceOperationsAsync.run_lock`),
so a scheduled run that starts while another is still going stops instead
of fetching and writing the same listings at once.

``pg_try_advisory_lock(ESTIMATES_LOCK)``: held by ``make estimates-ingest``
and ``make estimates-restore`` for their whole run
(:meth:`filings.db.estimates.EstimateOperationsAsync.run_lock`), for the
same reason.

Kept apart from :mod:`.db` so the database layer takes them without polars.
"""

COMPANY_LOCK = 20_261_218
OVERRIDE_LOCK = 20_261_219
TABLE_LOCK = 20_261_220
PRICES_LOCK = 20_261_226
ESTIMATES_LOCK = 20_261_227
