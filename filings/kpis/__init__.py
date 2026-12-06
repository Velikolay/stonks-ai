"""KPI extraction from prose with a local model.

Tables are parsed deterministically (``filings/parsers/doc_tables``); this
package covers what only reading can find: figures and guidance stated in
transcripts, prepared remarks, letters, CFO commentary and outlook
paragraphs. The model proposes; code grounds every proposal in the
document's own text; review decides, in ``raw.kpi_prose_facts``. The
refresh reads only accepted rows, so a model that answers differently on
another run changes proposals, never the tables.
"""
