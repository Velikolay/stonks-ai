-- KPI pipeline checks: source coverage, unmapped rows, gaps, prints that
-- disagree, anchors that do not tie to XBRL, and model output awaiting review.
-- A row here is fixed (a mapping, a document, a parser rule) or explained by
-- naming the document. See docs/kpi-pipeline.md.

\echo '--- KPI quarters with no stored earnings release ---'
-- Every fiscal quarter a 10-Q or 10-K closes from the first stored release on,
-- where no EDGAR release was filed within 100 days after its period end.
WITH first_release AS (
    SELECT company_id, MIN(published_date) AS first_published
    FROM docs.source_documents
    WHERE source = 'edgar' AND document_type IN ('release', 'letter')
    GROUP BY company_id
)
SELECT
    f.company_id,
    f.fiscal_year,
    f.fiscal_quarter,
    f.form_type,
    f.fiscal_period_end
FROM core.filings f
JOIN first_release r ON r.company_id = f.company_id
WHERE f.form_type IN ('10-K', '10-Q', '20-F')
  AND NOT f.is_shell
  AND f.fiscal_period_end >= r.first_published - INTERVAL '100 days'
  AND NOT EXISTS (
      SELECT 1
      FROM docs.source_documents d
      WHERE d.company_id = f.company_id
        AND d.source = 'edgar'
        AND d.document_type IN ('release', 'letter')
        AND d.published_date > f.fiscal_period_end
        AND d.published_date <= f.fiscal_period_end + INTERVAL '100 days'
  )
ORDER BY f.company_id, f.fiscal_period_end
LIMIT 100;

\echo '--- Documents not extracted ---'
-- Tabular documents (extract.TABULAR: HTML, workbooks, plain-text exhibits
-- and a filing's tagged facts) the extractor has never read, and slide-image
-- documents it never reads. One read at an older parser version is not listed;
-- make documents-extract re-reads those.
SELECT
    company_id,
    document_type,
    content_type,
    is_image_only,
    COUNT(*) AS documents,
    MIN(published_date) AS first_published,
    MAX(published_date) AS last_published
FROM docs.source_documents
WHERE (content_type IN ('html', 'xlsx', 'text', 'json')
       AND extracted_version IS NULL)
   OR is_image_only
GROUP BY company_id, document_type, content_type, is_image_only
ORDER BY company_id, documents DESC
LIMIT 100;

\echo '--- Unmapped row labels by frequency ---'
-- Row labels of period columns that no mapping matches, printed in at least
-- three documents. The candidates for new rows in kpi-mappings.csv.
WITH labels AS (
    SELECT
        f.company_id,
        f.row_label,
        COUNT(DISTINCT f.document_id) AS documents,
        MIN(d.published_date) AS first_published,
        MAX(d.published_date) AS last_published,
        MIN(f.row_path) AS sample_path,
        MIN(f.unit) AS sample_unit
    FROM docs.document_cells f
    JOIN docs.source_documents d ON d.id = f.document_id
    WHERE f.column_kind = 'period'
      AND f.value IS NOT NULL
      AND length(f.row_label) BETWEEN 3 AND 120
    GROUP BY f.company_id, f.row_label
)
SELECT l.*
FROM labels l
WHERE l.documents >= 3
  AND NOT EXISTS (
      SELECT 1
      FROM config.kpi_mappings m
      WHERE m.company_id IN (0, l.company_id)
        AND btrim(l.row_label) ~* ('^(' || m.row_pattern || ')$')
  )
ORDER BY l.company_id, l.documents DESC, l.row_label
LIMIT 100;

\echo '--- Mapped rows whose columns were never placed in a period ---'
-- Cells a mapping matched that produced no kpi_facts_normalized row: the
-- column header carried neither a date with a span nor a fiscal label. The
-- query repeats the mapping conditions (the column kind it reads, and a
-- percent KPI taking percent cells only) but not their precedence, so a cell
-- a bounded or ignore row took out is listed too.
SELECT
    f.company_id,
    m.kpi,
    f.column_header,
    COUNT(*) AS cells,
    MIN(d.url) AS sample_url
FROM docs.document_cells f
JOIN docs.source_documents d ON d.id = f.document_id
JOIN config.kpi_mappings m
  ON m.company_id IN (0, f.company_id)
 AND m.kpi <> 'ignore'
 AND btrim(f.row_label) ~* ('^(' || m.row_pattern || ')$')
 AND (m.path_pattern IS NULL
      OR (f.row_path || ' > ' || f.table_title) ~* m.path_pattern)
 AND (m.document_type IS NULL OR m.document_type = d.document_type)
 AND (m.column_pattern IS NULL OR coalesce(f.column_header, '') ~* m.column_pattern)
 AND m.column_kind = f.column_kind
-- The company's definition, else the global one.
JOIN LATERAL (
    SELECT d2.unit
    FROM config.kpi_definitions d2
    WHERE d2.kpi = m.kpi AND d2.company_id IN (0, f.company_id)
    ORDER BY d2.company_id DESC
    LIMIT 1
) def ON CASE
    WHEN def.unit = 'percent' THEN f.unit = 'percent'
        OR (f.unit = 'ratio' AND m.scale IS NOT NULL)
    ELSE f.unit NOT IN ('percent', 'bps')
END
WHERE f.value IS NOT NULL
  -- A period that had not ended at publication is dropped on purpose.
  AND (f.period_end IS NULL OR f.period_end <= d.published_date)
  AND NOT EXISTS (
      SELECT 1 FROM derived.kpi_facts_normalized k WHERE k.document_cell_id = f.id
  )
GROUP BY f.company_id, m.kpi, f.column_header
ORDER BY f.company_id, cells DESC
LIMIT 100;

\echo '--- Missing quarters inside a KPI series ---'
WITH series AS (
    SELECT
        company_id, kpi, axis, member,
        MIN(fiscal_year * 4 + fiscal_quarter - 1) AS first_q,
        MAX(fiscal_year * 4 + fiscal_quarter - 1) AS last_q
    FROM derived.quarterly_kpis
    GROUP BY company_id, kpi, axis, member
)
SELECT
    s.company_id,
    s.kpi,
    s.axis,
    s.member,
    q.n / 4 AS fiscal_year,
    q.n % 4 + 1 AS fiscal_quarter
FROM series s
CROSS JOIN LATERAL generate_series(s.first_q, s.last_q) AS q(n)
WHERE NOT EXISTS (
    SELECT 1
    FROM derived.quarterly_kpis k
    WHERE k.company_id = s.company_id
      AND k.kpi = s.kpi
      AND k.axis = s.axis
      AND k.member = s.member
      AND k.fiscal_year * 4 + k.fiscal_quarter - 1 = q.n
)
ORDER BY s.company_id, s.kpi, q.n
LIMIT 200;

\echo '--- Missing halves inside a half-yearly KPI series ---'
-- A KPI published twice a year (Netflix hours viewed) with a half missing
-- between its first and last: the letter for that half was not read, or its
-- figure was dropped in review.
WITH series AS (
    SELECT
        company_id, kpi, axis, member,
        MIN(fiscal_year * 2 + fiscal_half - 1) AS first_h,
        MAX(fiscal_year * 2 + fiscal_half - 1) AS last_h
    FROM derived.half_yearly_kpis
    GROUP BY company_id, kpi, axis, member
)
SELECT
    s.company_id,
    s.kpi,
    s.axis,
    s.member,
    h.n / 2 AS fiscal_year,
    h.n % 2 + 1 AS fiscal_half
FROM series s
CROSS JOIN LATERAL generate_series(s.first_h, s.last_h) AS h(n)
WHERE NOT EXISTS (
    SELECT 1
    FROM derived.half_yearly_kpis k
    WHERE k.company_id = s.company_id
      AND k.kpi = s.kpi
      AND k.axis = s.axis
      AND k.member = s.member
      AND k.fiscal_year * 2 + k.fiscal_half - 1 = h.n
)
ORDER BY s.company_id, s.kpi, h.n
LIMIT 200;

\echo '--- Missing years inside a yearly KPI series ---'
WITH series AS (
    SELECT company_id, kpi, axis, member,
           MIN(fiscal_year) AS first_year, MAX(fiscal_year) AS last_year
    FROM derived.yearly_kpis
    GROUP BY company_id, kpi, axis, member
)
SELECT s.company_id, s.kpi, s.axis, s.member, y.fiscal_year
FROM series s
CROSS JOIN LATERAL generate_series(s.first_year, s.last_year) AS y(fiscal_year)
WHERE NOT EXISTS (
    SELECT 1 FROM derived.yearly_kpis k
    WHERE k.company_id = s.company_id AND k.kpi = s.kpi AND k.axis = s.axis
      AND k.member = s.member AND k.fiscal_year = y.fiscal_year
)
ORDER BY s.company_id, s.kpi, y.fiscal_year
LIMIT 200;

\echo '--- KPI prints that disagree ---'
-- A later print of a period at another value, beyond 0.5 percent: a
-- restatement, a redefinition, or a mapping or column misread. The kept row
-- is the first print.
SELECT
    d.company_id,
    d.kpi,
    d.axis,
    d.member,
    d.fiscal_year,
    d.fiscal_quarter,
    d.period_months,
    k.value AS kept_value,
    d.value AS other_value,
    k.published_date AS kept_published,
    d.published_date AS other_published,
    k.source_url AS kept_url,
    d.source_url AS other_url,
    d.source_quote AS other_quote
FROM derived.kpi_facts_normalized d
JOIN derived.kpi_facts_normalized k
  ON k.company_id = d.company_id
 AND k.kpi = d.kpi
 AND k.axis = d.axis
 AND k.member = d.member
 AND k.fiscal_year = d.fiscal_year
 AND k.fiscal_quarter = d.fiscal_quarter
 AND k.period_months = d.period_months
 AND NOT k.is_duplicate
WHERE d.is_duplicate
  AND abs(d.value - k.value) > 0.005 * greatest(abs(k.value), 1)
ORDER BY d.company_id, d.kpi, d.fiscal_year, d.fiscal_quarter, d.published_date
LIMIT 200;

\echo '--- Anchor KPIs that do not tie to XBRL ---'
-- A release figure (revenue, operating or net income) beside the same line in
-- quarterly_financials. A miss beyond 0.5 percent means a column was placed
-- in the wrong period or read at the wrong scale, or a mapping caught the
-- wrong row.
SELECT
    k.company_id,
    k.kpi,
    k.fiscal_year,
    k.fiscal_quarter,
    k.value AS release_value,
    q.value AS xbrl_value,
    k.source_type,
    k.source_url
FROM derived.quarterly_kpis k
-- The company's definition, else the global one: both would list a row twice.
JOIN LATERAL (
    SELECT d.anchor_label
    FROM config.kpi_definitions d
    WHERE d.kpi = k.kpi AND d.company_id IN (0, k.company_id)
    ORDER BY d.company_id DESC
    LIMIT 1
) def ON def.anchor_label IS NOT NULL
-- The anchor's XBRL value, as filings/refresh/stages/kpis/anchors.py reads
-- it: net income is the parent's share, NetIncomeLoss where the statement
-- has it, else ProfitLoss less the noncontrolling interests' line.
JOIN LATERAL (
    SELECT COALESCE(
        CASE WHEN k.kpi = 'net_income' THEN (
            SELECT COALESCE(
                MAX(n.value) FILTER (WHERE n.concept = 'us-gaap:NetIncomeLoss'),
                MAX(n.value) FILTER (WHERE n.concept = 'us-gaap:ProfitLoss')
                - COALESCE(
                    MAX(n.value) FILTER (
                        WHERE n.concept = 'us-gaap:NetIncomeLossAttributableToNoncontrollingInterest'
                    ),
                    MAX(n.value) FILTER (
                        WHERE n.concept = 'us-gaap:IncomeLossFromContinuingOperationsAttributableToNoncontrollingEntity'
                    )
                )
            )
            FROM derived.quarterly_financials n
            WHERE n.company_id = k.company_id
              AND n.statement = 'Income Statement'
              AND n.axis = ''
              AND NOT n.is_abstract
              AND n.fiscal_year = k.fiscal_year
              AND n.fiscal_quarter = k.fiscal_quarter
        ) END,
        (
            SELECT a.value
            FROM derived.quarterly_financials a
            WHERE a.company_id = k.company_id
              AND a.statement = 'Income Statement'
              AND a.normalized_label = def.anchor_label
              AND a.axis = ''
              AND NOT a.is_abstract
              AND a.fiscal_year = k.fiscal_year
              AND a.fiscal_quarter = k.fiscal_quarter
            LIMIT 1
        )
    ) AS value
) q ON q.value IS NOT NULL
WHERE k.axis = ''
  AND abs(k.value - q.value) > 0.005 * greatest(abs(q.value), 1)
ORDER BY k.company_id, k.kpi, k.fiscal_year, k.fiscal_quarter
LIMIT 200;

\echo '--- Flow KPIs whose four quarters do not sum to the year ---'
SELECT
    y.company_id,
    y.kpi,
    y.axis,
    y.member,
    y.fiscal_year,
    y.value AS year_value,
    SUM(q.value) AS quarters_sum,
    COUNT(*) AS quarters
FROM derived.yearly_kpis y
JOIN derived.kpi_facts_normalized f
  ON f.company_id = y.company_id AND f.kpi = y.kpi AND NOT f.is_duplicate
 AND f.aggregation = 'flow' AND f.fiscal_year = y.fiscal_year
 -- The year's own print; a trailing twelve months closes another quarter.
 AND f.fiscal_quarter = 4
 AND f.period_months = 12 AND f.axis = y.axis AND f.member = y.member
JOIN derived.quarterly_kpis q
  ON q.company_id = y.company_id AND q.kpi = y.kpi AND q.axis = y.axis
 AND q.member = y.member AND q.fiscal_year = y.fiscal_year
WHERE y.source_type = 'reported'
GROUP BY y.company_id, y.kpi, y.axis, y.member, y.fiscal_year, y.value
HAVING COUNT(*) = 4
   AND abs(SUM(q.value) - y.value) > 0.005 * greatest(abs(y.value), 1)
ORDER BY y.company_id, y.kpi, y.fiscal_year
LIMIT 200;

\echo '--- One KPI quarter off beside its neighbours ---'
-- A positive series whose quarter is more than three times, or less than a
-- third of, both neighbours: usually a misread scale or a cell from another row.
WITH ordered AS (
    SELECT
        company_id, kpi, axis, member, fiscal_year, fiscal_quarter, value,
        source_url,
        LAG(value) OVER w AS previous_value,
        LEAD(value) OVER w AS next_value
    FROM derived.quarterly_kpis
    WINDOW w AS (
        PARTITION BY company_id, kpi, axis, member
        ORDER BY fiscal_year, fiscal_quarter
    )
)
SELECT *
FROM ordered
WHERE value > 0 AND previous_value > 0 AND next_value > 0
  AND (
      (value > 3 * previous_value AND value > 3 * next_value)
      OR (3 * value < previous_value AND 3 * value < next_value)
  )
ORDER BY company_id, kpi, fiscal_year, fiscal_quarter
LIMIT 200;

\echo '--- Extracted facts awaiting review ---'
-- Facts in raw.kpi_prose_facts still proposed: accept or reject them on
-- the KPI page with ?review=1, after checking the quote at its source_url.
SELECT f.company_id, f.kpi, f.kind, f.fiscal_year, f.fiscal_quarter, f.value,
       f.low, f.high, f.issued_date, f.method, f.source_url, f.quote
FROM raw.kpi_prose_facts f
LEFT JOIN review.kpi_fact_decisions d ON d.fact_key = f.fact_key
WHERE d.fact_key IS NULL
ORDER BY f.company_id, f.kpi, f.fiscal_year, f.fiscal_quarter
LIMIT 200;

\echo '--- Guidance with no result ---'
-- Accepted guidance for a period that has ended, with no actual to compare.
SELECT company_id, kpi, fiscal_year, fiscal_quarter, issued_date, low, high,
       point, source_url
FROM derived.kpi_guidance
WHERE actual IS NULL
  AND issued_date < CURRENT_DATE - INTERVAL '120 days'
ORDER BY company_id, kpi, fiscal_year, fiscal_quarter
LIMIT 200;
