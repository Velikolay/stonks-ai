-- KPI pipeline checks: source coverage, unmapped rows, gaps, prints that
-- disagree, anchors that do not tie to XBRL, and model output awaiting review.
-- A row here is fixed (a mapping, a document, a parser rule) or explained by
-- naming the document. See docs/kpi-pipeline.md.
-- The KPIs of category input, the notes' figures the ratios read (debt,
-- interest, share counts: docs/ratios.md), are left out of the series,
-- print and placement sections: no KPI page draws them, and diagnostic 21
-- checks them as inputs.

\echo '--- KPI quarters with no stored earnings release ---'
-- Every fiscal quarter a 10-Q or 10-K closes from the first stored release on,
-- where no EDGAR release was filed within 100 days after its period end. An
-- IR document read from sec.gov is an EDGAR filing too (Tesla's Q3 2011
-- letter).
WITH first_release AS (
    SELECT company_id, MIN(published_date) AS first_published
    FROM docs.source_documents
    WHERE (source = 'edgar' OR url LIKE 'https://www.sec.gov/%')
      AND document_type IN ('release', 'letter')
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
        AND (d.source = 'edgar' OR d.url LIKE 'https://www.sec.gov/%')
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
-- The entity graph's sections are never extracted (UNEXTRACTED in
-- filings/scripts/documents.py).
WHERE document_type NOT IN ('business', 'proxy', 'risk_factors')
  AND ((content_type IN ('html', 'xlsx', 'text', 'json')
        AND extracted_version IS NULL)
       OR is_image_only)
GROUP BY company_id, document_type, content_type, is_image_only
ORDER BY company_id, documents DESC
LIMIT 100;

\echo '--- Unmapped row labels by frequency ---'
-- Row labels of period columns that no mapping reads, printed in at least
-- three documents. The candidates for new rows in kpi-mappings.csv.
-- A label a mapping to a KPI matches is mapped, whatever its other
-- conditions: some table's cells of it are read, and the conditions keep
-- the others out on purpose. So is a label an `ignore` row with no other
-- condition (path, document type, column, period bound) matches. A label
-- only conditional `ignore` rows match is dropped cell by cell, as the KPI
-- refresh drops it (filings/kpis/stages/normalized.py): it is listed with
-- the documents whose cells of it none of them takes, so an `ignore` row
-- of `.*` on one table's path (TSMC's first statement rows) no longer
-- hides every label of the company, and `ignored_elsewhere` says so. One
-- row per label and document first: counting distinct documents over
-- every cell sorted all 1.5 million of them.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py): its filter outside the query
    -- never reaches a materialized CTE. NULL under plain psql: every company.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
-- The period end a fiscal label ("Q3 2025", "FY 2025") names, from the
-- company's filings and, before them, its year ends a quarter at a time,
-- as the KPI stage resolves a column with no date (filings/kpis/stages/
-- calendar.py, and 19's calendar): bounds are tested on it.
known AS (
    SELECT DISTINCT ON (company_id, fiscal_year, fiscal_quarter)
           company_id, fiscal_year, fiscal_quarter, fiscal_period_end AS period_end
    FROM core.filings, scope
    WHERE form_type IN ('10-K', '10-K/A', '10-Q', '10-Q/A', '20-F', '20-F/A')
      AND NOT is_shell
      AND fiscal_quarter BETWEEN 1 AND 4
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    ORDER BY company_id, fiscal_year, fiscal_quarter, fiscal_period_end, id
),
year_ends AS (
    SELECT company_id, fiscal_year, period_end FROM known WHERE fiscal_quarter = 4
    UNION
    SELECT e.company_id, e.fiscal_year - k, (e.period_end - make_interval(years => k))::date
    FROM (
        SELECT DISTINCT ON (company_id) company_id, fiscal_year, period_end
        FROM known WHERE fiscal_quarter = 4
        ORDER BY company_id, period_end
    ) e, generate_series(1, 12) AS k
),
label_ends AS MATERIALIZED (
    SELECT DISTINCT ON (company_id, label) company_id, label, period_end
    FROM (
        SELECT company_id, 'Q' || fiscal_quarter || ' ' || fiscal_year AS label,
               period_end, 0 AS rank
        FROM known
        UNION ALL
        SELECT company_id, 'FY ' || fiscal_year, period_end, 1 FROM year_ends
        UNION ALL
        SELECT y.company_id, 'Q' || q || ' ' || y.fiscal_year,
               CASE WHEN y.period_end + 1 = date_trunc('month', y.period_end + 1)::date
                    THEN (date_trunc('month', y.period_end::timestamp
                                              - make_interval(months => 3 * (4 - q)))
                          + INTERVAL '1 month - 1 day')::date
                    ELSE (y.period_end - make_interval(months => 3 * (4 - q)))::date
               END,
               2
        FROM year_ends y, generate_series(1, 4) AS q
    ) e
    ORDER BY company_id, label, rank, period_end
),
printed AS (
    SELECT
        f.company_id,
        f.row_label,
        f.document_id,
        MIN(f.row_path) AS row_path,
        MIN(f.unit) AS unit
    FROM docs.document_cells f, scope
    WHERE f.column_kind = 'period'
      AND f.value IS NOT NULL
      AND length(f.row_label) BETWEEN 3 AND 120
      -- A tagged fact on a dimension (``concept [axis=member]``) is a note's
      -- detail, read by a mapping that names its member: hundreds a filing,
      -- which would push the tables' labels off this list.
      AND f.row_label !~ '^[A-Za-z][A-Za-z0-9-]*:[^ \[]+ \['
      -- A sentence read as cells (counts listed by place: a negative table
      -- index) is no table row; only a mapping that names its path reads it.
      AND f.table_index >= 0
      AND (scope.companies IS NULL OR f.company_id = ANY(scope.companies))
    GROUP BY f.company_id, f.row_label, f.document_id
),
labels AS MATERIALIZED (
    SELECT
        p.company_id,
        p.row_label,
        COUNT(*) AS documents,
        MIN(d.published_date) AS first_published,
        MAX(d.published_date) AS last_published,
        MIN(p.row_path) AS sample_path,
        MIN(p.unit) AS sample_unit
    FROM printed p
    JOIN docs.source_documents d ON d.id = p.document_id
    GROUP BY p.company_id, p.row_label
    HAVING COUNT(*) >= 3
),
-- Patterns are written for Python's re, where \b is a word boundary; in a
-- Postgres regular expression it is a backspace, and \y is the boundary.
-- Every pattern applied here goes through that one translation
-- (test_kpi_patterns.py checks it against re on the mappings).
-- Each mapping tests its pattern against every label in turn, so the
-- pattern is compiled once. Postgres caches 32 compiled expressions, and
-- testing each label against the several hundred patterns in turn
-- recompiled every one of them. OFFSET 0 keeps the planner from flattening
-- the lateral, which put the labels outermost again.
matched AS MATERIALIZED (
    SELECT l.company_id, l.row_label, m.id AS mapping_id,
           m.kpi <> 'ignore'
           OR (m.column_kind = 'period'
               AND m.path_pattern IS NULL AND m.document_type IS NULL
               AND m.column_pattern IS NULL
               AND m.from_period IS NULL AND m.to_period IS NULL) AS unconditional
    FROM config.kpi_mappings m
    CROSS JOIN LATERAL (
        SELECT l.company_id, l.row_label
        FROM labels l
        WHERE (l.company_id = m.company_id OR m.company_id = 0)
          AND btrim(l.row_label) ~* ('^(' || regexp_replace(m.row_pattern, '\\b', '\\y', 'g') || ')$')
          -- A row of trailing twelve months is read only by a mapping whose
          -- pattern names them, or an ignore row (matching_mappings in
          -- filings/kpis/stages/normalized.py).
          AND (m.kpi = 'ignore' OR l.row_label !~* '(\yttm\y|\yltm\y|trailing[[:space:]-]+twelve|last[[:space:]]+twelve[[:space:]]+months)'
               OR m.id IN (SELECT id FROM config.kpi_mappings WHERE row_pattern ~* '(\yttm\y|\yltm\y|trailing[[:space:]-]+twelve|last[[:space:]]+twelve[[:space:]]+months)'))
        OFFSET 0
    ) l
),
mapped AS MATERIALIZED (
    SELECT DISTINCT company_id, row_label FROM matched WHERE unconditional
),
-- Labels conditional `ignore` rows alone match: each cell is dropped where
-- one of them matches it with every condition. A bound is tested on the
-- cell's date, else the one its fiscal label names; a cell with neither
-- fails every bound, as in the refresh.
partial AS MATERIALIZED (
    SELECT DISTINCT company_id, row_label FROM matched
    EXCEPT
    SELECT company_id, row_label FROM mapped
),
untaken AS MATERIALIZED (
    SELECT f.company_id, f.row_label, f.document_id, f.row_path, f.unit, d.published_date
    FROM docs.document_cells f
    JOIN docs.source_documents d ON d.id = f.document_id
    LEFT JOIN label_ends le ON le.company_id = f.company_id AND le.label = f.fiscal_label
    WHERE f.column_kind = 'period'
      AND f.value IS NOT NULL
      AND (f.company_id, f.row_label) IN (SELECT company_id, row_label FROM partial)
      AND NOT EXISTS (
          SELECT 1
          FROM matched x
          JOIN config.kpi_mappings m ON m.id = x.mapping_id
          WHERE x.company_id = f.company_id AND x.row_label = f.row_label
            AND m.column_kind = f.column_kind
            AND (m.path_pattern IS NULL
                 OR (f.row_path || ' > ' || coalesce(f.table_title, ''))
                    ~* regexp_replace(m.path_pattern, '\\b', '\\y', 'g'))
            AND (m.document_type IS NULL OR m.document_type = d.document_type)
            AND (m.column_pattern IS NULL
                 OR coalesce(f.column_header, '') ~* regexp_replace(m.column_pattern, '\\b', '\\y', 'g'))
            AND ((m.from_period IS NULL AND m.to_period IS NULL)
                 OR (coalesce(f.period_end, le.period_end) IS NOT NULL
                     AND (m.from_period IS NULL
                          OR coalesce(f.period_end, le.period_end) >= m.from_period)
                     AND (m.to_period IS NULL
                          OR coalesce(f.period_end, le.period_end) <= m.to_period)))
      )
),
partly AS (
    SELECT company_id, row_label,
           COUNT(DISTINCT document_id) AS documents,
           MIN(published_date) AS first_published,
           MAX(published_date) AS last_published,
           MIN(row_path) AS sample_path,
           MIN(unit) AS sample_unit,
           true AS ignored_elsewhere
    FROM untaken
    GROUP BY company_id, row_label
    HAVING COUNT(DISTINCT document_id) >= 3
)
SELECT l.*, false AS ignored_elsewhere
FROM labels l
WHERE NOT EXISTS (
    SELECT 1
    FROM matched x
    WHERE x.company_id = l.company_id AND x.row_label = l.row_label
)
UNION ALL
SELECT * FROM partly
ORDER BY company_id, documents DESC, row_label
LIMIT 100;

\echo '--- Mapped rows whose columns were never placed in a period ---'
-- Cells a mapping reads that produced no kpi_facts_normalized row: the
-- column header carried neither a date with a span nor a fiscal label.
-- Each cell takes the mapping the KPI refresh gives it
-- (filings/kpis/stages/normalized.py): of the mappings whose row, path,
-- document type, column, column kind and period bounds match it, the
-- company's before the global ones, a mapping with a path, document type
-- or column condition before one without, then the lowest id. A cell an
-- `ignore` row wins, or that a bounded mapping only matches outside its
-- bounds, is not listed; a bound is tested on the cell's date, else the
-- one its fiscal label names, and a cell with neither fails every bound,
-- as in the refresh. The unit must then
-- fit the KPI's: a percent KPI takes percent cells, or ratio and
-- basis-point cells through a mapping with a scale.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py): its filter outside the query
    -- never reaches a materialized CTE. NULL under plain psql: every company.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
-- The period end a fiscal label ("Q3 2025", "FY 2025") names, from the
-- company's filings and, before them, its year ends a quarter at a time,
-- as the KPI stage resolves a column with no date (filings/kpis/stages/
-- calendar.py, and 19's calendar): bounds are tested on it.
known AS (
    SELECT DISTINCT ON (company_id, fiscal_year, fiscal_quarter)
           company_id, fiscal_year, fiscal_quarter, fiscal_period_end AS period_end
    FROM core.filings, scope
    WHERE form_type IN ('10-K', '10-K/A', '10-Q', '10-Q/A', '20-F', '20-F/A')
      AND NOT is_shell
      AND fiscal_quarter BETWEEN 1 AND 4
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    ORDER BY company_id, fiscal_year, fiscal_quarter, fiscal_period_end, id
),
year_ends AS (
    SELECT company_id, fiscal_year, period_end FROM known WHERE fiscal_quarter = 4
    UNION
    SELECT e.company_id, e.fiscal_year - k, (e.period_end - make_interval(years => k))::date
    FROM (
        SELECT DISTINCT ON (company_id) company_id, fiscal_year, period_end
        FROM known WHERE fiscal_quarter = 4
        ORDER BY company_id, period_end
    ) e, generate_series(1, 12) AS k
),
label_ends AS MATERIALIZED (
    SELECT DISTINCT ON (company_id, label) company_id, label, period_end
    FROM (
        SELECT company_id, 'Q' || fiscal_quarter || ' ' || fiscal_year AS label,
               period_end, 0 AS rank
        FROM known
        UNION ALL
        SELECT company_id, 'FY ' || fiscal_year, period_end, 1 FROM year_ends
        UNION ALL
        SELECT y.company_id, 'Q' || q || ' ' || y.fiscal_year,
               CASE WHEN y.period_end + 1 = date_trunc('month', y.period_end + 1)::date
                    THEN (date_trunc('month', y.period_end::timestamp
                                              - make_interval(months => 3 * (4 - q)))
                          + INTERVAL '1 month - 1 day')::date
                    ELSE (y.period_end - make_interval(months => 3 * (4 - q)))::date
               END,
               2
        FROM year_ends y, generate_series(1, 4) AS q
    ) e
    ORDER BY company_id, label, rank, period_end
),
labels AS MATERIALIZED (
    SELECT DISTINCT f.company_id, btrim(f.row_label) AS label, f.column_kind
    FROM docs.document_cells f, scope
    WHERE f.value IS NOT NULL
      AND (scope.companies IS NULL OR f.company_id = ANY(scope.companies))
),
-- Row patterns are matched against the distinct labels, one mapping at a
-- time, as above; the cells then join on the label.
matched AS MATERIALIZED (
    SELECT l.company_id, l.label, l.column_kind, m.id AS mapping_id
    FROM config.kpi_mappings m
    CROSS JOIN LATERAL (
        SELECT l.*
        FROM labels l
        WHERE (l.company_id = m.company_id OR m.company_id = 0)
          AND l.column_kind = m.column_kind
          AND l.label ~* ('^(' || regexp_replace(m.row_pattern, '\\b', '\\y', 'g') || ')$')
          AND (m.kpi = 'ignore' OR l.label !~* '(\yttm\y|\yltm\y|trailing[[:space:]-]+twelve|last[[:space:]]+twelve[[:space:]]+months)'
               OR m.id IN (SELECT id FROM config.kpi_mappings WHERE row_pattern ~* '(\yttm\y|\yltm\y|trailing[[:space:]-]+twelve|last[[:space:]]+twelve[[:space:]]+months)'))
        OFFSET 0
    ) l
),
-- Labels a mapping to a KPI matches; their cells are the ones to rank.
read_labels AS MATERIALIZED (
    SELECT DISTINCT x.company_id, x.label, x.column_kind
    FROM matched x JOIN config.kpi_mappings m ON m.id = x.mapping_id
    WHERE m.kpi <> 'ignore'
),
winners AS MATERIALIZED (
    SELECT DISTINCT ON (f.id)
           f.id, f.company_id, f.column_header, f.unit, d.url, m.id AS mapping_id, m.kpi,
           m.scale
    FROM read_labels r
    -- Every cell dated first, by its own date else its fiscal label's, in a
    -- subquery the planner keeps apart (OFFSET 0). It estimates the matched
    -- labels at one a mapping, where they are some 145,000, and joined
    -- after them it read a company's cells once per label and the label
    -- ends once per cell and mapping: 50 minutes for every company, where
    -- hashed it takes about a minute.
    JOIN (
        SELECT f.*, coalesce(f.period_end, le.period_end) AS dated
        FROM docs.document_cells f
        LEFT JOIN label_ends le
          ON le.company_id = f.company_id AND le.label = f.fiscal_label
        WHERE f.value IS NOT NULL
        OFFSET 0
    ) f
      ON f.company_id = r.company_id
     AND btrim(f.row_label) = r.label
     AND f.column_kind = r.column_kind
    JOIN docs.source_documents d ON d.id = f.document_id
    JOIN matched x
      ON x.company_id = r.company_id AND x.label = r.label AND x.column_kind = r.column_kind
    JOIN config.kpi_mappings m ON m.id = x.mapping_id
    WHERE f.value IS NOT NULL
      -- A period that had not ended at publication is dropped on purpose.
      AND (f.period_end IS NULL OR f.period_end <= d.published_date)
      AND (m.path_pattern IS NULL
           OR (f.row_path || ' > ' || coalesce(f.table_title, ''))
              ~* regexp_replace(m.path_pattern, '\\b', '\\y', 'g'))
      AND (m.document_type IS NULL OR m.document_type = d.document_type)
      -- A PDF's cells are read only by a mapping that names its document
      -- type (matching_mappings in filings/kpis/stages/normalized.py).
      AND (m.document_type IS NOT NULL OR d.content_type IS DISTINCT FROM 'pdf')
      AND (m.column_pattern IS NULL
           OR coalesce(f.column_header, '') ~* regexp_replace(m.column_pattern, '\\b', '\\y', 'g'))
      AND ((m.from_period IS NULL AND m.to_period IS NULL)
           OR (f.dated IS NOT NULL
                AND (m.from_period IS NULL OR f.dated >= m.from_period)
                AND (m.to_period IS NULL OR f.dated <= m.to_period)))
    ORDER BY f.id,
             m.company_id <> f.company_id,
             m.path_pattern IS NULL AND m.document_type IS NULL AND m.column_pattern IS NULL,
             m.id
)
SELECT
    w.company_id,
    w.kpi,
    w.column_header,
    COUNT(*) AS cells,
    MIN(w.url) AS sample_url
FROM winners w
-- The company's definition, else the global one.
JOIN LATERAL (
    SELECT d2.unit, d2.category
    FROM config.kpi_definitions d2
    WHERE d2.kpi = w.kpi AND d2.company_id IN (0, w.company_id)
    ORDER BY d2.company_id DESC
    LIMIT 1
) def ON def.category <> 'input' AND CASE
    WHEN def.unit = 'percent' THEN w.unit = 'percent'
        OR (w.unit IN ('ratio', 'bps') AND w.scale IS NOT NULL)
    ELSE w.unit NOT IN ('percent', 'bps')
END
WHERE w.kpi <> 'ignore'
  AND NOT EXISTS (
      SELECT 1 FROM derived.kpi_facts_normalized k WHERE k.document_cell_id = w.id
  )
GROUP BY w.company_id, w.kpi, w.column_header
ORDER BY w.company_id, cells DESC
LIMIT 100;

\echo '--- Missing quarters inside a KPI series ---'
WITH series AS (
    SELECT
        company_id, kpi, axis, member,
        MIN(fiscal_year * 4 + fiscal_quarter - 1) AS first_q,
        MAX(fiscal_year * 4 + fiscal_quarter - 1) AS last_q
    FROM derived.quarterly_kpis
    WHERE category <> 'input'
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
    WHERE category <> 'input'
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
-- is the first print. One print that is the other rounded to its own last
-- digit, within half a unit of it, is no disagreement: Costco's MD&A prints
-- the release's 4.5% comparable sales as 4%, and prose "$1.5 billion" for
-- 1,460 million. The rounded print keeps two significant digits, so 40%
-- is no rounding of 44% and $0 none of $0.08 a share; a percentage may round
-- to a whole one, 0% included.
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
  AND d.category <> 'input'
  AND abs(d.value - k.value) > 0.005 * greatest(abs(k.value), 1)
  AND NOT EXISTS (
      SELECT 1
      FROM (VALUES (d.value, k.value), (k.value, d.value)) AS p (rounded, exact)
      CROSS JOIN generate_series(-12, 2) AS n
      WHERE p.rounded = round(p.rounded, n)
        AND (
            abs(p.rounded) >= 10 ^ (1 - n)
            OR (n >= 0 AND (
                SELECT u.unit
                FROM config.kpi_definitions u
                WHERE u.kpi = d.kpi AND u.company_id IN (0, d.company_id)
                ORDER BY u.company_id DESC
                LIMIT 1
            ) = 'percent')
        )
        AND abs(p.rounded - p.exact) <= 0.5 * 10 ^ (-n)
  )
ORDER BY d.company_id, d.kpi, d.fiscal_year, d.fiscal_quarter, d.published_date
LIMIT 200;

\echo '--- KPI slots filled from a later document that restated the period ---'
-- A slot no document of the period printed takes a later document's print
-- (_with_own_period in filings/kpis/stages/normalized.py: a document is the
-- period's own where the company's next fiscal quarter had not ended at its
-- publication). Where that later document also reprints another figure of
-- the period, the same KPI on another cut or a KPI whose key holds the
-- slot's (systems_backlog beside systems_backlog_units), 5 percent or more
-- off the print the period's own documents gave it, it stands on another
-- basis, and the period mixes two. Moody's fourth-quarter 2008 release
-- recasts 2007 on its new segments: Public, Project and Infrastructure
-- Finance, which no 2007 document printed, shows its figure, beside a
-- Corporate Finance the release reprints at 411.5 million where the 2007
-- 10-K printed 465.4. A smaller restatement (ASML's 2004 table reprinting
-- the Q1 2003 backlog at EUR 889 million against 870, and giving its 93
-- units) is mostly a revision, and is not listed. Read the later document: a
-- recast segment or definition is explained by naming it, a figure the
-- period's own documents print and nothing read is a mapping or a prose
-- fact to add, a misread column a parser fix.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py): its filter outside the query
    -- never reaches a materialized CTE. NULL under plain psql: every company.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
k AS (
    SELECT f.*
    FROM derived.kpi_facts_normalized f, scope
    WHERE (scope.companies IS NULL OR f.company_id = ANY(scope.companies))
      AND f.category <> 'input'
),
-- A quarter ends on the date most of its quarter and year rows print, the
-- earliest of a tie, as the stage reads it.
quarter_end AS (
    SELECT company_id, fiscal_year, fiscal_quarter,
           mode() WITHIN GROUP (ORDER BY period_end) AS quarter_end
    FROM k
    WHERE period_months IN (3, 12) AND period_end IS NOT NULL
    GROUP BY company_id, fiscal_year, fiscal_quarter
),
-- The end of the next fiscal quarter: its rows' end, else its filing's,
-- else three months after the quarter's own end (the stage asks the fiscal
-- calendar, which estimates a quarter before XBRL), else the next end any
-- later quarter's rows print. A quarter of balances only (ASML's Q2 2003)
-- is no reason to run on to the quarter after it.
next_end AS (
    SELECT q.company_id, q.fiscal_year, q.fiscal_quarter,
           coalesce(
               n.quarter_end,
               (SELECT min(f.fiscal_period_end) FROM core.filings f
                WHERE f.company_id = q.company_id AND f.id > 0
                  AND f.form_type IN ('10-K', '10-K/A', '10-Q', '10-Q/A', '20-F', '20-F/A')
                  AND f.fiscal_year = q.next_year AND f.fiscal_quarter = q.next_quarter),
               (e.quarter_end + interval '3 months')::date,
               min(e.quarter_end) OVER (
                   PARTITION BY q.company_id
                   ORDER BY q.fiscal_year, q.fiscal_quarter
                   ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING
               )
           ) AS next_end
    FROM (
        SELECT DISTINCT company_id, fiscal_year, fiscal_quarter,
               CASE WHEN fiscal_quarter < 4 THEN fiscal_year ELSE fiscal_year + 1 END AS next_year,
               CASE WHEN fiscal_quarter < 4 THEN fiscal_quarter + 1 ELSE 1 END AS next_quarter
        FROM k
    ) q
    LEFT JOIN quarter_end e USING (company_id, fiscal_year, fiscal_quarter)
    LEFT JOIN quarter_end n
      ON n.company_id = q.company_id AND n.fiscal_year = q.next_year
     AND n.fiscal_quarter = q.next_quarter
),
-- Each print with whether it is its period's own, and the value its
-- slot's own winner holds. Windows, not joins: the scope filter leaves the
-- planner no estimate of the rows, and joined it picks nested loops.
placed AS (
    SELECT k.*,
           (n.next_end IS NULL OR n.next_end >= k.published_date) AS own
    FROM k
    JOIN next_end n USING (company_id, fiscal_year, fiscal_quarter)
),
slotted AS (
    SELECT p.*,
           max(p.value) FILTER (WHERE NOT p.is_duplicate AND p.own AND p.value <> 0)
               OVER (PARTITION BY p.company_id, p.kpi, p.axis, p.member,
                     p.fiscal_year, p.fiscal_quarter, p.period_months) AS own_value
    FROM placed p
),
-- A document's reprints of the period 5 percent or more off its own
-- documents' figures. Prose has no document id, so a document is its id
-- or, for prose, its URL.
restating AS (
    SELECT s.*,
           jsonb_agg(jsonb_build_object(
               'kpi', s.kpi, 'member', s.member,
               'own', s.own_value, 'reprinted', s.value,
               'gap', abs(s.value - s.own_value) / abs(s.own_value)))
               FILTER (WHERE s.is_duplicate AND s.own_value IS NOT NULL
                       AND abs(s.value - s.own_value) >= 0.05 * abs(s.own_value))
               OVER (PARTITION BY s.company_id,
                     coalesce(s.document_id::text, s.source_url), s.fiscal_year,
                     s.fiscal_quarter, s.period_months) AS restated
    FROM slotted s
    WHERE s.document_id IS NOT NULL OR s.source_url IS NOT NULL
)
SELECT
    r.company_id, r.kpi, r.axis, r.member, r.fiscal_year, r.fiscal_quarter,
    r.period_months, r.value AS shown_value, r.published_date AS shown_published,
    x.sibling_kpi, x.sibling_member, x.sibling_own_value, x.sibling_reprinted,
    round(100 * x.gap, 1) AS gap_percent, x.siblings_restated, r.source_url AS shown_url
FROM restating r
CROSS JOIN LATERAL (
    -- Siblings of the slot's KPI: its own, and one whose key holds its key
    -- or that its key holds (systems_backlog, systems_backlog_units).
    SELECT e ->> 'kpi' AS sibling_kpi,
           e ->> 'member' AS sibling_member,
           (e ->> 'own')::numeric AS sibling_own_value,
           (e ->> 'reprinted')::numeric AS sibling_reprinted,
           (e ->> 'gap')::numeric AS gap,
           count(*) OVER () AS siblings_restated
    FROM jsonb_array_elements(r.restated) e
    WHERE e ->> 'kpi' = r.kpi
       OR e ->> 'kpi' LIKE r.kpi || '\_%'
       OR r.kpi LIKE (e ->> 'kpi') || '\_%'
    ORDER BY (e ->> 'gap')::numeric DESC
    LIMIT 1
) x
WHERE NOT r.is_duplicate
  AND NOT r.own
  AND r.source IN ('table', 'company_facts', 'extracted')
  AND r.restated IS NOT NULL
ORDER BY r.company_id, r.kpi, r.axis, r.member, r.fiscal_year, r.fiscal_quarter,
         r.period_months
LIMIT 200;

\echo '--- Anchor KPIs that do not tie to XBRL ---'
-- An anchor (revenue, operating or net income: a KPI with check_prints)
-- whose documents print it, none within 0.5 percent of the statement tables'
-- figure. kpi_facts_normalized holds both: the statement row (source
-- 'statement', net income as the parent's share) and every table's print,
-- so the closest print is shown. Prose rounds ("$2.3 billion") and is left
-- out. A miss means a column was placed in
-- the wrong period or read at the wrong scale, or a mapping caught the wrong
-- row. A calculated statement quarter that misses is usually a restated year
-- less nine months as filed: see source_type.
-- The closest print is one hash join and DISTINCT ON: a lateral lookup per
-- statement row read each company's prints again for every row.
WITH closest AS (
    SELECT DISTINCT ON (s.id)
        s.company_id,
        s.kpi,
        s.fiscal_year,
        s.fiscal_quarter,
        s.period_months,
        p.value AS release_value,
        s.value AS xbrl_value,
        s.source_type,
        p.source,
        p.source_url
    FROM derived.kpi_facts_normalized s
    JOIN derived.kpi_facts_normalized p
      ON p.company_id = s.company_id
     AND p.kpi = s.kpi
     AND p.fiscal_year = s.fiscal_year
     AND p.fiscal_quarter = s.fiscal_quarter
     AND p.period_months = s.period_months
     AND p.axis = ''
     AND p.source IN ('table', 'company_facts')
    WHERE s.source = 'statement'
      -- A reprint of a period before the first filing is no first print.
      AND s.source_quote NOT LIKE '%, as reprinted in the %'
      AND s.axis = ''
    ORDER BY s.id, abs(p.value - s.value), p.published_date, p.source_url
)
SELECT c.*
FROM closest c
-- The company's definition, else the global one: both would list a row twice.
JOIN LATERAL (
    SELECT d.check_prints
    FROM config.kpi_definitions d
    WHERE d.kpi = c.kpi AND d.company_id IN (0, c.company_id)
    ORDER BY d.company_id DESC
    LIMIT 1
) def ON def.check_prints
WHERE abs(c.release_value - c.xbrl_value) > 0.005 * greatest(abs(c.xbrl_value), 1)
ORDER BY c.company_id, c.kpi, c.fiscal_year, c.fiscal_quarter, c.period_months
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
  AND y.category <> 'input'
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
    WHERE category <> 'input'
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
