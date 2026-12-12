-- Holes in otherwise continuous series. A gap in the middle of a series means a
-- concept was renamed, deduped away, or the filing was never ingested.

\echo '--- Missing fiscal years inside a yearly series ---'
WITH span AS (
    SELECT
        company_id,
        statement,
        normalized_label,
        axis,
        member,
        MIN(fiscal_year) AS first_year,
        MAX(fiscal_year) AS last_year,
        COUNT(*) AS years
    FROM derived.yearly_financials
    WHERE NOT is_abstract
    GROUP BY company_id, statement, normalized_label, axis, member
)
SELECT
    s.company_id,
    s.statement,
    s.normalized_label,
    s.axis,
    s.member,
    y.fiscal_year AS missing_fiscal_year
FROM span s
CROSS JOIN LATERAL generate_series(s.first_year, s.last_year) AS y(fiscal_year)
WHERE s.years > 1
  AND NOT EXISTS (
      SELECT 1
      FROM derived.yearly_financials yf
      WHERE yf.company_id = s.company_id
        AND yf.statement = s.statement
        AND yf.normalized_label = s.normalized_label
        AND yf.axis = s.axis
        AND yf.member = s.member
        AND yf.fiscal_year = y.fiscal_year
  )
ORDER BY s.company_id, s.statement, s.normalized_label, y.fiscal_year
LIMIT 100;

\echo '--- Missing quarters inside a quarterly series ---'
WITH indexed AS (
    SELECT
        company_id,
        statement,
        normalized_label,
        axis,
        member,
        fiscal_year * 4 + fiscal_quarter - 1 AS quarter_index
    FROM derived.quarterly_financials
    WHERE NOT is_abstract
),
span AS (
    SELECT
        company_id,
        statement,
        normalized_label,
        axis,
        member,
        MIN(quarter_index) AS first_quarter,
        MAX(quarter_index) AS last_quarter,
        COUNT(*) AS quarters
    FROM indexed
    GROUP BY company_id, statement, normalized_label, axis, member
)
SELECT
    s.company_id,
    s.statement,
    s.normalized_label,
    s.axis,
    s.member,
    g.quarter_index / 4 AS missing_fiscal_year,
    g.quarter_index % 4 + 1 AS missing_fiscal_quarter
FROM span s
CROSS JOIN LATERAL
    generate_series(s.first_quarter, s.last_quarter) AS g(quarter_index)
WHERE s.quarters > 1
  AND NOT EXISTS (
      SELECT 1
      FROM indexed i
      WHERE i.company_id = s.company_id
        AND i.statement = s.statement
        AND i.normalized_label = s.normalized_label
        AND i.axis = s.axis
        AND i.member = s.member
        AND i.quarter_index = g.quarter_index
  )
ORDER BY
    s.company_id,
    s.statement,
    s.normalized_label,
    missing_fiscal_year,
    missing_fiscal_quarter
LIMIT 100;

\echo '--- Fiscal periods holding rows of two period ends ---'
-- A fiscal quarter or year ends on one date. Rows of another date in it are
-- a column printed for another period placed in its filing's period (a
-- 10-Q's year-end balance in its own quarter), and the period they belong
-- to is missing them. Not a defect where both dates are a 52/53-week
-- filer's same period end printed a few days apart; none is expected.
WITH quarters AS (
    SELECT company_id, 'quarterly' AS granularity, fiscal_year, fiscal_quarter,
           period_end, COUNT(*) AS n_rows
    FROM derived.quarterly_financials
    GROUP BY company_id, fiscal_year, fiscal_quarter, period_end
    UNION ALL
    SELECT company_id, 'yearly', fiscal_year, NULL, period_end, COUNT(*)
    FROM derived.yearly_financials
    GROUP BY company_id, fiscal_year, period_end
)
SELECT
    company_id,
    granularity,
    fiscal_year,
    fiscal_quarter,
    string_agg(period_end::text || ' (' || n_rows || ' rows)', ', ' ORDER BY period_end)
        AS period_ends
FROM quarters
GROUP BY company_id, granularity, fiscal_year, fiscal_quarter
HAVING COUNT(*) > 1
ORDER BY company_id, granularity, fiscal_year, fiscal_quarter
LIMIT 100;

\echo '--- Period ends placed in two fiscal periods ---'
-- One date closes one fiscal quarter. A date whose rows sit in two (company,
-- fiscal year, quarter) is a column of another filing placed by its
-- filing's period instead of its own. Not a defect only for a date no
-- filing of the company closed, where the gap rule placed it.
WITH placed AS (
    SELECT company_id, 'quarterly' AS granularity, period_end, fiscal_year,
           fiscal_quarter, COUNT(*) AS n_rows
    FROM derived.quarterly_financials
    GROUP BY company_id, period_end, fiscal_year, fiscal_quarter
    UNION ALL
    SELECT company_id, 'yearly', period_end, fiscal_year, NULL, COUNT(*)
    FROM derived.yearly_financials
    GROUP BY company_id, period_end, fiscal_year
)
SELECT
    company_id,
    granularity,
    period_end,
    string_agg(
        'FY' || fiscal_year || coalesce(' Q' || fiscal_quarter, '')
            || ' (' || n_rows || ' rows)',
        ', ' ORDER BY fiscal_year, fiscal_quarter
    ) AS fiscal_periods
FROM placed
GROUP BY company_id, granularity, period_end
HAVING COUNT(*) > 1
ORDER BY company_id, granularity, period_end
LIMIT 100;
