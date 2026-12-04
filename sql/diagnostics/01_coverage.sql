-- Coverage: what has actually been ingested, and which periods are missing.
-- Run this first: normalization problems are often just missing filings.
-- Shell-company filings (a SPAC before its merger) are left out of the
-- refresh, so they are left out here too and listed on their own last.

\echo '--- Filings and facts per company, form and fiscal year ---'
SELECT
    c.id AS company_id,
    c.name,
    f.form_type,
    f.fiscal_year,
    COUNT(DISTINCT f.id) AS filings,
    COUNT(ff.id) AS facts
FROM core.companies c
JOIN core.filings f ON f.company_id = c.id
LEFT JOIN sec.financial_facts ff ON ff.filing_id = f.id
WHERE NOT f.is_shell
GROUP BY c.id, c.name, f.form_type, f.fiscal_year
ORDER BY c.id, f.form_type, f.fiscal_year;

\echo '--- Fiscal years with no annual report between the first and last ---'
WITH span AS (
    SELECT
        company_id,
        MIN(fiscal_year) AS first_year,
        MAX(fiscal_year) AS last_year
    FROM core.filings
    WHERE form_type IN ('10-K', '10-K/A', '20-F', '20-F/A')
      AND NOT is_shell
    GROUP BY company_id
)
SELECT
    s.company_id,
    y.fiscal_year AS missing_fiscal_year
FROM span s
CROSS JOIN LATERAL generate_series(s.first_year, s.last_year) AS y(fiscal_year)
WHERE NOT EXISTS (
    SELECT 1
    FROM core.filings f
    WHERE f.company_id = s.company_id
      AND f.form_type IN ('10-K', '10-K/A', '20-F', '20-F/A')
      AND f.fiscal_year = y.fiscal_year
      AND NOT f.is_shell
)
ORDER BY s.company_id, y.fiscal_year;

\echo '--- Filings that produced no facts (parser or source data problem) ---'
SELECT
    f.company_id,
    f.number AS accession_number,
    f.form_type,
    f.fiscal_period_end,
    f.public_url
FROM core.filings f
LEFT JOIN sec.financial_facts ff ON ff.filing_id = f.id
WHERE ff.id IS NULL
  AND NOT f.is_shell
ORDER BY f.company_id, f.fiscal_period_end;

\echo '--- Shell-company filings the refresh skips (dei:EntityShellCompany) ---'
SELECT
    f.company_id,
    f.number AS accession_number,
    f.form_type,
    f.fiscal_period_end,
    COUNT(ff.id) AS facts
FROM core.filings f
LEFT JOIN sec.financial_facts ff ON ff.filing_id = f.id
WHERE f.is_shell
GROUP BY f.company_id, f.number, f.form_type, f.fiscal_period_end
ORDER BY f.company_id, f.fiscal_period_end;
