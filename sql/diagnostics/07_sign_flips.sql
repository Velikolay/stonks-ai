-- Sign instability. Normalization flips signs using the concept weight, so a
-- series that changes sign between periods usually has a weight override that
-- applies to only some of its concepts.

\echo '--- Yearly series whose sign flips between consecutive periods ---'
WITH signed AS (
    SELECT
        company_id,
        statement,
        normalized_label,
        axis,
        member,
        fiscal_year,
        concept,
        value,
        LAG(value) OVER (
            PARTITION BY company_id, statement, normalized_label, axis, member
            ORDER BY fiscal_year
        ) AS previous_value,
        LAG(fiscal_year) OVER (
            PARTITION BY company_id, statement, normalized_label, axis, member
            ORDER BY fiscal_year
        ) AS previous_fiscal_year
    FROM derived.yearly_financials
    WHERE NOT is_abstract
      AND value IS NOT NULL
      AND value <> 0
)
SELECT
    company_id,
    statement,
    normalized_label,
    axis,
    member,
    concept,
    previous_fiscal_year,
    previous_value,
    fiscal_year,
    value
FROM signed
WHERE previous_value IS NOT NULL
  AND SIGN(value) <> SIGN(previous_value)
ORDER BY company_id, statement, normalized_label, fiscal_year
LIMIT 50;

\echo '--- Series where the same normalized label carries conflicting weights ---'
SELECT
    company_id,
    statement,
    normalized_label,
    COUNT(DISTINCT weight) AS distinct_weights,
    array_agg(DISTINCT weight) AS weights,
    array_agg(DISTINCT concept) AS concepts
FROM derived.financial_facts_normalized
WHERE NOT is_duplicate
  AND weight IS NOT NULL
GROUP BY company_id, statement, normalized_label
HAVING COUNT(DISTINCT SIGN(weight)) > 1
ORDER BY company_id, statement, normalized_label
LIMIT 50;

\echo '--- Quarters shown with the other sign from the one filed ---'
-- A year that moved onto next year's reprints can show a quarter with the
-- other sign from the one filed: one of the two filings tagged it with the
-- wrong sign, and the move follows the reprint whose sign matches the 10-K.
-- Both bases add up to the year, so confirm each against the balance sheet
-- (a working-capital change) or the line's sign in other years (NVIDIA's
-- FY2014 receivables match the balance sheet's change; Netflix's 2011
-- content additions were negative in its 10-Qs only).
SELECT
    company_id,
    statement,
    normalized_label,
    fiscal_year,
    COUNT(*) AS quarters,
    array_agg(value ORDER BY period_end) AS shown,
    array_agg(original_value ORDER BY period_end) AS filed
FROM derived.quarterly_financials
WHERE NOT is_abstract
  AND axis = ''
  AND original_value <> 0
  AND value = -original_value
  AND value = restated_value
GROUP BY company_id, statement, normalized_label, fiscal_year
ORDER BY company_id, statement, normalized_label, fiscal_year
LIMIT 50;
