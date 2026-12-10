-- Flow metrics should reconcile: four quarters must sum to the annual figure.
-- Instant stocks (period NULL on the source fact) are excluded via join.
-- Label filter still drops SoE begin/end rows that are mis-tagged as duration.
-- Weighted-average share counts are duration but non-additive, so listed
-- explicitly. EPS stays in this check (YTD-differenced for quarterly presentation).
-- A per-share quarter filed before a stock split counts the old shares, so
-- per-share amounts are compared on the count before every split
-- (filings/refresh/rules/splits.py), and the quarters' total is shown on
-- the 10-K's count. A line is per-share when any of its rows is, headers aside.
--
-- Tolerance is 0.5% of the annual value, or three rounding units.

\echo '--- Fiscal years where four quarters do not sum to the 10-K figure ---'
WITH splits_before AS (
    -- Shares per share before every split, by each filing's count.
    SELECT f.id AS filing_id,
           COALESCE(ROUND(EXP(SUM(LN(s.new_shares::numeric / s.old_shares))), 6), 1) AS factor
    FROM core.filings f
    LEFT JOIN derived.filing_splits s
        ON s.company_id = f.company_id AND s.effective_date <= f.filing_date
       AND s.is_applied
    GROUP BY f.id
),
per_share_lines AS (
    SELECT DISTINCT company_id, statement, normalized_label, axis, member
    FROM derived.quarterly_financials
    WHERE NOT is_abstract
      AND (lower(coalesce(unit, '')) LIKE '%pershare'
           OR lower(coalesce(unit, '')) = 'usdeps'
           OR split_part(coalesce(concept, ''), ':', 2) ~* '(^EarningsPerShare|PerShare$)')
),
quarters AS (
    SELECT
        q.company_id,
        q.statement,
        q.normalized_label,
        q.axis,
        q.member,
        q.fiscal_year,
        SUM(q.value * CASE WHEN per_share THEN sb.factor ELSE 1 END) AS first_count_total,
        bool_or(per_share) AS per_share,
        COUNT(*) AS quarter_count,
        array_agg(DISTINCT q.source_type) AS source_types
    FROM derived.quarterly_financials q
    JOIN derived.financial_facts_normalized ff ON ff.id = q.id
    JOIN splits_before sb ON sb.filing_id = q.filing_id
    LEFT JOIN per_share_lines psl
        ON psl.company_id = q.company_id
       AND psl.statement = q.statement
       AND psl.normalized_label = q.normalized_label
       AND psl.axis = q.axis
       AND psl.member = q.member
    CROSS JOIN LATERAL (SELECT psl.company_id IS NOT NULL AS per_share) ps
    WHERE NOT q.is_abstract
      AND q.value IS NOT NULL
      AND q.statement <> 'Balance Sheet'
      AND ff.period IS NOT NULL
      AND split_part(q.concept, ':', 2) !~* '^WeightedAverage\w*Share'
      AND q.normalized_label !~* 'beginning|ending balance|end of period'
    GROUP BY q.company_id, q.statement, q.normalized_label, q.axis, q.member, q.fiscal_year
)
SELECT
    y.company_id,
    y.statement,
    y.normalized_label,
    y.axis,
    y.member,
    y.fiscal_year,
    y.value AS annual_value,
    q.quarterly_total,
    y.value - q.quarterly_total AS difference,
    q.source_types
FROM derived.yearly_financials y
JOIN quarters q0
    USING (company_id, statement, normalized_label, axis, member, fiscal_year)
JOIN splits_before ysb ON ysb.filing_id = y.filing_id
CROSS JOIN LATERAL (
    SELECT trim_scale(ROUND(
               q0.first_count_total / CASE WHEN q0.per_share THEN ysb.factor ELSE 1 END, 6
           )) AS quarterly_total,
           q0.quarter_count,
           q0.source_types
) q
WHERE NOT y.is_abstract
  AND y.value IS NOT NULL
  AND q.quarter_count = 4
  -- Each printed quarter is rounded on its own, so Q1-Q3 and a Q4 taken
  -- from the nine months may miss the 10-K by a rounding unit apiece.
  AND ABS(y.value - q.quarterly_total) > GREATEST(
      ABS(y.value) * 0.005,
      3 * CASE
          WHEN y.value % 1000000 = 0 THEN 1000000
          WHEN y.value % 1000 = 0 THEN 1000
          ELSE 1
      END
  )
ORDER BY ABS(y.value - q.quarterly_total) DESC
LIMIT 50;

\echo '--- Fiscal years that do not have exactly four quarters ---'
SELECT
    company_id,
    statement,
    normalized_label,
    axis,
    member,
    fiscal_year,
    COUNT(*) AS quarter_count,
    array_agg(fiscal_quarter ORDER BY fiscal_quarter) AS quarters
FROM derived.quarterly_financials
WHERE NOT is_abstract
  AND statement <> 'Balance Sheet'
  -- A member a restatement dropped keeps its original value and shows none.
  AND (value IS NOT NULL OR original_value IS NULL)
GROUP BY company_id, statement, normalized_label, axis, member, fiscal_year
HAVING COUNT(*) <> 4
ORDER BY company_id, statement, normalized_label, fiscal_year
LIMIT 50;
