-- Data issues a reader or an agent reported and nobody has closed yet. Each
-- is work for the skill of its area: fix-statements, fix-segments or
-- fix-kpis (review-company says how to work and close one).
--
-- value_now is what the presentation layer holds for the issue's line or
-- KPI, cut, kind and period today (for guidance, the last issue before the
-- result, at its point or midpoint), beside the value the reporter saw:
-- when the two differ, a fix may already have landed and the issue needs
-- checking, not fixing. It is null for an issue with no period, and for a
-- gap.

\echo '--- Open reported issues ---'
SELECT
    i.id,
    i.company_id,
    i.area,
    i.issue_type,
    i.statement,
    i.metric,
    i.axis,
    i.member,
    i.kind,
    i.granularity,
    i.fiscal_year,
    i.fiscal_quarter,
    i.period_end,
    i.value AS value_reported,
    now_.value AS value_now,
    i.expected_value,
    i.source_kind,
    i.source_ref,
    i.source_quote,
    i.source_url,
    i.note,
    i.detected_by,
    i.created_at
FROM review.data_issues i
LEFT JOIN LATERAL (
    SELECT v.value
    FROM (
        SELECT q.value
        FROM derived.quarterly_kpis q
        WHERE i.area = 'kpi' AND COALESCE(i.kind, 'actual') = 'actual'
          AND i.granularity = 'quarterly'
          AND q.company_id = i.company_id AND q.kpi = i.metric
          AND q.axis = i.axis AND q.member = i.member
          AND q.fiscal_year = i.fiscal_year AND q.fiscal_quarter = i.fiscal_quarter
        UNION ALL
        SELECT y.value
        FROM derived.yearly_kpis y
        WHERE i.area = 'kpi' AND COALESCE(i.kind, 'actual') = 'actual'
          AND i.granularity = 'yearly'
          AND y.company_id = i.company_id AND y.kpi = i.metric
          AND y.axis = i.axis AND y.member = i.member
          AND y.fiscal_year = i.fiscal_year
        UNION ALL
        SELECT COALESCE(g.point, (g.low + g.high) / 2)
        FROM derived.kpi_guidance g
        WHERE i.area = 'kpi' AND i.kind = 'guidance' AND g.is_latest
          AND g.company_id = i.company_id AND g.kpi = i.metric
          AND g.axis = i.axis AND g.member = i.member
          AND g.fiscal_year = i.fiscal_year
          AND g.fiscal_quarter IS NOT DISTINCT FROM i.fiscal_quarter
        UNION ALL
        SELECT q.value
        FROM derived.quarterly_financials q
        WHERE i.area IN ('statement', 'segment') AND i.granularity = 'quarterly'
          AND q.company_id = i.company_id AND q.statement = i.statement
          AND q.normalized_label = i.metric
          AND COALESCE(q.axis, '') = i.axis AND COALESCE(q.member, '') = i.member
          AND q.fiscal_year = i.fiscal_year AND q.fiscal_quarter = i.fiscal_quarter
        UNION ALL
        SELECT y.value
        FROM derived.yearly_financials y
        WHERE i.area IN ('statement', 'segment') AND i.granularity = 'yearly'
          AND y.company_id = i.company_id AND y.statement = i.statement
          AND y.normalized_label = i.metric
          AND COALESCE(y.axis, '') = i.axis AND COALESCE(y.member, '') = i.member
          AND y.fiscal_year = i.fiscal_year
    ) v
    LIMIT 1
) now_ ON true
WHERE i.status = 'open'
ORDER BY i.company_id, i.area, i.metric, i.fiscal_year, i.fiscal_quarter
LIMIT 200;
