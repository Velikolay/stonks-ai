-- Override rows that match nothing the refresh read.
-- An override that names a concept, member or fact no filing carries does
-- nothing and says nothing: a typo in a qname, a row under another
-- company's id (amzn: members under Microsoft's), a period bound that
-- excludes every fact. Each section lists such rows with the company that
-- owns them; global rows (company 0) are listed when no company has a
-- match, and show under COMPANY_IDS=0. Rows of a company not yet ingested
-- (pinned in company-ids.csv, no filings) are left out: they were written
-- ahead. Read why a row was written before deleting it: a filer can stop
-- reporting a concept, and the row still documents the earlier years.

\echo '--- Concept overrides whose concept no fact of the company reports on that statement ---'
-- Section headers (is_abstract) and the subtotals other rows name as their
-- parent_concept or abstract_concept are synthetic by design and left out.
-- A concept is reported when a raw fact carries it or a fact override
-- rewrote a fact onto it (financial_facts_overridden holds only those).
WITH reported AS (
    SELECT DISTINCT ff.company_id, ff.statement, ff.concept
    FROM raw.financial_facts ff
    JOIN core.filings f ON f.id = ff.filing_id AND NOT f.is_shell
    UNION
    SELECT DISTINCT company_id, statement, concept
    FROM derived.financial_facts_overridden
)
SELECT
    o.company_id,
    o.statement,
    o.concept,
    o.normalized_label,
    o.parent_concept
FROM config.concept_normalization_overrides o
WHERE NOT o.is_abstract
  AND (o.is_global
       OR EXISTS (SELECT 1 FROM core.filings f WHERE f.company_id = o.company_id))
  AND NOT EXISTS (
      SELECT 1 FROM reported r
      WHERE r.concept = o.concept
        AND r.statement = o.statement
        AND (o.is_global OR r.company_id = o.company_id)
  )
  AND NOT EXISTS (
      SELECT 1 FROM config.concept_normalization_overrides p
      WHERE p.statement = o.statement
        AND (o.is_global OR p.company_id = o.company_id)
        AND o.concept IN (p.parent_concept, p.abstract_concept)
  )
ORDER BY o.company_id, o.statement, o.concept;

\echo '--- Dimension overrides whose axis, member and member label no fact carries ---'
-- Matched as dimension_normalization matches them: on the axis, and on the
-- member and member label where set, against every member the stage read
-- (after fact overrides and after an axis total moved onto its real slice).
-- Raw facts are not read: a row keyed on a member the refresh moves first
-- ("Operating Segments - Indices" on ConsolidationItemsAxis) does nothing.
WITH members AS (
    SELECT DISTINCT company_id, axis, member, member_label
    FROM derived.dimension_normalization
)
SELECT
    o.company_id,
    o.id,
    o.axis,
    o.member,
    o.member_label,
    o.normalized_axis_label,
    o.normalized_member_label
FROM config.dimension_normalization_overrides o
WHERE (o.is_global
       OR EXISTS (SELECT 1 FROM core.filings f WHERE f.company_id = o.company_id))
  AND NOT EXISTS (
      SELECT 1 FROM members m
      WHERE m.axis = o.axis
        AND (o.is_global OR m.company_id = o.company_id)
        AND (o.member IS NULL OR m.member = o.member)
        AND (o.member_label IS NULL OR m.member_label = o.member_label)
  )
ORDER BY o.company_id, o.axis, o.member, o.member_label;

\echo '--- Fact overrides that rewrote or cloned no fact ---'
-- financial_facts_overridden names the override each fact took. A row is
-- also listed where every fact it matches took a more specific row (a
-- company's beats a global one): it is shadowed, and does nothing either.
SELECT
    o.company_id,
    o.id,
    o.concept,
    o.statement,
    o.axis,
    o.member,
    o.label,
    o.form_type,
    o.from_period,
    o.to_period,
    o.from_filing_period,
    o.to_filing_period,
    o.to_concept,
    o.action
FROM config.financial_facts_overrides o
WHERE (o.is_global
       OR EXISTS (SELECT 1 FROM core.filings f WHERE f.company_id = o.company_id))
  AND NOT EXISTS (
      SELECT 1 FROM derived.financial_facts_overridden fo
      WHERE fo.fact_override_id = o.id
  )
ORDER BY o.company_id, o.id;

\echo '--- Rewrites that name no row of the layer they edit ---'
-- A set or add names its own row, which the layer holds after the rewrite
-- at the value it sets. A delete leaves no row behind (a Q4 EPS delete
-- leaves its period empty), so it is checked by its parts: the layer holds
-- the line on that axis and member in some period, and some line of the
-- company at that period end.
WITH layer AS (
    SELECT 'quarterly' AS granularity, company_id, statement, normalized_label,
           axis, member, period_end, value
    FROM derived.quarterly_financials
    UNION ALL
    SELECT 'yearly', company_id, statement, normalized_label, axis, member,
           period_end, value
    FROM derived.yearly_financials
)
SELECT
    r.company_id,
    r.statement,
    r.normalized_label,
    r.axis,
    r.member,
    r.period_end,
    r.granularity,
    r.action,
    r.value
FROM config.financial_rewrites r
WHERE EXISTS (SELECT 1 FROM core.filings f WHERE f.company_id = r.company_id)
  AND CASE
      WHEN r.action = 'delete' THEN NOT (
          EXISTS (
              SELECT 1 FROM layer l
              WHERE l.granularity = r.granularity
                AND l.company_id = r.company_id
                AND l.statement = r.statement
                AND l.normalized_label = r.normalized_label
                AND l.axis = r.axis
                AND l.member = r.member
          )
          AND EXISTS (
              SELECT 1 FROM layer l
              WHERE l.granularity = r.granularity
                AND l.company_id = r.company_id
                AND l.period_end = r.period_end
          )
      )
      ELSE NOT EXISTS (
          SELECT 1 FROM layer l
          WHERE l.granularity = r.granularity
            AND l.company_id = r.company_id
            AND l.statement = r.statement
            AND l.normalized_label = r.normalized_label
            AND l.axis = r.axis
            AND l.member = r.member
            AND l.period_end = r.period_end
            AND l.value = r.value
      )
  END
ORDER BY r.company_id, r.granularity, r.period_end;

\echo '--- Ratio input rows whose concept or KPI no line of the company carries ---'
-- ratio-input-sources.csv: a statement row whose concept no undimensioned
-- line of the statement tables carries on its statement, within its years,
-- or a kpi or tagged row whose key no undimensioned KPI series has. A global row is
-- listed when no company has a match. A company row that repeats a global
-- row is not listed: a company's rows replace the global ones for an input,
-- so restating the global concepts beside its own is how it keeps them. An
-- input read by another input, a line of the published lines and a none row
-- match nothing to check.
WITH lines AS (
    SELECT DISTINCT company_id, statement, concept, fiscal_year
    FROM derived.yearly_financials
    WHERE coalesce(axis, '') = '' AND NOT is_abstract
    UNION
    SELECT DISTINCT company_id, statement, concept, fiscal_year
    FROM derived.quarterly_financials
    WHERE coalesce(axis, '') = '' AND NOT is_abstract
),
kpis AS (
    SELECT DISTINCT company_id, kpi FROM derived.quarterly_kpis
    WHERE coalesce(axis, '') = '' AND coalesce(member, '') = ''
    UNION
    SELECT DISTINCT company_id, kpi FROM derived.yearly_kpis
    WHERE coalesce(axis, '') = '' AND coalesce(member, '') = ''
)
SELECT o.company_id,
       o.input,
       o.alternative,
       o.source,
       o.statement,
       o.concept,
       o.from_year,
       o.to_year
FROM config.ratio_input_sources o
WHERE o.source IN ('statement', 'kpi', 'tagged')
  AND (o.company_id = 0
       OR EXISTS (SELECT 1 FROM core.filings f WHERE f.company_id = o.company_id))
  AND NOT EXISTS (
      SELECT 1 FROM config.ratio_input_sources g
      WHERE o.company_id <> 0 AND g.company_id = 0
        AND g.input = o.input AND g.source = o.source
        AND g.statement IS NOT DISTINCT FROM o.statement
        AND g.concept = o.concept
  )
  AND NOT EXISTS (
      SELECT 1 FROM lines l
      WHERE o.source = 'statement'
        AND l.statement = o.statement AND l.concept = o.concept
        AND (o.company_id = 0 OR l.company_id = o.company_id)
        AND l.fiscal_year BETWEEN coalesce(o.from_year, l.fiscal_year)
                              AND coalesce(o.to_year, l.fiscal_year)
  )
  AND NOT EXISTS (
      SELECT 1 FROM kpis k
      WHERE o.source IN ('kpi', 'tagged') AND k.kpi = o.concept
        AND (o.company_id = 0 OR k.company_id = o.company_id)
  )
ORDER BY o.company_id, o.input, o.alternative, o.concept;
