-- KPI completeness: what a reader of the KPI page sees as missing, before
-- they have to say so. 17 checks that what was read is right; this file
-- checks that everything printed was read. Each section is evidence that a
-- KPI's series is short (a late start, an early stop, a gap, a missing
-- segment, a missing year) or that the documents print what a series lacks.
--
-- A row is fixed (a mapping, a document, a manual fact, an extractor fix)
-- or explained by naming the documents that do not print the figure. An
-- explained series is recorded once, as a `gap` issue on its KPI, axis and
-- member with no period, dismissed with cause `not_a_defect` and the
-- documents in its resolution: every series section below then leaves that
-- series out, and `00` keeps the reason. Reopen the issue to see it again.
-- Procedure: the fix-kpis skill, "Completeness pass".

\echo '--- KPI series short of the company span ---'
-- One row per quarterly series that is short anywhere: quarters missing
-- inside it, quarters after its last one up to the company's latest KPI
-- quarter, quarters before its first one back to the earliest quarter any
-- KPI series of the company holds, and quarters the KPI has for the company or for a sibling
-- segment (same KPI and axis) where this series has none. Walmart's
-- comparable sales by segment started in FY2023 with releases back to
-- FY2003, its non-GAAP operating income stopped three quarters early, and
-- its segment operating income held 12 of 70 quarters beside a company
-- series with all of them: all three are rows here.
WITH q AS (
    SELECT company_id, kpi, axis, member, source,
           fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis
),
latest AS (
    SELECT company_id, MAX(n) AS last_q FROM q GROUP BY company_id
),
-- The earliest quarter any KPI series of the company holds: how far back
-- its documents give KPIs at all (Walmart's releases, to FY2003).
earliest AS (
    SELECT company_id, MIN(n) AS first_q FROM q GROUP BY company_id
),
series AS (
    SELECT company_id, kpi, axis, member,
           MIN(n) AS first_q, MAX(n) AS last_q, COUNT(*) AS quarters,
           string_agg(DISTINCT source, ',') AS sources
    FROM q
    GROUP BY company_id, kpi, axis, member
),
-- Quarters another series of the same KPI has and this one lacks.
elsewhere AS (
    SELECT s.company_id, s.kpi, s.axis, s.member,
           COUNT(DISTINCT o.n) FILTER (WHERE o.member = '') AS company_has,
           COUNT(DISTINCT o.n) FILTER (WHERE o.member <> '' AND o.axis = s.axis) AS segment_has
    FROM series s
    JOIN q o
      ON o.company_id = s.company_id AND o.kpi = s.kpi
     AND NOT (o.axis = s.axis AND o.member = s.member)
    WHERE NOT EXISTS (
        SELECT 1 FROM q x
        WHERE x.company_id = s.company_id AND x.kpi = s.kpi
          AND x.axis = s.axis AND x.member = s.member AND x.n = o.n
    )
    GROUP BY s.company_id, s.kpi, s.axis, s.member
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
),
measured AS (
    SELECT
        s.company_id, s.kpi, s.axis, s.member, s.sources,
        s.first_q, s.last_q, s.quarters,
        s.last_q - s.first_q + 1 - s.quarters AS missing_inside,
        l.last_q - s.last_q AS missing_after,
        s.first_q - r.first_q AS missing_before,
        coalesce(e.company_has, 0) AS company_has_not_this,
        coalesce(e.segment_has, 0) AS segment_has_not_this
    FROM series s
    JOIN latest l ON l.company_id = s.company_id
    JOIN earliest r ON r.company_id = s.company_id
    LEFT JOIN elsewhere e
      ON e.company_id = s.company_id AND e.kpi = s.kpi
     AND e.axis = s.axis AND e.member = s.member
    WHERE NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = s.company_id AND x.metric = s.kpi
          AND x.member = s.member AND x.axis IN ('', s.axis)
    )
)
SELECT
    company_id, kpi, axis, member, sources,
    first_q / 4 || ' Q' || (first_q % 4 + 1) AS first_quarter,
    last_q / 4 || ' Q' || (last_q % 4 + 1) AS last_quarter,
    quarters,
    missing_inside,
    missing_after,
    missing_before,
    company_has_not_this,
    segment_has_not_this
FROM measured
WHERE missing_inside > 0
   OR missing_after > 0
   OR missing_before >= 4
   OR company_has_not_this > 0
   OR segment_has_not_this > 0
ORDER BY company_id,
         missing_inside + missing_after + company_has_not_this + segment_has_not_this DESC,
         kpi, axis, member
LIMIT 200;

\echo '--- Table rows naming a KPI in periods it lacks ---'
-- Row labels no mapping reads that the KPI's own quote_pattern names, with
-- cells in fiscal quarters the company's series of that KPI lacks: a table
-- prints the KPI and nothing reads it. Walmart's MD&A prints "Gross profit
-- margin as a percentage of net sales" in 44 quarters gross_margin lacks.
-- The unit must fit the KPI's (percent cells for a percent KPI, currency for
-- usd). A label for another measure that the words happen to fit (Walmart's
-- ROI "Adjusted operating income", which adds back depreciation and rent)
-- is explained by an `ignore` mapping. A cell's period end is placed on the
-- fiscal quarter a filing of the company closed within a week of it. A
-- three-month figure, a balance or a column with no span stands for that
-- quarter, and twelve months closing a fiscal year for the year (checked
-- against yearly_kpis); a trailing twelve months (Walmart's ROI
-- numerator) or a year to date stands for neither. A KPI bounded by
-- from_year and to_year (Netflix's subscribers to 2011, its paid
-- memberships from then) is looked for in its own years only.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py): its filter outside the query
    -- never reaches a materialized CTE. NULL under plain psql: every company.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
-- Every day within a week of a period end a filing of the company closed,
-- with that fiscal quarter: a cell joins on its date, not on a range.
calendar AS MATERIALIZED (
    SELECT DISTINCT company_id, day::date AS day,
           fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM core.filings, scope,
         generate_series(fiscal_period_end - 7, fiscal_period_end + 7, INTERVAL '1 day') AS day
    WHERE form_type IN ('10-K', '10-Q', '20-F') AND NOT is_shell
      AND fiscal_quarter BETWEEN 1 AND 4
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- One row per label and document first, as in 17's unmapped labels.
printed AS (
    SELECT f.company_id, btrim(f.row_label) AS row_label, f.unit, f.document_id
    FROM docs.document_cells f
    JOIN docs.source_documents d ON d.id = f.document_id, scope
    WHERE f.column_kind = 'period'
      AND f.value IS NOT NULL
      AND d.document_type <> 'xbrl'
      AND length(f.row_label) BETWEEN 3 AND 120
      AND (scope.companies IS NULL OR f.company_id = ANY(scope.companies))
    GROUP BY 1, 2, 3, 4
),
labels AS MATERIALIZED (
    SELECT company_id, row_label, unit, COUNT(*) AS documents
    FROM printed
    GROUP BY company_id, row_label, unit
    HAVING COUNT(*) >= 2
),
-- As in 17: patterns are Python's, \b is \y here, and each pattern is
-- compiled once against every label (OFFSET 0 keeps the lateral).
mapped AS MATERIALIZED (
    SELECT DISTINCT l.company_id, l.row_label
    FROM config.kpi_mappings m
    CROSS JOIN LATERAL (
        SELECT l.company_id, l.row_label
        FROM labels l
        WHERE (l.company_id = m.company_id OR m.company_id = 0)
          AND l.row_label ~* ('^(' || regexp_replace(m.row_pattern, '\\b', '\\y', 'g') || ')$')
        OFFSET 0
    ) l
),
-- The company's definition, else the global one.
definitions AS MATERIALIZED (
    SELECT DISTINCT ON (c.company_id, d.kpi)
           c.company_id, d.kpi, d.unit, d.quote_pattern, d.from_year, d.to_year
    FROM (SELECT DISTINCT company_id FROM labels) c
    JOIN config.kpi_definitions d ON d.company_id IN (0, c.company_id)
    ORDER BY c.company_id, d.kpi, d.company_id DESC
),
-- A quote_pattern may repeat up to 700 times (.{0,700}); Postgres allows
-- 255, and a label is at most 120 characters, so the bound is capped.
named AS MATERIALIZED (
    SELECT l.company_id, l.row_label, l.unit, l.documents, d.kpi,
           d.from_year, d.to_year
    FROM definitions d
    CROSS JOIN LATERAL (
        SELECT l.*
        FROM labels l
        WHERE l.company_id = d.company_id
          AND l.row_label ~* regexp_replace(
                  regexp_replace(d.quote_pattern, '\\b', '\\y', 'g'),
                  ',[0-9]{3,}\}', ',255}', 'g')
        OFFSET 0
    ) l
    WHERE coalesce(d.quote_pattern, '') <> ''
      AND CASE d.unit
              WHEN 'percent' THEN l.unit = 'percent'
              WHEN 'usd' THEN l.unit = 'currency'
              WHEN 'usd_per_share' THEN l.unit = 'per_share'
              ELSE l.unit NOT IN ('percent', 'currency', 'per_share')
          END
),
unread AS MATERIALIZED (
    SELECT n.* FROM named n
    WHERE NOT EXISTS (
        SELECT 1 FROM mapped x
        WHERE x.company_id = n.company_id AND x.row_label = n.row_label
    )
),
cells AS MATERIALIZED (
    SELECT f.company_id, btrim(f.row_label) AS row_label, f.unit, c.n, d.url,
           CASE WHEN f.period_months = 12 THEN 'year' ELSE 'quarter' END AS slot,
           f.row_path || ' > ' || coalesce(f.table_title, '') AS path
    FROM docs.document_cells f
    JOIN docs.source_documents d ON d.id = f.document_id
    JOIN calendar c ON c.company_id = f.company_id AND c.day = f.period_end
    WHERE f.column_kind = 'period'
      AND f.value IS NOT NULL
      AND d.document_type <> 'xbrl'
      AND (coalesce(f.period_months, 0) IN (0, 3)
           OR (f.period_months = 12 AND c.n % 4 = 3))
      AND (f.company_id, btrim(f.row_label), f.unit) IN
          (SELECT company_id, row_label, unit FROM unread)
),
-- The quarters and years each series holds, once; a year sits on its
-- fourth quarter's index.
held AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, value, 'quarter' AS slot,
           fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis
    UNION ALL
    SELECT company_id, kpi, axis, member, value, 'year', fiscal_year * 4 + 3
    FROM derived.yearly_kpis
)
SELECT
    n.company_id,
    n.kpi,
    n.row_label,
    n.documents,
    COUNT(DISTINCT c.n) FILTER (WHERE c.slot = 'quarter') AS quarters_lacked,
    COUNT(DISTINCT c.n) FILTER (WHERE c.slot = 'year') AS years_lacked,
    MIN(c.n) / 4 || ' Q' || (MIN(c.n) % 4 + 1) AS first_lacking,
    MAX(c.n) / 4 || ' Q' || (MAX(c.n) % 4 + 1) AS last_lacking,
    MIN(c.path) AS sample_path,
    MAX(c.url) AS sample_url
FROM unread n
JOIN cells c
  ON c.company_id = n.company_id AND c.row_label = n.row_label AND c.unit = n.unit
-- NOT IN on a materialized set is one hashed lookup; the planner, which
-- reckons a handful of cells here, ran NOT EXISTS as a nested loop.
WHERE (n.company_id, n.kpi, c.slot, c.n) NOT IN (
        SELECT company_id, kpi, slot, n FROM held WHERE member = ''
    )
  AND c.n / 4 BETWEEN coalesce(n.from_year, 0) AND coalesce(n.to_year, 9999)
GROUP BY n.company_id, n.kpi, n.row_label, n.documents
ORDER BY n.company_id, COUNT(DISTINCT (c.slot, c.n)) DESC, n.kpi
LIMIT 200;

\echo '--- Cells under a series label left unread in periods it lacks ---'
-- A series read from tables takes its values from some row labels. The
-- same label elsewhere (another table, another column, another document
-- type) whose cells no mapping read, in a quarter the series lacks, is
-- usually the same KPI under a path_pattern or column_pattern that left it
-- out: Walmart's comparable sales in the FY2016-2022 "Segment results"
-- tables, named only in their corner cell; its segment operating expenses
-- and gross profit beside the consolidated rows; the segment columns of its
-- adjusted operating income reconciliation. A cell whose value the KPI
-- already holds for that quarter, under any member, is a copy and is left
-- out, and a cell stands for a quarter as in the section above. The label
-- is not the member: read the path to see whose cell it is.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
-- Every day within a week of a period end a filing of the company closed,
-- with that fiscal quarter: a cell joins on its date, not on a range.
calendar AS MATERIALIZED (
    SELECT DISTINCT company_id, day::date AS day,
           fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM core.filings, scope,
         generate_series(fiscal_period_end - 7, fiscal_period_end + 7, INTERVAL '1 day') AS day
    WHERE form_type IN ('10-K', '10-Q', '20-F') AND NOT is_shell
      AND fiscal_quarter BETWEEN 1 AND 4
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
own AS MATERIALIZED (
    SELECT DISTINCT k.company_id, k.kpi, k.axis, k.member,
           btrim(c.row_label) AS row_label, c.unit
    FROM derived.kpi_facts_normalized k
    JOIN docs.document_cells c ON c.id = k.document_cell_id, scope
    WHERE k.source = 'table'
      AND (scope.companies IS NULL OR k.company_id = ANY(scope.companies))
),
unread AS MATERIALIZED (
    SELECT f.company_id, btrim(f.row_label) AS row_label, f.unit, f.document_id,
           f.row_path || ' > ' || coalesce(f.table_title, '') AS path,
           f.column_header, c.n, f.value,
           CASE WHEN f.period_months = 12 THEN 'year' ELSE 'quarter' END AS slot,
           f.value * coalesce(f.scale, 1) AS scaled, d.url
    FROM docs.document_cells f
    JOIN docs.source_documents d ON d.id = f.document_id
    JOIN calendar c ON c.company_id = f.company_id AND c.day = f.period_end,
    scope
    WHERE f.column_kind = 'period'
      AND f.value IS NOT NULL
      AND (coalesce(f.period_months, 0) IN (0, 3)
           OR (f.period_months = 12 AND c.n % 4 = 3))
      AND (scope.companies IS NULL OR f.company_id = ANY(scope.companies))
      AND btrim(f.row_label) IN (SELECT row_label FROM own)
      AND NOT EXISTS (
          SELECT 1 FROM derived.kpi_facts_normalized k WHERE k.document_cell_id = f.id
      )
),
held AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, value, 'quarter' AS slot,
           fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis
    UNION ALL
    SELECT company_id, kpi, axis, member, value, 'year', fiscal_year * 4 + 3
    FROM derived.yearly_kpis
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT
    o.company_id,
    o.kpi,
    o.axis,
    o.member,
    o.row_label,
    COUNT(DISTINCT u.n) FILTER (WHERE u.slot = 'quarter') AS quarters_lacked,
    COUNT(DISTINCT u.n) FILTER (WHERE u.slot = 'year') AS years_lacked,
    COUNT(DISTINCT u.document_id) AS documents,
    MIN(u.n) / 4 || ' Q' || (MIN(u.n) % 4 + 1) AS first_lacking,
    MAX(u.n) / 4 || ' Q' || (MAX(u.n) % 4 + 1) AS last_lacking,
    MIN(u.path) AS sample_path,
    MIN(u.column_header) AS sample_column,
    MAX(u.url) AS sample_url
FROM own o
JOIN unread u
  ON u.company_id = o.company_id AND u.row_label = o.row_label AND u.unit = o.unit
WHERE NOT EXISTS (
        SELECT 1 FROM held k
        WHERE k.company_id = o.company_id AND k.kpi = o.kpi AND k.axis = o.axis
          AND k.member = o.member AND k.slot = u.slot AND k.n = u.n
    )
  AND NOT EXISTS (
        SELECT 1 FROM held k
        WHERE k.company_id = o.company_id AND k.kpi = o.kpi
          AND k.slot = u.slot AND k.n = u.n
          AND (abs(k.value - u.scaled) <= 0.005 * abs(k.value)
               OR abs(k.value - u.value) <= 0.005 * abs(k.value))
    )
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = o.company_id AND x.metric = o.kpi
          AND x.member = o.member AND x.axis IN ('', o.axis)
    )
GROUP BY o.company_id, o.kpi, o.axis, o.member, o.row_label
ORDER BY o.company_id, COUNT(DISTINCT (u.slot, u.n)) DESC, o.kpi, o.axis, o.member
LIMIT 200;

\echo '--- Rejected facts in slots the KPI lacks ---'
-- Prose facts a reviewer rejected for a quarter or year the series still
-- lacks: the document says something about that slot, and the rejection
-- only said it was not this series' figure. By reason: `part` is a
-- segment's or product's figure filed on the company, so the segment's
-- series should hold it (Walmart's 161 eCommerce bullets, its Sam's Club
-- membership growth); `other basis` is the twin KPI's (adjusted, constant
-- currency); `another kpi` may be a KPI the catalog lacks (Walmart's capex
-- as a share of net sales); `period` a figure for a period next to it.
-- Each wants the right figure from somewhere: an accepted fact on the
-- right key or member, a mapping, a manual fact, or an extractor fix.
WITH explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT
    d.company_id,
    d.kpi,
    d.axis,
    d.member,
    d.reason,
    CASE WHEN d.period_months = 12 THEN 'year' ELSE 'quarter' END AS slot,
    COUNT(*) AS facts,
    COUNT(DISTINCT (d.fiscal_year, d.fiscal_quarter)) AS slots,
    MIN(d.fiscal_year) AS first_year,
    MAX(d.fiscal_year) AS last_year,
    MAX(d.source_url) AS sample_url
FROM review.kpi_fact_decisions d
WHERE d.status = 'rejected'
  AND d.kind = 'actual'
  AND d.fiscal_year IS NOT NULL
  AND coalesce(d.period_months, 3) IN (3, 12)
  AND (d.period_months = 12 OR d.fiscal_quarter IS NOT NULL)
  AND NOT EXISTS (
        SELECT 1 FROM derived.quarterly_kpis k
        WHERE coalesce(d.period_months, 3) = 3
          AND k.company_id = d.company_id AND k.kpi = d.kpi AND k.axis = d.axis
          AND k.member = d.member AND k.fiscal_year = d.fiscal_year
          AND k.fiscal_quarter = d.fiscal_quarter
    )
  AND NOT EXISTS (
        SELECT 1 FROM derived.yearly_kpis y
        WHERE d.period_months = 12
          AND y.company_id = d.company_id AND y.kpi = d.kpi AND y.axis = d.axis
          AND y.member = d.member AND y.fiscal_year = d.fiscal_year
    )
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = d.company_id AND x.metric = d.kpi
          AND x.member = d.member AND x.axis IN ('', d.axis)
    )
GROUP BY d.company_id, d.kpi, d.axis, d.member, d.reason,
         CASE WHEN d.period_months = 12 THEN 'year' ELSE 'quarter' END
ORDER BY d.company_id, facts DESC, d.kpi
LIMIT 200;

\echo '--- Segments a split KPI lacks ---'
-- A KPI split by segment that leaves out a segment the company's other KPIs
-- carry on that axis, in years the split covers: Walmart's advertising
-- growth had International and not Walmart U.S. or Sam's Club, its
-- membership fee growth Sam's Club alone. A company segment is a member
-- three KPIs or more carry for four quarters or more; it counts only where
-- its own quarters overlap the split's by four or more, so a segment of an
-- older presentation (Microsoft's divisions before 2016) is not one.
WITH s AS (
    SELECT company_id, kpi, axis, member, COUNT(*) AS quarters,
           MIN(fiscal_year * 4 + fiscal_quarter - 1) AS first_q,
           MAX(fiscal_year * 4 + fiscal_quarter - 1) AS last_q
    FROM derived.quarterly_kpis
    WHERE member <> ''
    GROUP BY company_id, kpi, axis, member
),
segments AS (
    SELECT company_id, axis, member, COUNT(*) AS kpis,
           MIN(first_q) AS first_q, MAX(last_q) AS last_q
    FROM s
    WHERE quarters >= 4
    GROUP BY company_id, axis, member
    HAVING COUNT(*) >= 3
),
split AS (
    SELECT company_id, kpi, axis, MIN(first_q) AS first_q, MAX(last_q) AS last_q,
           string_agg(member || ' ' || quarters, '; ' ORDER BY member) AS members_present
    FROM s
    GROUP BY company_id, kpi, axis
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT
    sp.company_id,
    sp.kpi,
    sp.axis,
    g.member AS missing_member,
    g.kpis AS kpis_on_member,
    least(sp.last_q, g.last_q) - greatest(sp.first_q, g.first_q) + 1 AS overlap_quarters,
    sp.members_present
FROM split sp
JOIN segments g ON g.company_id = sp.company_id AND g.axis = sp.axis
WHERE least(sp.last_q, g.last_q) - greatest(sp.first_q, g.first_q) + 1 >= 4
  AND NOT EXISTS (
        SELECT 1 FROM s
        WHERE s.company_id = sp.company_id AND s.kpi = sp.kpi
          AND s.axis = sp.axis AND s.member = g.member
    )
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = sp.company_id AND x.metric = sp.kpi
          AND x.member = g.member AND x.axis IN ('', sp.axis)
    )
ORDER BY sp.company_id, sp.kpi, sp.axis, g.member
LIMIT 200;

\echo '--- Years missing beside four quarters ---'
-- A fiscal year whose four quarters a series holds and whose year it does
-- not. A flow's year is the sum of its quarters, so one missing here means
-- a quarter is missing from the sum's inputs or a rule refused it; a rate's
-- or an average's year is never derived, so it must be printed, usually in
-- the fourth-quarter release or the 10-K: Walmart's revenue growth had no
-- year until its income statement's "Percent Change" column was read. A
-- company that states no full-year figure is explained (Walmart's
-- membership fee growth, an owner decision).
WITH q AS (
    SELECT company_id, kpi, axis, member, fiscal_year, COUNT(*) AS quarters
    FROM derived.quarterly_kpis
    GROUP BY company_id, kpi, axis, member, fiscal_year
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT
    q.company_id,
    q.kpi,
    q.axis,
    q.member,
    COUNT(*) AS years,
    MIN(q.fiscal_year) AS first_year,
    MAX(q.fiscal_year) AS last_year,
    string_agg(q.fiscal_year::text, ',' ORDER BY q.fiscal_year) AS fiscal_years
FROM q
WHERE q.quarters = 4
  AND NOT EXISTS (
        SELECT 1 FROM derived.yearly_kpis y
        WHERE y.company_id = q.company_id AND y.kpi = q.kpi AND y.axis = q.axis
          AND y.member = q.member AND y.fiscal_year = q.fiscal_year
    )
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = q.company_id AND x.metric = q.kpi
          AND x.member = q.member AND x.axis IN ('', q.axis)
    )
GROUP BY q.company_id, q.kpi, q.axis, q.member
ORDER BY q.company_id, years DESC, q.kpi, q.axis, q.member
LIMIT 200;

\echo '--- Guidance that stopped ---'
-- A KPI guided three times or more whose last issue is more than 400 days
-- before the company's latest guidance of any KPI. The company stopped
-- guiding it, or moved it to another basis or unit that no key holds:
-- Walmart's capex guidance became a share of net sales in FY2023, which
-- the dollar key could not take, until capex_percent_of_net_sales; its
-- EPS guidance moved to adjusted EPS in FY2020. Open the release after
-- the last issue and read its outlook before calling it stopped.
WITH g AS (
    SELECT company_id, kpi, axis, member, COUNT(*) AS issues,
           MIN(issued_date) AS first_issued, MAX(issued_date) AS last_issued
    FROM derived.kpi_guidance
    GROUP BY company_id, kpi, axis, member
),
latest AS (
    SELECT company_id, MAX(issued_date) AS company_last_issued
    FROM derived.kpi_guidance
    GROUP BY company_id
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND kind = 'guidance'
)
SELECT
    g.company_id,
    g.kpi,
    g.axis,
    g.member,
    g.issues,
    g.first_issued,
    g.last_issued,
    l.company_last_issued,
    l.company_last_issued - g.last_issued AS days_before_latest
FROM g
JOIN latest l ON l.company_id = g.company_id
WHERE g.issues >= 3
  AND g.last_issued < l.company_last_issued - 400
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = g.company_id AND x.metric = g.kpi
          AND x.member = g.member AND x.axis IN ('', g.axis)
    )
ORDER BY g.company_id, days_before_latest DESC, g.kpi
LIMIT 200;
