-- Ratio inputs (docs/ratios.md): each input per company and period, which
-- the ratios refresh group reads from the statements' published lines and
-- the KPI series by the rows of ratio-input-sources.csv (config.
-- ratio_input_sources: global, with company rows replacing them per input).
-- A source = none row says an input does not apply to a company (Visa's
-- cost of revenue, SoFi's current assets): it is left out of every section.

\echo '--- Inputs a company resolves in no period ---'
-- No row of ratio_inputs for the input and no none row for the company: its
-- line is under a concept none of the input's rows lists (add a company row
-- with it), or the company has no such line (add a none row saying why).
-- A balance its balance sheet folds into another line (Amazon's intangibles
-- in other assets) stays here until the notes' tags are read.
WITH inputs AS (
    SELECT DISTINCT input FROM config.ratio_input_sources
),
companies AS (
    SELECT DISTINCT company_id FROM derived.ratio_inputs
)
SELECT c.company_id,
       count(*) AS inputs,
       string_agg(i.input, ', ' ORDER BY i.input) AS missing
FROM companies c
CROSS JOIN inputs i
WHERE NOT EXISTS (
        SELECT 1 FROM derived.ratio_inputs r
        WHERE r.company_id = c.company_id AND r.input = i.input
    )
  AND NOT EXISTS (
        SELECT 1 FROM config.ratio_input_sources s
        WHERE s.company_id = c.company_id AND s.input = i.input AND s.source = 'none'
    )
GROUP BY c.company_id
ORDER BY c.company_id;

\echo '--- Periods inside an input series that the input lacks ---'
-- Between an input's first and last period, a quarter or year in which the
-- company's statements give other inputs and this one has no figure: a
-- concept renamed for some years (a company row with the new concept), a
-- required part missing that period, or parts in two currencies. A year
-- here is worth reading first: its quarters are usually missing too.
-- Employees are counted at year ends, so only their years are read. A
-- dividend or buyback that a cash flow statement leaves out was none that
-- year, so their gaps are read only inside a year that has the figure.
WITH stated AS (
    SELECT DISTINCT company_id, granularity, fiscal_year, fiscal_quarter
    FROM derived.ratio_inputs
    WHERE source = 'statement' AND granularity IN ('quarterly', 'yearly')
),
spans AS (
    SELECT company_id, input, granularity,
           min(fiscal_year * 10 + fiscal_quarter) AS first_period,
           max(fiscal_year * 10 + fiscal_quarter) AS last_period
    FROM derived.ratio_inputs
    WHERE granularity IN ('quarterly', 'yearly')
    GROUP BY company_id, input, granularity
)
SELECT s.company_id,
       s.input,
       s.granularity,
       count(*) AS periods_missing,
       string_agg(
           CASE WHEN p.fiscal_quarter = 0 THEN 'FY' || p.fiscal_year
                ELSE 'Q' || p.fiscal_quarter || ' ' || p.fiscal_year END,
           ', ' ORDER BY p.fiscal_year, p.fiscal_quarter
       ) AS periods
FROM spans s
JOIN stated p
  ON p.company_id = s.company_id
 AND p.granularity = s.granularity
 AND p.fiscal_year * 10 + p.fiscal_quarter BETWEEN s.first_period AND s.last_period
WHERE NOT EXISTS (
    SELECT 1 FROM derived.ratio_inputs r
    WHERE r.company_id = s.company_id AND r.input = s.input
      AND r.granularity = s.granularity
      AND r.fiscal_year = p.fiscal_year AND r.fiscal_quarter = p.fiscal_quarter
)
  AND NOT (s.input = 'employees' AND s.granularity = 'quarterly')
  AND (s.input NOT IN ('dividends_paid', 'share_repurchases')
       OR EXISTS (
           SELECT 1 FROM derived.ratio_inputs y
           WHERE y.company_id = s.company_id AND y.input = s.input
             AND y.granularity = 'yearly' AND y.fiscal_year = p.fiscal_year
       ))
GROUP BY s.company_id, s.input, s.granularity
ORDER BY s.company_id, s.input, s.granularity;

\echo '--- Inputs below zero that are amounts, balances or counts ---'
-- These inputs are positive by definition (filings/ratios/catalog.py): a
-- payment, an expense, a balance. A negative one is a line its filer prints
-- with the other sign (a company row with weight -1, bounded by years where
-- the sign changes), a figure the statements derive wrong (a fourth quarter
-- from a nine months on another basis), or a genuine reversal (S&P
-- Global's 2008 stock-based compensation).
SELECT company_id,
       input,
       granularity,
       fiscal_year,
       fiscal_quarter,
       value,
       original_value,
       source,
       alternative,
       source_quote
FROM derived.ratio_inputs
WHERE (value < 0 OR original_value < 0)
  AND input IN (
      'revenue', 'cost_of_revenue', 'research_development', 'interest_expense',
      'depreciation_amortization', 'stock_based_compensation',
      'capital_expenditures', 'dividends_paid', 'share_repurchases',
      'diluted_shares', 'basic_shares', 'total_assets', 'total_liabilities',
      'current_assets', 'current_liabilities', 'cash', 'short_term_investments',
      'receivables', 'inventory', 'payables', 'goodwill', 'intangibles',
      'total_debt', 'employees'
  )
ORDER BY company_id, input, granularity, fiscal_year, fiscal_quarter;

\echo '--- Four quarters that miss their year ---'
-- The trailing twelve months at a fourth quarter against the year the 10-K
-- printed, both as the statement tables show them, off by more than 1% and
-- by more than two million (four quarters rounded to millions): a quarter
-- on another basis than the year (a restatement, a concept that moved), a
-- fourth quarter the statements derive across two concepts, or quarters
-- read from another alternative than the year (a 20-F filer's KPI quarters
-- beside the 20-F's year).
SELECT t.company_id,
       t.input,
       t.fiscal_year,
       t.value AS four_quarters,
       y.value AS year,
       round((t.value / nullif(y.value, 0) - 1) * 100, 2) AS percent_off,
       y.alternative AS year_alternative,
       t.source_quote AS quarters
FROM derived.ratio_inputs t
JOIN derived.ratio_inputs y
  ON y.company_id = t.company_id AND y.input = t.input
 AND y.granularity = 'yearly' AND y.fiscal_year = t.fiscal_year
WHERE t.granularity = 'ttm'
  AND t.fiscal_quarter = 4
  AND abs(t.value - y.value) > greatest(0.01 * abs(y.value), 2000000)
ORDER BY t.company_id, t.input, t.fiscal_year;

\echo '--- Inputs in more than one currency ---'
-- An input whose rows of one company are in two currencies: a 20-F filer's
-- KPI quarters beside statements in another currency, or a statement unit
-- read wrong. No ratio is computed across two currencies.
SELECT company_id,
       input,
       string_agg(DISTINCT currency, ', ') AS currencies,
       count(*) AS rows
FROM derived.ratio_inputs
WHERE currency IS NOT NULL
GROUP BY company_id, input
HAVING count(DISTINCT currency) > 1
ORDER BY company_id, input;

\echo '--- Quarters the KPI tables hold that the ratio inputs lack ---'
-- A company's revenue quarters in derived.quarterly_kpis with no revenue row
-- in derived.ratio_inputs: the ratios group did not run after the KPIs
-- (it failed, or the KPIs were refreshed by an older checkout). Run
-- make refresh COMPANY_IDS=<id> STAGES=ratios.
SELECT k.company_id,
       count(*) AS quarters,
       min(k.fiscal_year) AS first_year,
       max(k.fiscal_year) AS last_year
FROM derived.quarterly_kpis k
WHERE k.kpi = 'revenue'
  AND coalesce(k.axis, '') = ''
  AND coalesce(k.member, '') = ''
  AND NOT EXISTS (
      SELECT 1 FROM derived.ratio_inputs r
      WHERE r.company_id = k.company_id AND r.input = 'revenue'
        AND r.granularity = 'quarterly'
        AND r.fiscal_year = k.fiscal_year AND r.fiscal_quarter = k.fiscal_quarter
  )
  AND NOT EXISTS (
      SELECT 1 FROM config.ratio_input_sources s
      WHERE s.company_id = k.company_id AND s.input = 'revenue' AND s.source = 'none'
  )
GROUP BY k.company_id
ORDER BY k.company_id;

\echo '--- Coverage of each input, by company ---'
-- Every company and input: its quarters and years, the first and last, the
-- alternatives its figures came from, and the periods with no figure as
-- first printed (a reprint: known only from a later filing's comparative
-- or a later document, and no KPI the period's own documents printed), of
-- which first_from_another the first print a later alternative gave. The
-- table docs/ratios.md section 4 gives is this one, counted from 2010.
SELECT company_id,
       input,
       count(*) FILTER (WHERE granularity = 'quarterly') AS quarters,
       count(*) FILTER (WHERE granularity = 'yearly') AS years,
       min(fiscal_year) AS first_year,
       max(fiscal_year) AS last_year,
       string_agg(DISTINCT source, ', ') AS sources,
       string_agg(DISTINCT alternative::text, ', ') AS alternatives,
       count(*) FILTER (WHERE original_value IS NULL) AS no_first_print,
       count(*) FILTER (
           WHERE original_alternative IS DISTINCT FROM alternative
             AND original_value IS NOT NULL
       ) AS first_from_another
FROM derived.ratio_inputs
WHERE granularity IN ('quarterly', 'yearly')
GROUP BY company_id, input
ORDER BY company_id, input;
