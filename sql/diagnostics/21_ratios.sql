-- Ratio inputs and period ratios (docs/ratios.md). The inputs are each
-- figure per company and period, which the ratios refresh group reads from
-- the statements' published lines and the KPI series by the rows of
-- ratio-input-sources.csv (config.ratio_input_sources: global, with company
-- rows replacing them per input). A source = none row says an input does
-- not apply to a company (Visa's cost of revenue, SoFi's current assets):
-- it is left out of every section. The period ratios are computed from the
-- inputs by the formulas of filings/ratios/catalog.py, on each basis alone:
-- a ratio wrong where its inputs are right is a formula to fix there.

\echo '--- Inputs a company resolves in no period ---'
-- No row of ratio_inputs for the input and no none row for the company: its
-- line is under a concept none of the input's rows lists (add a company row
-- with it), or the company has no such line (add a none row saying why).
-- A balance its balance sheet folds into another line is read from the
-- notes' tag (Amazon's intangibles in other assets); one no note tags
-- either is a none row naming what the filings print (Walmart's
-- intangibles, of which it tags the indefinite-lived alone). Short-term
-- debt and finance leases are left out, since a company that borrows no
-- such way prints no such line (total debt sums the blocks it has), and so
-- are the inputs only the debt checks below read: a check without its
-- input does not run.
WITH inputs AS (
    SELECT DISTINCT input FROM config.ratio_input_sources
    WHERE input NOT IN ('short_term_debt', 'finance_lease_liabilities',
                        'debt_principal', 'debt_discount', 'debt_principal_net',
                        'debt_fair_value', 'debt_net_issuance')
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
-- year, so their gaps are read only inside a year that has the figure. A
-- block of debt the balance sheet leaves out was none at that date (Meta's
-- long-term debt from 2014 to 2021, Visa's to 2015), and the inputs only
-- the debt checks read are tagged in the 10-Ks' notes, so neither is read;
-- total debt is, since a quarter lacking a material block has none (Amazon's
-- and Costco's 10-Qs tag no finance leases). A balance read from a 10-K's
-- note in a year whose 10-Qs give it in no quarter has nothing to read in
-- them, so its first three quarters are left out where that year's fourth
-- is first printed by an alternative with a tagged row (Amazon's
-- intangibles, Costco's goodwill); a year missing whole is still a yearly
-- row. A year end known only as a later filing's reprint (Costco's fiscal
-- 2025 goodwill, from its fiscal 2026 10-K) is no 10-K's note: no filing of
-- the year tagged the balance, so its quarters stay.
-- The forward inputs, the consensus at a period's close, are left out:
-- their gaps are the days the archive kept no copy of the provider's
-- page, which 22 reads.
WITH stated AS (
    SELECT DISTINCT company_id, granularity, fiscal_year, fiscal_quarter
    FROM derived.ratio_inputs
    WHERE source = 'statement' AND granularity IN ('quarterly', 'yearly')
),
applied AS (
    -- The rows each company reads an input by: its own, else the global ones.
    SELECT c.company_id, s.input, s.alternative, s.source
    FROM (SELECT DISTINCT company_id FROM derived.ratio_inputs) c
    JOIN config.ratio_input_sources s
      ON s.company_id = c.company_id
      OR (s.company_id = 0 AND NOT EXISTS (
              SELECT 1 FROM config.ratio_input_sources o
              WHERE o.company_id = c.company_id AND o.input = s.input))
),
year_end_notes AS (
    SELECT r.company_id, r.input, r.fiscal_year
    FROM derived.ratio_inputs r
    WHERE r.granularity = 'quarterly' AND r.fiscal_quarter = 4
      AND EXISTS (
          SELECT 1 FROM applied a
          WHERE a.company_id = r.company_id AND a.input = r.input
            AND a.alternative = r.original_alternative AND a.source = 'tagged'
      )
      AND NOT EXISTS (
          SELECT 1 FROM derived.ratio_inputs q
          WHERE q.company_id = r.company_id AND q.input = r.input
            AND q.granularity = 'quarterly' AND q.fiscal_year = r.fiscal_year
            AND q.fiscal_quarter < 4
      )
),
spans AS (
    SELECT company_id, input, granularity,
           min(fiscal_year * 10 + fiscal_quarter) AS first_period,
           max(fiscal_year * 10 + fiscal_quarter) AS last_period
    FROM derived.ratio_inputs
    WHERE granularity IN ('quarterly', 'yearly') AND source <> 'estimates'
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
  AND s.input NOT IN ('long_term_debt', 'short_term_debt',
                      'finance_lease_liabilities', 'debt_principal',
                      'debt_discount', 'debt_principal_net', 'debt_fair_value',
                      'debt_net_issuance')
  AND (s.input NOT IN ('dividends_paid', 'share_repurchases')
       OR EXISTS (
           SELECT 1 FROM derived.ratio_inputs y
           WHERE y.company_id = s.company_id AND y.input = s.input
             AND y.granularity = 'yearly' AND y.fiscal_year = p.fiscal_year
       ))
  AND NOT (s.granularity = 'quarterly' AND p.fiscal_quarter < 4 AND EXISTS (
           SELECT 1 FROM year_end_notes n
           WHERE n.company_id = s.company_id AND n.input = s.input
             AND n.fiscal_year = p.fiscal_year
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
      'total_debt', 'long_term_debt', 'short_term_debt',
      'finance_lease_liabilities', 'debt_principal', 'debt_discount',
      'debt_principal_net', 'debt_fair_value', 'employees'
  )
ORDER BY company_id, input, granularity, fiscal_year, fiscal_quarter;

\echo '--- Four quarters that miss their year ---'
-- The trailing twelve months at a fourth quarter against the year the 10-K
-- printed, both as the statement tables show them, off by more than 1% and
-- by more than two million (four quarters rounded to millions): a quarter
-- on another basis than the year (a restatement, a concept that moved), a
-- fourth quarter the statements derive across two concepts, or quarters
-- read from another alternative than the year (a 20-F filer's KPI quarters
-- beside the 20-F's year). Debt issued less repaid is left out: it sums
-- lines that a year's 10-Qs print in some quarters only, and no ratio
-- reads it; the roll-forward check below reads only its years that add up.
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
  AND t.input <> 'debt_net_issuance'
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

\echo '--- Long-term debt off its maturity table ---'
-- Each year's long-term debt against the maturity table its 10-K tags, less
-- the unamortized discount (debt_principal_net), off by more than 1%. The
-- first long-term debt alternative must agree with the table, so a year
-- listed here took the balance sheet's lines alone (alternative 2) and the
-- notes' figures were refused: the table holds what the balance sheet puts
-- elsewhere (Tesla's long-term debt lines hold its finance leases from
-- 2019), a discount or a hedge adjustment the notes tag otherwise
-- (Microsoft's from 2020, ASML's 2010-2014), or a table that is partial or
-- read at the wrong scale (Moody's 2010, Tesla's 2016, AMD's 2021). A
-- quarter has no table; its alternative follows the year ends around it.
SELECT l.company_id,
       l.fiscal_year,
       l.value AS long_term_debt,
       r.value AS maturity_table,
       round((l.value / r.value - 1) * 100, 1) AS percent_off,
       l.alternative,
       r.source_quote AS table_quote
FROM derived.ratio_inputs l
JOIN derived.ratio_inputs r
  ON r.company_id = l.company_id AND r.input = 'debt_principal_net'
 AND r.granularity = l.granularity AND r.fiscal_year = l.fiscal_year
 AND r.fiscal_quarter = l.fiscal_quarter
WHERE l.input = 'long_term_debt'
  AND l.granularity = 'yearly'
  AND r.value > 0
  AND abs(l.value - r.value) > 0.01 * r.value
ORDER BY l.company_id, l.fiscal_year;

\echo '--- Leases inside long-term debt that total debt adds again ---'
-- Long-term debt above its maturity table less discount (debt_principal_net)
-- by the finance leases, or by the current or noncurrent part the lease
-- note tags, within a million or 0.5%, in a period whose total debt adds
-- the leases beside it: a debt line holds them, and they are counted twice.
-- Broadcom's fiscal 2025 10-Qs tag LongTermDebtAndCapitalLeaseObligations
-- with the noncurrent leases in it (11, 7 and 7 million over the table),
-- which its company rows subtract. A company row subtracts the part from
-- long-term debt, or a none row masks the leases where every filing of the
-- years holds them all (Broadcom's fiscal 2020-2024, Tesla's from 2015).
-- Only a period whose notes tag a maturity table is compared: a filer that
-- tags one in its 10-Ks alone is checked at its year ends.
WITH i AS (
    SELECT company_id, granularity, fiscal_year, fiscal_quarter,
           max(value) FILTER (WHERE input = 'long_term_debt') AS long_term_debt,
           max(value) FILTER (WHERE input = 'debt_principal_net') AS maturity_table,
           max(value) FILTER (WHERE input = 'short_term_debt') AS short_term_debt,
           max(value) FILTER (WHERE input = 'finance_lease_liabilities') AS leases,
           max(value) FILTER (WHERE input = 'total_debt') AS total_debt
    FROM derived.ratio_inputs
    WHERE granularity IN ('quarterly', 'yearly')
      AND input IN ('long_term_debt', 'debt_principal_net', 'short_term_debt',
                    'finance_lease_liabilities', 'total_debt')
    GROUP BY company_id, granularity, fiscal_year, fiscal_quarter
),
parts AS (
    SELECT company_id, fiscal_year, fiscal_quarter,
           max(value) FILTER (WHERE kpi = 'tagged_finance_lease_liability_current') AS current_part,
           max(value) FILTER (WHERE kpi = 'tagged_finance_lease_liability_noncurrent') AS noncurrent_part
    FROM derived.quarterly_kpis
    WHERE kpi IN ('tagged_finance_lease_liability_current',
                  'tagged_finance_lease_liability_noncurrent')
      AND coalesce(axis, '') = '' AND coalesce(member, '') = ''
    GROUP BY company_id, fiscal_year, fiscal_quarter
),
compared AS (
    SELECT i.*, p.current_part, p.noncurrent_part,
           i.long_term_debt - i.maturity_table AS over_table
    FROM i
    LEFT JOIN parts p
      ON p.company_id = i.company_id AND p.fiscal_year = i.fiscal_year
     AND p.fiscal_quarter = CASE WHEN i.granularity = 'yearly' THEN 4
                                 ELSE i.fiscal_quarter END
    WHERE i.maturity_table > 0 AND i.leases > 0
      AND i.long_term_debt > i.maturity_table
      AND abs(i.total_debt - i.long_term_debt - coalesce(i.short_term_debt, 0) - i.leases)
          <= 1000000
)
SELECT company_id,
       granularity,
       fiscal_year,
       fiscal_quarter,
       long_term_debt,
       maturity_table,
       over_table,
       leases,
       current_part,
       noncurrent_part,
       CASE WHEN abs(over_table - leases) <= greatest(1000000, 0.005 * leases) THEN 'all'
            WHEN abs(over_table - noncurrent_part) <= greatest(1000000, 0.005 * noncurrent_part)
                 THEN 'noncurrent'
            ELSE 'current' END AS leases_inside
FROM compared
WHERE abs(over_table - leases) <= greatest(1000000, 0.005 * leases)
   OR (noncurrent_part > 0
       AND abs(over_table - noncurrent_part) <= greatest(1000000, 0.005 * noncurrent_part))
   OR (current_part > 0
       AND abs(over_table - current_part) <= greatest(1000000, 0.005 * current_part))
ORDER BY company_id, granularity, fiscal_year, fiscal_quarter;

\echo '--- Total debt against the debt and lease total the notes tag ---'
-- Where the debt note tags its own total of long-term debt and finance
-- leases with their current maturities (tagged_long_term_debt_and_finance_leases,
-- us-gaap:LongTermDebtAndCapitalLeaseObligationsIncludingCurrentMaturities:
-- Alphabet's Q4 2019 and Q3 2020 to Q3 2024), total debt less short-term
-- debt off that total by more than 1% and a million. A period there whose
-- long-term debt read a balance sheet line holding the noncurrent leases,
-- and whose total debt added the notes' leases beside it, counted those
-- twice: Alphabet's 2024 10-Qs, 1,228, 1,238 and 297 million over, until
-- its company rows read the total wherever it is tagged.
WITH k AS (
    SELECT company_id, 'quarterly' AS granularity, fiscal_year, fiscal_quarter,
           value
    FROM derived.quarterly_kpis
    WHERE kpi = 'tagged_long_term_debt_and_finance_leases'
      AND coalesce(axis, '') = '' AND coalesce(member, '') = ''
    UNION ALL
    SELECT company_id, 'yearly', fiscal_year, 0, value
    FROM derived.yearly_kpis
    WHERE kpi = 'tagged_long_term_debt_and_finance_leases'
      AND coalesce(axis, '') = '' AND coalesce(member, '') = ''
),
debt AS (
    SELECT company_id, granularity, fiscal_year, fiscal_quarter,
           max(value) FILTER (WHERE input = 'total_debt') AS total_debt,
           max(value) FILTER (WHERE input = 'short_term_debt') AS short_term_debt
    FROM derived.ratio_inputs
    WHERE granularity IN ('quarterly', 'yearly')
      AND input IN ('total_debt', 'short_term_debt')
    GROUP BY company_id, granularity, fiscal_year, fiscal_quarter
)
SELECT d.company_id,
       d.granularity,
       d.fiscal_year,
       d.fiscal_quarter,
       d.total_debt,
       d.short_term_debt,
       k.value AS tagged_debt_and_leases,
       d.total_debt - coalesce(d.short_term_debt, 0) - k.value AS difference
FROM debt d
JOIN k ON k.company_id = d.company_id AND k.granularity = d.granularity
      AND k.fiscal_year = d.fiscal_year AND k.fiscal_quarter = d.fiscal_quarter
WHERE k.value > 0
  AND abs(d.total_debt - coalesce(d.short_term_debt, 0) - k.value)
      > greatest(0.01 * k.value, 1000000)
ORDER BY d.company_id, d.granularity, d.fiscal_year, d.fiscal_quarter;

\echo '--- Debt that moved unlike the debt issued less repaid ---'
-- The change in long- and short-term debt over a quarter or a year against
-- the cash flow statement's debt issued less debt repaid (debt_net_issuance),
-- where the difference is more than 10% of the larger balance and more than
-- 500 million. Debt an acquisition assumed (AMD's 2022 Xilinx notes, S&P
-- Global's 2022 IHS Markit notes, Broadcom's VMware), notes converted to
-- stock (Uber's at its 2019 listing), leases inside a long-term debt line
-- (Tesla's from 2019, Alphabet's 2019 to Q3 2024, whose fourth quarter of
-- 2024 shows its 2,785 million of leases leaving long-term debt as the
-- FY2024 10-K reports them apart) and currency moves are
-- differences that are right. A part of the debt that drops out of the
-- blocks for a period, or a debt line the cash flow statement tags under a
-- concept the rows lack (a company row), is not: Walmart's fiscal 2019
-- second quarter misses the 15,851 million bond issue the parser never
-- stored, and Palantir tags its option proceeds as debt proceeds in 2021.
-- A quarter is read only in a year whose four quarters of debt issued less
-- repaid add up to the year's, within 1% or two million: a line a 10-Q
-- leaves out gives the quarters around it the wrong sum.
WITH debt AS (
    SELECT company_id, granularity, fiscal_year, fiscal_quarter,
           sum(value) FILTER (WHERE input IN ('long_term_debt', 'short_term_debt')) AS debt,
           count(*) FILTER (WHERE input IN ('long_term_debt', 'short_term_debt')) AS blocks,
           max(value) FILTER (WHERE input = 'debt_net_issuance') AS issued
    FROM derived.ratio_inputs
    WHERE granularity IN ('quarterly', 'yearly')
      AND input IN ('long_term_debt', 'short_term_debt', 'debt_net_issuance')
    GROUP BY company_id, granularity, fiscal_year, fiscal_quarter
),
moved AS (
    SELECT c.company_id, c.granularity, c.fiscal_year, c.fiscal_quarter,
           o.debt AS opening, c.debt AS closing, c.issued,
           c.debt - o.debt - c.issued AS unexplained,
           greatest(o.debt, c.debt) AS larger
    FROM debt c
    JOIN debt o
      ON o.company_id = c.company_id AND o.granularity = c.granularity
     AND CASE WHEN c.granularity = 'yearly'
              THEN o.fiscal_year = c.fiscal_year - 1
              ELSE o.fiscal_year * 4 + o.fiscal_quarter
                   = c.fiscal_year * 4 + c.fiscal_quarter - 1 END
    WHERE c.issued IS NOT NULL AND c.blocks > 0 AND o.blocks > 0
      AND (c.granularity = 'yearly' OR EXISTS (
          SELECT 1
          FROM derived.ratio_inputs t
          JOIN derived.ratio_inputs y
            ON y.company_id = t.company_id AND y.input = t.input
           AND y.granularity = 'yearly' AND y.fiscal_year = t.fiscal_year
          WHERE t.company_id = c.company_id AND t.input = 'debt_net_issuance'
            AND t.granularity = 'ttm' AND t.fiscal_quarter = 4
            AND t.fiscal_year = c.fiscal_year
            AND abs(t.value - y.value) <= greatest(0.01 * abs(y.value), 2000000)
      ))
)
SELECT company_id,
       granularity,
       fiscal_year,
       fiscal_quarter,
       opening,
       closing,
       issued AS issued_less_repaid,
       unexplained,
       round(unexplained / larger * 100, 1) AS percent_of_debt
FROM moved
WHERE abs(unexplained) > 0.1 * larger
  AND abs(unexplained) > 500000000
ORDER BY company_id, granularity, fiscal_year, fiscal_quarter;

\echo '--- Debt fair value far from its carrying amount ---'
-- The fair value of debt the notes tag (debt_fair_value) below 60% or above
-- 140% of long-term debt. Convertible notes are valued at the shares they
-- convert to (Tesla's 2013-2014), and a fair value of all the debt sits
-- beside long-term debt alone (Alphabet's 2013-2016, S&P Global's
-- 2011-2012). A fair value near zero is a figure read at the wrong scale.
SELECT l.company_id,
       l.granularity,
       l.fiscal_year,
       l.fiscal_quarter,
       l.value AS long_term_debt,
       f.value AS fair_value,
       round(f.value / l.value, 2) AS fair_to_carrying,
       f.source_quote AS fair_value_quote
FROM derived.ratio_inputs l
JOIN derived.ratio_inputs f
  ON f.company_id = l.company_id AND f.input = 'debt_fair_value'
 AND f.granularity = l.granularity AND f.fiscal_year = l.fiscal_year
 AND f.fiscal_quarter = l.fiscal_quarter
WHERE l.input = 'long_term_debt'
  AND l.granularity IN ('quarterly', 'yearly')
  AND l.value > 0
  AND f.value NOT BETWEEN 0.6 * l.value AND 1.4 * l.value
ORDER BY l.company_id, l.granularity, l.fiscal_year, l.fiscal_quarter;

\echo '--- Interest expense outside 0.3% to 15% of average debt ---'
-- A year's interest expense over the average of its opening and closing
-- total debt, where that average is over 100 million. Interest a company
-- capitalizes into what it builds (Tesla's 2011-2012) is right; otherwise a
-- block of the debt is missing or interest expense is read from the wrong
-- line. Interest the income statement prints net of income (Apple,
-- Alphabet, Microsoft, Moody's) is read from the notes' tag.
WITH debt AS (
    SELECT company_id, fiscal_year, value
    FROM derived.ratio_inputs
    WHERE input = 'total_debt' AND granularity = 'yearly'
)
SELECT i.company_id,
       i.fiscal_year,
       i.value AS interest_expense,
       (c.value + o.value) / 2 AS average_debt,
       round(i.value / ((c.value + o.value) / 2) * 100, 2) AS percent
FROM derived.ratio_inputs i
JOIN debt c ON c.company_id = i.company_id AND c.fiscal_year = i.fiscal_year
JOIN debt o ON o.company_id = i.company_id AND o.fiscal_year = i.fiscal_year - 1
WHERE i.input = 'interest_expense'
  AND i.granularity = 'yearly'
  AND (c.value + o.value) / 2 > 100000000
  AND i.value / ((c.value + o.value) / 2) NOT BETWEEN 0.003 AND 0.15
ORDER BY i.company_id, i.fiscal_year;

\echo '--- Total debt against the total debt the company prints ---'
-- Total debt as first printed against the total_debt KPI, the figure a
-- company prints itself, per company and granularity: the periods
-- compared, those off by more than 2%, and the mean and spread of the
-- difference in percent where off. A steady offset is a definition (SoFi's
-- leaves its warehouse and securitization debt out, or puts its deposits
-- in); a few periods far off are a KPI read at the wrong scale or from the
-- principal column (Moody's 2016 and 2018), or a block missing.
WITH k AS (
    SELECT company_id, 'quarterly' AS granularity, fiscal_year, fiscal_quarter,
           value
    FROM derived.quarterly_kpis
    WHERE kpi = 'total_debt' AND coalesce(axis, '') = '' AND coalesce(member, '') = ''
    UNION ALL
    SELECT company_id, 'yearly', fiscal_year, 0, value
    FROM derived.yearly_kpis
    WHERE kpi = 'total_debt' AND coalesce(axis, '') = '' AND coalesce(member, '') = ''
),
compared AS (
    SELECT r.company_id, r.granularity, r.fiscal_year,
           (r.original_value / k.value - 1) * 100 AS percent_off,
           abs(r.original_value - k.value) > 0.02 * abs(k.value) AS off
    FROM derived.ratio_inputs r
    JOIN k ON k.company_id = r.company_id AND k.granularity = r.granularity
          AND k.fiscal_year = r.fiscal_year AND k.fiscal_quarter = r.fiscal_quarter
    WHERE r.input = 'total_debt'
      AND r.original_value IS NOT NULL
      AND k.value <> 0
)
SELECT company_id,
       granularity,
       count(*) AS compared,
       count(*) FILTER (WHERE off) AS off,
       round(avg(percent_off) FILTER (WHERE off), 1) AS mean_percent_off,
       round(stddev_samp(percent_off) FILTER (WHERE off), 1) AS spread,
       min(fiscal_year) FILTER (WHERE off) AS first_year_off,
       max(fiscal_year) FILTER (WHERE off) AS last_year_off
FROM compared
GROUP BY company_id, granularity
HAVING count(*) FILTER (WHERE off) > 0
ORDER BY company_id, granularity;

\echo '--- Shares outstanding far from the weighted basic count ---'
-- The count at a date (shares_outstanding: the cover's, else the balance
-- sheet's, by class added up) against the period's weighted basic count,
-- both on today's share count, off by more than 10%: a class no mapping
-- reads (a member of the company's own, as Alphabet's Class C and
-- Palantir's Class F), a count at the wrong scale (a tenfold one is refused
-- by the input itself), or a split one side is put across and the other
-- not. A buyback or an issue moves them a few percent apart; a listing or a
-- merger in the period moves them more and is right, since the weighted
-- count averages the shares before it (Tesla's 2010, Meta's 2012, Uber's
-- 2019, Palantir's 2020 and SoFi's 2021 listings, Broadcom's 2016 and 2023,
-- AMD's 2022 and S&P Global's 2022 mergers), and so are shares outstanding
-- that EPS does not count (Tesla's 2025 restricted performance award, 424
-- million shares issued and unvested). A figure that is the weighted count
-- itself (approximate) is left out.
SELECT s.company_id,
       s.granularity,
       s.fiscal_year,
       s.fiscal_quarter,
       s.value AS shares_outstanding,
       b.value AS basic_shares,
       round((s.value / b.value - 1) * 100, 1) AS percent,
       s.alternative,
       s.source_quote
FROM derived.ratio_inputs s
JOIN derived.ratio_inputs b
  ON b.company_id = s.company_id
 AND b.input = 'basic_shares'
 AND b.granularity = s.granularity
 AND b.fiscal_year = s.fiscal_year
 AND b.fiscal_quarter = s.fiscal_quarter
WHERE s.input = 'shares_outstanding'
  AND s.granularity IN ('quarterly', 'yearly')
  AND NOT s.approximate
  AND b.value > 0
  AND abs(s.value / b.value - 1) > 0.10
ORDER BY s.company_id, s.fiscal_year, s.fiscal_quarter, s.granularity;

\echo '--- Diluted EPS off net income over diluted shares ---'
-- Both on today's share count: EPS divided, and the count multiplied, by
-- every split after the day each was printed. Off by more than 5% and 3
-- cents: a split put across one and not the other (a print day on the wrong
-- side of the split), a count in thousands (read on shares where the
-- quarter's own EPS says so), EPS of one class, or a fourth quarter the
-- statements derive wrong (Palantir's 2020, the year less nine months
-- across its listing: 0.23 where it reported -0.08; Tesla's 2016, whose net
-- income takes SolarCity's noncontrolling interests in). Net income that is
-- not what EPS divides is right: preferred dividends (SoFi's, Broadcom's
-- fiscal 2020), income allocated to participating securities before a
-- listing (Meta's 2011, Uber's 2018), interest added back on convertible
-- notes (AMD's 2010 and 2020), and a loss quarter's count in a year whose
-- diluted count holds dilutive shares (S&P Global's fourth quarter of 2014).
-- Each basis is compared alone.
WITH paired AS (
    SELECT e.company_id,
           e.granularity,
           e.fiscal_year,
           e.fiscal_quarter,
           b.basis,
           CASE b.basis WHEN 'value' THEN e.value ELSE e.original_value END AS eps,
           CASE b.basis WHEN 'value' THEN n.value ELSE n.original_value END AS net_income,
           CASE b.basis WHEN 'value' THEN d.value ELSE d.original_value END AS diluted_shares
    FROM derived.ratio_inputs e
    JOIN derived.ratio_inputs n
      ON n.company_id = e.company_id AND n.input = 'net_income'
     AND n.granularity = e.granularity AND n.fiscal_year = e.fiscal_year
     AND n.fiscal_quarter = e.fiscal_quarter
    JOIN derived.ratio_inputs d
      ON d.company_id = e.company_id AND d.input = 'diluted_shares'
     AND d.granularity = e.granularity AND d.fiscal_year = e.fiscal_year
     AND d.fiscal_quarter = e.fiscal_quarter
    CROSS JOIN (VALUES ('value'), ('original_value')) AS b(basis)
    WHERE e.input = 'eps_diluted'
      AND e.granularity IN ('quarterly', 'yearly')
)
SELECT company_id,
       granularity,
       fiscal_year,
       fiscal_quarter,
       basis,
       eps,
       round(net_income / diluted_shares, 4) AS net_income_per_share,
       net_income,
       diluted_shares
FROM paired
WHERE eps IS NOT NULL
  AND diluted_shares > 0
  AND abs(eps - net_income / diluted_shares) > 0.03
  AND abs(eps - net_income / diluted_shares) > 0.05 * abs(net_income / diluted_shares)
ORDER BY company_id, fiscal_year, fiscal_quarter, granularity, basis;

\echo '--- Periods with no day they were published ---'
-- An input with no published_on: its quarter has no stored earnings release
-- (filings/core/releases.py) and no 10-Q, 10-K or 20-F of its own, and the
-- document its figure was printed in is dated on or before the period's end,
-- which dates nothing. An IR report the feed dates on its quarter's end, from
-- before the company's first XBRL filing (Amazon's 1997-1999 letters, Moody's
-- 2000-2002 reports, Netflix's second quarter of 2003). A daily ratio does not
-- take such a figure; a recent period here is a release or filing not stored.
-- The market inputs (a close, its market capitalisation, the dividends) and
-- the forward ones (the consensus at the close) are left out: a listing
-- trades in periods no stored release reports on, and a close and the
-- consensus beside it are public the day it trades.
SELECT company_id,
       granularity,
       min(fiscal_year) AS from_year,
       max(fiscal_year) AS to_year,
       count(*) AS inputs,
       count(DISTINCT (fiscal_year, fiscal_quarter)) AS periods
FROM derived.ratio_inputs
WHERE published_on IS NULL
  AND input NOT IN ('price', 'market_cap', 'dividends_per_share')
  AND source <> 'estimates'
GROUP BY company_id, granularity
ORDER BY company_id, granularity;

\echo '--- Quarters dated by a release that prints none of their results ---'
-- A quarter whose published_on is an 8-K or 6-K day on which no document's
-- tables print the quarter on a revenue, income or per-share row: the release
-- rule's fallback (decision 10), the first day that prints nothing of the
-- quarter, else the first 8-K or 6-K. Right where the release prints its
-- figures in prose or slide images (Tesla's letters of 2021 to April 2023)
-- or in tables the parser does not date; early where the day is a deliveries,
-- sales or preliminary release and the results came later unparsed. Compare
-- the day with the quarter's first KPI print (first_kpi_print).
WITH quarters AS (
    -- A quarter's inputs can carry two period ends a few days apart (a KPI
    -- placed by the calendar's estimate beside the filings' own date).
    SELECT company_id, fiscal_year, fiscal_quarter, published_on,
           min(period_end) AS period_end
    FROM derived.ratio_inputs
    WHERE granularity = 'quarterly' AND published_on IS NOT NULL
      AND period_end IS NOT NULL
      AND published_on <= period_end + 100
      AND input NOT IN ('price', 'market_cap', 'dividends_per_share')
      AND source <> 'estimates'
    GROUP BY company_id, fiscal_year, fiscal_quarter, published_on
),
released AS (
    SELECT q.*
    FROM quarters q
    WHERE EXISTS (
        SELECT 1 FROM docs.source_documents d
        WHERE d.company_id = q.company_id AND d.source = 'edgar'
          AND (d.form_type LIKE '8-K%' OR d.form_type LIKE '6-K%')
          AND d.published_date = q.published_on
    )
)
SELECT r.company_id,
       r.fiscal_year,
       r.fiscal_quarter,
       r.period_end,
       r.published_on,
       (SELECT min(k.printed_on)
        FROM derived.ratio_inputs k
        WHERE k.company_id = r.company_id AND k.granularity = 'quarterly'
          AND k.fiscal_year = r.fiscal_year AND k.fiscal_quarter = r.fiscal_quarter
          AND k.source IN ('kpi', 'members')) AS first_kpi_print
FROM released r
WHERE NOT EXISTS (
    SELECT 1
    FROM docs.source_documents d
    JOIN docs.document_cells c ON c.document_id = d.id
    WHERE d.company_id = r.company_id AND c.company_id = r.company_id
      AND d.source = 'edgar'
      AND (d.form_type LIKE '8-K%' OR d.form_type LIKE '6-K%')
      AND d.published_date = r.published_on
      AND c.column_kind <> 'forecast'
      AND c.unit IN ('currency', 'per_share', 'unknown')
      AND c.row_label ~* '(revenue|net sales|sales|net income|net earnings|net loss|per share|operating income)'
      AND ((c.period_end BETWEEN r.period_end - 7 AND r.period_end + 7
            AND (c.period_months = 3 OR (r.fiscal_quarter = 4 AND c.period_months = 4)))
           OR c.fiscal_label = 'Q' || r.fiscal_quarter || ' ' || r.fiscal_year)
)
ORDER BY r.company_id, r.fiscal_year, r.fiscal_quarter;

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

\echo '--- Companies whose inputs have no period ratios ---'
-- Inputs in derived.ratio_inputs and no row in derived.period_ratios: the
-- period_ratios stage failed or did not run (a database from before it).
-- Run make refresh COMPANY_IDS=<id> STAGES=ratios.
SELECT i.company_id, count(*) AS input_rows
FROM derived.ratio_inputs i
WHERE NOT EXISTS (
    SELECT 1 FROM derived.period_ratios r WHERE r.company_id = i.company_id
)
GROUP BY i.company_id
ORDER BY i.company_id;

\echo '--- Period ratios outside a plausible range ---'
-- Bounds that only a wrong scale or a misread input crosses: a share of
-- revenue below -1000% or above 300%, a current or quick ratio above 100,
-- days below zero or above 1,000, an asset turnover above 20, liabilities
-- above ten times the assets. A small denominator gives large values that
-- are right (Tesla's 2012 capital expenditures at 218% of revenue,
-- Palantir's 2024 ROIC on almost no invested capital), so returns, growth
-- and coverage are left out. Of the market ratios: a market capitalisation or
-- enterprise value above 20 trillion or below 10 million dollars, at the
-- period end's USD rate where it is in another currency (TSMC's NT$33.6
-- trillion of 2024 is $1.0 trillion), a price to sales or
-- EV to sales above 1,000, trailing or forward, a dividend yield above 50%
-- or a buyback yield above 100% (a price per depositary receipt over
-- ordinary shares, a count or dividend at another scale). Earnings
-- multiples, PEG and expected growth are left out: near zero earnings they
-- are large and right. A dividend yield above 10% is mostly a
-- special dividend or a return of capital the provider lists as one
-- (Microsoft's $3 of November 2004, ASML's 2007 and 2012 repayments). Read
-- the row's numerator and denominator, then the inputs of that period.
SELECT company_id,
       ratio,
       granularity,
       fiscal_year,
       fiscal_quarter,
       round(value::numeric, 2) AS value,
       round(original_value::numeric, 2) AS original_value,
       numerator,
       denominator
FROM derived.period_ratios r
CROSS JOIN LATERAL (VALUES (value), (original_value)) AS b(x)
LEFT JOIN LATERAL (
    SELECT units_per_usd FROM core.usd_exchange_rates x
    WHERE x.currency = r.currency AND x.rate_date <= r.period_end
      AND x.rate_date >= r.period_end - 14
    ORDER BY x.rate_date DESC LIMIT 1
) fx ON r.currency IS NOT NULL AND r.currency <> 'USD'
WHERE b.x IS NOT NULL
  AND ((ratio IN ('gross_margin', 'operating_margin', 'net_margin',
                  'ebitda_margin', 'fcf_margin', 'rd_to_revenue',
                  'sbc_to_revenue', 'capex_to_revenue')
        AND (b.x < -1000 OR b.x > 300))
    OR (ratio IN ('current_ratio', 'quick_ratio') AND b.x > 100)
    OR (ratio IN ('days_sales_outstanding', 'days_inventory', 'days_payable')
        AND (b.x < 0 OR b.x > 1000))
    OR (ratio = 'cash_conversion_cycle' AND abs(b.x) > 1000)
    OR (ratio = 'asset_turnover' AND b.x > 20)
    OR (ratio = 'liabilities_to_assets' AND (b.x < 0 OR b.x > 1000))
    OR (ratio IN ('market_cap', 'enterprise_value')
        AND (b.x / coalesce(fx.units_per_usd, 1) > 20e12
             OR b.x / coalesce(fx.units_per_usd, 1) < 10e6))
    OR (ratio IN ('ps', 'ev_sales', 'forward_ps', 'forward_ev_sales')
        AND b.x > 1000)
    OR (ratio = 'dividend_yield' AND b.x > 50)
    OR (ratio = 'buyback_yield' AND b.x > 100))
GROUP BY company_id, ratio, granularity, fiscal_year, fiscal_quarter, value,
         original_value, numerator, denominator
ORDER BY company_id, ratio, granularity, fiscal_year, fiscal_quarter;

\echo '--- Daily bases far from their four quarters as first printed ---'
-- Each period's first as-known base (derived.valuation_bases: the year less
-- the year to date before plus this one, as the latest filing prints them)
-- against the sum of its four quarters as first printed (ratio_inputs TTM),
-- where revenue or net income differ by 5% and a million, or diluted EPS by
-- 5% and two cents. Expected where a filing restated the year before on the
-- basis of the year's annual report, and the quarters mix two (Apple's
-- fiscal 2010 10-Qs after its 10-K/A for the revenue standard, Uber's 2021
-- 10-Qs, whose 2020 10-K already stood on the new basis), and where the
-- quarters reprint a business discontinued later (S&P Global's 2012). A
-- base far off elsewhere is a year to date read from the wrong line or a
-- comparative on another basis the rule did not catch (valuation.py).
WITH first AS (
    SELECT DISTINCT ON (company_id, fiscal_year, fiscal_quarter)
           company_id, fiscal_year, fiscal_quarter, effective_date,
           revenue_ttm, net_income_ttm, eps_ttm
    FROM derived.valuation_bases
    WHERE basis = 'as_known' AND fiscal_quarter <> 4
      AND (revenue_ttm IS NOT NULL OR net_income_ttm IS NOT NULL)
    ORDER BY company_id, fiscal_year, fiscal_quarter, effective_date
),
quarters AS (
    SELECT company_id, fiscal_year, fiscal_quarter,
           max(original_value) FILTER (WHERE input = 'revenue') AS revenue,
           max(original_value) FILTER (WHERE input = 'net_income') AS net_income,
           max(original_value) FILTER (WHERE input = 'eps_diluted') AS eps
    FROM derived.ratio_inputs
    WHERE granularity = 'ttm'
    GROUP BY company_id, fiscal_year, fiscal_quarter
)
SELECT f.company_id,
       f.fiscal_year,
       f.fiscal_quarter,
       f.effective_date,
       round(f.revenue_ttm / 1e6) AS base_revenue_m,
       round(q.revenue / 1e6) AS quarters_revenue_m,
       round(f.net_income_ttm / 1e6) AS base_net_income_m,
       round(q.net_income / 1e6) AS quarters_net_income_m,
       round(f.eps_ttm, 2) AS base_eps,
       round(q.eps, 2) AS quarters_eps
FROM first f
JOIN quarters q USING (company_id, fiscal_year, fiscal_quarter)
WHERE abs(f.revenue_ttm - q.revenue) > greatest(0.05 * abs(q.revenue), 1e6)
   OR abs(f.net_income_ttm - q.net_income) > greatest(0.05 * abs(q.net_income), 1e6)
   OR abs(f.eps_ttm - q.eps) > greatest(0.05 * abs(q.eps), 0.02)
ORDER BY f.company_id, f.fiscal_year, f.fiscal_quarter;

\echo '--- Period ratios that differ from the KPI of the same key ---'
-- The ratio as first printed against the company's own figure for it
-- (gross_margin, operating_margin, effective_tax_rate, revenue_growth,
-- free_cash_flow in the KPI tables), per company, ratio and granularity:
-- the periods compared, those off by more than half a point (1% for free
-- cash flow), and the mean and spread of the difference where off. A steady
-- offset in every period is a definition: Costco's gross margin leaves its
-- membership fees out where the statements' gross profit has them in (the
-- owner's choice, 2026-12-26), Walmart's is on net sales, and most
-- companies define free cash flow their own way. A few periods off, or a
-- spread as large as the mean, is a figure to read: a quarter the
-- statements derive wrong, a KPI read from the wrong column, a growth rate
-- the company states on a recast prior year (S&P Global's after 2012).
WITH k AS (
    SELECT company_id, kpi, 'quarterly' AS granularity, fiscal_year,
           fiscal_quarter, value::float8 AS kpi_value
    FROM derived.quarterly_kpis
    WHERE axis = '' AND member = ''
      AND kpi IN ('gross_margin', 'operating_margin', 'effective_tax_rate',
                  'revenue_growth', 'free_cash_flow')
    UNION ALL
    SELECT company_id, kpi, 'yearly', fiscal_year, 0, value::float8
    FROM derived.yearly_kpis
    WHERE axis = '' AND member = ''
      AND kpi IN ('gross_margin', 'operating_margin', 'effective_tax_rate',
                  'revenue_growth', 'free_cash_flow')
),
compared AS (
    SELECT r.company_id, r.ratio, r.granularity, r.fiscal_year,
           r.original_value - k.kpi_value AS difference,
           CASE WHEN r.ratio = 'free_cash_flow'
                THEN abs(r.original_value - k.kpi_value) > 0.01 * abs(k.kpi_value)
                ELSE abs(r.original_value - k.kpi_value) > 0.5 END AS off
    FROM derived.period_ratios r
    JOIN k ON k.company_id = r.company_id AND k.kpi = r.ratio
          AND k.granularity = r.granularity AND k.fiscal_year = r.fiscal_year
          AND k.fiscal_quarter = r.fiscal_quarter
    WHERE r.original_value IS NOT NULL
)
SELECT company_id,
       ratio,
       granularity,
       count(*) AS compared,
       count(*) FILTER (WHERE off) AS off,
       round(avg(difference) FILTER (WHERE off)::numeric, 2) AS mean_difference,
       round(stddev_samp(difference) FILTER (WHERE off)::numeric, 2) AS spread,
       min(fiscal_year) FILTER (WHERE off) AS first_year_off,
       max(fiscal_year) FILTER (WHERE off) AS last_year_off
FROM compared
GROUP BY company_id, ratio, granularity
HAVING count(*) FILTER (WHERE off) > 0
ORDER BY company_id, ratio, granularity;

\echo '--- Ratios a company has in no period ---'
-- A ratio of the catalog with no value at any granularity for a company
-- that has period ratios: an input it reads is missing (see the first
-- section, or a none row: Visa's gross margin, Moody's days inventory and
-- so its cash conversion cycle), or never positive where it divides
-- (interest expense a company prints net).
WITH computed AS (
    SELECT DISTINCT company_id, ratio FROM derived.period_ratios
),
companies AS (
    SELECT DISTINCT company_id FROM derived.period_ratios
),
catalog AS (
    SELECT DISTINCT ratio FROM derived.period_ratios
)
SELECT c.company_id,
       count(*) AS ratios,
       string_agg(k.ratio, ', ' ORDER BY k.ratio) AS missing
FROM companies c
CROSS JOIN catalog k
WHERE NOT EXISTS (
    SELECT 1 FROM computed x WHERE x.company_id = c.company_id AND x.ratio = k.ratio
)
GROUP BY c.company_id
ORDER BY c.company_id;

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
