# KPI work: what is left for Tesla, Meta, Alphabet, Broadcom and Amazon

As of 2026-12-21. This covers the KPI review of the five companies and the
follow-up pull requests #100, #102, #103 and #104, all merged into main.

- **Part A:** the decisions only the owner can make. Each one gives the
  options, what each would change, and a recommendation.
- **Parts B to D:** work a session can do without a decision.
- **Part E:** what a new session needs before it starts.

Company ids: Alphabet 2, Amazon 3, Tesla 5, Meta 9, Broadcom 14. Others
named below: Apple 1, Microsoft 4, Uber 6, Mastercard 12, S&P Global 13,
Moody's 16.

Decided since the review, so not asked again:

- **Dividends per share:** the global KPI is now a `flow`, so a Q4 is the
  year less nine months. Meta's and Broadcom's Q4 manual facts are gone, and
  the question of which quarter Broadcom's dividend falls in is moot.
- **Meta's employees for FY2013-14:** the 10-K employees documents now give
  them (6,337 and 9,199), so issue 294 can be closed (D2).
- **Tesla's segment revenue:** it comes from the statements now, since a
  segment's own profit measure makes its members segments.

---

## A. Decisions for the owner

To answer, give the item number and a letter, for example "A3 b, A7 a".
Most answers become a mapping or a definition row in the company's folder
(`migrations/data/companies/<ticker>/`), then
`make overrides-load COMPANY_IDS=<id>` and
`make refresh COMPANY_IDS=<id> STAGES=kpi`. Answers that need more work say
so under **Then**.

### Tesla (5)

**A1. Non-GAAP net income and EPS before Q3 2016**

**Now:** until Q3 2016, Tesla's non-GAAP figures excluded stock-based
compensation and also added back lease accounting (resale value
guarantees). From Q3 2016 they exclude stock-based compensation only. Both
are kept as first printed, so FY2016 mixes the two: the year reads
-413.6m, while its quarters add up to -219.9m. `17` lists that year as a
flow whose quarters miss it.

- **a.** Keep them as printed. The series then breaks at Q3 2016, and `17`
  keeps listing FY2016; dismiss it as explained.
- **b.** Move 2013 to Q2 2016 to a key of their own, for example
  `non_gaap_net_income_ex_sbc_and_lease`. The main series then starts at
  Q3 2016 on one basis. This is what was already done for the margin
  excluding stock-based compensation.

**Recommended:** b. It matches how the margin was handled, and the main
series then means one thing.

**A2. The February 2014 "28% automotive gross margin by Q4" guidance**

**Now:** it's accepted under GAAP `automotive_gross_margin`, but the letter
states the target excluding ZEV credits, a non-GAAP basis.

- **a.** Move it to `non_gaap_automotive_gross_margin_ex_sbc`, where its
  result, 22.0%, is.
- **b.** Leave it under GAAP, where it's compared with a GAAP result on
  another basis.
- **c.** Reject it, and have no guidance for that quarter.

**Recommended:** a.

**A3. Automotive gross margin for 2015-16**

**Now:** first printed including services. The 2017 10-K recast those
years without services (FY2015: 25% recast, against 22.9% first printed),
so the series changes meaning in 2017.

- **a.** Keep it as printed, with a break in 2017. This follows the rule
  that a KPI is its first print.
- **b.** Read 2015-16 from the 2017 10-K's recast figures, so the series is
  one basis. Only the years are recast, not the quarters.

**Recommended:** a. The quarters can't follow the recast, and b would mix
recast years with quarters as filed.

**A4. "Days of sales" in the 2019 letters**

**Now:** the 2019 letters print global inventory as "days of sales". Later
letters print "days of supply", which mapping 500279 reads into
`days_of_supply`. The 2019 row is unread.

- **a.** The same KPI: widen mapping 500279 to read "days of sales" too.
  `days_of_supply` then starts in 2019.
- **b.** A different measure: a KPI of its own, `days_of_sales`.
- **c.** Leave 2019 unread.

**Recommended:** a, if you know the two are one measure renamed; else c.

**A5. Active FSD subscriptions**

**Now:** the quarterly updates print this row in the operational summary
from Q4 2025, and nothing reads it.

- **a.** Add a Tesla KPI, `fsd_subscriptions`: a stock, a count, read by one
  mapping. Its series starts at Q4 2025.
- **b.** Leave it out.

**Recommended:** a. It's cheap, and Tesla headlines it.

**A6. A model run for 2021 to early 2023**

**Now:** the letters of 2021 to April 2023 print the operational summary
in the slide images only, with no text layer. So Tesla's storage, solar,
Supercharger and location counts have holes there. Some of them (storage
deployed, for example) are stated in the 10-Q MD&A prose.

- **a.** Run `make kpi-propose COMPANY_IDS=5 KPIS=<those keys>` on those
  quarters. Estimate the cost first: at $0.20 or more it needs your
  approval. Then review what comes out (`review-kpi-proposals`).
- **b.** Record each hole as a dismissed `gap` issue, naming the letters
  checked.
- **c.** Leave them as gaps.

**Recommended:** a, then b for whatever the prose doesn't state.

### Meta (9)

**A7. DAU and MAU in a year**

**Now:** the review agent changed these KPIs from `average` to `stock`
without asking, so a year shows Q4's figure. FY2025 daily active people
now reads 3.58 billion (December 2025). As the mean of four quarters it
read 3.51 billion.

- **a.** Keep `stock`: the year is the Q4 figure, which is what Meta
  headlines in the Q4 release.
- **b.** Revert to `average`: the year is the mean of the four quarters.

**Recommended:** a.

**A8. Capital expenditures**

**Now:** `capital_expenditures` is purchases of property and equipment
(FY2025 Q4: 21,383 million). From 2019 Meta's headline and guided capex
also include principal payments on finance leases, so the guidance is on
another basis than the results it's compared with.

- **a.** A new Meta key for the headline basis, which takes the guidance
  and the headline figure. `capital_expenditures` stays purchases.
- **b.** Move `capital_expenditures` itself to the headline basis from
  2019. It then differs from every other company's.
- **c.** Leave it as it is.

**Recommended:** a.

**A9. Share repurchases**

**Now:** the KPI is the cash paid, from the cash flow statement. FY2025's
quarters are 12,754, 10,167, 3,327 and 0 million. The release bullets state
the value repurchased in the quarter, which can differ from the cash paid.

- **a.** Cash paid, as now. It's on the same basis as every other company.
- **b.** The value repurchased, as the release states it.

**Recommended:** a.

**A10. Figures "excluding" one-time charges (2025-26)**

**Now:** Meta prints operating income, EPS and the tax rate excluding a
one-time tax charge (Q3 2025) and litigation charges (Q1 and Q3 2026). They
aren't stored. Its non-GAAP series otherwise ends years earlier.

- **a.** Put them under the `non_gaap_` keys, for those quarters only.
- **b.** A key of their own, for example `eps_diluted_ex_one_time`.
- **c.** Leave them out.

**Recommended:** c, or a if you want a non-GAAP figure wherever Meta prints
one. The figures appear in three quarters only.

**A11. Ad impressions growth across 2019**

**Now:** before 2019 Meta printed ads-delivered growth for Facebook alone.
From 2019 it prints impressions growth for the Family of Apps. Both are
under `ad_impressions_growth`.

- **a.** One key, with the change of scope noted in its description.
- **b.** Two keys, split at 2019.

**Recommended:** b, since the scope changed from one app to all of them.

**A12. Mobile DAU, mobile MAU and mobile share of ad revenue (2012-16)**

- **a.** Add three Meta KPIs, each ending in 2016.
- **b.** Leave them out.

**Recommended:** b, unless you want the mobile transition history. They
stop in 2016.

**A13. The Reality Labs operating loss outlook (for example $18-19B for 2026)**

- **a.** Segment `operating_income` guidance on the Reality Labs member,
  stored negative.
- **b.** Leave it out.

**Recommended:** a. The result already exists as a segment line.

### Alphabet (2)

**A14. Non-GAAP figures "excluding the EC fine"**

**Now:** Alphabet prints operating income, net income and margin excluding
the EC fine only in the quarters with a fine (Q2 2017, Q2 2018, Q1 2019,
Q3 2025), plus "Operating income (Non-GAAP)" rows in 2018-2020. Its
non-GAAP series otherwise ends in 2016. The rows are unread.

- **a.** Join them to the `non_gaap_` series, for those quarters only.
- **b.** A key of their own, `*_ex_ec_fine`.
- **c.** Leave them unread, and let `19` stop listing them through an
  ignore mapping.

**Recommended:** c. Four quarters of an adjustment don't make a series.

**A15. Net income since the 2026 preferred stock**

**Now:** the KPI is `NetIncomeLoss`, $26.47B in Q3 2026. The release
headlines net income available to common stockholders, $26.17B.

- **a.** Keep `NetIncomeLoss`. It's the same reading as every other company.
- **b.** Read the line available to common stockholders where a company
  tags it. This changes `standard_lines` in
  `filings/refresh/published.py`, a statements-side change for every
  company. It needs snapshots of every company.

**Recommended:** a. EPS already divides the amount available to common
stockholders.

**A16. "Google other revenues" (2015-19)**

**Now:** unmapped. It included Cloud and hardware, so it is not the 2020+
subscriptions, platforms and devices line.

- **a.** A member of its own on the revenue split, "Google other
  (2015-2019)".
- **b.** Leave it unmapped.

**Recommended:** a. It fills the split in those years without joining it
to a later series that means something else.

### Broadcom (14)

**A17. Non-GAAP revenue**

**Now:** `non_gaap_revenue` holds Q3 FY2013 to FY2019 only, the quarters
where it differs from GAAP revenue (acquisition accounting).

- **a.** Keep it only where it differs.
- **b.** Read it wherever a non-GAAP table prints it. It then repeats GAAP
  revenue in most quarters.

**Recommended:** a.

**A18. FY2024's "revenue up 11% excluding VMware"**

- **a.** It is `organic_revenue_growth`. Read "excluding <acquisition>" as
  that basis in a Broadcom row of the KPI, which changes Broadcom's prompts
  only. Widening the global row's pattern instead would change every
  company's.
- **b.** A KPI of its own, growth excluding acquisitions.
- **c.** Leave it out.

**Recommended:** a. Organic growth commonly means excluding acquisitions.

### Amazon (3)

**A19. Operating expenses**

**Now:** Amazon's own "Total operating expenses" includes cost of sales.
Its 2008-10 XBRL tags `OperatingExpenses` that way too (Q1 2009: 4,645
million, against about 1,000 without cost of sales). Most companies'
operating expenses exclude cost of sales.

- **a.** Amazon's own total, including cost of sales, as printed.
- **b.** Excluding cost of sales: the total less cost of sales, so it's
  comparable with other companies. A computed figure needs code or a
  definition with a formula.

**Recommended:** a. It's what Amazon prints, and the description says what it
includes.

**A20. Capex in 2016-17**

**Now:** in 2016-17 Amazon printed capex net of proceeds from sales and
incentives; in other years gross.

- **a.** Keep it as printed, with the basis noted in the KPI's description.
- **b.** Leave 2016-17 out, so the series is one basis with a hole.
- **c.** Read gross purchases for 2016-17 from the cash flow statement.

**Recommended:** c if the statement prints the gross line in those years,
else a.

**A21. Net sales by product group** (online stores, physical stores,
third-party seller services, subscriptions, advertising, AWS, other; from
2017)

**Now:** the statements already split revenue this way, but the revenue KPI
doesn't have the members. `19` lists the rows unread.

- **a.** Make them revenue members on Product.
- **b.** Leave them out.

**Recommended:** a. Do it after A23, since A23 moves the segments off the
same axis.

**A22. More retail KPIs**

- **a.** Add shipping revenue and net shipping costs (2009-2017).
- **b.** Add ROIC (2010-2015).
- **c.** Both.
- **d.** Neither.

**Recommended:** d. All three stopped years ago.

**A23. The segments' axis**

**Now:** North America, International and AWS are Amazon's reportable
segments, but the overrides put them on Product beside the product groups.

- **a.** Move them to Business Segment. This is a statements change
  (`fix-segments`): a full refresh, the segment charts checked, and
  `make chart-audit`. The KPI segments follow from the statements.
- **b.** Leave them on Product.

**Recommended:** a.

**A24. FCF less finance leases, and FCF less principal repayments**

**Now:** Amazon stopped printing both after Q4 2024. They're trailing
twelve months (TTM).

- **a.** Compute them from the cash flow lines. That needs a computed-KPI
  rule, which the KPI stage doesn't have today.
- **b.** Record them as ended: a dismissed `gap` issue each, naming the Q1
  2025 release as the first without them.

**Recommended:** b.

**A25. The 66 guidance repeats from the MD&A**

**Now:** each 10-Q's MD&A repeats the release's revenue growth guidance a
day later, and those 66 facts are accepted. So each quarter has the same
guidance two or three times, including the IR PDF copy (see C6).

- **a.** Keep them accepted, and fix the duplicates in code (C6), so that
  one copy counts.
- **b.** Reject them now, as duplicates.

**Recommended:** a. Rejecting a correct fact would mean filing it as wrong.

**A26. Optional: OpenAI's and Anthropic's other commitments**

**Now:** RPO added by each customer is mapped (one figure each, Q1 and Q2
2026).

- **a.** Add the gigawatt capacity commitments (OpenAI about 2 GW of
  Trainium from 2027, Anthropic up to 5 GW).
- **b.** Add Amazon's investments in them ($15.0bn and $13.7bn in OpenAI
  in 2026, $35.0bn committed in total).
- **c.** Neither.

**Recommended:** c. Each is one or two figures, not a series.

### Global (all companies)

These change every company's prompts, so label the golden set first
(`improve-kpi-extraction`).

**A27. Candidate global KPIs.** Answer yes or no for each:

- **a.** `advertising_revenue` (Meta has a company key; Alphabet and Amazon
  print it too).
- **b.** Cash and marketable securities (Meta headlines it; most companies
  print it).
- **c.** Operating income growth excluding FX (Amazon, about 900 cells).
- **d.** Free cash flow margin (Broadcom prints it every quarter from
  FY2021).
- **e.** `non_gaap_gross_profit` (Broadcom).

**Recommended:** a, b and d. They are printed by several companies.

**A28. Global mapping 3 (net income)**

**Now:** its pattern reads "Net income attributable to common stockholders
- Non-GAAP" as GAAP net income. Tesla works around it with mapping 500240.

- **a.** Narrow the global row to leave out rows that say Non-GAAP. That
  can change any company's net income prints. Check `17`'s anchors for
  every company after.
- **b.** Keep it, with workarounds per company.

**Recommended:** a.

---

## B. Code work, no decision needed

Prove each change with before-and-after snapshots of every company
(`make refresh-snapshot` and `make refresh-compare`), and raise
`PARSER_VERSION` for a parser change. Since #104 a snapshot takes minutes,
not most of an hour.

1. **Let `17` allow a print's own rounding.** "Prints that disagree" counts
   a whole percent ("49%") beside the statement's 49.27, and Tesla's 10-Q
   MD&A's 26 beside the 10-K's 25.6. A print with no decimals should agree
   within half a unit, as amounts already do within their scale. This
   would clear most of Tesla's 349 rows, 64 of Broadcom's 111, and much of
   Meta's and Amazon's. It is the cheapest item with the largest effect.
2. **Teach `17` about dismissed `gap` issues**, the way `19` reads them.
   Mastercard's annual-only RPO still shows as missing quarters.
3. **A dash is zero** (open issue 300). Amazon's release cash flow
   statements print "—" in "Common stock repurchased" for quarters with no
   buyback. The cell's value is null, so `share_repurchases` has 37 missing
   quarters (2008 Q1, 2010-2011, 2013-2021) and stops at Q1 2024. Rule: in
   a statement table, a lone "—" in a row with figures in other columns is
   0, as "—%" already is. Mapping 300258 already reads the row.
4. **Outlook ranges "A +/- B".** Broadcom's outlook tables from FY2014 to
   FY2019 print "Net Revenue $3,533M +/- $75M", "Gross Margin 30.75% +/-
   1%", and FY2012 "47.5% plus/minus 100bps". Only the reconciling items
   column is stored (doc 1852: 12 cells). So revenue guidance starts only in
   FY2019, and gross margin guidance never lands; about 40 releases. Read
   these as the range A-B to A+B with point A, as "$285 - $295 million" is
   read in `cells.py`. The prose side already reads "plus or minus"
   (`filings/kpis/clauses.py`).
5. **Earnings exhibits under an 8-K without Item 2.02**
   (`filings/documents/edgar.py`). Broadcom's Q1 FY2011 release, 8-K
   0000950123-11-017130 (filed 2011-02-23, Item 2.01), EX-99.1
   `f58450exv99w1.htm`, "Avago Technologies Limited Announces First
   Quarter Fiscal Year 2011 Financial Results", is still missing. Keep an
   8-K whose EX-99 title reads "Announces ... Financial Results", whatever
   its items. Tesla's Q3 2011 letter had the same cause and is now stored
   through an `ir` page row.
6. **Change columns and bare-year headers still undated.** #102 and #103
   fixed part of this area, so re-check each case first:
   - **Meta's segment growth** (issue 295). MD&A columns "% change | (in
     millions...)" and "2021 vs 2020 % Change" are undated. Family of Apps
     misses 4 quarters of 2021-2022, and Reality Labs 2022 plus the
     2024-2025 years.
   - **Alphabet's regional growth from Q4 2022.** Two "% Change from Prior
     Period" blocks, one against a year earlier and one against the
     quarter before, sit under one header (`googexhibit991q32026.htm`: US
     39% and 11%). Date a change column by its own block's comparison
     column, and call it `yoy` only when the dates are a year apart.
   - **Alphabet's 10-Q Executive Overview** (issue 276). From Q1 2022 the
     columns are "2022 | 2021", with the three months named in the lead-in.
     Mapping 200148 ignores them, so quarterly operating expenses stop at
     Q4 2016 (Q1 2023: 21,760 in `goog-20230331.htm`).
   - **Amazon's bare years over six or twelve months.** Q2 2020 prints the
     six months under "2019" (mapping 300230 ignores it), and Q1 releases
     2020-2026 print TTM cash flows under bare years.
   - **Broadcom's change beside bare years.** "GAAP | 2020 | 2019 | Change"
     in the FY2020 release leaves revenue growth FY2020 undated, and the
     same goes for "Change | Y/Y" in the FY2016-2019 segment tables.
7. **Tesla Q4 figures from the update decks.** Tesla has no Q4 diluted EPS
   from 2019 on (issue 232), and Q4 automotive gross margin is present
   only for 2021 (issue 233). The slide reader now reads the decks'
   financial summary, so find out whether a mapping or a slide rule is
   missing. Check `document_cells` of a Q4 deck for "Diluted EPS" and
   "Total automotive gross margin".
8. **Q4 2016 net income**, a statements-side change. Meta's mixes ASU
   2016-09's restated year with the 10-Qs as filed, and its operating cash
   flow does too. Tesla's leaves out noncontrolling interests: -219.5m,
   against the -121.3m attributable. It is ProfitLoss for the year less
   NetIncomeLoss for nine months. Check `standard_lines`' "ProfitLoss less
   NCI" path where the 10-Qs tag NetIncomeLoss and the 10-K ProfitLoss.
   This is the last anchor miss at both companies.
9. **Slide-reader cases not fixed in #104:**
   - findings 6 and 7 of the PR 103 review: a footnote mark beside an empty
     change cell, and a label ending in a number;
   - slide titles spelled from run-together capitals
     ("STATEMENTOFCASHFLOWS");
   - ASML's mixed-case headings.

   None of them affects a figure a mapping reads today.
10. **Smaller ones:**
    - **Amazon's shareholder letters dated a year late** (`ir.py`, issue
      47). A letter for year Y is published in April of Y+1. The 2024
      letter is dated 2026-02-05, and the 2025 letter 2026-12-31.
    - **Broadcom's Q2-Q3 FY2020 highlight columns are shifted** (docs 1824
      and 1825). The non-GAAP values sit one column left of their headers;
      mapping 1400123 ignores them. Align a short header row to the right.
    - **Alphabet's one-column 10-K tables dated "from YYYY to YYYY".**
    - **Amazon's releases before Q3 2003 are not stored.**
    - **`17`'s "no stored release" counts only `edgar` documents.** It should
      also count an `ir` document whose URL is on sec.gov (Tesla Q3 2011).
    - **`19` false positives:**
      - a segment row in a "Cost of Revenues" table (Tesla);
      - component rows such as "Amortization of ..." under operating
        expenses (Broadcom).

## C. Extractor work

Each item is measured on the golden set (`improve-kpi-extraction`).

1. **The verifier calls a measure the KPI itself names "a part".**
   "We surpassed 150 million YouTube Music and Premium subscribers" was
   rejected as a part of paid subscriptions. It is manual fact 200174 until
   this is fixed.
2. **Grounding rejects "0%".** Alphabet's "effective tax rate was ... 11%
   and 0% ... for the quarters ended December 31, 2018 and 2019" was
   dropped as "0 not printed". It is manual fact 200173 until this is fixed.
3. **Tesla 2013-2015 headlines.** The model files Model S figures on the
   "Model 3/Y" member, and they are dropped as segment-unnamed, 22 times.
   "Cars" isn't read as a counted noun ("delivering 6,457 cars"). Model S
   was Tesla's only model then, so only two fixes are general:
   - show the model only the members current in the document's year;
   - keep a model name that is no listed member on the company.

   Manual facts 500005, 500008 and 500009 stay until then. Label the letters
   of 2014-05-07, 2014-07-31, 2015-02-11, 2015-05-06 and 2015-08-05 into
   dev first.
4. **A same-day transcript's approximation outranks the release's exact
   print.** Meta's "approximately 37,700 employees" beat the exact count;
   six were rejected by hand (facts 39867, 39878, 39890, 39905, 39899 and
   39846). Rank a release before a transcript of the same day.
5. **A non-GAAP heading sets the basis of what's under it** (Broadcom, open
   issue 66). The FY2015 Q3 to FY2018 Q2 growth under "Non-GAAP Results
   From Continuing Operations" was filed as GAAP.
6. **Guidance printed in two copies of one release, or repeated in the
   MD&A, becomes two or three issues** (Amazon, from 2018). An example is
   Q4 2026 revenue of 240.0-247.0 billion, from doc 919 and the IR PDF. In
   `kpis/stages/guidance.py`, treat issues of the same KPI, cut, period and
   range issued within a few days as one, keeping the EDGAR copy. This is
   linked to A25.
7. **Score the test split.** The extractor changes in #100 were scored on
   dev only, with no change: 1,395 right and 48 wrong. It's a model run, so
   estimate the cost first.
8. **Golden labels.** Meta's 5 new keys and widened `ad_impressions_growth`
   change Meta's prompts, and Amazon's widened `seller_unit_mix` changes
   Amazon's. Label them in the companies' golden documents.

## D. Housekeeping

1. **Re-extract documents once the parser branches settle.** Main is at
   `PARSER_VERSION = 37`, and the database is mixed:
   - Apple, NVIDIA and part of company 20 are at 38, from another
     session's branch;
   - companies 10, 12, 13, 16, 17, 19, 20 and 21 are at 37, but from other
     branches;
   - the rest, Tesla, Walmart and AMD among them, are at 36.

   Extraction re-reads any document whose version differs from the
   code's, so running main's 37 now would overwrite version 38's cells and
   skip the other branches' 37. The other two leftovers documents
   (`kpi-leftovers-2026-12-20*.md`) need the same step. Once every parser
   branch is merged with the version raised past theirs, run
   `make documents-extract` for every company, then a full `make refresh`,
   then a snapshot comparison.
2. **Open issues that look fixed: verify and close.** Close each through the
   API with its fix, never by deleting it.
   - **301, Amazon RPO:** the XBRL instance reader (#102) fills it through
     Q3 2026.
   - **299, Amazon International and AWS growth:** 97 quarters through Q3
     2026 since the percent-block fix.
   - **50, Tesla production and deliveries releases:** dated by their
     title in #103, 55 quarters through Q3 2026.
   - **234, Tesla Superchargers, locations, storage and solar:** filled from
     the slide text in #103 through Q3 2026, except the 2021 to early-2023
     holes (A6).
   - **294, Meta employees FY2013-14:** filled from the 10-K employees
     documents.
3. **Other open issues for the five companies.**
   `make diagnose COMPANY_IDS=<id> FILES=0` lists them with today's values.
   - Alphabet: 25, 26, 27, 28 and 276 (B6);
   - Amazon: 47 (B10), 48 and 300 (B3);
   - Tesla: 53, 231, 232 and 233 (B7);
   - Meta: 54, 55, 56, 295 (B6) and 296;
   - Broadcom: 66 (C5).
4. **`19`'s "splits that stop while the company series goes on".** It lists
   41 splits across all companies. Each is either a real end (a dismissed
   `gap` issue) or a mapping that stopped matching. Examples: Moody's
   segment operating income and Alphabet's growth by region, both ending in
   Q3 2021.
5. **Alphabet's Cloud backlog for Q4 2025.** The series holds Q3 2025 and Q1
   to Q3 2026. Q4 2025's figure is only in prose: a small model run, or a
   manual fact.
6. **Outside the five companies, found along the way:**
   - **Apple:** its Q4 2018 release's "Cash dividends declared per share"
     is unread. Re-check after the dividends `flow` change, which may
     already fill the fourth quarters `17` listed.
   - **Uber:** `17` shows one new unmapped label, 640 against 639, not yet
     looked at.
7. **Casebook entries for `fix-kpis`,** through `update-pipeline-skills`.
   The casebook doesn't yet record:
   - the XBRL instance reader, with Mastercard's RPO on another dimension
     from FY2022 and Uber's real RPO gaps;
   - a customer as a KPI of its own, not a member, since `19` would treat a
     member as a segment (Amazon's OpenAI and Anthropic);
   - the TTM rule: a TTM row matches only a mapping that names TTM;
   - Tesla's operational summary, read from the slides' hidden text;
   - a mapping's precedence by id: an `ignore` must have a lower id than
     the mapping it overrides (Alphabet's 200074).
8. **Manual facts.** Of the 74 the review added, 8 remain:
   - **Tesla's six:**
     - 500001, MWh beside a GWh series;
     - 500003, filed under "Europe";
     - 500005, 500008 and 500009 (C3);
     - 500012, the margin excluding stock-based compensation, which no
       table prints.
   - **Alphabet's two:** 200173 (C2) and 200174 (C1).

   Alphabet's 76 older paid-clicks and cost-per-click rows are read by a
   pattern and stay. After any extractor change, re-run
   `.claude/skills/fix-kpis/scripts/manual_facts_audit.py --offline` and
   delete what it finds.

---

## E. Starting a new session

- Read `AGENTS.md`, then the skill for the item:
  - `fix-kpis` for A, B7, D4 and D5;
  - `improve-kpi-extraction` for C;
  - `debug-pipeline-code` for B;
  - `fix-segments` for A23.
- **Back up the review schema** before anything that could touch it:
  `make review-backup DEST=backups/`.
- **Model runs:** the key comes from
  `export KPI_LLM_API_KEY="$(security find-generic-password -s openrouter-api-key -w)"`.
  Ask before any batch of $0.20 or more.
- **Shared database:** other sessions run per-company work in the same
  `rag_db`. Load overrides with `COMPANY_IDS=`, and edit only the folders the
  task is about.
- **Before pushing:** run `make typecheck`. Pre-commit doesn't run mypy;
  CI does.
- **Checking a company:** `make diagnose COMPANY_IDS=<id> FILES=17,19` plus
  `make kpi-grid COMPANY_ID=<id>`. `19` runs in under a minute for every
  company.
