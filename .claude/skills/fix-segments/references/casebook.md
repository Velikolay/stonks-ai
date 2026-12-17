# Segment casebook

Every symptom seen so far, its cause and its fix or explanation, each with the
company and filing it was found at. Find the row that matches before writing
anything; add a row when a fix taught something no row covers (see the
`update-pipeline-skills` skill). Paths are relative to this file.

Contents: [Axes that do not add up](#axes-that-do-not-add-up) ·
[One period that looks wrong](#one-period-that-looks-wrong) ·
[Profit and cost lines](#profit-and-cost-lines) ·
[Explained: what stays unsplit](#explained-what-stays-unsplit-and-why)

## Axes that do not add up

Rows of chart-audit's last list, `make chart-audit`'s "axes that do not add up".

| What the axis list shows | Where the cause shows | Usual fix |
| --- | --- | --- |
| An axis that added up until a new filing, with every period's members renamed at once ("Taiwan (3)") | `14`: declared breakdowns that never add up | The new filing printed a footnote number after each member, and the latest label names the member. Handled in code: `without_footnote_mark` drops a trailing " (n)" when a member is named (NVIDIA's fiscal 2027 10-Qs). Write no override. A marker in another form ("Taiwan*", "(a)") is not stripped: extend the rule, with a test, rather than overriding each member |
| `0/n no_breakdown` on an axis whose members exist every year | `16`: distinct members of one filing merged into one label | A filing's label linkbase crossed its labels (AMD's FY2024 10-K): fact overrides onto the members' own labels, bounded by filing period |
| `0/n no_breakdown`, members adding up to a member of another axis | `14`: axes whose members add up to a member of another axis | Clone the remaining member onto the axis (TSMC's non-wafer revenue on Technology) |
| `unsplit` for years where the other cut has every member | `15`: revenue facts cut two ways but stored on one cut only | Clone the facts onto the other cut's member (Netflix's streaming regions onto Product) |
| A run of `unsplit` or `gap_inside` in the earliest or latest years only | `make xbrl-facts` on a filing of those years | Tagged but not stored is a parser rule (TSMC's node note before FY2025); not tagged is explained |
| `member_remainder` in the latest years | `14`'s remainder query, `16`'s renames | A member relabelled in the latest 10-K (Moody's "Total Decision Solutions") |
| One quarter `unsplit` in an otherwise exact run | `16` and the breaks | See [One period that looks wrong](#one-period-that-looks-wrong) |
| `short` under 1% for years a member is rounded coarser (Netflix's DVD to $100 million) | the members' values | Explained |

## One period that looks wrong

Each row of `16` or of the audit's breaks is one of these. Find the cause in
the data before writing anything: the first stage where the member is wrong
(see Isolate the layer in the `debug-pipeline-code` skill) tells you which.

| What `16` or the audit shows | Usual cause | Fix |
| --- | --- | --- |
| One period carried by two members of a line with the same value, the two series one after the other (`16`'s rename rows; Tesla's "Automotive leasing" on Automotive Leasing to 2020 and Automotive Revenues from 2020) | Fact overrides moved the line's undimensioned facts onto another line's split (lease revenue onto revenue by product, overrides 2-3 and 13-14) and left the notes' member copies behind as a line of their own. Each note tagged its copy on another member, and the two members carry other lines' real splits, so a member rename would move those too | Fact overrides on the leftover copies, keyed on concept, axis and member, onto the same target as the undimensioned facts (overrides 211-215). Check first that each copy equals the undimensioned fact of its filing and has its weight: dedup then keeps one row, and the stray line loses the members |
| A member missing in the latest period, and `16`'s last query pairs it with a new member that equals it in the comparatives | The 10-K renamed the member (Microsoft's FY2026 10-K files Gaming as `msft:XBOXMember`, equal for fiscal 2024-2025) | A fact override onto the old qname and label (override 137). A dimension override on the new qname would also take the label group of any older member with that name: the 2013-2017 Xbox line would become Gaming |
| A member negative or missing in Q4 only, its Q1-Q3 positive (`source_type = 'calculated'`) | The 10-K split differs from its quarters' split, and Q4 subtracts nine months on the old basis (Microsoft's FY2023 10-K carving Dynamics out of Other: Q4 Other = 211 - 4,135) | Read `q4_sources` from `--dump-dir`. A later 10-K paired with a 10-Q that prints the nine months on the new split takes over (see Quarterly derivation). If none exists, the year stays gray |
| A member missing in one or two quarters while its own filing tagged it, often with `"<parent> (remainder)"` | The slot dropped out of `dimension_normalization`: a fact override bounded only by period also caught a restated reprint, so the slot saw two values (Alphabet's overrides 63 and 65) | Bound the override by `from_filing_period` and `to_filing_period` |
| A parent member not opened into its split for one quarter (the audit shows its children missing, the parent added) | The children have no value in that quarter. For a Q4, an earlier quarter of the year lacks them, and Q4 is only calculated when Q1-Q3 exist (Alphabet's 2016: the Q1 10-Q tagged Google but not its children; next year's 10-Q reprinted them, beside Google one million off, which dedup took for a recast until a one-unit change counted as re-rounding) | Look for a later filing that printed the children for that quarter (`financial_facts_normalized`, `is_duplicate`) and why it lost. A child tagged under another concept or axis is an override; one never tagged is explained |
| Members over the line in one period, coverage doubling, with `new_members` | Two splits mixed. 16 already skips a later filing whose members alone cover the line as the neighbours do (a second presentation). A row here means the new members only make sense with the old ones, usually a renamed member reprinted beside its old name | Find the renamed pair in `16`'s last query and merge it (Microsoft's FY2026 10-K filing Search and News Advertising under the older `SearchAdvertisingMember`, fact override 141) |
| A segment or reconciling member missing in one quarter while the line and the other members are there | The filing tagged the member twice in that slot, once cut again by a second dimension. Before `without_finer_cuts` the two values dropped the slot (Microsoft's Corporate and Other, September 2014 and 2015) | Check `financial_fact_dimensions` for the fact ids in `09`'s conflicts. A second real coordinate is now dropped; a conflict left between two single-coordinate facts is the filer's |
| An earlier presentation unsplit in one year while the years around it split | A member renamed or moved to another qname in that year's filings, so the set no longer matches across 10-Ks (Microsoft's FY2013 10-K: Windows & Windows Live became Windows Division, and Unallocated and other moved onto `CorporateAndReconcilingItemsMember`) | A dimension override for a pure rename; a fact override bounded by filing period when the qname means something else in other years (overrides 138-140) |
| A member present in every quarter but one, with no rename and no override involved | The quarter's own filing never tagged it, or tagged it under another concept | Check `financial_facts` for that filing; rewrite the other concept onto the line, or explain it |
| A Q4 whose members exceed the line, with one member gone that quarter | The 10-K moved a business to discontinued operations after the third quarter, so the line's Q4 is the 10-K minus nine months that still include it (Alphabet's FY2012 10-K and Motorola Home: Q4 revenue 13,215 against 12,904 + 1,515 = 14,419 of members) | Explained: the members are on the 10-K's basis, the filed quarters are not |

Explaining a row means naming the filing and the period, as for any other
diagnostic. Earlier presentations, segment profit before unallocated costs and
a member reprinted coarser than its parent stay listed and stay explained; see
below.

## Profit and cost lines

Revenue usually splits by itself; the lines below it need the reconciling
pieces and the ASU 2023-07 disclosures brought onto revenue's axis. The
patterns found so far, each with the company it was fixed at:

| What shows | Cause | Fix |
| --- | --- | --- |
| Operating income by segment `over` or `no_breakdown` every year | The corporate, unallocated or elimination member stays on `ConsolidationItemsAxis` (Alphabet 2011-2013, S&P Global, Walmart FY2010-2013) | A dimension row per qname onto revenue's axis, legacy qnames included (`UnallocatedAmountToSegmentMember`, `MaterialReconcilingItemsMember`, a filer's `OtherUnallocatedMember`) |
| The split misses by a reconciling amount in some years only | The filer flipped its sign (S&P Global tags corporate expense positive from FY2024), or a non-segment item sits inside the line (S&P's equity income from 2022) | `to_weight` -1 bounded by filing period with a company concept row of weight 1; a clone of the item onto the axis |
| Segment cost, R&D or SG&A by segment that never joins the face line | The filer tagged each segment's amount as its own concept (Broadcom's `avgo:InfrastructureSoftwareCostOfRevenue`) | Rewrite the concept to the face concept, keeping the dimensions |
| A single-segment filer's ASU 2023-07 expenses as separate one-member lines | They split one face line by nature (Mastercard's G&A: personnel, data processing, fees, other, FX) | Rewrite them onto that line on one named axis; check signs (`to_weight`) |
| A line labelled after a segment column ("Operating segments - Graphics") | `SegmentReportingOtherItemAmount` had no concept override | The global "Other segment items" row; a company row where the amount means more (Palantir's segment expenses) |
| Operating income members far above the line | A non-GAAP segment measure tagged as operating income (Uber's segment Adjusted EBITDA in its 2019 and 2026 filings) | Rewrite those filings' facts onto the measure's own concept |
| A cost member missing for years | A component tagged under another concept or member (Tesla's energy and development services cost) | Rewrite it onto the line's product member, with the line's sign |
| A segment's quarters look like another segment's, and its calculated Q4 is far off (AMD's Data Center Q4 2024 at 3,242 million against 1,157 reported) | The filer tagged its 10-Qs with the segment qnames crossed: AMD's Q1 2023 to Q3 2024 10-Qs put Data Center on `amd:ClientMember`, Client on `amd:GamingMember` and Gaming on `amd:DataCenterMember`, revenue and operating income alike, comparatives included, while the 10-Ks and the 2025 10-Qs are right. Compare the 10-Q's figures with the release's | One fact override per crossed member and concept, `form_type` 10-Q and bounded by `from_filing_period`/`to_filing_period`, so a later filing's correct reprints stay (overrides 54-56 revenue, 216-218 operating income, which match the stored `ConsolidationItemsAxis` member "Operating Segments - X") |
| One period whose segment split overshoots after a recast | A later filing's reprint changed a shared reconciling member and was hidden, so the quarter keeps a split its own filing never completed (AMD's Q1 2022 after Xilinx) | Give the original member its own qname, bounded to its filing, so the reprint extends the quarter (as Uber's Other Bets) |

## Explained: what stays unsplit, and why

- **Segment profit before unallocated costs.** Apple before FY2023, Amazon
  before 2016 and S&P Global report segment operating income that excludes
  R&D, stock compensation or corporate expense, and tag those only as
  reconciling items of another concept. The members overshoot the line
  (`over`) and the chart draws the gray bar. Do not invent the missing piece.
  Broadcom since its FY2025 10-K tags unallocated expenses only as their
  undimensioned parts (stock compensation, amortization, restructuring:
  2,019 + 2,006 + 115 = 4,140 in Q3 FY2026), so its operating income from
  Q4 FY2025 and its segment cost of revenue, which excludes them in every
  year, stay unsplit too.
- **Earlier presentations.** After a re-segmentation (AMD's Computing and
  Graphics, NVIDIA's GPU and Tegra, Alphabet's old regions) the chart draws
  the older years on the older split, one chart per axis, as described under
  Breakdowns. A year still draws gray when neither the current split nor any
  earlier one adds up there. `15`'s last query lists the earlier sets.
- **As filed, unless a restatement fixes the split.** Dedup keeps the
  period's own filing, and a later filing that recast the period is hidden,
  except when the year as filed does not add up and the restatement does
  for the 10-K and every quarter (see Dedup). Amazon's FY2015 segments
  therefore show the FY2016 10-K's restated basis. Its FY2014 split stays as
  filed: the FY2016 10-K restated the year, but the only reprints of its
  quarters, in the 2015 10-Qs, still left stock-based compensation out.
- **Filer tagging errors.** Confirm in the instance (`filings.public_url`,
  or `Filing.xbrl()` in edgartools, whose facts carry the context
  dimensions) before writing an override. NVIDIA's FY2026 10-K tags the
  segment total on `CorporateNonSegmentMember`; fact override 135 moves it
  onto `OperatingSegmentsMember`, its twin, bounded by filing period, and the
  year's All Other is left missing rather than computed.
