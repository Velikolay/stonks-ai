# Tuning a catalog to high precision and recall

What to do after KPI definitions are added (the `fix-kpis` skill,
`references/catalog-building.md`) or after any change that moved the scores:
measure honestly, fix in rounds on dev, gate each round on test once, and
know when dev has stopped telling you anything. Written from the December
2026 company-catalog work, which took test production from 93.2% / 88.2%
after the catalog to 94.5% / 89.4% in four rounds for about $0.30 of model
time.

Contents: [Measure](#1-measure-what-you-think-you-measure) ·
[Count before asking](#2-count-the-requests-before-asking) ·
[A round](#3-a-round) · [Catalog fixes](#4-catalog-fixes-by-symptom) ·
[When dev stops helping](#5-when-dev-stops-moving-test) ·
[Record](#6-record-the-round) ·
[Full corpus](#7-precision-on-the-full-corpus-is-not-the-golden-sets)

## 1. Measure what you think you measure

- **The headline is `kpi-eval`'s own totals**, production mode, both splits,
  `SINCE=2008`: precision (kept - wrong) / kept, recall right / golden.
  Production is what `kpi-propose` does (a table's print wins); model-only
  isolates the model. Read both, decide on production.
- **Slices count only required facts.** A script that splits facts by KPI
  (new against existing, one company) can only compute right / (right +
  wrong), which ignores kept facts that match optional labels and reads
  lower. Compare a slice with a slice and a total with a total. Mixing them
  made one round's report a point or two too pessimistic.
- **A baseline must replay entirely from the cache.** A run whose first line
  ends in "N failed" with N > 0 is not a baseline: every fact of a failed
  request scores as "missed: skipped", so recall is understated. Rebuild the
  baseline with the code, catalog and golden labels before the change (a
  git worktree of that commit) on a database in the state the cache was
  made with. Data changes count too: a later documents ingest (the MD&A
  filings) changes which facts production leaves to tables, so the faithful
  baseline ran on a scratch database restored from a backup with the new
  documents deleted. Run the baseline from inside the worktree (`cd` there,
  then `python -m filings.scripts.kpi_eval`): `python -m` puts the current
  directory ahead of `PYTHONPATH`, so a run started from the main checkout
  with `PYTHONPATH=<worktree>` scores the new code and only looks like a
  baseline. Check with `python -c "import filings.kpis.proposals as p;
  print(p.__file__)"` from the same directory. The golden labels the
  comparison uses go into both trees.
- **Compare fact by fact**, not only totals:

```bash
S=.claude/skills/improve-kpi-extraction/scripts/eval_compare.py
python $S totals runs/before.json runs/after.json     # kpi-eval's numbers
python $S diff runs/before.json runs/after.json       # every fact fixed and broken, net per company
python $S split runs/after.json --since <rev>         # new company KPIs apart from the rest
python $S stages runs/after.json runs/before.json     # errors by stage, no sentence text
```

## 2. Count the requests before asking

The owner approves every batch of model requests, with its size and cost.
Count them with the model unreachable, so only cached answers are used:

```bash
KPI_LLM_BASE_URL=http://127.0.0.1:9/v1 KPI_LLM_RETRIES=0 KPI_LLM_TIMEOUT=5 \
    make kpi-eval SPLIT=dev SINCE=2008 PRODUCTION=1 OUT=runs/dry.json
```

Keep `KPI_LLM_MODEL` and `KPI_LLM_EXTRA_BODY` as the real run sets them: the
model name keys the cache.

The "N failed" on its first line is what the batch would send. What costs
requests: anything the prompt prints (a KPI's label or description, the
examples) and anything that changes a request's sentences or their
candidate KPIs (a `quote_pattern` that selects new sentences, a KPI added,
removed or made table-only). What costs nothing: checks in `clauses.py` and
`verify.py` (except verifier questions about facts newly kept), golden
labels, and a `quote_pattern` change that selects the same sentences. So a
round of check fixes re-scores in minutes from the cache, and a catalog
change waits for an approved batch.

## 3. A round

1. **Pick one or two classes** from dev production's errors
   (`diff` and `stages` on dev; dev's sentences may be read freely). A class
   is a cause, not a company: the same check, label or definition shape
   losing facts in several places.
2. **Fix the cheapest layer** (the table in SKILL.md, plus the catalog fixes
   below). A general rule beats a company rule; a company rule beats a
   golden-label change.
3. **Test first:** a unit test from an invented sentence of the same shape,
   failing before the fix. Add the guard cases that must not change ("Acme
   Inc. (ACM) revenue" beside "(RD&A) revenue"). Run the KPI tests.
4. **Re-score dev from the cache** in both modes and `diff` against the
   last run. Every broken fact is explained or the change goes; a change
   whose per-company net is negative is reverted even if the total rose
   (two relabels fixed 4 and broke 5 and 9).
5. **Ask for the dev batch** if the round needs requests, then re-diff.
6. **Score test once**, when the round is finished, against the run before
   the round, totals only. A round that helps dev and leaves test flat is
   kept if it broke nothing (it fixed real sentences), but it says the next
   round needs another source of evidence (section 5).

## 4. Catalog fixes by symptom

Errors a new catalog produces that no check should fix:

| What `diff` or `stages` shows | Cause | Fix |
| --- | --- | --- |
| `dropped: an organic or constant-currency rate` on a company's headline growth | The company defines the KPI on a constant-currency basis; the basis check accepts that basis only for `organic_*` keys | Key it `organic_*` and rename its golden facts (Visa's payments volume growth) |
| `dropped: a part of the KPI` on the KPI's own figures | The label lacks words the company prints, read as a qualifier ("Office 365" for Microsoft 365, "Maestro-branded" for Cards) | Put the printed words in the label, then measure: the same change on Netflix's ARM and Tesla's deliveries drew per-region and per-model figures and was reverted |
| `wrong: not a fact` concentrated on one company's KPI with no golden fact for it | The company prints it only per segment in prose; the model cannot assign a member and the golden set labels segment figures as parts | Table-only for that company: empty `quote_pattern` (Walmart's comps, transactions, ticket) |
| A global KPI proposed for a company key's figures (`not a fact` on the global key) | The global key's pattern holds the company key's words (RPO's "backlog" against ASML's system backlog) | A company row of the global key without those words, label and description unchanged so the prompt does not change |
| `the number is <Other>` on a variant of a global KPI | The sentence names the variant apart ("In US dollars, revenue was ...") | Make the distinguishing words a pattern span of their own ("US$" on a number); the check keeps a variant named apart |
| Segment bullets of a PDF filed on the company (`dropped: the segment "X" is not named`, review rejects as `part`) | The PDF's text runs the segment's table, its name and its bullets into one line, so no heading is found over them | Fixed for releases (`_own_short_line` takes a short name after two table figures; `llm.segment_heading` shows the model one that starts with a segment's name). Before measuring, diff every dev and test bullet's heading under the old and new rule: a single figure before a name is a title's (Visa's "$5.0 Billion Share Repurchase Program" dropped 19 right facts), and a heading that only mentions a segment ("Bodega and Sam's Club") regrouped a deck's batch into three wrong facts. Decks whose lower-case slide titles run into their bullets are still open |
| A baseline run gains a document's facts as `skipped -> right` | The baseline had a failed request, whose batch counts as skipped | Rerun the baseline until it reports 0 failed, then diff |
| `verifier: a part` on a KPI that is a part by definition | The verifier describes it as part of a larger total | Nothing: the verifier accepts it when every word of the label is in its description; check the label is the name the company prints |

## 5. When dev stops moving test

Fixes drawn from dev's errors cover the shapes dev's documents print; after
two or three rounds they stop moving test. Then:

1. **Count test's errors by stage, never read them:**
   `eval_compare.py stages TEST_RUN TEST_BASELINE`. It strips every quoted
   text; do not print a test fact's quote, sentence or document. Look for a
   stage that grew against the baseline and a company or KPI it
   concentrates on.
2. **Explain the concentration from what is not test data:** the catalog
   definition (Walmart's comps were described as "printed per segment
   only"), the golden labelling rules, and sentences you invent in the shape
   the counts suggest, run through the checks. The Walmart finding took
   test precision from 93.7% to 94.5% without a test sentence read.
3. **Confirm on dev before scoring test:** the change must break nothing on
   dev. A rule built for a test shape that dev cannot confirm (a segment
   carried into a later clause) broke three right dev facts and was dropped.
4. **Stop when the counts scatter:** no stage, company or KPI with three or
   more errors means no general fix is left to find blind. The next gain
   needs a new test set: move it to `dev`, read its errors, label a fresh
   seeded draw (SKILL.md, "Draw a test set").

## 6. Record the round

- Each round is a commit with its dev and test numbers in the message, and
  its runs saved under `runs/` (the `--out` files) for the next `diff`.
- A check's behaviour that AGENTS.md describes changes there in the same
  commit; a catalog lesson goes in the `fix-kpis` catalog-building
  reference; a new step or pitfall of this loop goes here.
- The current model, test set and scores go in the owner's memory, which
  changes faster than this file.

## 7. Precision on the full corpus is not the golden set's

The golden set holds few transcripts and CFO commentaries, where each
speaker covers one segment. A December 2026 pilot of `kpi-propose` on all
of Microsoft's and Walmart's documents read about 75% precision in a
hand-checked random sample, against 94-97% on the golden set. Before
running the whole corpus:

1. Run two companies, sample 40-60 proposals stratified by company and
   document type, and judge each from its sentence.
2. Label the documents of the errors into `dev` in full (blind labelling
   agents, the rules file in the scratchpad), then fix the classes.
3. What fixed most of them: parts named away from the mention (an opening
   "in our X business,", a subsidiary as the subject reaching the figure
   through "with", "users of our X features", "comp sales"), the digit of
   "Q1" taken for the figure, and the **statement check**: reported revenue
   growth must sit within a point of what the anchored revenue series
   implies (the quarter as first printed, the year-ago quarter in any print,
   so a restatement counts). A segment's growth that only the speaker's
   introduction names fails it. A global KPI whose figures are all parts
   for one company (Microsoft's monthly active users: Teams, Copilot,
   Entra) is made table-only for that company.
4. Re-sample with a new seed. The pilot went from about 75% to 85-89%
   (Microsoft 16 of 16); test stayed flat at 94.3% / 91.0%, dev lost 16
   wrong facts and no right one.
