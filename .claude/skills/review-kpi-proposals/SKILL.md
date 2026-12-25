---
name: review-kpi-proposals
description: Review the KPI facts the model proposed from prose in this pipeline (raw.kpi_prose_facts) and decide every one, accept or reject with a reason, then file a data issue for each problem, fix what the errors teach at the extractor, and find the data gaps left. Use it to run `make kpi-propose` for one or more companies and review what it proposes (onboarding phase 4, a company never extracted, or after a change to the model tier), whenever a user asks to review, accept or reject a company's proposed KPIs or guidance, to clear the review queue or the `?review=1` page, or says a company's KPI review is behind, even when they name one KPI only.
---

# Review KPI proposals

How to decide every prose fact of one or more companies, fix what the
errors teach at the extractor, and find the data gaps that are left. Run it
when onboarding a company (`onboard-company` phase 4, after `kpi-propose`),
after a change to the model tier that re-proposed a company's facts, or
whenever the user asks for a company's KPI pages to be reviewed. One fact at
a time on the KPI page (`?review=1`) is the same job by hand; this is the
way through thousands.

Related skills: `fix-kpis` (mappings, catalog, `17` and its stop
condition, which this one ends on), `improve-kpi-extraction` (every change
to the checks, patterns, prompt or examples is measured there),
`review-company` (sends a company's KPI findings here).

Paths are relative to the repository root, and Python is the venv's
(`venv/bin/python`). The script is `.claude/skills/review-kpi-proposals/scripts/review_facts.py`;
work files go in the session scratchpad, never in the repository. It was
first run on Netflix, Visa, Uber and Walmart (2026-12-07): 7,500 facts,
12% rejected, 15 data issues, and a dozen extractor fixes.

## The rules that do not bend

- **Fix the cause, not the fact.** A wrong fact is rejected, and its cause
  is fixed where it is general: a check in `clauses.py` or `proposals.py`,
  a `quote_pattern`, a mapping, the parser. A company exception comes only
  after a general fix has been tried and measured.
- **Every problem gets a data issue**, whether it is fixed in the same
  session or not (`review.data_issues`, below). Close it through the API
  with its cause and fix when it is done.
- **Measure before you keep a change.** A change to the checks, the prompt
  or the catalog goes through `improve-kpi-extraction`: label the document
  that showed the error into `dev` first, diff `dev` fact by fact, score
  `test` once at the end.
- **Money.** A model run that re-asks documents costs money. Count it first
  with a dry run against a dead URL (`improve-kpi-extraction`, and the
  user's memory for the approval threshold) and ask before a batch at or
  over it.
- **What a KPI means is the user's call** (net sales or total revenues,
  split-adjusted EPS, which series a measure belongs to). Collect those
  questions and ask them together, with a recommendation each.
- Never edit `raw.kpi_prose_facts`; decide, don't change. Back up `review`
  first: `make review-backup DEST=<dir>` (or the `pg_dump` it wraps).

## 1. Re-propose with current code

The facts to review should be the ones the current extractor makes. A
company's facts can be older than fixes to the extractor: check when they
were proposed (`SELECT company_id, max(created_at) FROM
raw.kpi_prose_facts GROUP BY 1`) against `git log --since=<that date> --
filings/kpis filings/scripts/kpi_propose.py`. Netflix's facts of
2026-12-07 01:00 predated the fix that stopped a region's table row from
hiding the company's result in prose, and its F/X-neutral revenue growth
from 2024 and ARM growth from 2017 were never proposed until a re-run.

Before the run: the company's statements and KPI tables are refreshed
(Statements first, then KPIs, in AGENTS.md), and `review` is backed up.

**Model settings.** `.env` may hold no `KPI_LLM_*` settings. The hosted
model's are in [env.example](../../../env.example) (OpenRouter, model,
`KPI_LLM_EXTRA_BODY`, `KPI_LLM_PARALLEL`); export them in the command, and
read the key from the macOS keychain (`openrouter-api-key`), never into a
file or the chat. Copy `KPI_LLM_EXTRA_BODY` exactly: it is part of the
answer-cache key, and any other spelling asks every document again.

```bash
set -a; source .env; set +a
export KPI_LLM_BASE_URL=https://openrouter.ai/api/v1 KPI_LLM_MODEL=deepseek/deepseek-v4.1-flash-1017 \
  KPI_LLM_PARALLEL=8 \
  KPI_LLM_EXTRA_BODY='<exactly as in env.example>'
export KPI_LLM_API_KEY="$(security find-generic-password -s openrouter-api-key -w)"
KPI_LLM_BASE_URL=http://127.0.0.1:9/v1 KPI_LLM_RETRIES=0 KPI_LLM_TIMEOUT=5 \
  venv/bin/python -m filings.scripts.kpi_propose --companies 7 --dry-run   # count requests
venv/bin/python -m filings.scripts.kpi_propose --companies 7 --replace     # after approval if needed
venv/bin/python -m filings.scripts.kpi_accept --companies 7 --write        # guidance a rule accepts
make refresh COMPANY_IDS=7 STAGES=kpi                                      # accepted facts reach the tables
```

The dry run counts the extraction requests not in the cache. The
verifier's come on top and cannot be counted before the answers exist:
reckon about two and a half per extraction request (Uber's run), and
DeepSeek V4.1 Flash at about $0.0001 a request (2026-12-12: 14 companies,
$1.62). Ask before a batch at or over the user's approval threshold.

**Several companies** run one at a time, in the background, cheapest
first, each with its own log: the first one shows the real cost per
request before the rest is spent. A run prints its cost and the requests
that failed; a failure exits non-zero, and running the company again asks
only what failed.

`--replace` deletes only undecided facts; decided ones keep their decision
because the same claim has the same `fact_key`. Answers are cached, so a
re-run after a check change costs nothing. A change to the prompt does ask
again: the catalog's labels and descriptions, the examples, and the
company's segment list and names (Moody's prompts were all asked again
after its members were renamed).

**Cached answers only.** To write what the cache holds without asking the
rest (the owner ruled out a full re-ask after catalog edits), run the
propose for real against the dead URL of the dry run: it writes the facts
from cached answers and reports the rest as failed. A verifier request
that fails counts as no objection (`verify.py`), so a fact whose
extraction was cached and whose verifier question was not is written
unverified: skip `kpi_accept` for such a run and decide every new fact,
guidance included, in review. On 2026-12-25 eleven companies' cached
answers gave 158 facts this way at no cost, while their uncached prompts
(changed since 12-20) would have asked about 7,000 requests.

## 2. Triage: evidence for every fact

```bash
R=.claude/skills/review-kpi-proposals/scripts/review_facts.py
venv/bin/python $R triage --companies 7,11 --out $SCRATCH/review   # --all to re-judge decided facts
```

Each fact gets a verdict from evidence no reader has to look up:

| Verdict | Means | How often it was wrong (Visa) |
| --- | --- | --- |
| `quote not found` | The quote is not in the stored document | Reject (`not a fact`) unless the document text is broken |
| `backed` | A table or the statements print the slot within 1% (2% for the statements) | 3% |
| `peers agree` | Another document's fact says the same | 2% |
| `unbacked` | Nothing else states the slot | 36% |
| `contradicted` | A table or the statements print the slot at another value | 57% |

Read the contradicted and unbacked ones first and hardest. Backed and
agreeing facts still need their sentence read (a segment's figure can equal
the company's last quarter), but a reviewer can move through them fast.

### Judging one fact

Open its `source_url`, find its quote, and read the sentence in its
paragraph, not alone. Never accept a row whose quote you did not find. The
common wrong proposals are a segment's figure taken for the company's, the
other GAAP basis, a prior-year comparative, and a prior guidance range
quoted in a result. One decision by hand goes through `POST
/admin/kpi-review/decide?ticker=<T>` with `{"ids": [...], "status":
"rejected", "reason": "part"}`; the reasons are the error names `kpi-eval`
prints (`part`, `other basis`, `period`, `second value`, `another kpi`,
`kind`, `sign`, `not a fact`), so counted they say what to fix next, and
`member` for the right figure on the wrong member of its axis (a segment
name a later presentation reuses), which `19` counts as met where another
member of the axis holds the slot.

A figure is a floor or an estimate, not a value, when the sentence hedges
it ("over", "more than", "nearly", "approximately", "crossed": Netflix's
"crossed the 325M paid memberships milestone"). Accept it, and say so in
the decision: the refresh ranks a hedged round figure after the finest
unhedged print of the slot within 5% on the hedge's side
(`_exact_for_hedged`), so it only fills a slot nothing exact holds (owner,
2026-12-24). A loose round figure with no hedge ("we've got 2.2 billion
cards") is rejected where an exact print of the slot exists. Put this in
the reviewer brief: on 2026-12-25 a brief that said "accept a floor only
where no exact print exists" had 17 of Netflix's hedged memberships
rejected, and they were flipped before applying. A floor still fills a
slot whose exact figure is only a calculated total (Netflix's 2012
memberships, issue 785).

## 3. Group the claims and split the work

```bash
venv/bin/python $R group $SCRATCH/review --batch 400
```

A group is one claim (company, KPI, cut, kind, period, value, sentence): the
release and the letter quoting one sentence are decided once. Batches keep a
company's KPI together, so a reviewer sees the series and spots the quarter
that does not fit.

Hand each batch to a reviewer subagent (one batch each, run in parallel),
with the brief below and the batch's path. Do not paste the facts into the
prompt; the agent reads the file.

### Reviewer brief (copy and fill in)

> You review proposed KPI facts for {company} in batch `{path}` (one JSON
> group a line: KPI, cut, kind, period, value, quote, triage verdict and
> evidence). For each group decide accepted or rejected, and write one JSON
> line to `{out}`: `{"group": "g00012", "status": "rejected", "reason":
> "part", "why": "<10 words>"}`.
>
> Read the quote in its document whenever the verdict is not `backed`:
> `venv/bin/python .claude/skills/review-kpi-proposals/scripts/review_facts.py doc <id>`
> prints the text before it (heading, paragraph label, the bullet's lead-in).
> The KPI's meaning is its definition in `kpi-definitions.csv`
> (`migrations/data/companies/<ticker>/` over `global/`).
>
> Reject, with the reason in brackets, when the figure is:
> a segment's, region's or product's figure filed as the company's, or a
> part inside a segment filed as the segment's [part]; another segment's
> figure filed on a segment of the same name, from another presentation
> [member]; on another basis than
> the key (adjusted under a GAAP key, constant currency under a reported
> growth key, or the reverse) [other basis]; another KPI's figure [another
> kpi]; for another period, including a prior-year comparative given the
> current period, a lagged figure, a trailing-twelve-month one [period];
> guidance filed as a result or the reverse, or a prior guidance range quoted
> in a result [kind]; the wrong sign [sign]; a second figure of a sentence
> that is not the KPI (a change, a share, a run-rate) [second value]; not a
> stated figure at all (a question from an analyst repeating a number, a
> hypothetical, a target with no period) [not a fact].
>
> Accept a rounding of the right figure. Do not judge what the KPI should
> mean; note it in "why" with `QUESTION:` and accept or reject by the
> definition as written. Note every pattern you reject more than twice with
> `PATTERN:`, it is what gets fixed. Report counts, patterns and questions
> at the end.

Spot-check every reviewer before applying: open ten of its rejections and
ten of its acceptances (`review_facts.py doc`), more where its patterns are
new. A reviewer that is wrong twice in twenty gets its batch re-read.

## 4. Apply the decisions

```bash
cat $SCRATCH/review/decisions-*.jsonl > $SCRATCH/review/decisions.jsonl
venv/bin/python $R apply $SCRATCH/review $SCRATCH/review/decisions.jsonl          # dry run
venv/bin/python $R apply $SCRATCH/review $SCRATCH/review/decisions.jsonl --write  # decided_by agent:review
make refresh COMPANY_IDS=7 STAGES=kpi
```

`apply` refuses an unknown reason, an unknown group and a fact decided
twice. A rule-based decision (a whole class rejected by one SQL condition)
goes through `filings.kpis.facts_store.decide` with its own `decided_by`
(`agent:review`) and a reason; say what the condition was in the report.

## 5. File the problems

Every pattern a reviewer reported, every wrong value the tables show and
every gap you could not close is a data issue:

```bash
curl -s -X POST "http://localhost:8000/admin/issues/?ticker=NFLX" \
  -H 'Content-Type: application/json' -d '{"area":"kpi","issue_type":"bad_value",
  "metric":"eps_diluted","kind":"actual","fiscal_year":2015,"fiscal_quarter":2,
  "value":0.06,"source_kind":"prose","source_ref":"<fact_key>","source_url":"...",
  "note":"what is wrong, why, and the general fix you will try","detected_by":"agent"}'
```

`issue_type` is `bad_value`, `gap`, `missing` or `redundant`; `source_kind`
is `table`, `prose`, `xbrl` or `calculated`. Close one with `POST
/admin/issues/<id>/status?ticker=<T>` (`status`, `cause`, `resolution`,
`fix_ref`). The API must be running (`make run`).

## 6. Fix at the extractor, measured

Take the patterns in order of how many facts they cost. For each:

1. Label the document that showed it into `dev` (`filings/kpis/golden/`),
   from the document, not from the model's output.
2. Find the cheapest layer that can fix it (the error table in
   `improve-kpi-extraction`): a mapping, a `quote_pattern`, a check, an
   example, the prompt.
3. Write the unit test of the sentence, make the change, re-score `dev`
   from the cache, and diff fact by fact. Explain every broken fact.
4. Re-propose the companies it touches (`--replace`, cached and cheap for a
   check change) and decide the new facts the same way.

The review of 2026-12-07 turned into these general fixes, as an idea of
what to look for: KPI years on the catalog (a key that stands for some
fiscal years only), a constant-currency preface, a basis that closes a
sentence, lagged dates from a list's lead-in, margins of another base,
IR documents dated by the fiscal calendar, "Adjusted ..." table rows, a
column header that names the measure, the statement over a summary table,
segment figures on the statements' members.

## 7. Find the data gaps

A recall miss on the golden set is not always a data gap: the tables may
hold the figure from another document. Before working on a miss, check
whether the KPI tables already show that slot, and whether the document
prints it in a table that no mapping reads:

- **Already shown:** the slot is in `quarterly_kpis` or `yearly_kpis` from a
  table or a calculation. Not a gap.
- **In a table cell:** `docs.document_cells` of the document holds the
  value; the row (or, with `column_pattern`, the column) needs a mapping.
  This is the cheapest recall there is, and it is exact.
- **Prose only:** the model's job; a pattern of them goes to
  `improve-kpi-extraction`.

Then look at series, not documents: run `fix-kpis`'s completeness pass
(`make diagnose COMPANY_IDS=<id> FILES=19` and `make kpi-grid COMPANY_ID=<id>`) and
work it to its end. `17` lists a gap only between a series' first and
last quarter, and most gaps lie outside that span, where only a reader
looking at the charts sees them: late starts, early stops, a segment
thinner than its siblings or absent, years missing beside four
quarters. For each, ask whether the company
printed the figure (open the release) before calling it a gap. A KPI
disclosed once a year is not one. A gap the company never filled is
recorded as a dismissed `gap` issue, as that pass says.

The decisions you just made are evidence for it. `19`'s "Rejected facts in
slots the KPI lacks" lists them:

- **A `part` in a quarter a segment's series lacks** (the section lists
  each segment current then that lacks it, in `lacking`) is a figure the
  document states for one of them, so that series should hold it (Walmart
  lost 161 segment eCommerce bullets this way). A pattern of them is an
  extractor fix
  (`improve-kpi-extraction`); a few that no rule reaches are manual facts.
- **An `another kpi`** may be a measure the catalog lacks.
- **An `other basis`** belongs on the twin key, whose series is the one
  checked.

Ask, for every reason you rejected more than a few facts with, where the
right figure for those slots now comes from.

## 8. Score and report

Score the whole system as well as the model (tables plus model, production
mode):

```bash
venv/bin/python -m filings.scripts.kpi_eval --split test --since 2008 --production --out $SCRATCH/test-prod.json
venv/bin/python .claude/skills/improve-kpi-extraction/scripts/whole_system.py test $SCRATCH/test-prod.json
```

Report: facts decided per company (accepted, rejected, by reason), the
issues filed and closed, each fix with what it measured (dev and test,
before and after), the cost spent, the gaps left, and the questions for
the user. Then invoke `update-pipeline-skills`: a new kind of wrong
proposal goes in `fix-kpis/references/casebook.md` ("Wrong proposals found
in review"), and the user's answers go in their memory.

## Stop condition

The company has no undecided fact, every problem found is a closed issue or
an open one with its cause written down, `fix-kpis`'s stop condition holds
(the completeness pass and `19` included), and the user has the open
questions.
