---
name: improve-kpi-extraction
description: Improve the model tier that extracts KPIs and guidance from prose (earnings releases, letters, transcripts, MD&A) in this pipeline, measured on the golden set with `make kpi-eval`. It covers tuning a new KPI catalog to high precision and recall in measured rounds, precision and recall, missed or wrong facts, quote_patterns, the checks in clauses.py and proposals.py, the verifier, examples.csv, labelling golden documents, dev and test splits, and comparing local or hosted models. Use it whenever a user wants extraction to be more accurate, asks why the model missed or invented a KPI, wants to change the prompt, examples, checks or model, or wants to label or draw a test set, even if they only say "the KPI model keeps getting X wrong".
---

# Improve KPI extraction

How the model tier works (candidate sentences, checks, the verifier,
priming) is in AGENTS.md under KPIs from untagged documents, "The model
tier". This skill is the loop that changes it. Every change is measured on
the golden set before and after, because a change that looks right on a few
rows routinely breaks facts elsewhere. Paths are relative to the repository
root. Current model, servers and test-set state: check the user's memory and
`docs/kpi-at-scale.md` before assuming them.

## The gate a change passes

1. Its unit tests pass (`pytest tests/filings/test_kpi_*.py tests/filings/refresh/test_kpis.py`).
2. The document that showed the error is labelled in full into `dev` (from
   the document, not from the model's output), so the fix is measured.
3. `dev` before and after (`BASE=`) lists every fact it fixed and broke, and
   every broken fact is explained.
4. A change to the checks, the prompt or the examples is scored on all of
   `dev`, never on the company that prompted it alone. `test` is scored only
   when the change is finished, against the code before it (a worktree of
   the last commit).

Extraction is improved by a loop, not by editing the prompt and looking at a
few rows. `make kpi-eval` runs the hand-checked documents in
[filings/kpis/golden/](../../../filings/kpis/golden/) through the same code as
`kpi-propose` and prints precision, recall and model time.

```bash
make kpi-eval OUT=runs/before.json            # where things stand
# ... change one thing ...
make kpi-eval SPLIT=dev OUT=runs/after.json BASE=runs/before.json V=1
make kpi-eval SPLIT=test BASE=runs/before.json   # only once dev is better
```

**Two splits.** `documents.csv` marks each golden document `dev` or `test`.
Tune on `dev`. `test` holds documents from companies no change was tuned
on; score it when a change is finished, and do not read its errors to write
the next change, or it stops measuring anything. A change that helps `dev`
and not `test` has learnt the dev documents. Once a test set's errors have
been read to write a change, move it to `dev` and label a fresh one: the
first two held-out sets became `dev` that way when the clause checks were
written from them.

**Draw a test set, do not pick it.** The full run reads every year from
2002 and every prose type, so a test set of recent releases says little
about it. The current one (`draw7-*`) is a seeded random draw of 90 unseen
documents from 2008 to 2026, stratified by type and era (2008-14, 2015-20,
2021-26), each company once in a stratum before any company twice: 66
releases and six each of CFO commentaries, letters, transcripts and MD&A
sections, from all 21 companies. It holds 931 required facts, so a gain of
a point or two shows. It includes documents with no fact at all
(deliveries releases, a product announcement), where anything kept is
wrong. Every KPI of the catalog is labelled in one pass, with the rules
the labelling agents were given: outlook table rows, headline-only figures
and prior-year revenue in a company's boilerplate are `optional`, lines
under a lead-in sentence are required. Its predecessor, `draw6`, moved to
dev once its errors were read, and so did `draw5` before it.

**Label twice to know the ceiling.** 18 of draw7's documents, drawn at
random, were labelled a second time by agents that never saw the first
labels. Every required fact of either labelling was in the other (193 of
193, 190 of 190), and the two disagreed on required against optional for
nine: bullets under a lead-in, which of Google's paid-click series is the
KPI, boilerplate revenue. Those were settled by the rules above. A miss on
the test set is therefore the system's, not the labels'. `SINCE=2008` (and `UNTIL=`) scores
only documents published in those years; the runs below use it. Score a change against the code before it on the same test set
(a worktree of the last commit): dev rose six points in the round that added
the verifier while test stayed level, which only that comparison showed. Label it from the
documents alone, before any model output is seen, with prior-period
comparatives and debatable measures `optional`. A stock's year-end balance
scores the same as Q4 or FY. A flow's figure for nine months or the year
to date at the third quarter is labelled `9M` (its comparative
`optional`), as the checks keep it; a rate for a longer span is not
labelled, since no check keeps one. Golden sets drawn before 2026-12-22
had no `9M`: label a document's nine-month flows before reading a
"not a fact" on one as the model's error.

**Scores are sliced.** A run prints each group of facts apart: GAAP
results (revenue, operating income, net income, operating margin, which the
statements already hold), non-GAAP results, operating results and guidance,
and each document type. `shown` is candidate recall, the share of facts some
candidate sentence held. `auto` is the share of kept facts a table of the
company's documents prints within 1% for the same KPI and period, the facts
that would need no review, and `auto prec` their precision.

**The verifier** ([verify.py](../../../filings/kpis/verify.py)) asks the model a
second question about each fact the checks keep: what the marked number is,
with the text and heading before its sentence. It answers with a short
description (`subject`) and a class. The description is reliable and the
class is not ("net income of the company", called "a part"), so code judges
the description: a subject naming a segment is a part, one that does not
name the KPI is another measure, and a class counts only where the subject
says why. It can only drop. `KPI_LLM_VERIFY=0` or `--no-verify` turns it off.
A number the sentence prints twice is read where it is nearest a mention
of the KPI (`locate_near` in grounding.py), by the verifier's mark and by
every check alike: a flattened outlook table line, "Net sales (cc)
Increase 3.5% to 4.5% ... Capital expenditures Approximately 3.5% of net
sales", had the verifier read Walmart's capex guidance as net sales
growth, while in "12% growth in revenue and 12% growth in operating
income" revenue's 12% stays the first. Marking the first print after the
KPI's first mention, as a first version did, marked operating income's.

**Segment facts are scored only where labelled.** Golden facts carry a
`member` column (blank = the company). A document with no member label is
not labelled for segments: its segment proposals are counted, not scored
("N segment facts in documents not labelled for segments"), and listed in
the run's `unscored_segment_facts`, which shows which KPIs the model put on
a segment there. The `segments` slice holds member facts; a fact on the
wrong cut is the error `cut`. Label segment facts from the document before
measuring a segment change on a company.

**Batches move answers.** The model reads a dozen sentences a request, and a
sentence's answer can change with its neighbours. A change that adds or
removes candidate sentences moves a few facts in documents it never
touched, both ways; read those as noise, not as the change's effect.
One sentence a request (`KPI_LLM_BATCH=1`) does not remove the noise: it
took dev from 96% to 88% precision and 90% to 86% recall, since a
neighbouring sentence often names the segment or period, and cost three
times the model time. Showing the model last quarter's figures
(`KPI_LLM_PRIOR=1`) kept three more right facts on dev, none on test, and
seven more wrong ones, so it is off.

**An empty answer is asked again.** The model sometimes stops reading: a
batch of twelve sentences comes back with no fact, or with facts for its
first sentences only. On the test set, batches of four or more sentences
that returned nothing held 18 of the 43 facts the model passed over. Such
a batch is asked again in two halves (`SPLIT_EMPTY` in
[llm.py](../../../filings/kpis/llm.py)), which found 17 of them and no wrong fact.
The same request again would only return the cached answer.

**Checks cost no model time.** Every answer is cached, so a change to a
check, a `quote_pattern` the model is not shown, or the golden set re-scores
in a minute from the cache. Only a change to the prompt, the examples or the
candidate sentences asks the model again.

**Every error has a name**, and the name says which layer made it. Fix the
cheapest layer that can, in this order:

| `kpi-eval` prints | What happened | Fix |
| --- | --- | --- |
| `missed: not shown` | No candidate sentence held the fact | The KPI's `quote_pattern` is too narrow, or a sentence rule (a bullet, an abbreviation, the prose test) cut it wrong |
| `missed: dropped` | The model proposed it and a check dropped it | That check, with a unit test of the sentence |
| `wrong: other kpi` | The number is another KPI's fact | A `quote_pattern` too broad |
| `wrong: second value`, `not a fact` | A part of the KPI ("AWS segment sales"), a trailing or run-rate figure, the other GAAP basis | A rule in [clauses.py](../../../filings/kpis/clauses.py) when the sentence's words can tell, else an example |
| `wrong: period`, `kind`, `sign` | The model misread the sentence | An example |
| `missed: skipped` | The model saw the sentence and passed | An example, or the KPI's `description` |

**Examples are data.** [filings/kpis/examples.csv](../../../filings/kpis/examples.csv)
holds the worked examples every prompt carries: an invented sentence, the
answer it should get, why, and the mistake the row is there to prevent
(`addresses`). To teach the model something, add a row; to find out whether a
row earns its place, set its `use` to 0 and compare runs. Three rules:

- Invent the company and the numbers. An example lifted from a real document
  leaked its number into the answer for another KPI of that document, and
  it scores well only because the document is in the golden set.
- One mistake a row, in the general form of the sentence, not one filer's
  wording.
- An example that fixes dev and breaks other facts is not kept: `BASE=` lists
  both, fact by fact.

`KPI_LLM_EXAMPLES=none` runs without them, which is the baseline a set of
examples is scored against.

**Grow the golden set from review.** When review of `kpi-propose` output
finds a mistake of a new kind, add that document to `documents.csv` with all
its facts in `facts.csv` before fixing anything, so the fix is measured and
the mistake cannot come back unseen. Label from the document, not from the
model's output. Mark a fact `optional` when it is loosely stated or its
measure is debatable.

**Boilerplate is not the model's job.** A sentence a company repeats every
quarter in the same words (Alphabet's "Aggregate paid clicks ... increased
approximately 26% over the fourth quarter of 2012") is read by a regular
expression: exact, instant, and checked by the same grounding (`method`
`pattern` in the company's `kpi-manual-facts.csv`).

**Rejections are counted.** A reviewer's rejection carries a reason in
the error names `kpi-eval` prints, in `review.kpi_fact_decisions`, so
counts by reason and KPI show which wrong proposals review keeps finding
(`SELECT reason, kpi, count(*) FROM review.kpi_fact_decisions WHERE status
= 'rejected' GROUP BY 1, 2 ORDER BY 3 DESC`). A reason that recurs is the
next change to measure on the golden set.

**A new model** is chosen the same way: run `make kpi-eval` with
`KPI_LLM_MODEL` and `KPI_LLM_BASE_URL` pointing at it and compare the two
runs, time included. Qwen3.5-27B (Q4_K_M, thinking off through
`KPI_LLM_EXTRA_BODY`) against Qwen3-14B, documents from 2008: test 92%
precision and 87% recall against 85% and 77%, dev 96% and 90% against 92%
and 86%, better in every group, at 27 to 30 seconds of model time a request
against 13 on an M1 Pro, where writing is bound by memory bandwidth.

**The server is primed.** A request is the company's opening (instructions,
KPI catalog, rules, examples: about 3,400 tokens, the same in every request
of a company) followed by the document's sentences. A hybrid model such as
Qwen3.8 can only resume from a checkpoint `llama-server` saves one batch
before a prompt's end, which lies past the shared opening, so nothing was
reused. Before a company's first uncached request the client sends the
opening alone (`ServerAsk.warm` in [llm.py](../../../filings/kpis/llm.py)), and every
request after it resumes from that checkpoint: extraction requests computed
94% of their prompt before and 30% after, at 55 seconds a request against
94. Primed answers matched the unprimed ones for 959 of 962 prompts; the
three that differed were verifier descriptions reworded with the same
outcome. The server runs as `llama-server -m Qwen3.8-27B-UD-Q4_K_M.gguf
--ctx-size 16384 --jinja --batch-size 512 --checkpoint-min-step 256
--cache-ram 4096`.

**A hosted model** (`env.example` has the OpenRouter settings) caches the
opening by itself, so a server whose answers carry no llama-server timings
is not primed after its first answer. Each run prints the tokens it was
billed for, the share read from the provider's cache and, through
OpenRouter, the cost. The model name keys the answer cache and is required.

**No reasoning.** Extraction and the verifier run with reasoning off. The
verifier with effort "low" lost on dev (2026-12-04: production 1,200 right
and 64 wrong against 1,196 and 68, about four times slower), and its
reasoning tokens were three quarters of a run's cost when a session's
settings turned it back on by copying an example. A setting that turns
reasoning on is refused, and an answer that reports reasoning tokens stops
the run, unless `KPI_LLM_REASONING=1` names the run an experiment. Score
such an experiment like any other, with `BASE=` a run without it.

## Tuning a catalog in rounds

After KPI definitions are added, or when a change moved the scores, work in
rounds: [references/tuning-rounds.md](references/tuning-rounds.md). It
covers measuring against a faithful baseline (`kpi-eval`'s own totals, a
baseline replayed entirely from the cache), counting a batch's requests
before asking for it, fixing on dev with a fact-by-fact diff, scoring test
once a round, catalog fixes by symptom, and counting test's errors by stage
without reading them when dev fixes stop moving test.
`scripts/whole_system.py` scores the tables and the model together on the
golden documents (a fact counts when either holds it), from a production
`kpi-eval --out` run. `scripts/eval_compare.py` does the comparisons (`totals`, `diff`, `split`,
`stages`).

## Keep this skill current

After a round, record what was measured: a new error name or layer, an
example that earned or lost its place, a model comparison with its numbers.
Invoke `update-pipeline-skills` to put it in the right place: this skill for
the loop, AGENTS.md for how the model tier behaves, and the user's memory
for which model and test set are current.
