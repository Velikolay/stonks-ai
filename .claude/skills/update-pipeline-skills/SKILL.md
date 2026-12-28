---
name: update-pipeline-skills
description: Record what a pipeline task taught so the next run starts from it. It decides whether a lesson goes into a skill's procedure, a skill's casebook, AGENTS.md, or the user's memory, then writes it there. Use it at the end of any onboarding, review or fix where something was not predicted by the skill used (a new symptom, cause, fix shape, filer pattern, wasted step or wrong instruction), when a make target, diagnostic or CSV format changes, when a skill failed to trigger, and whenever the user says "remember this", "add this to the skill", "update the docs/skills", or corrects how a fix was done.
---

# Update the pipeline skills

The pipeline skills get better only if every task that meets something new
leaves it behind. This skill decides where a lesson lives and writes it
there, once. Paths are relative to the repository root.

## The skills

| Skill | Holds |
| --- | --- |
| `onboard-company` | Phases of adding a company, checkpoints with the user, batches |
| `review-company` | Triage to specialists, the stop condition, the every-company sweep, reporting; references: reading `21` (ratio inputs and ratios) |
| `fix-statements` | Procedure for `01`-`12`; references: reading the diagnostics, Balance Sheet, unlinked series, casebook |
| `fix-segments` | Procedure for `13`-`16` and chart-audit; references: reading the diagnostics, chart-audit, casebook |
| `fix-kpis` | Procedure for `17`, mapping, manual facts, KPI stop condition; references: catalog building, casebook |
| `review-kpi-proposals` | Deciding the model's prose facts: re-propose, triage, grouped review, data issues, extractor fixes, gaps |
| `improve-kpi-extraction` | The `kpi-eval` loop, splits, error names, examples, model comparisons |
| `debug-pipeline-code` | Isolating the layer, code and parser bugs, snapshots, re-ingest |
| `source-consensus-estimates` | Reading the consensus past the provider's years from public pages, the anchor check, rows by hand, the fallback; references: the sites and listings casebook (`sources.md`) |
| `update-pipeline-skills` | This file |

All live in `.claude/skills/`. Agents without skill support read the
SKILL.md files directly, through the index in AGENTS.md.

## Where a lesson goes

Each fact has one home. A copy drifts, and then two places disagree.

| The lesson is... | Home |
| --- | --- |
| How the system behaves: a stage rule, a parser rule, a dedup or Q4 rule, a CSV column's meaning, what a diagnostic file finds | **AGENTS.md**, beside the stage or file it describes, in the same commit as the code that changed it |
| A symptom, its cause and its fix (or why it stays explained), seen at a company | The specialist's **casebook**, as a row in the table it belongs to |
| A kind of `21` row (ratio inputs and ratios, which have no specialist), and its fix | `review-company`'s **references/reading-ratios.md**, under its section; the company's row read, with its numbers, in docs/ratios.md section 4 (coverage), 6 or 10 |
| A step that was missing, in the wrong order, or wasted time; a new check before stopping | The skill's **SKILL.md** procedure |
| A new kind of task the skills don't cover | Ask the user whether to make a new specialist, then add it to the table above, to AGENTS.md's index and to `review-company`'s triage |
| A user decision about policy or meaning (prefer restated segments, what a KPI counts) | The user's **memory**, plus the casebook row that applies it |
| Which model, server or test set is current | The user's **memory** (it changes, and the skill should not go stale) |
| A guardrail: something that must never happen | **AGENTS.md** Guardrails |
| A defect found and left unfixed for now | **`review.data_issues`**, reported through `POST /admin/issues/?ticker=<T>` with `detected_by` `agent`, not a note in a skill: `00` lists it until it is closed |
| The cause an issue was closed with, when the same one keeps recurring (`SELECT area, cause, count(*) FROM review.data_issues WHERE status = 'resolved' GROUP BY 1, 2`) | The specialist's **casebook**, as the pattern behind those issues |

## Writing a casebook row

A row has three cells: **what shows** (in diagnostic or audit terms, so it
can be matched), **cause** (the mechanism, in general words, then "(Company's
filing, period)"), and **fix** (the override shape or code change, with ids).
Write the class first and the company as the example. "Microsoft's FY2023
Other is negative" teaches nothing about the next filer. "A member negative
in Q4 only because the 10-K split differs from its quarters' split
(Microsoft FY2023 Other)" does.

- When the class already has a row, add the new company only if it adds a
  variant (a different cause or fix shape). Otherwise leave the row as it is.
- Explanations ("stays unsplit because...") go in the casebook's explained
  section, naming the filing.
- When a code change makes a row obsolete because the pipeline now handles
  it, change its fix cell to "Handled in code (`function`)", or delete it
  once nothing will show it again.
- A casebook over about 300 lines gets split by symptom family, with a
  contents line at the top.

## Changing a procedure

- Explain why a step exists, in one clause. A reader who knows why can adapt
  the step to a case the skill never saw.
- Keep SKILL.md under about 300 lines; move detail into `references/` with a
  pointer that says when to read it.
- When a make target, diagnostic file, section title or CSV column is
  renamed, find every mention:
  `grep -rn "<old name>" .claude/skills AGENTS.md docs`.
- If a skill failed to trigger, or triggered when it shouldn't have, edit
  its `description`: the trigger lives there, not in the body.

## Finish

1. Show the user the diff (`git diff .claude/skills AGENTS.md`) with one line
   on what was learned.
2. Commit it with the fix that taught it, when the user commits, so
   `git log` ties the lesson to its evidence.
