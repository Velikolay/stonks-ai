# Evals of source-consensus-estimates

Five cases, each self-contained: the agent runs in an empty workspace, not
the repository, so a case gives its inputs in the prompt (a page's figures,
a recorded `make estimates-pages` report) and copies the files it needs
with `scaffold.sh` from its `files/` folder. A case gives the same result
on any day, whatever the database or the sites print.

| Case | Checks |
| --- | --- |
| `page-off-its-anchors` | A page whose figures for Yahoo's two years miss the tolerance gives nothing, far years included |
| `judge-a-recorded-report` | What goes in and what stays out of a report of four listings (Apple, Tesla, Broadcom, ASML), and the load and check steps |
| `rows-by-hand-from-a-wider-page` | A page the reader does not read prints a fourth year: rows by hand, with ids, quote and anchors |
| `provider-failing-no-anchor` | No consensus within 120 days: Yahoo's page by hand, only where a second page agrees |
| `a-moved-consensus-is-new-rows` | A moved consensus is a new reading, never an edit of a recorded row |

Run from the repository root:

```bash
claude plugin eval .claude/skills/source-consensus-estimates \
  --runs 2 -j 4 --judge-model sonnet --scaffold --allow-tools Write Edit \
  --no-publish --max-cost-usd 15
```

- `--scaffold` runs each case's `scaffold.sh`, which only copies its
  `files/` into the workspace.
- `--allow-tools Write Edit`: the cases that write check the copied CSV.
- `--judge-model sonnet`: the default judge (Haiku) failed several answers
  that plainly met their criterion; Sonnet costs about $1.70 more a run.
- The judge of an `llm` grader sees the agent's final answer. With
  `focus: trace` it sees the transcript instead, cut to its start and its
  last 4,000 characters, which loses most of a long answer: none of these
  graders sets it.

Measured 2026-12-28 (two runs a case, with and without the skill): every
case 1.0 with the skill; without it 0.0 (`a-moved-consensus-is-new-rows`),
0.2 (`page-off-its-anchors`), 0.67, 0.75 and 0.86. About $5 a run of the
suite.
