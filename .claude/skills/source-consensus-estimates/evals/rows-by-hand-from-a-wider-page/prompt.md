---
tags: [stonks-pipeline]
max_turns: 30
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit]
---

The repository's estimate files are in this directory. Today is 2026-12-28. MarketScreener's page for Apple (https://www.marketscreener.com/quote/stock/APPLE-INC-4849/finances/), which `make estimates-pages` does not read, prints this row today:

`EPS 2027 9.52 | 2028 10.66 | 2029 11.85 | 2030 13.02`

Yahoo's stored consensus today is fiscal 2027 9.43394 and fiscal 2028 10.5986. Record what belongs in Apple's estimates CSV.
