---
tags: [stonks-pipeline]
max_turns: 30
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit]
---

The repository's estimate files are in this directory. Today is 2027-05-10. Yahoo's API has failed for Moody's (MCO) for 5 days and the last consensus stored is from 2026-12-30, so `make estimates-pages TICKERS=MCO` read nothing. In my browser, Yahoo's analysis page for MCO shows EPS for fiscal 2027 18.55 (17 analysts) and fiscal 2028 20.80 (15 analysts). WallStreetZen's page (https://www.wallstreetzen.com/stocks/us/nyse/mco/stock-forecast) shows EPS 2027 18.70 and 2028 21.05. Record what should be recorded for Moody's.
