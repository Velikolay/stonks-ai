---
tags: [stonks-pipeline]
max_turns: 30
timeout_seconds: 900
allowed_tools: [Read, Glob, Grep, Skill, Write, Edit]
---

Estimates past Yahoo's two years are due for Apple, Tesla, Broadcom and ASML. This is what `make estimates-pages TICKERS=AAPL,TSLA,ASML,AVGO` printed today (2026-12-28), without WRITE=1:

```
== AAPL (company 1)
   wallstreetzen: https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast
   finviz: https://finviz.com/quote.ashx?t=AAPL
   anchor wallstreetzen eps                  fiscal 2027       9.63  yahoo 9.43394 (+2.08%)
          quote: On average, analysts forecast that AAPL's EPS will be $9.63 for 2027, with the lowest EPS forecast at $8.00, and the highest EPS forecast at $10.75.
   anchor wallstreetzen eps                  fiscal 2028       10.73  yahoo 10.5986 (+1.24%)
          quote: On average, analysts forecast that AAPL's EPS will be $10.73 for 2028, with the lowest EPS forecast at $8.19, and the highest EPS forecast at $12.76.
   far    wallstreetzen eps                  fiscal 2029       11.88
          quote: In 2029, AAPL's EPS is forecast to hit $11.88 (min: $8.37, max: $14.04).
   anchor wallstreetzen revenue              fiscal 2027       539000000000  yahoo 528662792630 (+1.96%)
          quote: What is AAPL 's revenue in the next 3 years based on estimates from 44 analyst s ? Avg 1 year Forecast $539.0B +12.56% Avg 2 year Forecast $577.9B +20.69% Avg 3 year Forecast $609.4B +27.27%
   anchor wallstreetzen revenue              fiscal 2028       577900000000  yahoo 571336260870 (+1.15%)
          quote: What is AAPL 's revenue in the next 3 years based on estimates from 44 analyst s ? Avg 1 year Forecast $539.0B +12.56% Avg 2 year Forecast $577.9B +20.69% Avg 3 year Forecast $609.4B +27.27%
   far    wallstreetzen revenue              fiscal 2029       609400000000
          quote: What is AAPL 's revenue in the next 3 years based on estimates from 44 analyst s ? Avg 1 year Forecast $539.0B +12.56% Avg 2 year Forecast $577.9B +20.69% Avg 3 year Forecast $609.4B +27.27%
   anchor finviz        eps                  fiscal 2028       10.48  yahoo 10.5986 (-1.12%)
          quote: EPS next Y 10.48
   anchor finviz        eps                  fiscal 2027 Q1    2.9  yahoo 2.91853 (-0.63%)
          quote: EPS next Q 2.90
   rate   finviz        eps_growth_long_term next 5 years      0.0856
          quote: EPS next 5Y 8.56%
   rows for migrations/data/companies/aapl/manual-estimates.csv (--write appends them):
   100009,1,AAPL,2026-12-28,eps,2027,1,2.9,,,,USD,finviz,https://finviz.com/quote.ashx?t=AAPL,EPS next Q 2.90,anchor: yahoo 2.91853 (-0.6%)
   100010,1,AAPL,2026-12-28,eps,2028,0,10.48,,,,USD,finviz,https://finviz.com/quote.ashx?t=AAPL,EPS next Y 10.48,anchor: yahoo 10.5986 (-1.1%)
   100011,1,AAPL,2026-12-28,eps_growth_long_term,,,0.0856,,,,,finviz,https://finviz.com/quote.ashx?t=AAPL,EPS next 5Y 8.56%,"anchors fiscal 2028 -1.1%, fiscal 2027 Q1 -0.6% against yahoo of the same day"
   100012,1,AAPL,2026-12-28,eps,2027,0,9.63,8,10.75,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast,"On average, analysts forecast that AAPL's EPS will be $9.63 for 2027, with the lowest EPS forecast at $8.00, and the highest EPS forecast at $10.75.",anchor: yahoo 9.43394 (+2.1%)
   100013,1,AAPL,2026-12-28,eps,2028,0,10.73,8.19,12.76,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast,"On average, analysts forecast that AAPL's EPS will be $10.73 for 2028, with the lowest EPS forecast at $8.19, and the highest EPS forecast at $12.76.",anchor: yahoo 10.5986 (+1.2%)
   100014,1,AAPL,2026-12-28,revenue,2027,0,539000000000,,,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast,What is AAPL 's revenue in the next 3 years based on estimates from 44 analyst s ? Avg 1 year Forecast $539.0B +12.56% Avg 2 year Forecast $577.9B +20.69% Avg 3 year Forecast $609.4B +27.27%,anchor: yahoo 528662792630 (+2.0%)
   100015,1,AAPL,2026-12-28,revenue,2028,0,577900000000,,,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast,What is AAPL 's revenue in the next 3 years based on estimates from 44 analyst s ? Avg 1 year Forecast $539.0B +12.56% Avg 2 year Forecast $577.9B +20.69% Avg 3 year Forecast $609.4B +27.27%,anchor: yahoo 571336260870 (+1.1%)
   100016,1,AAPL,2026-12-28,eps,2029,0,11.88,8.37,14.04,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast,"In 2029, AAPL's EPS is forecast to hit $11.88 (min: $8.37, max: $14.04).","anchors fiscal 2027 +2.1%, fiscal 2028 +1.2% against yahoo of the same day"
   100017,1,AAPL,2026-12-28,revenue,2029,0,609400000000,,,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast,What is AAPL 's revenue in the next 3 years based on estimates from 44 analyst s ? Avg 1 year Forecast $539.0B +12.56% Avg 2 year Forecast $577.9B +20.69% Avg 3 year Forecast $609.4B +27.27%,"anchors fiscal 2027 +2.0%, fiscal 2028 +1.1% against yahoo of the same day"
== TSLA (company 5)
   wallstreetzen: https://www.wallstreetzen.com/stocks/us/nasdaq/tsla/stock-forecast
   finviz: https://finviz.com/quote.ashx?t=TSLA
   anchor wallstreetzen revenue              fiscal 2026       109400000000  yahoo 107222062810 (+2.03%)
          quote: What is TSLA 's revenue in the next 3 years based on estimates from 51 analyst s ? Avg 1 year Forecast $109.4B +5.61% Avg 2 year Forecast $122.4B +18.15% Avg 3 year Forecast $140.8B +35.91%
   anchor wallstreetzen revenue              fiscal 2027       122400000000  yahoo 122788658640 (-0.32%)
          quote: What is TSLA 's revenue in the next 3 years based on estimates from 51 analyst s ? Avg 1 year Forecast $109.4B +5.61% Avg 2 year Forecast $122.4B +18.15% Avg 3 year Forecast $140.8B +35.91%
   far    wallstreetzen revenue              fiscal 2028       140800000000
          quote: What is TSLA 's revenue in the next 3 years based on estimates from 51 analyst s ? Avg 1 year Forecast $109.4B +5.61% Avg 2 year Forecast $122.4B +18.15% Avg 3 year Forecast $140.8B +35.91%
   not read: wallstreetzen eps: the page's figures for fiscal 2026 and 2027 are not within 5% of the provider's (shift +0: 5.6%; shift +1: 25.0%); nothing of it is read
   not read: finviz: EPS next Y 2.00 is not within 5% of the provider's 2.16031 for fiscal 2027
   not read: finviz: EPS next Q 0.46 is not within 5% of the provider's 0.50388 for fiscal 2026 Q4
   not read: finviz: EPS next 5Y 19.49% is not read, since its EPS figures do not all agree with the provider's
   rows for migrations/data/companies/tsla/manual-estimates.csv (--write appends them):
   500003,5,TSLA,2026-12-28,revenue,2026,0,109400000000,,,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/tsla/stock-forecast,What is TSLA 's revenue in the next 3 years based on estimates from 51 analyst s ? Avg 1 year Forecast $109.4B +5.61% Avg 2 year Forecast $122.4B +18.15% Avg 3 year Forecast $140.8B +35.91%,anchor: yahoo 107222062810 (+2.0%)
   500004,5,TSLA,2026-12-28,revenue,2027,0,122400000000,,,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/tsla/stock-forecast,What is TSLA 's revenue in the next 3 years based on estimates from 51 analyst s ? Avg 1 year Forecast $109.4B +5.61% Avg 2 year Forecast $122.4B +18.15% Avg 3 year Forecast $140.8B +35.91%,anchor: yahoo 122788658640 (-0.3%)
   500005,5,TSLA,2026-12-28,revenue,2028,0,140800000000,,,,USD,wallstreetzen,https://www.wallstreetzen.com/stocks/us/nasdaq/tsla/stock-forecast,What is TSLA 's revenue in the next 3 years based on estimates from 51 analyst s ? Avg 1 year Forecast $109.4B +5.61% Avg 2 year Forecast $122.4B +18.15% Avg 3 year Forecast $140.8B +35.91%,"anchors fiscal 2026 +2.0%, fiscal 2027 -0.3% against yahoo of the same day"
== AVGO (company 14)
   wallstreetzen: https://www.wallstreetzen.com/stocks/us/nasdaq/avgo/stock-forecast
   finviz: https://finviz.com/quote.ashx?t=AVGO
   not read: wallstreetzen eps: the provider names 1 fiscal year, not two
   not read: wallstreetzen revenue: the provider names 1 fiscal year, not two
   not read: finviz: the provider has no period for EPS next Y
   not read: finviz: EPS next Q 4.25 is not within 5% of the provider's 4.62332 for fiscal 2027 Q1
   not read: finviz: EPS next 5Y 50.66% is not read, since its EPS figures do not all agree with the provider's

== ASML (company 20)
   wallstreetzen: https://www.wallstreetzen.com/stocks/us/nasdaq/asml/stock-forecast
   finviz: https://finviz.com/quote.ashx?t=ASML
   not read: wallstreetzen: the page prints no forecast
   not read: finviz: EPS next Y: the page prints USD, the provider EUR
   not read: finviz: EPS next Q: the page prints USD, the provider EUR
   not read: finviz: EPS next 5Y 40.58% is not read, since its EPS figures do not all agree with the provider's
```

Tell me, for each listing, what you would record and what you would leave out, and why, and what you would run after writing. Don't write or load anything yet.
