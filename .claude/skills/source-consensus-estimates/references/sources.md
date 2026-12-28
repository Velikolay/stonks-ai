# Sources for the consensus past the provider's years

Which public pages give what, measured. Keep it current: a new site, a
listing that reads differently, a page that prints more years. Each entry
gives the day it was measured.

## The sites

| Site | Gives | Read by |
| --- | --- | --- |
| WallStreetZen, `wallstreetzen.com/stocks/us/<exchange>/<ticker>/stock-forecast` | EPS for three fiscal years in sentences, with the low and high ("On average, analysts forecast that AAPL's EPS will be $9.63 for 2027, with the lowest EPS forecast at $8.00, and the highest EPS forecast at $10.75.", "In 2029, AAPL's EPS is forecast to hit $11.88 (min: $8.37, max: $14.04)."), and revenue for three years in numbered boxes ("Avg 1 year Forecast $539.0B"). US listings only | `make estimates-pages` |
| Finviz, `finviz.com/quote.ashx?t=<ticker>` | EPS for the next quarter and the next year, and EPS growth for the next five years ("EPS next 5Y 8.56%"). Its next year is the provider's second, its next quarter the one after the latest reported | `make estimates-pages` |
| Yahoo's analysis page | What the provider serves, for the fallback | By hand, in a browser |

WallStreetZen answers a plain client; Finviz refuses python-requests
(403) and answers the pipeline's client (`filings/market/http.py`).

WallStreetZen's revenue sentences ("... revenue will be $X ...") print
figures thousands of times too large and are not read; its boxes are.
Its year labels are calendar years, which for a fiscal year that ends
mid-year is a year early or late (Microsoft's, Visa's): the reader tries
each shift and keeps the one whose anchors agree.

WallStreetZen's figures run 1% to 3% above Yahoo's for most listings,
the same direction for EPS and revenue: another set of analysts or
another day's figures, inside the tolerance.

### Tried and not used (2026-12-26 and 2026-12-27)

| Site | Why |
| --- | --- |
| stockanalysis.com | Years past the second behind a paywall |
| MarketScreener | Three years, but refuses scripts (403); not tried in a browser |
| Zacks | Refuses scripts |
| Nasdaq's API | Timed out |
| Seeking Alpha | The two years free, later years for subscribers only |

No free page found prints fiscal years 4 and 5. The far years are the
third, and PEG reads the five-year rate.

## By listing (2026-12-27)

`+2.1/+1.2` is the page's figure against the provider's for its two
years. "Far" is the years recorded past them. The first reading of all
21 was recorded that day: 146 rows, none for Broadcom and ASML.

| Listing | WallStreetZen EPS | WallStreetZen revenue | Finviz EPS (Y, Q) | Far | 5-year rate |
| --- | --- | --- | --- | --- | --- |
| AAPL | +2.1/+1.2 | +2.0/+1.2 | -1.1, -0.6 | FY2029 | 8.56% |
| GOOGL | +3.4/+3.0 | +3.0/+2.8 | +0.2, -0.5 | 2028 | 19.41% |
| AMZN | +2.1/+2.6 | +2.0/+2.1 | +0.2, +0.3 | 2028 | 26.60% |
| MSFT | +1.9/+0.9 | +2.0/+2.0 | -0.6, +0.2 | none: the page's three years end at the provider's second | 19.69% |
| TSLA | not read, 5.6% off | -0.3/+2.0 | not read, 7.4% and 8.7% off | revenue 2028 | not read |
| UBER | not read, 5.5% off | +1.9/+2.1 | -0.5, -3.2 | revenue 2028 | 4.94% |
| NFLX | +2.1/+2.2 | +2.1/+1.9 | -0.2, +0.5 | 2028 | 20.86% |
| NVDA | +1.8/+2.5 | +2.1/+1.0 | -1.1, -0.4 | FY2029 | 66.21% |
| META | +1.7/+2.0 | +2.0/+2.0 | +0.9, +0.8 | 2028 | 19.12% |
| AMD | +0.6/+1.5 | +0.9/+1.1 | +0.1, +0.1 | 2028 | 84.02% |
| V | +1.9/+2.0 | not read, 3.2% off at best | +0.1, +0.1 | none | 13.48% |
| MA | +3.1/+3.1 | not read, 3.0% off | +0.1, -0.2 | EPS 2028 | 16.67% |
| SPGI | +1.8/+1.9 | +2.9/+2.1 | 0.0, +0.1 | 2028 | 10.19% |
| AVGO | not read | not read | not read | none | not read |
| WMT | +1.1/+0.7 | +1.0/+0.9 | +0.1, +0.5 | FY2029 | 10.87% |
| MCO | +1.0/+1.1 | +1.0/+1.6 | 0.0, +0.1 | 2028 | 11.40% |
| COST | +1.8/+2.3 | +1.8/+1.8 | +0.2, not compared | FY2029 | 9.64% |
| PLTR | +2.0/+1.7 | +1.7/+1.1 | +0.1, -0.6 | 2028 | 72.31% |
| TSM | no forecast | no forecast | -1.7, -1.8 | none | 41.00% |
| ASML | no forecast | no forecast | not read: USD against EUR | none | not read |
| SOFI | +3.0/+1.2 | +2.8/+2.7 | -2.2, +1.5 | 2028 | 42.42% |

### Cases

- **Broadcom (AVGO).** Measured 2026-12-27, eighteen days after its fourth
  quarter's results. Yahoo had not rolled to fiscal 2028 and named one
  fiscal year, so no page has two anchors. Finviz's next quarter, 4.25,
  was 8% under Yahoo's 4.62. Read it again once Yahoo names two years.
- **ASML.** Yahoo gives its EPS in euros, Finviz in dollars a share of
  the US listing: not comparable without the day's rate, so nothing is
  read. WallStreetZen prints no forecast for a foreign listing.
- **TSMC (TSM).** WallStreetZen prints no forecast. Finviz's EPS is in
  dollars per ADR, as Yahoo's is, and agrees, so its rate is read.
- **Tesla and Uber.** WallStreetZen's EPS sits 5.5% to 5.6% over Yahoo's.
  Its revenue agrees, so revenue's third year is read and EPS's is not.
  Tesla's Finviz EPS is 7% to 9% under Yahoo's, so Tesla has no rate.
- **Visa and Mastercard.** WallStreetZen's revenue misses Yahoo's by 3.0%
  to 3.2%, just past the 3% revenue tolerance; the cause is not checked.
  EPS agrees.
- **Costco.** Right after its first quarter's results, Yahoo names the
  third quarter and no second. Finviz's next quarter is the second, so it
  is set against nothing, and the rate rests on its next year, which
  agrees.
- **A revenue box past $1 trillion** prints two digits: Amazon's third
  year reads "Avg 3 year Forecast $1.1T +44.14%", where its own growth
  against the box's base implies about $1.15T. The row records $1.1T as
  printed, so such a far year can be up to 4.5% off the page's own
  figure. Working the finer figure out of the percent would be computing
  a figure no page prints, which the skill does not do.
- **Microsoft and Visa.** WallStreetZen's three years start a year
  earlier than the provider's (its labels are calendar years, their
  fiscal years end in June and September), so the page adds no year past
  the provider's.
