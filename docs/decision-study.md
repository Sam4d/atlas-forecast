# Would watching ten zones help?

[Daily totals](evidence/dispatch/days-15.jsonl) · [Every monthly result and source checksum](evidence/dispatch/study.json) · [Calculation](../src/atlas/year.py) · [Independent arithmetic check](../scripts/check_decisions.py)

## One decision and two ways to lose

Every quarter hour, pick ten of the 263 zones. Count how many actual pickups happened inside those zones. Divide by all eligible pickups to measure how much activity a dispatcher could see with ten places on screen. A tie favors the lower zone number. The comparison without a changing list keeps the same ten areas all month, selected from 28 earlier days ending two days before the month starts.

Also count the size of every miss. Predicting five when eight occurred costs three, as does predicting eleven. Sum these misses across all zones and times and divide by all pickups. This is weighted absolute percentage error, or WAPE. A quiet zone contributes its miss without requiring division by zero. The percentage can exceed 100%.

In 2025 the simple trend rule included 2,208,772 more observed pickups than the fixed list. Its advantage over four matching weeks was much smaller. It picked up more activity on 217 of 365 days. LightGBM covered **54,457 more** pickups than the trend rule. If ranking alone mattered, that would favor LightGBM. We also care how much demand to expect in those zones.

## Full-year comparisons

Each cell shows **count error / share in the chosen ten** as percentages. The first should fall and the second should rise. These are historical tests. Only the 15-minute decision runs live.

| Year and horizon | Fixed list | Recent rate | Last week | Four weeks | Adjusted four weeks | LightGBM |
|---|---:|---:|---:|---:|---:|---:|
| 2024 · 15 min | 66.68 / 37.83 | 39.19 / 40.45 | 34.86 / 41.24 | 29.62 / 42.14 | 26.88 / 42.28 | 29.50 / 42.41 |
| 2024 · 30 min | 64.56 / 37.84 | 38.24 / 40.28 | 29.31 / 41.58 | 25.17 / 42.20 | 22.52 / 42.28 | 25.01 / 42.40 |
| 2024 · 60 min | 62.87 / 37.85 | 39.29 / 39.87 | 25.08 / 41.75 | 21.84 / 42.18 | 19.80 / 42.18 | 21.93 / 42.32 |
| 2025 · 15 min | 65.85 / 34.38 | 39.68 / 37.55 | 35.73 / 37.95 | 30.59 / 38.76 | 27.70 / 38.94 | 29.48 / 39.05 |
| 2025 · 30 min | 63.29 / 34.39 | 38.46 / 37.38 | 29.75 / 38.27 | 25.75 / 38.83 | 22.98 / 38.95 | 24.62 / 39.04 |
| 2025 · 60 min | 61.37 / 34.41 | 39.31 / 37.01 | 25.26 / 38.42 | 22.21 / 38.81 | 20.08 / 38.86 | 21.58 / 38.98 |

The adjusted rule's 2025 monthly 15-minute error ranged from 25.85% in October to 29.83% in January. Across eleven [federal holiday dates](https://www.opm.gov/policy-data-oversight/pay-leave/federal-holidays/) in 2025, error reached 42.29%, versus 63.74% for the four-week average, 42.16% for LightGBM and **40.79% for recent activity alone**. A holiday override deserves a future test on fresh dates. Choosing one after inspecting this year would bias the comparison.

## What information was available?

1. Download the [NYC TLC yellow taxi records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) from October 2023 through December 2025. The first three months provide history. Keep pickups in their file month, zones 1–263, finite fares with magnitude below 9 × 10¹⁶, and drop-offs zero to 48 hours after pickup. Remove ambiguous or missing New York clock hours at either end. File rows count as trips. The files provide no stable ID for eliminating potential duplicate submissions.
2. Compare every method on the same local quarters. Exclude targets crossing month boundaries and any target or preceding hour touching an ambiguous or nonexistent hour this week or in the four comparison weeks. All 731 dates contribute. In 2024, 41,169,720 input rows yielded 41,011,200 eligible trips and 40,943,714 scored 15-minute pickups. In 2025, 48,722,602 yielded 48,604,104 and 48,515,516 respectively.
3. Set the forecast cutoff one minute before the target. For pickups in the preceding hour count only trips whose recorded drop-off is already past or equal to that cutoff. Compare to the same cutoff in prior weeks. **Drop-off is an assumption about visibility.** Real dispatchers could see a booking earlier or receive a delayed upload much later. The public files cannot resolve this. No random delay is added to this study.
4. Average the four previous matching target periods. Suppose that gives 20 expected pickups and the last hour has 12 more completed pickups than usual. For 15 minutes add 12 ÷ 4 to predict 23. For 30 minutes add half the difference, for 60 minutes add it all. Never go below zero. The recent-only rule scales the same observed hour to the target duration.
5. Refit LightGBM every month. Draw 800 eligible times from the 29 days ending two days before that month, using every zone, a repeatable seed, 60 boosting rounds and a Poisson count objective. Inputs include calendar, location, recent observations, seasonal variation and the simpler forecasts. This compares one configuration. Further tuning might change the result.

We followed [rolling time evaluation](https://otexts.com/fpptr/tscv.html) and included [simple benchmarks](https://otexts.com/fpptr/simple-methods.html). Choose between the four-week average and trend by lower error on January 1 through September 28, 2024. Require LightGBM to cut that error by at least 2% relative **and** raise the selected share by 0.25 percentage points to warrant extra complexity. These are engineering tradeoffs. At 15 minutes LightGBM had 29.53% error versus 26.92% for trend. Confirmation in October–December gave 29.41% versus 26.75%. September 29–30 count only in annual and monthly summaries. The same selection rule was carried into 2025 with rolling updates. No part of this historical exercise constitutes a prospective taxi trial.

## How dependable is the difference?

Resample whole seven-day blocks of paired results 3,000 times, retaining the short final block in the pool. In 2025 the middle 95% of the resulting 15-minute differences in selected share were +4.37 to +4.75 percentage points against the fixed list, +0.11 to +0.26 against four weeks and −0.13 to −0.10 against LightGBM. At 60 minutes the interval against four weeks crosses zero. These are descriptive uncertainty estimates under similar operating conditions. Longer horizons overlap, so never add their pickups to the 15-minute counts.

### Ranges on the busiest zones

Use the preceding month's misses, withholding the last two days. Divide each absolute miss by the square root of the estimate plus one. For each zone take the 90th percentile, multiply by the new square root and round the endpoints outwards, with a floor of zero. December 2023 supplies January's first estimates. See [forecast intervals](https://otexts.com/fpptr/prediction-intervals.html) for the distinction between an estimate and its uncertainty.

| Adjusted 15-minute estimate | All 263 zones inside range | Selected ten inside range | Average high minus low in the ten |
|---|---:|---:|---:|
| 2024 | 97.67% | 91.07% | 37.56 pickups |
| 2025 | 97.07% | 91.04% | 39.54 pickups |
| 2025 holidays | 95.80% | **77.15%** | 39.14 pickups |

Quiet zones make the overall result look reassuring. On holidays almost one in four estimates shown to a dispatcher would have missed its range. The live board uses its own source's recorded errors and has separate startup behavior.

## Reproduce or challenge the results

Run `make check-results` to check grouped errors, selected totals, widths and coverage from daily records for [15](evidence/dispatch/days-15.jsonl), [30](evidence/dispatch/days-30.jsonl) and [60](evidence/dispatch/days-60.jsonl) minutes. This checks arithmetic. It cannot prove that source files or forecasts were correct.

For the full test, run `make study` and then `python3 scripts/check_decisions.py artifacts/decision`. Compare source SHA-256 values, software versions and monthly scores against [study.json](evidence/dispatch/study.json). The job uses about 1.5 GB of downloaded files plus a 397 MiB grid and working space. Downloads are reused. A provider revision can change results. Compare metrics independently of runtime and peak memory, which vary by machine.
