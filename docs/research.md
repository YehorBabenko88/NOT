# Shadow research portfolios and statistics (issue #4)

Paper research only. No orders, no change to the production one-position strategy, no writes to
the database (`research_report.py` runs in a `READ ONLY` transaction).

## Inputs

* `candles` tf `1` (exchange 1m OHLC) — the ordered event stream for every portfolio.
* `poc_research` rows with `data_quality='MATCH_AT_FINALIZATION'` — delta POCs whose source
  minute reconciled exactly and was never revised by a late trade. `SOURCE_REVISED` rows are
  excluded. `minute_features`/`initial_context` stay available for future predeclared filters.

The engine keeps its own POC lifecycle from these inputs (added on bar m+1, touched when a later
bar's range contains the target, censored on gaps, expired after 7 days). It does not read the
production `profiles` state.

## Portfolios (predeclared, each at most one position, same data)

| | Rule |
|---|---|
| A | baseline: nearest naked delta POC, net ≥ 1 %, fixed 3 % stop (production logic on 1m bars) |
| B | fixed 2 % stop |
| C | stop 3 × ATR14(1m), clamped 0.5 %..5 % |
| D | stop 6 × ATR14(1m), clamped 0.5 %..5 % |
| E | A + only POCs whose signed delta matches the trade direction |
| F | A + trend filter: long only above EMA50(1m), short only below |
| G | A with net target ≥ 1.5 % |
| H | A + 240-minute time stop at bar close |

Changing a rule means a new, separately named portfolio. Results of an edited portfolio are not
comparable with earlier reports.

## Model conventions (all conservative relative to tick data)

* decision on bar k close, fill at bar k+1 **open** with slippage; a missing k+1 cancels; if the
  open no longer satisfies the minimum, the fill is rejected and counted (`fill_rejected`);
* open beyond the stop fills at the open; a bar touching both stop and target is a STOP;
* gaps censor open positions (excluded from returns; `worst_case_expectancy` books them at the
  stop) and all active POCs; positions open at the end are censored;
* funding settlements every 8 h from 00:00 UTC is an **assumption** (check NOTUSDT's current
  interval); with the guard (default) entries are blocked within 3 minutes (2 min + one bar) and
  positions exit at the open of the minute before settlement; the sensitivity run without the
  guard charges ±0.05 % / 0.01 % per settlement.

## Statistics

Per portfolio: trades, censored, win rate, expectancy (mean net return on entry notional),
standard deviation, 95 % bootstrap (2000 resamples, fixed seed) and normal CIs, profit factor,
fixed-notional PnL and max drawdown, holding time, exit reasons, rejected/cancelled/blocked
counts. Walk-forward: 5 chronological folds by entry time; on each fold the portfolio with the
best expectancy on all earlier folds (≥ 5 trades) is "selected" and its out-of-sample expectancy
reported; specs are fixed, so this measures selection risk, not parameter fitting. Sensitivity:
fee × {0, 1, 2}, slippage × {0, 1, 2, 4}, and funding without the guard. Survival: Kaplan–Meier
probability that a POC is still untouched after 5 m, 15 m, 1 h, 4 h, 24 h, 7 d, overall, by
distance from the reference close and by delta side, with gap/horizon censoring from
`poc_research`.

Small samples make every CI wide; a portfolio is not "better" unless its CI excludes the
baseline's expectancy out of sample.

## Use

```bash
python research_report.py --dsn "$DSN" --days 30 --json research.json
```

Telegram (coordinator integration): `research_report.telegram_summary(conn, days=30)` returns
text under 3800 characters (sensitivity is skipped there for speed).

Performance (synthetic 30 days, 43,200 bars, 43,200 POCs): one simulation of all eight
portfolios ≈ 1 s; full sensitivity grid (15 runs) ≈ 15–20 s. On a pure random walk every
portfolio had a small negative expectancy after costs, as expected; this is a sanity check of
the engine, not a result about NOTUSDT.
