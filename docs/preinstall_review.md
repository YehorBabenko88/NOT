# Pre-install review (before the first real paper run)

Scope: the whole service as of this commit, reviewed against the checklist
install → uninstall → cleanup → data accumulation → levels/MA/POC → timeframe
roll-ups → clusters → entries/exits → history → shadow strategies → statistics
→ Telegram → logging. Everything below was checked in code and by the test suite
(`python -m unittest discover -s tests`, PostgreSQL 16) plus the synthetic soak
(`tests/soak.py`). **Nothing here was run against live Bybit, live Telegram, a
real Windows workstation or a power cut.**

## Confirmed as correct

| Area | Finding |
|---|---|
| Minute-only simulation | Signals come only from closed, MATCH-verified 1m clusters (`profiles ⋈ minute_quality ⋈ candles tf='1'`). A PostgreSQL trigger rejects a `MATCH_AT_ENTRY` trade whose source is not an aligned, OPEN, MATCH 1m profile with ≥1% potential. Higher timeframes are stored in `context` only. Outage replay uses exchange 1m OHLC. Shadow portfolios A–H use `candles tf='1'` + `poc_research`. |
| Entry | One position (unique partial index + advisory lock). Nearest eligible naked delta POC, net ≥1% after both fees and slippage, 3% stop from modelled entry, no entry within 2 min of funding, while paused, while the disk guard is set, or before 10 contiguous verified minutes. |
| Exit | Tick model: stop at the observed (worse) price, target at the target, funding guard 1 min before settlement. Outage: 1m OHLC replay, STOP first on ambiguous bars, OUTAGE_STOP/OUTAGE_AMBIGUOUS labelled, never presented as real fills. |
| Clusters / POC | Exact decimal price bins; delta POC tie-break by volume then lower price; minute accepted only if tick volume, low and high equal the confirmed kline. |
| Levels / MA | Untouched highs/lows for 60/D/W/M/Y over the contiguous suffix, then removed by later 1m candles and live ticks. SMA/EMA 9…200 over the contiguous suffix only (≤2000 bars). |
| Timeframe roll-ups | Native 3…720/D/W/M candles are audited against complete 1m aggregates (`rollup_audit`: MATCH / MISMATCH / INCOMPLETE). Y is built only from 12 (or launch-year) complete months. |
| History | Forward-paginated backfill with a durable cursor; holes tracked in `history_gaps` and refilled without overwriting existing candles. |

## Fixed in this review

1. **Telegram: one failing command blocked all others forever.** The offset was
   only advanced on success, so a deterministic error replayed the same update
   every 5 s. Now an update is skipped after 3 failures and the user gets
   "Команда не выполнена".
2. **Telegram notifications.** Paper entries and exits are pushed to the private
   chat (`telegram_notify`, default on). The first run only records the current
   position in the trade log, so installs/restarts never replay history.
   Notification errors never block commands.
3. **Telegram statistics** now count `OUTAGE_AMBIGUOUS` exits as outage exits.
4. **Log file had no timestamps** (`INFO:not:…`). Now
   `YYYY-MM-DD HH:MM:SS.mmmZ LEVEL thread message`, UTF-8, 5×5 MB rotation.
   A logging filter redacts the bot token, DSN password and URL credentials
   from every record (including third-party libraries, whose request logging
   is raised to WARNING).
5. **Clock check.** At every (re)connect the local clock is compared with Bybit
   `/v5/market/time` (one unretried request). The result is stored in
   `settings.clock` and shown in Telegram "Сервис"; a skew above 2 s is logged
   as an error. Trades are only accepted within −5 s/+30 s of the local clock,
   so an unsynchronised Windows clock would otherwise look like bad market data.
6. **Unbounded growth.**
   * `poc_research.initial_context` copied every timeframe's analytics (~8 KB)
     for every minute (≈1.5 GB/year). It now stores
     `{"analytics_asof": {tf: start_ms}}`, a reference into `analytics_history`.
   * `analytics_history` (fast timeframes 1…30), `rollup_audit` (intraday) are
     kept `fast_analytics_retention_days` / `audit_retention_days` (90, min 30).
   * `report_snapshots` older than `hourly_snapshot_days` (30, min 7) are
     thinned to the last snapshot of each UTC day.
   Still kept forever by design: candles, trades, minute_features,
   poc_research, minute_quality (the entry trigger reads it), OPEN profiles.
7. **Installer** did not copy `diagnostics/probe.py`, so `live_probe.py` failed
   on the installed machine.
8. **Uninstall** could not remove data. `uninstall.ps1 -RemoveData -Psql …`
   now asks for `DELETE`, writes a `pg_dump -Fc` backup (unless `-SkipBackup`),
   drops the `notpaper` database and role and removes `ProgramData\NOTPaper`.
   The default uninstall still keeps everything. The Windows CI smoke test
   exercises the full removal.
9. Removed a duplicated 2000-bar indicator computation on every bar close.

## Still open before trusting results

* 72 h live qualification (`live_probe.py run --hours 72`) from the target
  machine/region; GitHub-hosted runners get HTTP 403 from Bybit.
* Real Windows install, Telegram bot, power-cut and sleep/hibernate behaviour.
* Live naked POCs never expire (shadow research censors at 7 days): the live
  engine may trade a POC from weeks ago. This is the documented strategy, not a
  bug, but the shadow baseline is not identical to it.
* An entry allowed 2–3 min before funding is closed by the guard ~1 min later
  (fees only). The shadow engine blocks entries within 3 min.

## Recommended first run

```powershell
.\install.ps1 -Psql "C:\Program Files\PostgreSQL\16\bin\psql.exe" -TelegramChatId <id> -TelegramUserId <id> -CollectOnly
```
Check in Telegram: "Сервис" (clock skew, transport, disk), "Качество данных"
(minute MATCH share, rejected ticks, roll-up audit). Press "Продолжить" only
after the data quality looks clean for at least a day.
