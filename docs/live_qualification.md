# Live data qualification and nonblocking transport (issue #2)

Status: **code and synthetic tests only. No live Bybit data was observed while writing this.**
The development environment could not reach `stream.bybit.com` (proxy refused the host); a
short run of `live_probe.py` there produced `INSUFFICIENT_DATA` with 5 `WebSocketProxyException`
disconnects, which is the expected honest result. Every claim about Bybit behaviour below is a
question the 72 h probe must answer, not an observed fact.

## New modules

| File | Purpose |
|---|---|
| `market_transport.py` | `BoundedReceiver` (socket thread, bounded queue, ping cadence, fail-closed overflow/stale/error), `RestWorker` (one HTTP thread, futures, bounded job queue, rate spacing, cancellation), `Backoff` (full jitter), `retrying` (cancellable), `FileCheckpoint` (fsync + atomic replace, monotonic), `pg_advance_checkpoint` (same upsert as the service) |
| `live_probe.py` | Multi-day read-only probe built on the transport; reuses `diagnostics.probe.summary` |
| `tests/test_live_probe.py`, `tests/fixtures/probe_frames.json` | Transport and probe tests; fixture frames are **synthetic** |

Nothing in `not_service.py` uses these modules yet. Integration is proposed below.

## What the probe measures (per full UTC minute, partial minutes after each reconnect excluded)

* strict all-trade reconciliation (`volume`, `low`, `high` vs the confirmed 1m kline) and the
  `no_block`, `no_rpi`, `no_block_or_rpi` variants. Status is `MATCH`, `MATCH_NO_BLOCK`, ...,
  or `MISMATCH`. A variant match is evidence for a decision, never applied automatically.
* REST cross-check of the same minute (`rest`: `MATCH` / `DIFFERENT` / `MISSING` / `ERROR`).
* `last_trade_after_confirm_ms`: local receive time of the minute's last trade minus receive
  time of its `confirm=true` kline. `within_service_grace` is false when this exceeds 3000 ms,
  i.e. the service's 3 s finalization would have built the profile without that trade.
* trades arriving after the probe's own 15 s grace (`late` events), duplicates, out-of-order
  trades, `seq` decreases, malformed trades, BT/RPI counts.
* exchange→local receive lag (offset corrected), server clock offset and RTT every 10 min.
* disconnect causes, receiver overflow, reconnect backoff.

## Running the 72 h soak

Requirements: a machine on the same network path/region as the production Windows host
(Bybit endpoints can be geo-restricted; a GitHub-hosted runner may be refused), Python 3.12,
`pip install -r requirements.txt`. No API key. About 1 KB per minute of JSONL (~5 MB for 72 h).

```bash
python live_probe.py run --hours 72 --out probe-72h.jsonl
```

Windows, detached from the console:

```powershell
Start-Process -WindowStyle Hidden python -ArgumentList 'live_probe.py','run','--hours','72','--out','probe-72h.jsonl' -RedirectStandardOutput probe.out -RedirectStandardError probe.err
```

* The file is append-only. If the run is killed (reboot, power loss), start the same command
  again; `report` merges all runs. Downtime lowers `coverage`, it is never filled in.
* Other endpoints: `--rest https://... --ws wss://...` (or `NOT_BYBIT_REST` / `NOT_BYBIT_WS`).
  Use only hosts from Bybit's own documentation and record which one was used; it is written
  into the `start` event.
* Evaluate at any time:

```bash
python live_probe.py report probe-72h.jsonl
```

Verdict rules (`report`): `QUALIFIED_STRICT` requires ≥ 95 % of 72 h elapsed, ≥ 90 % of elapsed
minutes reconciled, every minute `MATCH`, zero late trades, zero minutes beyond the 3 s service
grace and zero REST disagreements. Any mismatch, late trade or grace overrun makes it
`NOT_QUALIFIED`; otherwise `INSUFFICIENT_DATA`. Exit code 0 only for `QUALIFIED_STRICT`.

Interpretation guide:

| Observation | Meaning for production |
|---|---|
| `MATCH_NO_BLOCK` / `MATCH_NO_RPI` minutes | Kline volume excludes flagged trades; the service's strict check will invalidate those minutes. Coordinator decision needed. |
| `minutes_beyond_service_grace` > 0 | 3 s finalization is too short; profiles would be built without trades that later arrive as late ticks. Use the p99/max of `confirm_to_last_trade_ms` to size the wait. |
| `late_after_finalize` > 0 | Trades arrive even after 15 s; no fixed wait is sufficient. |
| `rest_crosscheck.DIFFERENT` | WS confirmation and REST disagree; replay/backfill and live profiles see different candles. |
| `seq_decreases` > 0 | Cross sequence is not monotonic across messages; do not use it as an ordering key. |
| large `clock_offset_ms` | The service compares exchange `T` with the local clock (30 s stale / 5 s entry limit) without offset correction. |

## Production reconciliation review (baseline 2d947b9, `not_service.py`)

Findings, for the coordinator. Not changed here, because the issue reserves that file.

1. **REST runs on the market thread, inside the message transaction.** `Engine.settle`
   (`minute_klines`), `catch_up` (`backfill_tf`) and `apply_funding` (`historical_funding`) are
   called from `tick`/`finalize`. `rest()` retries 5× with 5+15 s timeouts and `time.sleep`
   backoff, so one call can block for about 115 s. During that time no frame is read, no ping
   is sent, the row lock on the open trade is held, and when the loop resumes the buffered
   trades are > 30 s old and are rejected as stale, which triggers a recovery. That turns
   one slow REST call into a full re-warm-up (10 min without entries).
2. **Pings depend on the loop.** `ws.send(ping)` happens only between messages. Any long DB
   statement (`statement_timeout` 60 s) or REST call also stops pings, so the server can close
   the connection.
3. **No backpressure boundary.** A burst is processed inline; if processing falls behind,
   the kernel socket buffer is the only queue, and the failure appears later as stale trades
   instead of as an explicit overload.
4. **`time.sleep` in `rest()` is not cancellable.** A service stop during retries can take
   up to ~2 min, close to typical Windows SCM stop timeouts.
5. **3 s finalization is an unqualified constant.** See the probe's grace metrics.
6. **Local clock is trusted.** The stale/entry gates use `now()` without server offset; the
   probe records the offset. Suggested: measure `/v5/market/time` periodically and refuse
   entries when |offset| > 1 s.
7. **Strict volume rule vs BT/RPI.** `minute_quality` already stores block/RPI volume; with the
   probe's variant statistics this becomes a data-driven decision.

## Proposed integration (coordinator)

1. Replace `websocket.create_connection` + inline `recv` with
   `BoundedReceiver(connect, args).start()` and `receiver.get(0.5)` in `run()`. `Overload`,
   `StreamStale` and `ConnectionError` become recovery reasons (`gap`) exactly like today's
   exceptions. Pings move off the market loop.
2. Create one `RestWorker` per connection. `settle` submits `minute_klines` and stores the
   future on the engine; until it completes, ticks are still stored and profiles still updated,
   but the open position is not managed. When the future completes, run `replay_interval`
   up to the request time, then continue with the buffered ticks (which the REST range already
   covers). Same pattern for `historical_funding`. `catch_up` can run as a fire-and-forget
   job before `reconcile_profiles` is re-run.
3. Make `rest()` take the stop event and use `retrying(..., cancel=stop)`.
4. Keep `market_checkpoint` as the durable handoff (`pg_advance_checkpoint` is identical to
   the service's upsert) and `FileCheckpoint` for tools without a database.
