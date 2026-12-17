# Order book execution, storage and deployment qualification (issue #3)

Status: code, synthetic tests and local PostgreSQL 16 tests. **Not executed:** live Bybit order
book (host unreachable from the development environment), Windows physical reboot / power loss,
and the private Telegram bot. No result for those is claimed below; the procedures are for an
authorized machine.

## Order book (`orderbook.py`)

Interface:

```python
from orderbook import OrderBook, fill_quote, fill_qty, round_trip, OutOfSync, Stale, InsufficientDepth
book = OrderBook(depth=50, strict_u=False)
lat = book.apply(msg, received_ms)          # snapshot/delta; returns exchange->local latency
book.check(now_ms, max_age_ms=1000)         # synced, two-sided, fresh, else raises
fill_quote(book, "Buy", "100", fee, qty_step=Decimal("1"))   # entry by USDT notional
fill_qty(book, "Sell", qty)                 # exit of an exact quantity
round_trip(book_in, book_out, direction, "100")              # net return incl. spread, depth, fees
book.mid(), book.spread_bps(), book.imbalance(levels=5)
```

Rules: a snapshot (or `u == 1`) resets; a delta before a snapshot or with non-increasing `u`
is `OutOfSync`; `seq` and `cts` must not decrease; size `0` deletes; malformed, negative,
non-finite or zero prices reject; a crossed or locked book is `OutOfSync`. `strict_u=True`
also demands `u == previous + 1`; Bybit's contiguity guarantee for `orderbook.50` was **not
verified** here, so the default only requires an increase. Partial fills are never reported:
insufficient visible depth raises `InsufficientDepth`.

Benchmark (Linux container, Python 3.13, `NOT_BENCH=1 python -m unittest tests.test_orderbook.Benchmark`):

| Operation | Throughput |
|---|---|
| `apply` one-level-per-side delta, 50 levels | ~97,000 deltas/s |
| `fill_quote` 100 USDT through L50 | ~29,000 fills/s |

### Proposed integration (coordinator)

1. Subscribe `orderbook.50.NOTUSDT` on the same connection; on `OutOfSync`, resubscribe (or
   reconnect) and treat execution as unavailable until a new snapshot.
2. On an entry signal, replace the fixed `slip` with `fill_quote(book, side, notional)` when
   `book.check(now, 1000)` passes; if the book is stale, out of sync or too thin, **skip the
   entry** and record why. Store `vwap`, `levels`, `spread_bps`, book age and latency in the
   trade context so modeled and depth-based costs can be compared.
3. Exits: `fill_qty` on the live book at the tick that triggers STOP/TARGET. Replayed exits
   during outages have no historical book, so they keep the OHLC model and their quality label.
4. Get `qtyStep` from `instruments-info` (`lotSizeFilter.qtyStep`) instead of assuming it.

## Storage

### Retention and partitioning (`storage_health.py migrate` / `rollback`)

Design: `ticks` becomes daily `RANGE (ts)` partitions plus a default partition. Global trade-id
uniqueness moves to `tick_ids(id PRIMARY KEY, ts)` with a BEFORE INSERT trigger, so the
service's `INSERT ... ON CONFLICT DO NOTHING RETURNING id` still returns nothing for a
duplicate, including an id first seen in an older partition (tested). Retention becomes
`drop_partitions_before(cutoff)`, which drops whole days and range-deletes `tick_ids`.

**Blocker found:** `not_service.cleanup` deletes ticks with
`DELETE ... WHERE ctid IN (SELECT ctid ... LIMIT n)`. On a partitioned table a ctid is unique
only within one partition, so that statement also deletes recent rows in other partitions;
`test_ctid_cleanup_is_unsafe_on_partitions` demonstrates it. `migrate` therefore refuses unless
`--i-have-updated-cleanup` is given. The coordinator must first switch tick retention to
`drop_partitions_before` (and make `Engine.tick`'s duplicate lookup use `tick_ids`).

Procedure (after a verified backup):

```bash
python storage_health.py verify-backup --dsn "$DSN" --admin-dsn "$ADMIN_DSN" --keep pre-migration.dump
# stop the service (the tool also refuses while the engine's advisory lock 924301 is held)
python storage_health.py migrate --dsn "$DSN" --i-have-updated-cleanup
# start the service, watch for an hour; if anything is wrong, stop it again and:
python storage_health.py rollback --dsn "$DSN"
```

`migrate` copies day by day, then in one transaction under `ACCESS EXCLUSIVE` copies the
remainder, compares row counts and swaps names; on a mismatch nothing is swapped. The original
stays as `ticks_legacy`. `rollback` moves rows written after the migration back into
`ticks_legacy` and swaps back. Both are tested (row counts, dedup, CHECK constraints, refusal
while the engine lock is held).

### Backup and restore verification

`python storage_health.py verify-backup --dsn DSN --admin-dsn ADMIN_DSN [--bin PG_BIN] [--keep file]`
runs `pg_dump -Fc`, restores into a scratch database, compares per-table row counts and an
order-independent content checksum, reports sizes and timings, and drops the scratch database.
Run it with the service stopped or in a quiet minute (live writes change counts). Use client
tools matching the server major version. Tested against PostgreSQL 16 here. Protect dump files
with the same ACLs as the configuration (they contain trade history, not secrets).

### Disk monitoring for a remote database

The service's `system_health` measures the local service volume only. PostgreSQL cannot report
a remote host's free disk space through SQL, so `storage_health.py report` reports what the
database can see: database size, WAL size (needs `pg_monitor`, otherwise `null`, never 0),
the largest tables with dead-tuple ratios, and growth per day from samples kept in `--state`.
With `--capacity-gb` (the volume or quota the DBA allots) it returns `OK`/`WARNING`/`CRITICAL`
(80 % / 90 %, or `WARNING` when fewer than 7 days remain at the current growth). Exit code
0/1/2 for schedulers. Schedule it every 15 minutes (Windows Task Scheduler or cron). For real
free-space alerts on a remote host, monitor that host's disk with its own agent.

## Windows physical reboot / power loss (procedure, not executed)

On the production workstation, with the service installed and a test Telegram chat:

1. Record `sc.exe queryex NOT`, the open-trade row and `SELECT max(ts) FROM ticks`.
2. Graceful reboot: `shutdown /r /t 0`. Expect: service starts (delayed auto-start), a
   `startup/reconnect` gap, open trade marked unmonitored then replayed, status WARMUP → READY.
3. Power loss: pull power (not a VM reset) during a burst, ideally with an open trade. Expect
   PostgreSQL crash recovery, no duplicate tick ids, `market_checkpoint` ≤ last committed tick,
   the same replay path, no second engine (advisory lock).
4. After each: `python storage_health.py verify-backup ...` on a fresh dump, and
   `python -m unittest discover -s tests` with `NOT_TEST_DSN` pointing to a disposable database.
5. Record timings (boot → service RUNNING → READY) and any `rejected_ticks`/`gaps` rows.

## Private Telegram integration (procedure, not executed)

With a dedicated test bot token and the owner's private chat id: send each keyboard command
and confirm a reply; send a command from another account and from a group, and confirm no
reply and no state change (`settings.paused` unchanged); restart the service and confirm
`tg_offset` prevents replay of old commands; check `service.log` contains no token.
