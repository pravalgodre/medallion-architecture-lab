# Evidence

## Run settings

| Setting | Value |
| --- | --- |
| catalog / schema / prefix | `workspace` / `default` / `spark_hw1` |
| symbols | `AAPL,MSFT,NVDA` |
| start / end (exclusive) | `2024-01-01` / `2026-12-29` |
| inject_bad_bar / run_storage_lab | `no` / `no` |
| Job run ID | `399512155472147` |
| Bronze batch_id | `0c7c0ea2bd6b7d2c74273391b435a15cb9addd3da6165f329f95141d57a395ec` |
| batch_id Silver processed | `0c7c0ea2bd6b7d2c74273391b435a15cb9addd3da6165f329f95141d57a395ec` (same) |

## Job run

Bronze, Silver, and Gold ran in order from one entry point, the job in `yahoo_job.yml`. All three succeeded.

![Three successful job tasks](docs/images/Job_Task_Success.png)

Bronze printed the batch ID and passed it to Silver as a task value. No one copied it by hand.

![Batch ID printed by Bronze](docs/images/Bronze_batch_id.png)

Silver reported its warning count for that same batch:

```
WARNING zero_volume: 0 (batch 0c7c0ea2bd6b7d2c74273391b435a15cb9addd3da6165f329f95141d57a395ec)
```

![Silver warning count and accepted bars](docs/images/Silver%27s_Warning_Zero_Volume.png)

## Published tables

These results come from `05_evidence.py`, which only reads the published tables.

### Bronze

One snapshot per ticker, all with the same batch ID, fetched at `2026-12-30T20:31:05Z`.

![Bronze snapshots](docs/images/Bronze_After_Snapshot.png)

### Silver

| Ticker | Accepted bars | First bar | Last bar |
| --- | ---: | --- | --- |
| AAPL | 750 | 2024-01-02 | 2026-12-28 |
| MSFT | 750 | 2024-01-02 | 2026-12-28 |
| NVDA | 750 | 2024-01-02 | 2026-12-28 |

Every ticker is above the 201-bar minimum. Sample rows:

| Ticker | Date | Volume |
| --- | --- | ---: |
| AAPL | 2026-12-24 | 12,929,900 |
| AAPL | 2026-12-28 | 22,996,200 |
| MSFT | 2026-12-24 | 7,264,200 |
| MSFT | 2026-12-28 | 11,063,300 |
| NVDA | 2026-12-24 | 116,821,500 |
| NVDA | 2026-12-28 | 141,822,800 |

- **Quarantined rows for this batch:** 0, so there are no counts by reason.
- **Zero-volume warnings:** 0.

The live data did not trigger any of the new Silver rules. The [inline checks](#inline-checks) cover them.

![Silver counts, samples, warnings, and quarantine](docs/images/Silver_Before_Snapshot.png)

### Gold monthly compared with Silver

AAPL, June 2025:

| Source | Sessions | Total volume |
| --- | ---: | ---: |
| Gold (published) | 20 | 1,100,409,300 |
| Silver (recounted) | 20 | 1,100,409,300 |

![Gold and Silver totals match](docs/images/Gold_Monthy_Before.png)

### Gold crossovers

The published table holds 13 events. A recalculation from Silver also gives 13, and none falls before session 201. One live example of each signal, both AAPL:

| Signal | Date | Session | Previous SMA 50 | Previous SMA 200 | SMA 50 | SMA 200 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `death_cross` | 2025-04-07 | 317 | 229.0204 | 229.0060 | 228.1940 | 228.8419 |
| `golden_cross` | 2025-09-15 | 427 | 221.1258 | 221.5177 | 221.5888 | 221.5518 |

In the first row the 50-session average moves from above the 200-session average to below it. In the second it moves from below to above. The screenshot shows the first 11 of the 13 rows.

![Published crossovers with previous and current averages](docs/images/Crossovers_Before.png)

## Replay

After the job, I reran `02_silver.py` with the saved `batch_id`, then `03_gold.py`. Bronze was not rerun, so nothing was fetched from Yahoo. The hash covers every column of every row, so a changed value would change it.

| Table | Rows before | Rows after | Hash before | Hash after | Match |
| --- | ---: | ---: | --- | --- | --- |
| silver | 2250 | 2250 | `334521989385659401225` | `334521989385659401225` | Yes |
| quarantine (this batch) | 0 | 0 | none | none | Yes |
| gold_monthly | 108 | 108 | `119698429033609450086` | `119698429033609450086` | Yes |
| gold_crossovers | 13 | 13 | `28464285164910836649` | `28464285164910836649` | Yes |

Duplicate Silver keys after replay: **0**.

Before (4:03 PM Eastern, 21:03 UTC):

![Table hashes before the replay](docs/images/Replay_Before.png)

After (4:24 PM Eastern, 21:24 UTC):

![Table hashes after the replay](docs/images/Replay_After.png)

### Proof that the replay wrote to Silver

`DESCRIBE HISTORY workspace.default.spark_hw1_silver` lists every write to the table:

| Version | Time (UTC, 2026-12-30) | Operation | Run by |
| ---: | --- | --- | --- |
| 0 | 20:31:44 | `CREATE TABLE` | Job |
| 1 | 20:31:46 | `ADD CONSTRAINT` (`valid_ohlcv`) | Job |
| 2 | 20:31:50 | `MERGE` | Job |
| 3 | 21:21:43 | `MERGE` | Manual replay (the `job` column is null) |

The replay's `MERGE` falls between the two hash tables above, so the "after" hashes were taken once Silver had been written again. Version 0 was created by this job run, which also shows that the prefix was fresh.

![Silver table history](docs/images/Silver_History.png)

### Proof that the replay rebuilt both Gold tables

`03_gold.py` replaces each table in full, so every run is logged as a new `CREATE OR REPLACE TABLE AS SELECT`:

| Table | Version | Time (UTC, 2026-12-30) | Run by |
| --- | ---: | --- | --- |
| `spark_hw1_gold_monthly` | 0 | 20:32:02 | Job |
| `spark_hw1_gold_monthly` | 1 | 21:23:26 | Manual replay (the `job` column is null) |
| `spark_hw1_gold_crossovers` | 0 | 20:32:07 | Job |
| `spark_hw1_gold_crossovers` | 1 | 21:23:31 | Manual replay (the `job` column is null) |

Both replay writes come after Silver's replay `MERGE` at 21:21:43 and before the "after" capture at 21:24. The Gold hashes therefore match after a rebuild, not because the tables were left alone.

![Gold monthly table history](docs/images/Gold_Monthly_History.png)

![Gold crossovers table history](docs/images/Gold_Crossovers_History.png)

### Other results after the replay

Other results after the replay, for comparison with the ones above: [Silver](docs/images/Silver_After_Snapshot.png), [Gold monthly](docs/images/Gold_Monthy_After.png), [crossovers](docs/images/Crossovers_After.png). The [Bronze snapshot before the replay](docs/images/Bronze_Before_Snapshot.png) has the same `fetched_at` as the one after it.

## Inline checks

`04_inline_checks.py` runs made-up rows through the functions in `stock_rules.py`, the same ones Silver and Gold use. It reads and writes no tables. To rerun it, open it on serverless compute and click **Run all**; a failed check raises an error.

### Silver rules

| Case | Date | Volume | Result |
| --- | --- | ---: | --- |
| Weekend and fractional volume | Sat 2025-01-04 | 1200.5 | `weekend_session` only |
| Weekday and fractional volume | Mon 2025-01-06 | 1200.5 | `fractional_volume` |
| Zero volume | Tue 2025-01-07 | 0 | Accepted |
| Whole-valued volume | Wed 2025-01-08 | 1200 | Accepted |
| Conflict, zero-volume version | Thu 2025-01-09 | 0 | `conflicting_bar_key` |
| Conflict, other version | Thu 2025-01-09 | 900 | `conflicting_bar_key` |
| Fractional version of a key | Fri 2025-01-10 | 10.5 | `fractional_volume` |
| Good version of that key | Fri 2025-01-10 | 10 | Accepted |
| Weekend and negative volume | Sat 2025-01-11 | -1 | `invalid_ohlcv` (baseline checks run first) |

Each row was sent twice, and the exact duplicates collapsed to one.

![Silver rule results](docs/images/Inline_checks_Silver_table_result.png)

### Zero volume in Gold

The accepted zero-volume bar adds one session and zero volume to the monthly rollup. The warning count is 1, not 2, because the other zero-volume bar was rejected as a conflict first.

![Zero-volume check](docs/images/Inline_checks_Zero-Volume.png)

### Crossovers

| Series | Closing prices | Result |
| --- | --- | --- |
| `GOLDEN` | 200 at 100, one at 110, five at 111 | One `golden_cross` at session 201 |
| `DEATH` | 200 at 100, one at 90, five at 89 | One `death_cross` at session 201 |
| `WARMUP` | 199 at 100, one at 110 | No event: session 200 has no previous SMA 200 |
| `EQUAL` | 250 at 100 | No event: equal averages do not signal |

At session 201, both previous averages are 100. `GOLDEN` moves to 100.2 against 100.05, and `DEATH` moves to 99.8 against 99.95. The sessions that follow stay on the same side and emit nothing.

![Crossover check results](docs/images/Inline_checks_Crossover_Table.png)
