# Evidence

Replace every `TODO` with your own output or a screenshot link (for example `docs/images/job-run.png`).

## Run settings

| Setting | Value |
| --- | --- |
| catalog / schema / prefix | `workspace` / `default` / `spark_hw1` |
| symbols | `AAPL,MSFT,NVDA` |
| start / end (exclusive) | `2024-01-01` / `2026-12-29` |
| inject_bad_bar / run_storage_lab | `no` / `no` |
| Bronze batch_id | TODO |
| batch_id Silver processed | TODO (must match) |

## Job run

TODO: screenshot of the three green tasks, and Silver's `WARNING zero_volume` line.

## Published tables (`05_evidence.py`)

- Bronze snapshots for the batch: TODO
- Accepted bars per ticker: TODO
- Sample dates and volumes: TODO
- Quarantine counts by reason, or no rejects: TODO
- Zero-volume warning count: TODO
- Gold vs Silver for one ticker and month: TODO
- Crossover events with previous and current SMAs: TODO

## Replay

Reran Silver with the saved `batch_id`, then Gold, without running Bronze.

| Table | Rows before | Rows after | Hash before | Hash after |
| --- | ---: | ---: | --- | --- |
| silver | TODO | TODO | TODO | TODO |
| quarantine (this batch) | TODO | TODO | TODO | TODO |
| gold_monthly | TODO | TODO | TODO | TODO |
| gold_crossovers | TODO | TODO | TODO | TODO |

Duplicate Silver keys after replay: TODO

## Inline checks (`04_inline_checks.py`)

Made-up rows run through the same functions as the pipeline. No tables are read or written.

- Silver rules table: TODO
- Zero-volume bar in the monthly rollup: TODO
- Crossovers, warm-up, equality, and same-side sessions: TODO
