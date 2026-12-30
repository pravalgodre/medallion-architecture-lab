# Lake flow

```mermaid
flowchart TD
  Y["Yahoo Finance<br/>daily bars: AAPL, MSFT, NVDA"] --> B[("prefix_bronze<br/>raw snapshots")]
  B -->|"batch_id passed as a job task value"| P["Silver: parse batch,<br/>collapse exact duplicates"]
  P --> C0{"Baseline row checks pass?"}
  C0 -->|yes| C1{"1. Weekend bar?"}
  C1 -->|no| C2{"2. Fractional volume?"}
  C2 -->|no| CF{"Conflicting versions of a key?"}
  CF -->|no| C3{"3. Volume = 0?"}

  C0 -->|"no: baseline reason"| Q[("prefix_quarantine<br/>row + reject_reason + batch_id")]
  C1 -->|"yes: weekend_session"| Q
  C2 -->|"yes: fractional_volume"| Q
  CF -->|"yes: conflicting_bar_key"| Q

  C3 -->|"yes: keep the bar"| S[("prefix_silver<br/>accepted daily bars")]
  C3 -->|no| S
  C3 -.->|"count only"| W["zero_volume warning<br/>printed in Silver task output"]

  S --> M["Monthly rollup"] --> GM[("prefix_gold_monthly")]
  S --> A["Daily SMA 50 and SMA 200,<br/>compared with previous session"] --> GC[("prefix_gold_crossovers")]
```

Quarantine feeds neither Gold table.

## Two bars traced through the flow

Both examples are **inline checks** from `04_inline_checks.py`, not live Yahoo rows.

| | Rejected weekend bar | Accepted zero-volume bar |
| --- | --- | --- |
| Input | AAPL, Sat 2025-01-04, volume 1200.5 | AAPL, Tue 2025-01-07, volume 0 |
| Baseline checks | Pass | Pass |
| 1. Weekend | **Stops here:** `weekend_session` | Pass |
| 2. Fractional volume | Not reached, so it gets only one reason | Pass, zero is a whole number |
| Conflict check | Not reached | Pass |
| 3. Zero volume | Not reached | Adds 1 to the `zero_volume` warning count |
| In the pipeline, goes to | Quarantine, with its reason and `batch_id` | Silver |
| Effect on Gold | None | 1 session and 0 volume in the monthly rollup; its close counts toward the averages |
