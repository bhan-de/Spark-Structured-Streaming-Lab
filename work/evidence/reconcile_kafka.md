# Reconciliation stretch: queue source (3-partition topic), after a crash mid-batch and restart

Landing folder: `/tmp/kafka_run/dump` - 200 files, 15,639 lines. Files re-read by `tools/profile_feed.py`; database read by `tools/reconcile.py`.

| Check | From the files | In PostgreSQL | Match |
|---|---:|---:|:---:|
| unique events | 15,369 | 15,369 | yes |
| events: view | 12,948 | 12,948 | yes |
| events: add_to_cart | 1,979 | 1,979 | yes |
| events: purchase | 442 | 442 | yes |
| kk.scoreboard cells that differ from the files | 0 | 0 | yes |
| kk.scoreboard total | 15,369 | 15,369 | yes |
| kk.scoreboard cells that differ from kk.events | 0 | 0 | yes |
| purchase revenue cells that differ (GHS) | 0 | 0 | yes |
| distinct quarantined lines | 88 | 88 | yes |
| files applied | 200 | 200 | yes |
| data lines applied | 15,639 | 15,639 | yes |

**Result: PASS - nothing lost, nothing counted twice**
