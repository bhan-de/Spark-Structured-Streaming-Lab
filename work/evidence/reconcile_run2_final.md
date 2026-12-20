# Reconciliation run 2 final: + a re-sent copy landed BEFORE its original (out-of-order replace test)

Landing folder: `landing` - 632 files, 50,806 lines. Files re-read by `tools/profile_feed.py`; database read by `tools/reconcile.py`.

| Check | From the files | In PostgreSQL | Match |
|---|---:|---:|:---:|
| unique events | 33,633 | 33,633 | yes |
| events: view | 28,338 | 28,338 | yes |
| events: add_to_cart | 4,337 | 4,337 | yes |
| events: purchase | 958 | 958 | yes |
| kk.scoreboard cells that differ from the files | 0 | 0 | yes |
| kk.scoreboard total | 33,633 | 33,633 | yes |
| kk.scoreboard cells that differ from kk.events | 0 | 0 | yes |
| purchase revenue cells that differ (GHS) | 0 | 0 | yes |
| quarantined lines (sightings) | 260 | 260 | yes |
| files applied | 632 | 632 | yes |
| data lines applied | 50,186 | 50,186 | yes |

**Result: PASS - nothing lost, nothing counted twice**
