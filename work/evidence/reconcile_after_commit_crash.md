# Reconciliation crash AFTER the database commit, before Spark's own commit: replay skipped by the batch sentinel

Landing folder: `landing` - 633 files, 50,867 lines. Files re-read by `tools/profile_feed.py`; database read by `tools/reconcile.py`.

| Check | From the files | In PostgreSQL | Match |
|---|---:|---:|:---:|
| unique events | 33,693 | 33,693 | yes |
| events: view | 28,389 | 28,389 | yes |
| events: add_to_cart | 4,345 | 4,345 | yes |
| events: purchase | 959 | 959 | yes |
| kk.scoreboard cells that differ from the files | 0 | 0 | yes |
| kk.scoreboard total | 33,693 | 33,693 | yes |
| kk.scoreboard cells that differ from kk.events | 0 | 0 | yes |
| purchase revenue cells that differ (GHS) | 0 | 0 | yes |
| quarantined lines (sightings) | 260 | 260 | yes |
| files applied | 633 | 633 | yes |
| data lines applied | 50,246 | 50,246 | yes |

**Result: PASS - nothing lost, nothing counted twice**
