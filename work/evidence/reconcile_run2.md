# Reconciliation run 2 complete: normal feed + drill-1 rehearsal + re-upload of 200 files + 30 files landed ~23 min late in shuffled order

Landing folder: `landing` - 630 files, 50,666 lines. Files re-read by `tools/profile_feed.py`; database read by `tools/reconcile.py`.

| Check | From the files | In PostgreSQL | Match |
|---|---:|---:|:---:|
| unique events | 33,500 | 33,500 | yes |
| events: view | 28,221 | 28,221 | yes |
| events: add_to_cart | 4,328 | 4,328 | yes |
| events: purchase | 951 | 951 | yes |
| kk.scoreboard cells that differ from the files | 0 | 0 | yes |
| kk.scoreboard total | 33,500 | 33,500 | yes |
| kk.scoreboard cells that differ from kk.events | 0 | 0 | yes |
| purchase revenue cells that differ (GHS) | 0 | 0 | yes |
| quarantined lines (sightings) | 258 | 258 | yes |
| files applied | 630 | 630 | yes |
| data lines applied | 50,048 | 50,048 | yes |

**Result: PASS - nothing lost, nothing counted twice**
