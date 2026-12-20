# Reconciliation run 2: normal feed with drill-1 rehearsal (killed mid-batch at 21:31:33, restarted 21:32:38)

Landing folder: `landing` - 400 files, 32,048 lines. Files re-read by `tools/profile_feed.py`; database read by `tools/reconcile.py`.

| Check | From the files | In PostgreSQL | Match |
|---|---:|---:|:---:|
| unique events | 31,158 | 31,158 | yes |
| events: view | 26,220 | 26,220 | yes |
| events: add_to_cart | 4,058 | 4,058 | yes |
| events: purchase | 880 | 880 | yes |
| kk.scoreboard cells that differ from the files | 0 | 0 | yes |
| kk.scoreboard total | 31,158 | 31,158 | yes |
| kk.scoreboard cells that differ from kk.events | 0 | 0 | yes |
| purchase revenue cells that differ (GHS) | 0 | 0 | yes |
| quarantined lines (sightings) | 168 | 168 | yes |
| files applied | 400 | 400 | yes |
| data lines applied | 31,657 | 31,657 | yes |

**Result: PASS - nothing lost, nothing counted twice**
