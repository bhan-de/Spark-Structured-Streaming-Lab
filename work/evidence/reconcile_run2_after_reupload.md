# Reconciliation run 2 after re-upload of 200 files

Landing folder: `landing` - 600 files, 48,264 lines. Files re-read by `tools/profile_feed.py`; database read by `tools/reconcile.py`.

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
| quarantined lines (sightings) | 248 | 248 | yes |
| files applied | 600 | 600 | yes |
| data lines applied | 47,675 | 47,675 | yes |

**Result: PASS - nothing lost, nothing counted twice**
