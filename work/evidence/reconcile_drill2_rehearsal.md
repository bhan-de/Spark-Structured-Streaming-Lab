# Reconciliation run 3: drill-2 rehearsal, scoreboard per device, new checkpoint events_v2

Landing folder: `landing` - 400 files, 32,048 lines. Files re-read by `tools/profile_feed.py`; database read by `tools/reconcile.py`.

| Check | From the files | In PostgreSQL | Match |
|---|---:|---:|:---:|
| unique events | 31,158 | 31,158 | yes |
| events: view | 26,220 | 26,220 | yes |
| events: add_to_cart | 4,058 | 4,058 | yes |
| events: purchase | 880 | 880 | yes |
| kk.scoreboard_v2 cells that differ from the files | 0 | 0 | yes |
| kk.scoreboard_v2 total | 31,158 | 31,158 | yes |
| kk.scoreboard_v2 cells that differ from kk.events | 0 | 0 | yes |
| purchase revenue cells that differ (GHS) | 0 | 0 | yes |
| distinct quarantined lines | 168 | 168 | yes |
| files applied | 400 | 400 | yes |
| data lines applied | 31,657 | 31,657 | yes |

**Result: PASS - nothing lost, nothing counted twice**
