# Reconciliation run 1: normal feed + re-upload of 200 files + 30 late files landed out of order

Landing folder: `landing` - 630 files, 50,714 lines. Files re-read by `tools/profile_feed.py`; database read by `tools/reconcile.py`.

| Check | From the files | In PostgreSQL | Match |
|---|---:|---:|:---:|
| unique events | 33,526 | 33,526 | yes |
| events: view | 28,250 | 28,249 | **NO** |
| events: add_to_cart | 4,322 | 4,323 | **NO** |
| events: purchase | 954 | 954 | yes |
| scoreboard cells that differ from the files | 0 | 2 | **NO** |
| scoreboard total | 33,526 | 33,526 | yes |
| scoreboard cells that differ from kk.events | 0 | 0 | yes |
| purchase revenue cells that differ (GHS) | 0 | 0 | yes |
| quarantined lines (sightings) | 264 | 264 | yes |
| files applied | 630 | 630 | yes |
| data lines applied | 50,095 | 50,095 | yes |

Scoreboard cells that differ:

- 2026-12-19|Groceries|add_to_cart: files 1016, db 1017
- 2026-12-19|Groceries|view: files 6646, db 6645

**Result: FAIL**
