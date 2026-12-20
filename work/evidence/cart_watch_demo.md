# Cart watch shown on a real run (run 3, 2026-12-19 23:36:58 UTC)

**Setup:** live feed `cohort_1` running since 23:19:40 (one file every ~3 s), streaming job writing
`kk.events`. PostgreSQL 16 in its own container; Spark container pinned to 2 CPU / 4 GB on a 4-vCPU
Xeon 2.3 GHz host with 15 GB RAM. Raw psql output: `cart_watch_demo_raw.txt`.

## 1. The view during normal running

| category | carts, last 15 min | purchases, last 15 min | conversion now | conversion earlier today | verdict |
|---|---|---|---|---|---|
| Appliances | 672 | 151 | 22.5% | 27.5% | normal |
| Fashion | 670 | 150 | 22.4% | 16.1% | normal |
| Groceries | 704 | 139 | 19.7% | 20.5% | normal |
| Phones and Accessories | 878 | 196 | 22.3% | 21.8% | normal |

The query took **10 ms**, so it can be refreshed every minute (or every few seconds) at no real
cost. `kk.funnel_by_minute` gave the per-minute series in 6 ms (the newest minute is still filling).

## 2. Does it warn when carts stop converting?

The simulator's shoppers never stop buying, so a broken checkout had to be staged. Inside one
transaction that was **rolled back** afterwards, about 80% of Phones and Accessories purchases from
the last 15 minutes were deleted (156 rows), which is what a failed payment page or a discount that
stopped applying would look like. Nothing else was touched.

| category | carts, 15 min | purchases, 15 min | conversion now | earlier today | verdict |
|---|---|---|---|---|---|
| Phones and Accessories | 878 | 40 | 4.6% | 21.8% | **CARTS NOT CONVERTING: under half of earlier today** |
| the other three | unchanged | unchanged | | | normal |

Only the affected category was flagged. After `ROLLBACK` the view showed 196 purchases again:
the test changed nothing in the stored data.

## Limits of this demo

- The warning was staged by removing rows, not by a real broken checkout.
- "Earlier today" was short in this run (the feed started at 23:19), so the baseline came from
  only a few minutes. On a real trading day the baseline is the whole morning and afternoon, and
  the two guard rails in the view (fewer than 20 carts in 15 min: "too few to judge"; fewer than
  50 carts earlier: "no baseline yet") stop it raising a warning on thin data, for example just
  after midnight.
