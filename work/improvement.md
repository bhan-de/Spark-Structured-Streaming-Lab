# Improvement beyond the brief: "Cart watch", which says in words when a category's carts stop turning into sales

## The problem it solves

Nana's own example: in last month's phone-accessories flash sale, shoppers kept adding to cart
and not checking out, "a clear signal the discount wasn't enough, and nobody saw it in time to
act". The live scoreboard she asked for shows **counts**. Counts alone hide that signal: during a
sale, cart adds and purchases *both* rise, so the scoreboard looks busy and healthy. The problem
is the **rate** at which carts turn into purchases, and nobody reads a ratio off two moving
counters in the middle of a promotion.

## What I built

Two views in PostgreSQL (`jobs/sql/003_cart_watch.sql`, created automatically when the job
starts), queryable from the analyst's database like the scoreboard:

- **`kk.cart_watch`:** one row per category. Cart adds and purchases in the **last 15 minutes**,
  the cart-to-purchase conversion for those 15 minutes, the conversion **earlier today**, and a
  verdict in plain words:
  - `normal`
  - `CARTS NOT CONVERTING: under half of earlier today`, when the last 15 minutes convert at less
    than half today's earlier rate
  - `too few carts in 15 min to judge` (under 20 cart adds), or `no baseline yet today`. These
    stop the verdict crying wolf at 7 a.m.
- **`kk.funnel_by_minute`:** views, cart adds and purchases per category per minute, today. It is
  the series to chart during a promotion.

Both are built on `kk.events`, so they inherit its guarantees. A re-uploaded afternoon or a
re-sent event cannot move them, and a late event counts in the minute it happened.

### Shown on a real run

See `evidence/cart_watch_demo.md`. It contains the view's output during a live run of the feed
(verdict `normal` in every category, as the simulator's shoppers convert steadily). It also has
a test of the warning: inside a transaction that was rolled back afterwards, most Phones and
Accessories purchases from the last 15 minutes were removed, the way a broken checkout or a
discount that stopped applying would look. Only that category turned to "CARTS NOT CONVERTING"
(conversion 4.6% against 21.8% earlier), and the query took 10 ms.

## What it is worth to Nana

- It turns "watch two counters and do mental arithmetic" into one sentence per category. Her
  analyst sees `CARTS NOT CONVERTING` for Phones and Accessories **within 15 minutes**, while the
  sale is still running and the discount can still be changed. Last month, the same thing was
  found the next morning.
- During the fashion sale that decides the trial, that is the difference between reporting a
  problem and fixing one. It is the most direct use of "live" that Nana has described.
- It costs her nothing extra to run: no new tool and no new process. It is a query on the data
  that is already there.

## What it cost

- About 40 lines of SQL, plus testing.
- The view scans today's events by time. On today's volume (about 140,000 events a day at
  Kloud Kart's stated order count) that is a fraction of a second; the measured query time is in
  the demo file. At much higher volume, the same numbers can come from a small per-minute table
  maintained in the batch transaction, like the scoreboard.
- The thresholds (15 minutes, "under half", 20 carts) are my starting guesses. Nana's analyst
  should tune them after the first promotion. They are one line each.
