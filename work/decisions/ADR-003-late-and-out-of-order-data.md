# ADR-003: Count every event on the day it happened, keep a day open for 48 hours, and use no streaming watermark

- **Status:** Accepted
- **Date:** 19-12-2026
- **Decision owner:** Bright Hanyabui

## Context

Events arrive late and files arrive out of order (data_findings F-05):

- Median lateness 13.8 s, p95 25.9 s. That is ordinary batching.
- 3.4% arrive 2–24 minutes late. 0.41% arrive 2–30 hours late. The maximum seen is 30.0 hours.
- 39 events in a 20-minute run belong to the previous day, 1 of them a purchase.
- A re-upload brings hours-old files back. During an outage, files can land in any order.

Nana's day must match Finance. Her live scoreboard must update roughly every minute.

Most streaming tutorials handle lateness with a **watermark**: Spark waits *N* minutes for
late events, then closes the window and **drops** anything later. That is the right tool when
memory is the constraint and dropping is acceptable. Here neither is true: our counts live in
PostgreSQL, not Spark's memory, and dropping a purchase breaks the match with Finance.

## Decision

1. **Every event counts on the day it happened**, by its own `event_time` in Ghana time
   (UTC+0 all year), never by when it arrived. This holds for both the raw table and the scoreboard.
2. **A day stays open for 48 hours of lateness.** An event whose file lands within 48 h of the
   event goes straight onto its day's scoreboard row, however old the day. An event later than
   that is still stored in `kk.events`, with `late_after_close = true`. It is kept **off** the
   scoreboard and listed in `kk.late_after_close` for Finance, because Finance may already have
   signed that day off. The threshold is `kk_parse.LATE_CLOSE_SECONDS`.
3. **No Spark watermark and no Spark state.** The Spark query is stateless (parse, clean,
   hand over). Ordering doesn't matter: the scoreboard is a sum of new events, and sums don't
   care about order.
4. **Events dated in the future** (more than 5 minutes after their file landed) are quarantined
   as `event_time_in_future`. A clock that wrong can't be trusted for a day.

### Why 48 hours

- The worst lateness observed is 30.0 h. 48 h covers it with 18 h of margin, and it covers a
  weekend file arriving on Monday morning only if Finance reconciles on Mondays (see below).
- Finance needs a day to be final at some point. "Two days later" is a normal close for daily
  sales reporting. Shorter, and the 2–30 h late events (0.41%) would be pushed off the
  scoreboard every day. Longer, and Finance waits longer for a final figure.
- **Cost if wrong:** If real lateness exceeds 48 h, those events are not lost. They wait in
  `kk.late_after_close` with their value, ready for a Finance adjustment. If Finance closes
  sooner than 48 h, the scoreboard can change a closed day; lowering the constant fixes it.

## Alternatives considered

### Alternative A: Spark windowed aggregation with a watermark (e.g. 10 minutes)

- **How it would work:** `withWatermark("event_time", "10 minutes")`, then
  `groupBy(window, category, event_type).count()` written in `update` mode.
- **Why it is attractive:** It is the textbook pattern. Spark's state stays bounded.
- **Why rejected:** A 10-minute watermark drops every event over 10 minutes late. That is
  about 2–3% of this feed, purchases included, so the day would never match Finance. A 30-hour
  watermark keeps 30 hours of state in a 4 GB container for no benefit. Either way the count is
  of rows that *arrived*, so a re-upload doubles it (ADR-002). And the state is lost with the
  checkpoint (Drill 2).

### Alternative B: Count by arrival time

- **How it would work:** The day is the day the file landed.
- **Why it is attractive:** Simple, and a day closes the moment it ends.
- **Why rejected:** 39 events (1 purchase) would land in the wrong day in a 20-minute sample.
  Finance books by when the sale happened.

### Alternative C: Never close a day

- **How it would work:** Late events always update their day.
- **Why it is attractive:** Nothing is ever kept off the scoreboard.
- **Why rejected:** Finance can never call a day final, and a day it has already reconciled
  could change under it. Every event is still in `kk.events`, so the difference is only *which
  table* shows a very late event, not whether it exists.

## Consequences

- **What this buys:** Day totals that match the feed exactly, whatever order files arrive in.
  Proven by the late, shuffled files in `evidence/reconcile_run2.md` and the copy-before-original
  test in `evidence/reconcile_run2_final.md` (the first attempt, `evidence/reconcile_run1.md`,
  failed by 2 cells and led to the earliest-written rule). Spark holds no
  state, so there is no state to lose, tune or migrate.
- **What this costs:** The scoreboard for yesterday can still move today, up to 48 h, as late
  events arrive. The analyst must know that "yesterday" is provisional until it closes. The
  `kk.scoreboard_today` view only shows today.
- **What it costs the client if I am wrong:** Too short a window pushes real late sales into
  an adjustment list instead of the day. Too long a window delays Finance's final figure.
  Neither loses or doubles a sale.
- **What would make me revisit this:** Production lateness beyond 48 h, or Finance closing days
  on a different schedule (one constant to change).

## What this survives

- Files out of order, a re-upload of hours-old files, and events up to 48 h late: all on the right day.
- A restart, a crash or a new checkpoint: no Spark state exists to lose.
- Tripled volume: no state grows with volume. Only `kk.events` grows, and it is indexed by day.
