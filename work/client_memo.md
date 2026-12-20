# Memo: live shopper numbers trial

**To:** Nana Adjei, Head of Operations · **From:** data engineering · **Date:** 19 December 2026

## What I found

- **The feed spells "purchase" eleven ways.** Counting only the standard spelling would have missed
  48% of purchases. The live numbers now map every spelling to view, cart or purchase.
- **Some prices arrive in pesewas, not cedis.** Twelve purchases written that way would have made a
  day's revenue look 2.7 times bigger than it was. These are converted before anything is counted.
- **Files arrive late, out of order and more than once.** About 1 in 100 rows was a copy. Most rows
  are queryable within a few seconds, but a few events arrived up to 30 hours after they happened.
- **168 rows of 31,657 were unusable** (cut short, or an unreadable time). They are kept aside, not
  dropped silently, and two of them were purchases.

## What I built

| What | What it does for you |
|---|---|
| Live event table | Every shopper event, queryable on average 3 seconds after its file lands (worst seen in normal running: under 9 seconds; target 30). |
| Category scoreboard | Views, cart adds and purchases per category per day, updated every 5 seconds. |
| Duplicate protection | Each event counts once, however many times its file is sent. |
| Staleness alert | Emails the on-call person when numbers are over 30 seconds behind, reminds every 15 minutes, and says when it is fixed. |
| Cart watch | Says in words when a category's carts stop turning into purchases, compared with earlier the same day. |
| Runbook | Step-by-step recovery for the failures we rehearsed. |

**Can the team safely re-upload a whole afternoon? Yes.** Each event carries its own ID and is
recorded once. In a real test, the last half of the day's files (16,018 rows) sent a second time added nothing and moved
no number on the scoreboard. A late file is also safe: it is counted once, on the day it happened.

## What I recommend

- **Start the trial now with what is built.** It runs on one ordinary machine with two processor
  cores and 4 GB of memory, and it kept up at **190 times** today's normal traffic (5,000 events a
  second against about 26) with numbers under 9 seconds old.
- **It is larger than you need.** A much simpler program, also built and tested, kept up at **750
  times** today's traffic on one core and a quarter of a gigabyte. A tripled year with flash sales
  is still far below both limits. If no shared message system is planned for next year, switch to
  the simpler program after the fashion sale; it is cheaper to keep and easier to hire for.
- **Close each day's numbers after 48 hours.** Anything later is kept and flagged for Finance rather
  than changing a closed day.
- **Have someone own the alert.** Until then, the person who looks after this pipeline should get it.

## What I could not stand behind

- **Matching Finance.** I matched every purchase in the files to the scoreboard exactly, but I have
  not seen Finance's own ledger. One day's comparison with Finance is needed before the trial ends.
- **The two unusable purchase rows.** Their times cannot be read, so they are not counted. Finance
  should confirm whether those orders exist.
- **Real traffic.** All tests used simulated traffic on a lab machine. The speeds will differ on
  your hardware; the yes/no answers above (duplicates, late files, recovery) will not.
- **Half-written files.** If the storefront ever writes a file slowly, a reader could see half of it.
  I saw no sign of this, but the test feed cannot produce it, so I cannot rule it out.
