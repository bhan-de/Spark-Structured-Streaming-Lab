# Out-of-order test: a re-sent copy lands before the original

Run 2, 2026-12-19, Spark container 2 CPU / 4 GB.

Event `` appears twice in cohort `cohort_1_order`: the original in ``
(written first) and a re-sent copy, with different content, in ``. I landed the
**copy first**, waited for it to commit, then landed the original.

| Moment | Stored row for  | Scoreboard |
|---|---|---|
| After the copy landed | view / Groceries / from  | counted under Groceries |
| After the original landed | view / Phones and Accessories / from , flagged `replaced_later_copy` | moved: Groceries -1, Phones and Accessories +1 |

`kk.file_log`:  inserted 61, **replaced 1**. The reconciliation afterwards
(`reconcile_run2_final.md`) passes on every cell, so the final numbers do not depend on
the order files arrive in.
