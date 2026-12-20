# Data findings: Kloud Kart live shopper feed (Nana Adjei)

## Summary

I ran the web team's simulator as shipped for its normal 20 minutes under cohort `cohort_1`. It
wrote 400 files and 32,048 lines. I accounted for every line with an independent profiler,
`tools/profile_feed.py` (plain Python, no Spark), and with the pipeline itself. Both arrive at
the same **31,158 unique shopper events**: 26,220 views, 4,058 cart adds and **880 purchases**
(`evidence/profile_normal.md`, `evidence/reconcile_run1_normal.md`).

The feed is quietly wrong in 17 ways. Five of them would move the purchase number Nana compares
with Finance by more than 1% if uncaught:

- **Purchases spelt four ways.** Only 461 of 880 purchases say exactly `purchase`. A
  straightforward count would show **48% fewer purchases than happened**.
- **Prices in pesewas.** 1.2% of rows give the price in pesewas (`GHp`), one hundredth of a
  cedi. Read as cedis, 12 purchases would add **GHS 3.23 million**, which is 2.7 times the real
  20-minute revenue of GHS 1.90 million.
- **Duplicates.** 331 rows repeat an event already seen. 230 are identical copies; 101 reuse an
  old event's id with different content. 12 of them are purchases, a 1.4% overcount.
- **The wrong category.** 152 events spell their category differently, and **108 of them (71%)
  name the wrong category altogether**. The per-category scoreboard would misplace those sales.
- **Late arrivals.** 3.4% of events arrive more than 2 minutes after they happened, 0.4% more
  than an hour, and the latest 30 hours. 39 events, including 1 purchase, belong to the previous
  day.

Each of these is now handled by a rule in the pipeline, tested on real runs, and visible in
the data (`dq_flags`, `kk.quarantine`). 168 lines (0.5%) cannot be trusted as events at all;
they are **kept** in quarantine, not dropped.

## Reconciliation

Normal feed, cohort `cohort_1`, 400 files, 20 minutes (`evidence/profile_normal.json`). The
pipeline's numbers are from the same feed landing live (`evidence/reconcile_run1_normal.md`).

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Physical lines in 400 files | 32,048 | | Everything the feed wrote |
| Header lines | 391 | −391 | 9 files have no header (F-07) |
| Blank lines | 0 | 0 | |
| **Data lines** | **31,657** | | Matches the generator's own "31,657 row(s) written" |
| Quarantined: event time unreadable | 89 | −89 | F-10 |
| Quarantined: row cut short | 79 | −79 | F-09 |
| **Accepted rows** | **31,489** | | |
| Exact duplicate (same id, same content) | 230 | −230 | F-02 (all inside the same file) |
| Old id re-sent with different content | 101 | −101 | F-02 (all from earlier files) |
| **Unique events** (= `kk.events`) | **31,158** | | |
| of which views | 26,220 | | |
| of which cart adds | 4,058 | | |
| of which purchases | 880 | | 879 on 19 Dec, 1 on 18 Dec (F-05) |
| On the scoreboard | 31,158 | 0 | No event was after its day's close (ADR-003) |

Check: 31,657 = 168 + 31,489, and 31,489 = 331 + 31,158. Every line is in exactly one row of this table.

## Findings, ranked by risk

### F-01: Event types spelt eleven ways. Severity: Critical

- **What it is:** The same three actions arrive under different spellings. Views come as
  `view`, `View`, `PAGE_VIEW` and `product_view`. Cart adds come as `add_to_cart`, `cart_add` and
  `AddToCart`. Purchases come as `purchase`, `Purchase`, `PURCHASE` and `checkout`.
- **How I detected it:** I counted the distinct values of `event_type`
  (`variants.event_type` in the profile).
- **Scale:** Only 461 of 880 purchases (52%), 2,396 of 4,058 cart adds (59%) and 12,959 of
  26,220 views (49%) use the plain spelling.
- **Effect on Nana's number:** A filter on `event_type = 'purchase'` reports **461 purchases
  instead of 880**, missing 48%. The cart-to-purchase ratio, the signal Nana missed in last
  month's sale, would be wrong too.
- **What I did about it:** I mapped each spelling, trimmed and lower-cased, to one of three
  canonical types (`kk_parse.EVENT_TYPES`). Anything outside the mapping is quarantined, not
  guessed. The original value is kept in `event_type_raw`.
- **Residual risk:** A new spelling tomorrow goes to quarantine as `unknown_event_type`, where it
  shows up in the counts. It does not silently vanish.

### F-02: Duplicates, including old ids re-sent with new content. Severity: Critical

- **What it is:** There are two kinds. (a) 230 rows are exact copies of a row in the same file.
  (b) 101 rows carry the `event_id` of an event from an **earlier** file, but different content:
  each one is a copy of a neighbouring row with an old id pasted on.
- **How I detected it:** I tracked every `event_id` across files in arrival order and compared
  each repeat's full content with the first copy (`dup_exact`, `dup_id_reused_other_payload`).
- **Scale:** 331 rows (1.05%). By type: 269 views, 50 cart adds and **12 purchases** (1.4% of purchases).
- **Effect on Nana's number:** Without deduplication, purchases read 892 instead of 880, and
  the scoreboard overcounts by the same amount. This is the double-counting Nana fears most. A
  key built from the row's *content* would keep the 101 re-sent rows as "different", so it would
  overcount too.
- **What I did about it:** `event_id` is the business key, enforced by PostgreSQL's primary key.
  The first copy to arrive wins, and later copies are refused. The scoreboard moves only by rows
  that were new (ADR-002).
- **Residual risk:** If the storefront ever reused an id for a genuinely new event, we would
  drop that event. Nothing in this feed suggests it does: every repeat is either identical to,
  or a copy of, another row.

### F-03: Variant category spellings usually name the wrong category. Severity: High

- **What it is:** 152 events carry a category such as `fashion`, `Groceries ` (trailing space),
  `phones & accessories` or `PHONES AND ACCESSORIES`. These are not harmless misspellings. For
  108 of them (71%), the product's real category is a different one: a Fashion product labelled
  `phones & accessories`, for example.
- **How I detected it:** Every product id in the feed always carries the same category when
  that category is spelt exactly. Comparing the variant-spelt rows with that showed the mismatch
  (`category_variant_wrong_category`).
- **Scale:** 152 events (0.5%), 108 in the wrong category.
- **Effect on Nana's number:** Fixing only the spelling would put 108 events, sales included,
  under the wrong category on the scoreboard. A promotion's category would look better or worse
  than it is.
- **What I did about it:** An exactly-spelt category is trusted. A variant-spelt one is replaced
  by the product's category, which the pipeline learns from exactly-spelt rows
  (`kk.product_category`). Rows changed this way are flagged `category_corrected_from_product`.
  When the product is unknown, the normalised spelling is used.
- **Residual risk:** A product's first-ever event, if variant-spelt, falls back to the spelling.
  With 26 products seen hundreds of times each, the pipeline learns them within its first batch.

### F-04: Some prices are in pesewas, not cedis. Severity: High (revenue)

- **What it is:** 363 rows say `currency = GHp` with a whole-number price (for example `48900`
  for GHS 489.00).
- **How I detected it:** I listed the distinct currency values. Then I checked every product's
  price: after dividing `GHp` prices by 100, every one of the 26 products has exactly **one**
  price across the whole feed (`products_with_more_than_one_price = 0`).
- **Scale:** 363 rows (1.2%), 12 of them purchases.
- **Effect on Nana's number:** Read as cedis, those 12 purchases add **GHS 3,229,029** to a true
  20-minute revenue of **GHS 1,895,954**: revenue would read 2.7 times too high.
- **What I did about it:** `GHp` prices are divided by 100 and flagged
  `price_converted_from_pesewas`. The original is kept in `price_raw` and `currency_raw`.
- **Residual risk:** None found. The conversion is exact for every product.

### F-05: Late events, up to 30 hours late. Severity: High (day totals)

- **What it is:** Most events reach the folder within 25 seconds of happening. 3.4% (1,075)
  arrive 2–24 minutes late. 0.41% (128) arrive 2–30 hours late.
- **How I detected it:** Lateness = the file's landing time minus the event's own time. The
  median is 13.8 s, p95 25.9 s, p99 1,200 s and the maximum 108,001 s (30.0 h).
- **Scale:** 39 events (31 views, 7 cart adds, 1 purchase) belong to **the previous day**.
- **Effect on Nana's number:** A day built from *arrival* time would put those events in the
  wrong day. A streaming job with a short "watermark" would drop them outright. Either way the
  day's purchases would not match Finance.
- **What I did about it:** Every event counts on the day it *happened*. A day stays open for 48
  hours, comfortably more than the 30 hours observed (ADR-003). Events later than that are still
  stored, but kept off a day Finance may already have closed, and listed in
  `kk.late_after_close`. None arrived that late in this feed.
- **Residual risk:** An event more than 48 hours late changes nothing on the scoreboard and
  waits in `kk.late_after_close` for Finance.

### F-06: Four timestamp formats in one column. Severity: High

- **What it is:** 80% of event times read `2026-12-19 10:15:07`, 13% read
  `2026-12-19T10:15:07+00:00`, 5.5% are epoch milliseconds (`1797674107000`) and 1.6% read
  `19/12/2026 10:15`, which is day-first and without seconds.
- **How I detected it:** I tried each format in turn and counted which one parsed each row
  (`variants.time_format`).
- **Scale:** 6,256 of 31,158 events (20%) are not in the main format.
- **Effect on Nana's number:** A reader expecting one format loses 20% of events, or crashes.
  Reading `19/12/2026` month-first would send events to the wrong month or fail.
- **What I did about it:** I try all four formats, day-first for the slash format (Kloud Kart's
  own reporting export uses it), and treat every time as Ghana time. Ghana uses UTC all year, so
  there is no daylight-saving ambiguity. The slash format's missing seconds don't matter for a
  day or a minute.
- **Residual risk:** A fifth format goes to quarantine as `bad_event_time`, where it is counted.

### F-07: Some files have no header line. Severity: Medium

- **What it is:** 9 of 400 files start directly with data.
- **How I detected it:** I checked whether each file's first line starts with `event_id,`.
- **Effect on Nana's number:** A reader told "the first line is a header" silently treats each
  of those files' first event as the header and loses it. That is 9 events here, about one in
  every 44 files, with no error.
- **What I did about it:** The pipeline reads raw lines and recognises a header by its content,
  not its position.

### F-08: A thirteenth column appears without warning. Severity: Medium

- **What it is:** 6 files carry an extra `ab_variant` column (A, B or blank), 475 rows in all.
- **How I detected it:** I compared each file's header width (12 or 13).
- **Effect on Nana's number:** A strict 12-column reader rejects or misreads those rows, losing
  1.5% of events.
- **What I did about it:** The schema has an optional 13th column, stored in `kk.events.ab_variant`.

### F-09: Rows cut short. Severity: Medium

- **What it is:** 79 rows stop after 4 to 11 of their 12 fields.
- **How I detected it:** I counted fields per row (`truncated_row`). In a whole row, the last
  three fields (currency, device, city) are never blank.
- **Scale:** 79 rows. 32 were cut before the event type, so their type is unknown. The rest
  are 46 views and 1 cart add. No purchase was cut short.
- **Effect on Nana's number:** At most 79 events missing from the scoreboard, a 0.25% undercount
  in the worst case.
- **What I did about it:** I quarantine them whole, with reason `truncated_row`, in `kk.quarantine`.

### F-10: Unreadable event times. Severity: Medium

- **What it is:** 89 rows have `0000-00-00 00:00:00` (30), `2026-13-45 99:99:99` (21), a blank (19) or `not_a_date` (19).
- **Effect on Nana's number:** These events can't be placed in a day. **2 of them are
  purchases** (`purchase` and `checkout`). Guessing a day from the arrival time would usually be
  right but could be wrong near midnight, and Finance needs the number to be exact, not guessed.
- **What I did about it:** I quarantine them (`bad_event_time`). They are listed for Finance by
  `select * from kk.quarantine where reason = 'bad_event_time'`.
- **Residual risk:** 2 purchases in 880 (0.23%) that Finance may count and we don't. The memo
  says so.

### F-11: Unreadable prices, some that look like money but aren't. Severity: Medium

- **What it is:** 198 rows have no usable price: blank (41), `null` (35), `N/A` (33), and two
  values that look like money, `GHS 240.00` (49) and `1,240.00` (40).
- **How I detected it:** I checked each of the 89 money-looking values against that product's
  known price. **None of them matches.** They are not misformatted prices; they are wrong.
- **Scale:** 198 rows, 7 of them purchases.
- **Effect on Nana's number:** "Cleaning" `GHS 240.00` into 240 would put invented revenue on
  the books. Dropping those rows would lose real purchases from the count.
- **What I did about it:** I keep the event, so it is counted. The price is stored as empty and
  flagged `price_unparseable`, and these purchases count in "purchases" but not in "revenue".
- **Residual risk:** Revenue is understated by those 7 purchases' value. Finance's total will be
  slightly higher than ours, and the memo says by how many purchases.

### F-12: Zero or negative quantities. Severity: Low

- **What it is:** 172 rows have quantity 0, −1 or −2. 144 of them are views, where quantity has
  no meaning. 28 are cart adds or purchases, 6 of them purchases.
- **What I did about it:** The event is kept and counted, the quantity stored as empty, and the
  row flagged `quantity_invalid`. Those purchases are left out of units and revenue.

### F-13: Missing or unknown product ids. Severity: Low

- **What it is:** 123 events have a blank product id. 94 carry ids like `5xxxx` that each
  appear exactly once, against 26 real products (9001–9026) that appear hundreds of times.
- **Effect:** Category counts are unaffected (the category is still on the row). Product-level
  reports would show 94 phantom products.
- **What I did about it:** Kept, flagged `product_id_missing` when blank. Unknown ids are left
  as given, and their category is not corrected from them.

### F-14: Some files are written in place, not renamed into place. Severity: Medium (found in the simulator's code)

- **What it is:** The simulator normally writes a hidden temporary file and renames it, so a
  file appears all at once. In about 2% of batches it copies the file into place instead, so for
  a moment the file exists half-written.
- **How I detected it:** Reading the simulator (`event_generator.py`, `write_batch`). A finished
  file looks exactly the same either way, so this can't be seen in the data afterwards. It can
  only be caught by checking that every line in every file reached the database.
- **Effect on Nana's number:** If Spark lists the folder at that instant, it reads part of the
  file and never looks at it again. The missing rows would simply never be counted.
- **What I did about it:** The reconciliation compares *data lines in the files* with *data
  lines applied* (`kk.file_log`); see `evidence/reconcile_*.md`. In every real run so far they
  match, at the normal rate and in the load test. If they ever differ, the "sweep" in
  `runbook.md` re-reads every file and adds only the missing rows. That is safe because writes
  are duplicate-safe.
- **Residual risk:** Rows read half-written are missing until someone runs the sweep. The
  freshness alert does **not** catch this case (the file *was* applied, just partly), so the
  reconciliation is part of the daily routine in the runbook.

### F-15: Blank session ids. Severity: Low

126 events (0.4%) have no session. They are counted normally and flagged `session_id_missing`.
They matter only for per-session funnels.

### F-16: ", Greater Accra" glued onto any city. Severity: Low

69 events read, for example, `Kumasi, Greater Accra` or `Lagos, Greater Accra`. Kumasi is in
Ashanti, so the suffix is noise, not a region. The CSV quoting is correct, so nothing breaks;
the value is stored as given. Strip the suffix before any city report.

### F-17: Windows line endings, which also break the configuration file. Severity: Low (operational)

Every feed file ends its lines with CR LF, which the pipeline reads correctly. More usefully,
`.env.example` also has CR LF endings. A `.env` copied from it on Linux or macOS makes Docker
Compose report the password as **missing**, even when it is filled in. I hit this on the first
start. The runbook and README say to strip the endings.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| 42% of events have no `customer_id` | Missing data | Guests browse and buy without logging in. Their sessions are complete, and they are counted. |
| `checkout` as an event type | Could mean "started checkout" | In all 128 sessions that have `checkout`, there is never also a `purchase`. 120 of them come straight after a cart add, the same place `purchase` sits in the funnel. It is a purchase under another name. |
| Prices of `48900 GHp` | Looks 100× too high | Pesewas: divided by 100, it is exactly that product's price (F-04). |
| Sequence numbers start at `000002` | Looks like a missing first file | The simulator adds 1 before naming its first file, and there is no gap anywhere after (`seq_gaps = []`). |
| Event times up to 25 s before the file lands | Looks late | Files are written every ~3 s from events collected over the previous seconds. That is normal batching, not lateness. |
| `Lagos` (Nigeria) in a Ghana shop's feed | Wrong country | 10% of events, steady throughout, priced in cedis. It reads as cross-border shoppers, so they are kept (see below). |
| `19/12/2026 10:15` | Could be read month-first | Kloud Kart's reporting export uses this day-first format, and a month-first reading would make most values impossible (month 19). |
| Views with quantity 0 or −1 | Invalid | Quantity means nothing for a view. They are counted as views; only the quantity is blanked. |
| File names in local time, event times in UTC | Two clocks | In Ghana (UTC all year) they are the same. The pipeline uses neither for latency; it uses the file's landing time. |

## Could not verify

- **Finance's own numbers.** I had no Finance extract, so "matches Finance exactly" is proven
  against the feed itself, not against Finance's ledger. The first live day should be compared
  line by line.
- **The 2 quarantined purchases with unreadable times**, and the 32 cut-short rows of unknown
  type: whether Finance counts them.
- **Which copy of a re-sent id is the true one.** I keep the first to arrive. The later copies
  are copies of neighbouring rows, so this is very likely right, but the storefront team should confirm.
- **Lagos.** Whether cross-border orders are real sales in Finance's books.
- **Real volume against the simulator's.** The simulator produces about 44 purchases a minute,
  about 63,000 a day. Kloud Kart reports about 4,000 orders a day. Either the simulator is
  time-compressed or an "order" is not a "purchase event". The load test (ADR-004) covers both readings.
- **Half-written files in production** (F-14): seen only in the simulator's code. Whether the
  real storefront does the same is a question for the web team.
