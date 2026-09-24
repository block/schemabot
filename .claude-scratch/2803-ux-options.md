# #2803: ways to show which shards are throttled

Example: `transactions` copies on 256 shards. The throttler holds back three of them on commit latency: `fe-ff`, `40-41` and `80-81`. Only `fe-ff` is among the four slowest shards that the list shows.

The question an operator asks is: **is the slow shard throttled, or just big?** The slowest shards are the ones on screen, so they matter most. A throttled shard hidden in "222 more" is not the one holding the table back.

These are hand-written mockups built from main's 256-shard preview, not rendered from code.

## Main today (for reference)

```
     ~ transactions: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜ 57.21% (throttled)
       • Rows: 110,573,340 / 193,280,000 · ETA: 4m 40s
       • Shards: 256 (226 copying, 30 waiting for cutover)
           ◉ fe-ff: 10.00% · 100,800 / 1,008,000 rows · ETA: 4m 40s
           ◉ ff-: 10.00% · 101,000 / 1,010,000 rows · ETA: 4m 40s
           ◉ fc-fd: 11.00% · 110,440 / 1,004,000 rows · ETA: 4m 38s
           ◉ fd-fe: 11.00% · 110,660 / 1,006,000 rows · ETA: 4m 38s
           ... 222 more copying shards
       • ℹ️ Throttled: commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly
```

## Option 1 (recommended): count in the summary, a one-word mark on shown shards

```
       • Shards: 256 (226 copying, 30 waiting for cutover · 3 throttled)
           ◉ fe-ff: 10.00% · 100,800 / 1,008,000 rows · ETA: 4m 40s · throttled
           ◉ ff-: 10.00% · 101,000 / 1,010,000 rows · ETA: 4m 40s
           ◉ fc-fd: 11.00% · 110,440 / 1,004,000 rows · ETA: 4m 38s
           ◉ fd-fe: 11.00% · 110,660 / 1,006,000 rows · ETA: 4m 38s
           ... 222 more copying shards
       • ℹ️ Throttled: commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly
```

- Adds two words to the summary and one to each throttled shard on screen. The reason is stated once, on the note that is already there.
- It answers the question on the shards that matter: `fe-ff` is throttled, `ff-` is just slow.
- The two hidden shards are counted but not named.

## Option 2: name the shards on the throttle note

```
       • Shards: 256 (226 copying, 30 waiting for cutover)
           ◉ fe-ff: 10.00% · 100,800 / 1,008,000 rows · ETA: 4m 40s
           ...
           ... 222 more copying shards
       • ℹ️ Throttled on 3 shards (40-41, 80-81, fe-ff): commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly
```

- The shard lines are untouched, and every throttled shard is named, hidden ones too.
- The note grows with the shard count, so it lists five shards and then "and N more". The reader also has to match names back to the list above.

## Option 3: a different bullet, with no words

```
       • Shards: 256 (226 copying, 30 waiting for cutover · 3 throttled ⏸)
           ⏸ fe-ff: 10.00% · 100,800 / 1,008,000 rows · ETA: 4m 40s
           ◉ ff-: 10.00% · 101,000 / 1,010,000 rows · ETA: 4m 40s
           ◉ fc-fd: 11.00% · 110,440 / 1,004,000 rows · ETA: 4m 38s
           ◉ fd-fe: 11.00% · 110,660 / 1,006,000 rows · ETA: 4m 38s
           ... 222 more copying shards
```

- This option adds the fewest characters: the summary's ⏸ is the legend.
- A glyph says less than a word, and ⏸ already means a deferred cutover or deploy in the CLI, so it can be mistaken for one.

## Option 4: put throttled shards on screen first

```
       • Shards: 256 (226 copying, 30 waiting for cutover · 3 throttled)
           ◉ 40-41: 41.00% · 412,300 / 1,005,000 rows · throttled
           ◉ 80-81: 52.00% · 523,100 / 1,006,000 rows · throttled
           ◉ fe-ff: 10.00% · 100,800 / 1,008,000 rows · ETA: 4m 40s · throttled
           ◉ ff-: 10.00% · 101,000 / 1,010,000 rows · ETA: 4m 40s
           ... 222 more copying shards
```

- Every throttled shard is named, in the place where the reader already looks.
- It breaks the list's rule of showing the slowest shards first. When many shards are throttled, the slowest ones drop out of view, and those decide the ETA.

## Option 5: count only, details on demand

```
       • Shards: 256 (226 copying, 30 waiting for cutover · 3 throttled)
           ◉ fe-ff: 10.00% · 100,800 / 1,008,000 rows · ETA: 4m 40s
           ...
```

- A new flag, such as `schemabot progress --shard fe-ff`, would show one shard's throttle state and reason. No command shows it today: `logs --shard` lists only state changes.
- This is the least clutter. The question is answered only after a second command, and that command still has to be built.

## PR comment, option 1

**`transactions`**: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜ 57.21% (throttled)

- Rows: 110,573,340 / 193,280,000 · ETA: 4m 40s
- Shards: 256 (52 copying, 4 queued, 200 complete · 3 throttled)
  - ◉ `fe-ff`: 10% · throttled
  - ◉ `ff-`: 10%
  - ◉ `fc-fd`: 11%
  - ◉ `fd-fe`: 11%
  - … 48 more copying shards
- ℹ️ _Throttled: commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly ([docs](https://github.com/block/schemabot/blob/main/docs/throttle.md))_
