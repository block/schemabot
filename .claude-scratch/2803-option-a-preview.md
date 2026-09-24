# #2803 option A: one grouped throttle line

Example: `transactions` copies on 256 shards. The throttler holds back three of them on commit latency: `fe-ff`, `40-41` and `80-81`. Only `fe-ff` is among the four slowest shards the list shows, so the other two sit inside "222 more".

Hand-written mockups built from main's 256-shard previews in TEMPLATES.md, not rendered from code.

## CLI

### Main today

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

### #2803 as pushed (mark on each shard line)

```
     ~ transactions: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜ 57.21% (throttled)
       • Rows: 110,573,340 / 193,280,000 · ETA: 4m 40s
       • Shards: 256 (226 copying, 30 waiting for cutover)
           ◉ fe-ff: 10.00% · 100,800 / 1,008,000 rows · ETA: 4m 40s · throttled: commit-latency 112.4ms >= 100ms
           ◉ ff-: 10.00% · 101,000 / 1,010,000 rows · ETA: 4m 40s
           ◉ fc-fd: 11.00% · 110,440 / 1,004,000 rows · ETA: 4m 38s
           ◉ fd-fe: 11.00% · 110,660 / 1,006,000 rows · ETA: 4m 38s
           ... 222 more copying shards                       ✗ 40-41 and 80-81 never named
       • ℹ️ Throttled: commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly
```

### Option A (shards named on the throttle note)

```
     ~ transactions: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜ 57.21% (throttled)
       • Rows: 110,573,340 / 193,280,000 · ETA: 4m 40s
       • Shards: 256 (226 copying, 30 waiting for cutover)
           ◉ fe-ff: 10.00% · 100,800 / 1,008,000 rows · ETA: 4m 40s
           ◉ ff-: 10.00% · 101,000 / 1,010,000 rows · ETA: 4m 40s
           ◉ fc-fd: 11.00% · 110,440 / 1,004,000 rows · ETA: 4m 38s
           ◉ fd-fe: 11.00% · 110,660 / 1,006,000 rows · ETA: 4m 38s
           ... 222 more copying shards
       • ℹ️ Throttled on 3 shards (40-41, 80-81, fe-ff): commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly
```

When shards stop for different reasons, there is one note per reason. Past five shards, the list ends with "and N more":

```
       • ℹ️ Throttled on 9 shards (00-01, 10-11, 20-21, 30-31, 40-41 and 4 more): commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly
       • ℹ️ Throttled on 1 shard (fe-ff): threads-running 412 >= 400 · backing off while the database's active threads exceed its budget
```

## PR comment

### #2803 as pushed

**`transactions`**: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜ 57.21% (throttled)

- Rows: 110,573,340 / 193,280,000 · ETA: 4m 40s
- Shards: 256 (226 copying, 30 waiting for cutover)
  - ◉ `fe-ff`: 10% · throttled: commit-latency 112.4ms >= 100ms
  - ◉ `ff-`: 10%
  - ◉ `fc-fd`: 11%
  - ◉ `fd-fe`: 11%
  - … 222 more copying shards
- ℹ️ _Throttled: commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly ([docs](https://github.com/block/schemabot/blob/main/docs/throttle.md))_

### Option A

**`transactions`**: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜ 57.21% (throttled)

- Rows: 110,573,340 / 193,280,000 · ETA: 4m 40s
- Shards: 256 (226 copying, 30 waiting for cutover)
  - ◉ `fe-ff`: 10%
  - ◉ `ff-`: 10%
  - ◉ `fc-fd`: 11%
  - ◉ `fd-fe`: 11%
  - … 222 more copying shards
- ℹ️ _Throttled on 3 shards (`40-41`, `80-81`, `fe-ff`): commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly ([docs](https://github.com/block/schemabot/blob/main/docs/throttle.md))_

## What changes

- The shard lines stay as they are on main, so the slowest-first list keeps its width and order.
- The throttle note names the throttled shards. Shards hidden in "N more" are named too.
- The response still gains per-shard `throttled` and `throttle_reason`, as in #2803. The CLI and the PR comment group by reason from those fields, through one shared helper (UX-8).
