# Results

Measured on 2026-12-22 and 23 on one Windows 11 laptop that ran everything: NATS,
the catalog, storage, the writer and the load. Use the numbers to compare
settings. They do not say what tidemark could do elsewhere.

Messages were about 220 bytes. "Caught up" means less than 3 s behind the stream.
Unless noted, `verify` compared every message at the end and found nothing
missing, extra, duplicate or different.

## Recovery after an outage

4,000 messages/s, writer killed and restarted 60 s later, load running throughout.

| | Caught up after | Runs |
|---|---|---|
| Bytes only, 10,000 rows per batch | 45 to 50 s, and 62 s on another day | 4 |
| Bytes only, 1,000 rows per batch | never | 3 |
| Orders | 91 s | 1 |
| Orders with a policy, and a column added before the outage | 80, 82 and 94 s | 3 |

- **Small batches lose because of snapshots.** Commit time rose with the number of
  snapshots, from about 240 ms at 50 to about 460 ms at 950. Expiring them brought
  it down to about 135 ms. The runs with 1,000 rows did not finish, so only their
  sequence numbers were checked: none was missing or repeated.
- **Orders leave little room.** While catching up, the writer handled about 6,500 to
  6,900 orders/s, with 4,000 arriving.

## One hour under load

4,000 messages/s for an hour, with `iceberg expire-snapshots` every two minutes and
two outages of 30 s. All 14,400,102 rows were found once. The writer was usually
0.7 to 1.0 s behind.

**One recovery was slow, and we do not know why.** It took 235 s, the other 8 s.
The slowdown began before the outage. The laptop was on battery then and on mains
power for the second outage, but battery was not tested as the cause. Four more
outages on mains power, on a table 20 to 30 minutes old, each took 8 s.

This check covered sequence, subject, message number and both ends of the payload.

## Time of a policy check

10,000 orders with 10 columns, while a writer was running: 126 ms typically,
187 ms at the 95th percentile. The time grows with rows and columns.

## Replay beside a writer

4,000 orders/s arriving. The writer stops after losing five tries in a row.

| Rows per commit | Orders moved | Time | Writer's highest lag, before and during | Most tries lost in a row by the writer |
|---|---|---|---|---|
| 20,000 (default) | 159,382 | 10 s | 1.4 and 1.3 s | 1 |
| 20,000 (default) | 158,462 | 11 s | 1.4 and 1.4 s | 0 |
| one batch, about 4,500 | 155,507 | 45 s | 1.4 and 1.6 s | 0 |
| one batch, about 4,500 | 159,023 | 46 s | 1.4 and 1.5 s | 0 |
| one batch, about 4,500 | 396,086 | 117 s | 1.4 and 1.9 s | 1 |
| 50,000 | 0, gave up | 14 s | 1.3 and 1.6 s | 1 |
| 100,000 | 0, gave up | 19 s | 1.3 and 1.5 s | 0 |

The last two ran before replays waited for the writer. That wait comes after a
commit, and they made none.

## Not measured

Runs longer than an hour, two writers under load, an outage of NATS or the
catalog, other hardware, or a real network.

## Run them again

Build with `go build -o out/ ./cmd/...`. Each tool prints JSON and lists its
options with `-h`.

| Tool | Measures |
|---|---|
| `catchup` | recovery after an outage |
| `soak` | a long run with outages and expiry |
| `gatebench` | the time of a policy check |
| `replaybench` | a replay beside a writer |

The raw output is in [`results/`](results/).
