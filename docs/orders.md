# Orders

`run -orders` parses each message into typed columns. It knows one format, a
made-up order, which is fixed in the code. It is here to show what happens to
messages that do not fit.

The example assumes the lab from the [README](../README.md) is running.

```sh
nats stream add ORDERS --subjects 'orders.>' --retention limits --defaults
nats pub --jetstream orders.new '{"order_id":"o-1","customer_id":7,"status":"paid","currency":"EUR","amount":12.5,"quantity":2,"ordered_at":"2026-12-23T10:00:00Z","email":"a@example.com","coupon":null,"gift":false}'
nats pub --jetstream orders.new '{"order_id":"o-2","customer_id":8,"status":"paid","currency":"EUR","amount":3,"quantity":1,"ordered_at":"2026-12-23T10:01:00Z","email":"b@example.com","coupon":null,"gift":false,"channel":"web"}'
./out/tidemark run -stream ORDERS -namespace demo -table orders -orders -drain
```

The first order goes to `orders`. The second has a field the table does not know,
so it goes to `orders_rejected`, with its original bytes, the reason and a batch
ID. Both tables and the position change in one commit. `verify` checks that each
message is in exactly one of them.

## Fields

| Field | Accepted |
|---|---|
| `order_id`, `status`, `currency`, `email` | string |
| `customer_id`, `quantity` | 64-bit integer |
| `amount` | number with up to 10 digits before the point and 2 after, or null or absent |
| `ordered_at` | RFC 3339 time, no finer than a microsecond |
| `coupon` | string, or null or absent |
| `gift` | `true` or `false` |

A message is rejected if the columns cannot hold it exactly: an unknown or
repeated field, `2.0` for an integer, broken UTF-8.

Rejected messages do not stop the writer. It logs one line for each batch that has
some.

## When a new field appears

Add a column with the same name, using any Iceberg tool. With pyiceberg:

```python
# uv run --python 3.13 --with "pyiceberg[pyarrow]" python
from pyiceberg.catalog import load_catalog
from pyiceberg.types import StringType

catalog = load_catalog("lab", uri="http://127.0.0.1:38181/catalog", warehouse="tidemark")
with catalog.load_table("demo.orders").update_schema() as update:
    update.add_column("channel", StringType())
```

A running writer fills the column from its next batch on. The column must be
optional, come last, and be a `string`, `long` or `boolean`.

If an original column is renamed, moved, dropped or given another type, the writer
stops and names it. It continues from the same place once the table is repaired.

## Replay

Then move the orders that were rejected without the column:

```sh
./out/tidemark replay -namespace demo -table orders
```

```json
{"moved":1,"still_rejected":0,"rejected_by_rule":0}
```

`replay` parses the stored bytes again. One commit adds the orders that parse now
and deletes them from `orders_rejected`. You can interrupt it and run it again. It
does not need the stream.

- **It can run beside the writer.** Keep `-commit-rows` near its default of 20,000
  then. Much larger commits keep losing to the writer, and the replay gives up.
- **Replayed orders arrive out of order.** A reader that asks only for a higher
  `stream_seq` than it saw last will miss them.

## Checking batches

`-policy FILE` checks each batch against a
[dataprof](https://github.com/AndreaBozzo/dataprof) policy: rules such as "at most
5% of amounts missing". It needs `uv`, which downloads dataprof the first time.

```sh
nats pub --jetstream orders.new '{"order_id":"o-3","customer_id":9,"status":"paid","currency":"EUR","amount":-1,"quantity":1,"ordered_at":"2026-12-23T10:02:00Z","email":"c@example.com","coupon":null,"gift":false}'
./out/tidemark run -stream ORDERS -namespace demo -table orders -orders -policy policies/orders.json -drain
```

The policy allows no negative amounts, so this batch is rejected. A batch that
breaks a rule is always rejected whole, because a rule does not say which
rows are wrong. The rule and the observed value are stored with each row.

- **Rules see one batch at a time**, which can be a single order. Uniqueness is not
  checked against earlier batches.
- **Rules see the fields listed above**, and no added columns.
- **If the check crashes or cannot decide, nothing is rejected.** The writer
  retries a crash, then stops without losing its place.
- Rules that compare with an earlier batch are refused at the start, and so are
  rules that a single order could not satisfy or decide.

Give `replay` the same policy as the writer. It then checks what it moves, and
tries again the batches that a rule rejected:

```sh
./out/tidemark replay -namespace demo -table orders -policy policies/orders.json
```

- **Without `-policy`**, `replay` moves orders unchecked and leaves those that a
  rule rejected.
- **Rules about the current time**, such as `max_date_age`, count from the replay.
  Orders that were fresh when they arrived can fail them.
