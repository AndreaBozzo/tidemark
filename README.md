# tidemark

<img src="docs/img/tidemark.png" width="400" alt="The Go gopher in a yellow raincoat paints a line on a post in the sea, with an iceberg behind">

Copies one NATS JetStream stream into one Apache Iceberg table, and keeps its
place in the table itself.

Each commit adds a batch of messages and records the last stream sequence they
came from. After a crash or a lost reply, tidemark reads that position from the
table and continues at the next message. There is no other state to keep in step.

**This experiment is finished, and no further work is planned.** Questions and issues
are welcome. It is not a tool for production: it connects only to the lab in
this repository: NATS, a Lakekeeper catalog and S3 storage on your machine, with
fixed test credentials. The first run accepts Lakekeeper's terms of use for you.

## Try it

You need Docker, Go 1.26.3 or later and the
[NATS CLI](https://github.com/nats-io/natscli).

```sh
docker compose -f compose/docker-compose.yml up -d --wait
go build -o out/ ./cmd/tidemark

export NATS_URL=nats://127.0.0.1:34222
nats stream add DEMO --subjects 'demo.>' --retention limits --defaults
nats pub --jetstream --count 1000 demo.events '{"event":"hello {{Count}}"}'

./out/tidemark run -stream DEMO -namespace demo -table events -drain
./out/tidemark verify -stream DEMO -namespace demo -table events
```

`run -drain` stops at the last message that was there when it started. Without
`-drain` it runs until you stop it. `verify` compares the table with the stream,
message by message:

```json
{"first_sequence":1,"last_sequence":1000,"rejected":0,"missing":[],"extra":[],"duplicate":[],"differing":[]}
```

Remove the lab and its data with
`docker compose -f compose/docker-compose.yml down -v`.

## Commands

| Command | What it does |
|---|---|
| `run` | Copies messages into the table |
| `verify` | Compares the table with the stream. Exits with 1 if anything differs |
| `replay` | Moves rejected orders into the table once they are accepted |

`tidemark COMMAND -h` lists the options.

By default, payloads are stored as bytes, unread. `run -orders` shows a second
way: it parses one fixed example format into typed columns, and puts what does not
fit in a second table. See [Orders](docs/orders.md).

## What you can rely on

Every message that matches the filter, and that the stream still held when
tidemark reached it, is in the table once, up to the recorded position.

The tests check this through hard kills, lost and late commit replies, and two
writers on one table.

## What to know first

- **Duplicates in the stream stay duplicates.** Two stored copies of an event are
  two messages.
- **Expired messages are lost.** If the stream drops messages before tidemark reads
  them, it stops, and refuses that table from then on. There is no option to
  accept the loss.
- **A message deleted from the middle of the stream** before it was read goes
  unnoticed.
- **You have to expire snapshots.** Every commit adds one, and commits slow down as
  they pile up. We used `iceberg expire-snapshots` from iceberg-go.
- **Use one writer per table.** Two are safe, but one can lose five commits in a
  row to the other and stop.
- **Failed commits leave `tidemark-stage-*` branches behind.** Tidemark does not
  remove them.
- **`verify` needs the messages to be in the stream still.** Rows whose messages
  are gone are listed as `extra`.
- Streams with work-queue or interest retention are refused.

## More

- [Design](docs/design.md): how a commit works and why
- [Orders](docs/orders.md): typed columns, rejected rows, checks and replay
- [Results](docs/results.md): recovery times and limits, measured on one laptop

Run the tests with the lab up: `go test -parallel 4 ./...`. They need
[uv](https://docs.astral.sh/uv/) and take a few minutes. With more in parallel,
they can time out on a slow machine.

## License

[MIT](LICENSE). The logo is based on the Go gopher by
[Renee French](https://reneefrench.blogspot.com/), licensed under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
