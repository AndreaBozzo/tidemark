# Design

## The position is in the table

The table has a property, `tidemark.position`, with the stream's name and creation
time, the filter, and the first and last sequence in the table. The commit that
adds rows also changes this property, so rows and position cannot disagree.

At the start, tidemark compares the position with the stream. It refuses to run if
the stream was recreated, the filter changed, or the next message has expired. If
the table has rows but no valid position, it stops too. It never guesses.

Tidemark does not acknowledge messages. A second record of progress could disagree
with the first.

## One commit

1. Collect messages into a batch, limited by rows, bytes or age.
2. Write the batch to a new branch of the table.
3. In one catalog commit, move `main` to that branch, set the position and remove
   the branch. The commit requires that `main` has not moved since step 2.

## When a commit fails or the reply is lost

Tidemark reloads the table and looks at the position. If it covers the batch, the
batch is in. If not, tidemark starts again from the current `main`.

A delayed first try cannot add the rows again: it requires a `main` that has moved
on. After five failed tries the writer stops.

## Two tables

With `-orders`, a batch can be split between `orders` and `orders_rejected`. Both
change in one catalog commit, and the position stays on `orders` alone.

The commit requires an unchanged `main` on **both** tables, even if one receives
nothing. A fully rejected batch does not move `main` of `orders`, so checking that
table alone would let a late commit through.

It also requires the columns the batch was parsed for. If a column was added in
the meantime, the batch is parsed again.

The checks run in a separate Python process, because dataprof has no Go version.

## Replay

A replay adds rows to `orders` and deletes them from `orders_rejected` in one
commit, with the same requirements. It does not touch the position.

After an unclear result, it looks at which rows are still rejected. Its branch
tells whether its own commit went through, since that commit removes the branch.

Between two commits, a replay waits until the writer has published. Otherwise a
long replay could make the writer lose five times in a row and stop.

## Deliberately left out

- Continuing after messages expired
- Editing rejected payloads
- Updating or deleting orders
- Expiring snapshots and removing abandoned branches
