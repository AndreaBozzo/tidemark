package tidemark

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

const requestTimeout = 8 * time.Second
const publishAttempts = 5

type publisher struct {
	catalog      catalog.Catalog
	ident        table.Identifier
	uuid         uuid.UUID
	rejected     table.Identifier // nil publishes raw messages to one table
	rejectedUUID uuid.UUID
	onRejected   func(Rejection)
	onRetry      func(lost int, err error)
	checks       *gate // nil accepts every order that parses
	// Zero allows requestTimeout to write one stage.
	stageTimeout time.Duration
	// Zero lets a replay wait replayYield for the writer.
	yield time.Duration
	// A publish boundary for deterministic tests using the real catalog.
	beforePublish func(context.Context) error
	// Reports the stream sequence an idle writer is known to have passed.
	onCaughtUp func(uint64)
	// Runs between the two table loads of a publish.
	betweenLoads func()
	// Stand-ins for the checking process, to make it fail in tests.
	gateSource  string
	gateTimeout time.Duration
	// Test-only negative controls; exported Run leaves all of them false.
	omitMainRequirement     bool
	omitRejectedRequirement bool
	omitSchemaRequirement   bool
	omitUnclearReload       bool
	omitPositionUpdate      bool
	loadMainFirst           bool
}

// load reads the table of rejected rows before the one that holds the position.
// A peer can publish in between without moving main, if it rejected its whole
// batch. In the other order this writer would pair the old position with
// current heads, and its commit would go through.
func (w publisher) load(ctx context.Context) (tables, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	var t tables
	loads := []func() error{
		func() (err error) {
			if w.rejected != nil {
				t.rejected, err = w.catalog.LoadTable(ctx, w.rejected)
			}
			return err
		},
		func() (err error) { t.main, err = w.catalog.LoadTable(ctx, w.ident); return err },
	}
	if w.loadMainFirst {
		loads[0], loads[1] = loads[1], loads[0]
	}
	if err := loads[0](); err != nil {
		return t, err
	}
	if w.betweenLoads != nil {
		w.betweenLoads()
	}
	return t, loads[1]()
}

func (w publisher) publish(ctx context.Context, rows arrow.RecordBatch, known position) (position, error) {
	sequences := rows.Column(0).(*array.Int64)
	last := uint64(sequences.Value(sequences.Len() - 1))
	var previousErr error
	batchID := uuid.NewString()
	var refused *Rejection // of the latest attempt
	done := func(p position) (position, error) {
		if refused != nil && w.onRejected != nil {
			w.onRejected(*refused)
		}
		return p, nil
	}
	var parts sorted
	defer func() { parts.release() }()
	for attempt := 0; attempt <= publishAttempts; attempt++ {
		base, err := w.load(ctx)
		if err != nil {
			return position{}, fmt.Errorf("load table for publish: %w", errors.Join(previousErr, err))
		}
		if base.main.Metadata().TableUUID() != w.uuid ||
			(base.rejected != nil && base.rejected.Metadata().TableUUID() != w.rejectedUUID) {
			return position{}, errors.New("table UUID changed while publishing")
		}
		current, err := base.position()
		if err != nil {
			return position{}, err
		}
		next := known
		start := 0
		if current != nil {
			if current.Stream != known.Stream || !current.Created.Equal(known.Created) || current.Filter != known.Filter {
				return position{}, errors.New("position source changed while publishing")
			}
			if current.Last < known.Last || (known.Last != 0 && current.First != known.First) {
				return position{}, errors.New("position moved backwards while publishing")
			}
			// Only a writer that started on an empty table can begin past the
			// position: the front expired while a peer still held those messages.
			if known.Last == 0 && known.First > current.Last+1 {
				return position{}, fmt.Errorf("gap between position %d and this writer's first sequence %d", current.Last, known.First)
			}
			next = *current
			if current.Last > known.Last {
				if current.Last >= last {
					return done(next)
				}
				start = sort.Search(sequences.Len(), func(i int) bool {
					return uint64(sequences.Value(i)) > current.Last
				})
			}
		} else if known.Last != 0 {
			return position{}, errors.New("position disappeared while publishing")
		}
		if attempt == publishAttempts {
			break
		}
		next.Last = max(next.Last, last)
		suffix := rows.NewSlice(int64(start), rows.NumRows())
		// A verdict holds for exactly the rows it was given, and the parsed rows
		// for the columns the table had.
		schema := base.main.Schema()
		if parts.rows != suffix.NumRows() || parts.schemaID != schema.ID {
			parts.release()
			parts, err = w.sort(ctx, suffix, schema, batchID)
			if err != nil {
				suffix.Release()
				return position{}, err
			}
		}
		suffix.Release()
		changes, err := w.stageAll(ctx, base, parts)
		refused = parts.rejection
		if err == nil {
			if w.beforePublish != nil {
				if err := w.beforePublish(ctx); err != nil {
					return position{}, err
				}
			}
			err = w.moveMain(ctx, changes, &next)
			if err == nil {
				return done(next)
			}
		}
		// 409 and uncertain outcomes both need a fresh position and head.
		// CommitRejected is the SDK's definite rejection classification.
		if errors.Is(err, table.ErrCommitRejected) {
			return position{}, err
		}
		if w.omitUnclearReload && !errors.Is(err, table.ErrCommitFailed) {
			return position{}, err
		}
		if errors.Is(err, table.ErrCommitFailed) {
			refused = nil // nothing of this attempt was published
		}
		previousErr = err
		if w.onRetry != nil {
			w.onRetry(attempt+1, err)
		}
	}
	return position{}, fmt.Errorf("publish retry budget exhausted: %w", previousErr)
}

// change is one table's part of a publish. Without rows it only pins main.
type change struct {
	base   *table.Table
	ident  table.Identifier
	uuid   uuid.UUID
	branch string
	staged int64
	unpin  bool
}

// sorted is a batch divided over the destination and the rejected rows. Its
// records are nil when they would be empty.
type sorted struct {
	rows      int64
	schemaID  int
	accepted  arrow.RecordBatch
	rejected  arrow.RecordBatch
	rejection *Rejection
}

func (s sorted) release() {
	for _, part := range []arrow.RecordBatch{s.accepted, s.rejected} {
		if part != nil {
			part.Release()
		}
	}
}

// sort parses a batch and has its orders checked. Raw destinations take it as
// it is.
func (w publisher) sort(ctx context.Context, rows arrow.RecordBatch, schema *iceberg.Schema, batchID string) (sorted, error) {
	s := sorted{rows: rows.NumRows(), schemaID: schema.ID}
	if w.rejected == nil {
		rows.Retain()
		s.accepted = rows
		return s, nil
	}
	added, err := addedColumns(schema)
	if err != nil {
		return sorted{}, err
	}
	s.accepted, s.rejected, err = split(memory.DefaultAllocator, rows, added, batchID, "")
	if err != nil {
		return sorted{}, err
	}
	broken := ""
	if w.checks != nil && s.accepted != nil {
		if broken, err = w.checks.check(ctx, s.accepted); err != nil {
			s.release()
			return sorted{}, err
		}
		if broken != "" {
			s.release()
			s.accepted, s.rejected, err = split(memory.DefaultAllocator, rows, added, batchID, broken)
			if err != nil {
				return sorted{}, err
			}
		}
	}
	if s.rejected != nil {
		seqs := s.rejected.Column(0).(*array.Int64)
		if broken == "" {
			broken = strings.Clone(s.rejected.Column(6).(*array.String).Value(0))
		}
		s.rejection = &Rejection{BatchID: batchID, Rows: s.rejected.NumRows(), Of: rows.NumRows(),
			First: seqs.Value(0), Last: seqs.Value(seqs.Len() - 1), Detail: broken}
	}
	return s, nil
}

// stageAll writes the parts of a batch to staging branches. The destination is
// always the first change.
func (w publisher) stageAll(ctx context.Context, base tables, s sorted) ([]change, error) {
	changes := []change{{base: base.main, ident: w.ident, uuid: w.uuid, unpin: w.omitMainRequirement}}
	if base.rejected != nil {
		changes = append(changes, change{base: base.rejected, ident: w.rejected, uuid: w.rejectedUUID, unpin: w.omitRejectedRequirement})
	}
	parts := []arrow.RecordBatch{s.accepted, s.rejected}
	for i, part := range parts {
		if part == nil {
			continue
		}
		c := &changes[i]
		c.branch = "tidemark-stage-" + uuid.NewString()
		var err error
		if c.staged, err = w.stage(ctx, c.ident, c.base, c.branch, appendRows(part)); err != nil {
			return nil, err
		}
	}
	return changes, nil
}

// appendRows is the edit that adds rows to a stage.
func appendRows(rows ...arrow.RecordBatch) func(context.Context, *table.Transaction) error {
	return func(ctx context.Context, tx *table.Transaction) error {
		reader, err := array.NewRecordReader(rows[0].Schema(), rows)
		if err != nil {
			return err
		}
		defer reader.Release()
		return tx.Append(ctx, reader, nil)
	}
}

// stage commits one edit of main to a new branch and returns its snapshot.
func (w publisher) stage(ctx context.Context, ident table.Identifier, base *table.Table, branch string, edit func(context.Context, *table.Transaction) error) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, max(w.stageTimeout, requestTimeout))
	defer cancel()
	tx, err := base.NewTransactionOnBranch(branch)
	if err != nil {
		return 0, fmt.Errorf("start stage: %w", errors.Join(table.ErrCommitRejected, err))
	}
	if err := edit(ctx, tx); err != nil {
		return 0, fmt.Errorf("build stage: %w", errors.Join(table.ErrCommitRejected, err))
	}
	commit, err := tx.TableCommit()
	if err != nil {
		return 0, fmt.Errorf("prepare stage commit: %w", errors.Join(table.ErrCommitRejected, err))
	}
	// New branches inherit main at planning time. Fence that same parent.
	reqs := append(commit.Requirements, table.AssertRefSnapshotID(table.MainBranch, mainID(base)))
	meta, _, err := w.catalog.CommitTable(ctx, ident, reqs, commit.Updates)
	if err != nil {
		return 0, fmt.Errorf("commit stage %q: %w", branch, err)
	}
	snapshot := meta.SnapshotByName(branch)
	if snapshot == nil {
		return 0, fmt.Errorf("stage commit response omitted %q", branch)
	}
	return snapshot.SnapshotID, nil
}

// moveMain publishes every staged part and the position in one commit, or leaves
// the position alone if next is nil. It pins
// main on each table, also on one that receives nothing: a fully rejected batch
// leaves the destination's main alone, which then could not stop a late commit.
func (w publisher) moveMain(ctx context.Context, changes []change, next *position) error {
	body, err := json.Marshal(next)
	if err != nil {
		return fmt.Errorf("encode tidemark.position: %w", errors.Join(table.ErrCommitRejected, err))
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	commits := make([]table.TableCommit, len(changes))
	for i, c := range changes {
		commits[i].Identifier = c.ident
		reqs := []table.Requirement{table.AssertTableUUID(c.uuid)}
		var updates []table.Update
		if !c.unpin {
			reqs = append(reqs, table.AssertRefSnapshotID(table.MainBranch, mainID(c.base)))
		}
		if i == 0 && !w.omitSchemaRequirement {
			// A column added or dropped since the batch was parsed.
			reqs = append(reqs, table.AssertCurrentSchemaID(c.base.Schema().ID))
		}
		if c.branch != "" {
			reqs = append(reqs, table.AssertRefSnapshotID(c.branch, &c.staged))
			updates = append(updates, table.NewSetSnapshotRefUpdate(table.MainBranch, c.staged, table.BranchRef, 0, 0, 0))
		}
		if i == 0 && next != nil && !w.omitPositionUpdate {
			updates = append(updates, table.NewSetPropertiesUpdate(iceberg.Properties{positionKey: string(body)}))
		}
		if c.branch != "" {
			updates = append(updates, table.NewRemoveSnapshotRefUpdate(c.branch))
		}
		commits[i].Requirements, commits[i].Updates = reqs, updates
	}
	if len(commits) == 1 {
		_, _, err = w.catalog.CommitTable(ctx, w.ident, commits[0].Requirements, commits[0].Updates)
	} else if atomic, ok := catalog.As[catalog.TransactionalCatalog](w.catalog); ok {
		err = atomic.CommitTransaction(ctx, commits)
	} else {
		err = errors.Join(table.ErrCommitRejected, errors.New("the catalog cannot commit two tables at once"))
	}
	if err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	return nil
}

func mainID(tbl *table.Table) *int64 {
	if snap := tbl.CurrentSnapshot(); snap != nil {
		return &snap.SnapshotID
	}
	return nil
}
