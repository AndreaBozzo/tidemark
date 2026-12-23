package tidemark

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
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

const (
	replayTimeout  = time.Minute // to read rejected rows, or to write one stage
	replayAttempts = 10
	replayYield    = 5 * time.Second
)

type ReplayOptions struct {
	// BatchID limits the replay to the rows rejected in one batch.
	BatchID string
	// CommitRows closes a commit once its batches hold this many rows. A batch
	// is never divided over two commits.
	CommitRows int
	// Policy is a dataprof policy file. With it, the replay also takes the rows
	// that a rule rejected, and what parses of a batch must pass together.
	// Without it, those rows are left alone and the others are not checked.
	Policy []byte
	// OnMoved reports the rows moved by each commit of this replay.
	OnMoved func(rows int64)
	// OnRefused reports each batch that breaks a rule of Policy.
	OnRefused func(batchID string, rows int64, rule string)
	// OnRetry reports a commit that is about to be tried again, most often
	// because the writer published first. After ten lost tries the replay stops.
	OnRetry func(lost int, err error)
}

type ReplayResult struct {
	Moved int64 `json:"moved"`
	// StillRejected rows were read again and do not parse with the columns of
	// the table. RejectedByRule rows break a rule of the policy, or were left
	// alone because there is none.
	StillRejected  int64 `json:"still_rejected"`
	RejectedByRule int64 `json:"rejected_by_rule"`
}

// Replay moves rejected rows that parse by now into the orders table. Each
// commit adds them there and deletes them from the table of rejected rows. The
// result holds what was done, also when it comes with an error.
func Replay(ctx context.Context, cat catalog.Catalog, ident table.Identifier, opts ReplayOptions) (ReplayResult, error) {
	return replay(ctx, publisher{catalog: cat, ident: ident}, opts)
}

func replay(ctx context.Context, w publisher, opts ReplayOptions) (ReplayResult, error) {
	var result ReplayResult
	if opts.CommitRows <= 0 {
		return result, errors.New("need a positive number of rows per commit")
	}
	w.rejected, w.stageTimeout, w.onRetry = RejectedIdent(w.ident), replayTimeout, opts.OnRetry
	if opts.Policy != nil {
		if err := w.openChecks(ctx, opts.Policy); err != nil {
			return result, err
		}
		defer w.checks.close()
	}
	t, err := w.load(ctx)
	if err != nil {
		return result, fmt.Errorf("load the orders table and its rejected rows: %w", err)
	}
	w.uuid, w.rejectedUUID = t.main.Metadata().TableUUID(), t.rejected.Metadata().TableUUID()
	batches, byRule, err := listRejected(ctx, t.rejected, opts.BatchID, opts.Policy != nil)
	if err != nil {
		return result, err
	}
	if opts.BatchID != "" && len(batches) == 0 && byRule == 0 {
		return result, fmt.Errorf("no rejected rows of batch %s", opts.BatchID)
	}
	result.RejectedByRule = byRule
	if w.yield == 0 {
		w.yield = replayYield
	}
	turn := turns{idleAt: "none yet"}
	for len(batches) > 0 {
		var ids []string
		for rows := 0; len(batches) > 0 && rows < opts.CommitRows; batches = batches[1:] {
			ids = append(ids, batches[0].id)
			rows += batches[0].rows
		}
		moved, left, err := w.replayBatches(ctx, ids)
		result.Moved += moved
		result.StillRejected += left.unparsed
		for _, r := range left.refused {
			result.RejectedByRule += int64(len(r.seqs))
			if opts.OnRefused != nil {
				opts.OnRefused(r.id, int64(len(r.seqs)), r.broken)
			}
		}
		if moved > 0 && opts.OnMoved != nil {
			opts.OnMoved(moved)
		}
		if err != nil {
			return result, err
		}
		if moved > 0 && len(batches) > 0 {
			if err := turn.yield(ctx, w); err != nil {
				return result, err
			}
		}
	}
	return result, nil
}

// turns lets a running writer publish after each commit of a replay. The writer
// stops after five lost tries in a row, and without this a long replay could
// take them all.
type turns struct {
	idleAt string // the position at which the writer was last seen idle
}

func (t *turns) yield(ctx context.Context, w publisher) error {
	at := func() (string, error) {
		ctx, cancel := context.WithTimeout(ctx, requestTimeout)
		defer cancel()
		main, err := w.catalog.LoadTable(ctx, w.ident)
		if err != nil {
			return "", fmt.Errorf("wait for the writer: %w", err)
		}
		return main.Properties()[positionKey], nil
	}
	from, err := at()
	if err != nil || from == t.idleAt {
		return err
	}
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for deadline := time.Now().Add(w.yield); time.Now().Before(deadline); {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
		if now, err := at(); err != nil || now != from {
			return err
		}
	}
	t.idleAt = from
	return nil
}

type rejectedBatch struct {
	id    string
	first int64
	rows  int
}

// listRejected returns the batches to replay, oldest first. Without ruled, it
// leaves out the rows that a rule rejected and counts them.
func listRejected(ctx context.Context, tbl *table.Table, only string, ruled bool) ([]rejectedBatch, int64, error) {
	var filter iceberg.BooleanExpression = iceberg.AlwaysTrue{}
	if only != "" {
		filter = iceberg.EqualTo(iceberg.Reference("batch_id"), only)
	}
	found := map[string]*rejectedBatch{}
	var byRule int64
	err := scanRows(ctx, tbl, filter, []string{"stream_seq", "reason", "batch_id"}, func(record arrow.RecordBatch) error {
		seqs, seqOK := record.Column(0).(*array.Int64)
		reasons, reasonOK := record.Column(1).(array.StringLike)
		ids, idOK := record.Column(2).(array.StringLike)
		if !seqOK || !reasonOK || !idOK {
			return fmt.Errorf("unexpected Arrow schema: %s", record.Schema())
		}
		for i := range seqs.Len() {
			if !ruled && reasons.Value(i) != reasonPayload {
				byRule++
				continue
			}
			b := found[ids.Value(i)]
			if b == nil {
				b = &rejectedBatch{id: strings.Clone(ids.Value(i)), first: seqs.Value(i)}
				found[b.id] = b
			}
			b.first = min(b.first, seqs.Value(i))
			b.rows++
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	var batches []rejectedBatch
	for _, b := range found {
		batches = append(batches, *b)
	}
	slices.SortFunc(batches, func(a, b rejectedBatch) int { return cmp.Compare(a.first, b.first) })
	return batches, byRule, nil
}

// verdict is what the policy said about exactly these rows of a batch.
type verdict struct {
	id     string
	seqs   []int64
	broken string
}

// leftover is what stays rejected of the batches of one commit.
type leftover struct {
	unparsed int64
	refused  []verdict
}

// replayBatches moves what may move of the given batches in one commit. Every
// attempt starts from the rows that are rejected at that moment, so rows moved
// by a peer, or by a commit whose result was lost, are not moved again.
func (w publisher) replayBatches(ctx context.Context, ids []string) (moved int64, left leftover, err error) {
	type try struct {
		branch string
		rows   int64
	}
	var open []try // commits that may have been applied
	var verdicts []verdict
	var previousErr error
	for attempt := 0; ; attempt++ {
		base, err := w.load(ctx)
		if err != nil {
			return moved, left, fmt.Errorf("load tables for replay: %w", errors.Join(previousErr, err))
		}
		if base.main.Metadata().TableUUID() != w.uuid || base.rejected.Metadata().TableUUID() != w.rejectedUUID {
			return moved, left, errors.New("table UUID changed during the replay")
		}
		if _, err := base.position(); err != nil {
			return moved, left, err
		}
		// A commit that went through removed its stage with it.
		open = slices.DeleteFunc(open, func(o try) bool {
			if base.main.SnapshotByName(o.branch) != nil {
				return false
			}
			moved += o.rows
			return true
		})
		var m move
		m, verdicts, err = w.planMove(ctx, base, ids, verdicts)
		if err != nil {
			return moved, left, err
		}
		if len(m.accepted) == 0 {
			return moved, m.left, nil
		}
		if attempt == replayAttempts {
			m.release()
			return moved, left, fmt.Errorf("replay retry budget exhausted, fewer rows per commit are quicker to publish: %w", previousErr)
		}
		changes, err := w.stageReplay(ctx, base, m)
		m.release()
		if err == nil {
			if w.beforePublish != nil {
				if err := w.beforePublish(ctx); err != nil {
					return moved, left, err
				}
			}
			open = append(open, try{changes[0].branch, int64(len(m.seqs))})
			if err = w.moveMain(ctx, changes, nil); err == nil {
				return moved + int64(len(m.seqs)), m.left, nil
			}
		}
		if errors.Is(err, table.ErrCommitRejected) {
			return moved, left, err
		}
		previousErr = err
		if w.onRetry != nil {
			w.onRetry(attempt+1, err)
		}
		// Leave the writer room to publish.
		select {
		case <-time.After(100*time.Millisecond + rand.N(200*time.Millisecond)):
		case <-ctx.Done():
			return moved, left, errors.Join(ctx.Err(), previousErr)
		}
	}
}

// move is what one attempt takes out of the rejected rows.
type move struct {
	accepted []arrow.RecordBatch // one per batch
	seqs     []int64             // of the accepted rows
	filter   iceberg.BooleanExpression
	left     leftover
}

func (m move) release() {
	for _, rows := range m.accepted {
		rows.Release()
	}
}

// planMove parses and checks the batches one by one: a rule judges a batch, and
// its rows were rejected together. Earlier verdicts are kept only for a batch
// that still holds the same rows.
func (w publisher) planMove(ctx context.Context, base tables, ids []string, earlier []verdict) (m move, verdicts []verdict, err error) {
	defer func() {
		if err != nil {
			m.release()
			m.accepted = nil
		}
	}()
	added, err := addedColumns(base.main.Schema())
	if err != nil {
		return m, nil, err
	}
	batches, err := readRejected(ctx, base.rejected, w.replayable(ids))
	if err != nil {
		return m, nil, err
	}
	defer func() {
		for _, raw := range batches {
			raw.Release()
		}
	}()
	var from []string
	var stay []int64 // rows of the batches in from
	for _, id := range ids {
		raw := batches[id]
		if raw == nil {
			continue
		}
		accepted, refused, err := split(memory.DefaultAllocator, raw, added, "", "")
		if err != nil {
			return m, nil, err
		}
		var unparsed []int64
		if refused != nil {
			unparsed = slices.Clone(refused.Column(0).(*array.Int64).Int64Values())
			refused.Release()
			m.left.unparsed += int64(len(unparsed))
		}
		if accepted == nil {
			continue
		}
		seqs := slices.Clone(accepted.Column(0).(*array.Int64).Int64Values())
		if w.checks != nil {
			v := verdict{id: id, seqs: seqs}
			known := slices.IndexFunc(earlier, func(e verdict) bool { return e.id == id && slices.Equal(e.seqs, seqs) })
			if known >= 0 {
				v = earlier[known]
			} else if v.broken, err = w.checks.check(ctx, accepted); err != nil {
				accepted.Release()
				return m, nil, fmt.Errorf("check batch %s: %w", id, err)
			}
			verdicts = append(verdicts, v)
			if v.broken != "" {
				accepted.Release()
				m.left.refused = append(m.left.refused, v)
				continue
			}
		}
		m.accepted = append(m.accepted, accepted)
		m.seqs = append(m.seqs, seqs...)
		from = append(from, id)
		stay = append(stay, unparsed...)
	}
	if len(from) == 0 {
		return m, verdicts, nil
	}
	// Name the shorter list of rows.
	m.filter = w.replayable(from)
	seq := iceberg.Reference("stream_seq")
	if len(stay) > 0 && len(stay) < len(m.seqs) {
		m.filter = iceberg.NewAnd(m.filter, iceberg.NotIn(seq, stay...))
	} else if len(stay) > 0 {
		m.filter = iceberg.NewAnd(m.filter, iceberg.IsIn(seq, m.seqs...))
	}
	return m, verdicts, nil
}

// replayable selects the rows of the batches that this replay may take.
func (w publisher) replayable(ids []string) iceberg.BooleanExpression {
	filter := iceberg.IsIn(iceberg.Reference("batch_id"), ids...)
	if w.checks == nil {
		filter = iceberg.NewAnd(filter, iceberg.EqualTo(iceberg.Reference("reason"), reasonPayload))
	}
	return filter
}

func (w publisher) stageReplay(ctx context.Context, base tables, m move) ([]change, error) {
	changes := []change{
		{base: base.main, ident: w.ident, uuid: w.uuid, unpin: w.omitMainRequirement},
		{base: base.rejected, ident: w.rejected, uuid: w.rejectedUUID, unpin: w.omitRejectedRequirement},
	}
	edits := []func(context.Context, *table.Transaction) error{
		appendRows(m.accepted...),
		func(ctx context.Context, tx *table.Transaction) error { return tx.Delete(ctx, m.filter, nil) },
	}
	for i := range changes {
		c := &changes[i]
		c.branch = "tidemark-stage-" + uuid.NewString()
		var err error
		if c.staged, err = w.stage(ctx, c.ident, c.base, c.branch, edits[i]); err != nil {
			return nil, err
		}
	}
	return changes, nil
}

// readRejected returns the raw columns of the matching rows, one record per
// batch, by sequence. The caller releases them.
func readRejected(ctx context.Context, tbl *table.Table, filter iceberg.BooleanExpression) (map[string]arrow.RecordBatch, error) {
	type message struct {
		seq, at     int64
		subject     string
		contentType *string
		payload     []byte
	}
	found := map[string][]message{}
	var names []string
	for _, field := range Schema.Fields() {
		names = append(names, field.Name)
	}
	names = append(names, "batch_id")
	err := scanRows(ctx, tbl, filter, names, func(record arrow.RecordBatch) error {
		seqs, seqOK := record.Column(0).(*array.Int64)
		subjects, subjectOK := record.Column(1).(array.StringLike)
		times, timeOK := record.Column(2).(*array.Timestamp)
		types, typeOK := record.Column(3).(array.StringLike)
		payloads, payloadOK := record.Column(4).(interface{ Value(int) []byte })
		ids, idOK := record.Column(5).(array.StringLike)
		if !seqOK || !subjectOK || !timeOK || !typeOK || !payloadOK || !idOK ||
			times.DataType().(*arrow.TimestampType).Unit != arrow.Microsecond {
			return fmt.Errorf("unexpected Arrow schema: %s", record.Schema())
		}
		for i := range seqs.Len() {
			m := message{seqs.Value(i), int64(times.Value(i)), strings.Clone(subjects.Value(i)), nil, slices.Clone(payloads.Value(i))}
			if !types.IsNull(i) {
				contentType := strings.Clone(types.Value(i))
				m.contentType = &contentType
			}
			id := ids.Value(i)
			if _, seen := found[id]; !seen {
				id = strings.Clone(id)
			}
			found[id] = append(found[id], m)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	schema, err := table.SchemaToArrowSchema(Schema, nil, true, false)
	if err != nil {
		return nil, fmt.Errorf("build Arrow schema: %w", err)
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	out := make(map[string]arrow.RecordBatch, len(found))
	for id, rows := range found {
		slices.SortFunc(rows, func(a, b message) int { return cmp.Compare(a.seq, b.seq) })
		for _, m := range rows {
			b.Field(0).(*array.Int64Builder).Append(m.seq)
			b.Field(1).(*array.StringBuilder).Append(m.subject)
			b.Field(2).(*array.TimestampBuilder).Append(arrow.Timestamp(m.at))
			if m.contentType == nil {
				b.Field(3).AppendNull()
			} else {
				b.Field(3).(*array.StringBuilder).Append(*m.contentType)
			}
			b.Field(4).(*array.BinaryBuilder).Append(m.payload)
		}
		out[id] = b.NewRecordBatch()
	}
	return out, nil
}

// scanRows visits the matching rows of main. The records are released after
// each visit.
func scanRows(ctx context.Context, tbl *table.Table, filter iceberg.BooleanExpression, names []string, visit func(arrow.RecordBatch) error) error {
	if tbl.CurrentSnapshot() == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, replayTimeout)
	defer cancel()
	_, records, err := tbl.Scan(table.WithRowFilter(filter), table.WithSelectedFields(names...)).ToArrowRecords(ctx)
	if err != nil {
		return fmt.Errorf("scan rejected rows: %w", err)
	}
	for record, err := range records {
		if err != nil {
			return fmt.Errorf("read rejected rows: %w", err)
		}
		err = visit(record)
		record.Release()
		if err != nil {
			return err
		}
	}
	return nil
}
