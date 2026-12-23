package tidemark

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"
)

type Verification struct {
	First     uint64  `json:"first_sequence"`
	Last      uint64  `json:"last_sequence"`
	Rejected  int64   `json:"rejected"`
	Missing   []int64 `json:"missing"`
	Extra     []int64 `json:"extra"`
	Duplicate []int64 `json:"duplicate"`
	Differing []int64 `json:"differing"`
}

func (v Verification) Clean() bool {
	return len(v.Missing)+len(v.Extra)+len(v.Duplicate)+len(v.Differing) == 0
}

// Verify compares pinned main snapshots to direct reads of retained messages.
// Typed destinations are read together with their table of rejected rows, and
// every message must be in exactly one of the two. Rejected counts the rows of
// that table and is not a finding.
// Rows past the stored position are extra: main and the position move together.
func Verify(ctx context.Context, cat catalog.Catalog, ident table.Identifier, stream jetstream.Stream) (Verification, error) {
	result := Verification{Missing: []int64{}, Extra: []int64{}, Duplicate: []int64{}, Differing: []int64{}}
	t, err := loadTogether(ctx, cat, ident)
	if err != nil {
		return result, fmt.Errorf("load table for verification: %w", err)
	}
	p, err := t.position()
	if err != nil || p == nil {
		return result, err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return result, fmt.Errorf("read stream for verification: %w", err)
	}
	if info.Config.Name != p.Stream || !info.Created.Equal(p.Created) {
		return result, errors.New("retained stream identity differs from tidemark.position")
	}
	result.First, result.Last = p.First, p.Last
	expected, err := readRetained(ctx, stream, p.Filter, result.First, result.Last)
	if err != nil {
		return result, err
	}

	seen := make(map[int64]int)
	differing := make(map[int64]struct{})
	compare := compareRaw
	if t.rejected != nil {
		compare = compareOrder
		result.Rejected, err = compareTable(ctx, t.rejected, Schema, compareRaw, expected, seen, differing)
		if err != nil {
			return result, fmt.Errorf("rejected rows: %w", err)
		}
	}
	schema := t.main.Schema()
	if _, err := compareTable(ctx, t.main, schema, compare, expected, seen, differing); err != nil {
		return result, err
	}
	for _, seq := range slices.Sorted(maps.Keys(expected)) {
		if seen[seq] == 0 {
			result.Missing = append(result.Missing, seq)
		}
	}
	for _, seq := range slices.Sorted(maps.Keys(seen)) {
		if expected[seq] == nil {
			result.Extra = append(result.Extra, seq)
		}
		if seen[seq] > 1 {
			result.Duplicate = append(result.Duplicate, seq)
		}
	}
	result.Differing = append(result.Differing, slices.Sorted(maps.Keys(differing))...)
	return result, nil
}

// readRetained reads each message directly, not through a consumer as the writer
// does. Every worker walks its own sequence range.
func readRetained(ctx context.Context, stream jetstream.Stream, filter string, first, last uint64) (map[int64]*jetstream.RawStreamMsg, error) {
	const workers = 16
	span := (last-first)/workers + 1
	var parts [workers]map[int64]*jetstream.RawStreamMsg
	group, ctx := errgroup.WithContext(ctx)
	for i := range parts {
		parts[i] = make(map[int64]*jetstream.RawStreamMsg)
		from := first + uint64(i)*span
		to := min(last, from+span-1)
		group.Go(func() error {
			for seq := from; seq <= to; {
				msg, err := stream.GetMsg(ctx, seq, jetstream.WithGetMsgSubject(filter))
				if errors.Is(err, jetstream.ErrMsgNotFound) {
					return nil
				}
				if err != nil {
					return fmt.Errorf("read retained sequence from %d: %w", seq, err)
				}
				if msg.Sequence < seq {
					return fmt.Errorf("broker returned sequence %d for a lower bound of %d", msg.Sequence, seq)
				}
				if msg.Sequence > to {
					return nil
				}
				parts[i][int64(msg.Sequence)] = msg
				seq = msg.Sequence + 1
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	expected := make(map[int64]*jetstream.RawStreamMsg)
	for _, part := range parts {
		maps.Copy(expected, part)
	}
	return expected, nil
}

// loadTogether loads a destination and its table of rejected rows as of one
// moment. Every publish changes the destination, if only its position, so an
// unchanged destination means nothing was published in between.
func loadTogether(ctx context.Context, cat catalog.Catalog, ident table.Identifier) (tables, error) {
	main, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return tables{}, err
	}
	for range 10 {
		p, err := readPosition(main)
		if err != nil {
			return tables{}, err
		}
		if p == nil || p.Version == 1 {
			return tables{main: main}, nil
		}
		rejected, err := cat.LoadTable(ctx, RejectedIdent(ident))
		if err != nil {
			return tables{}, err
		}
		again, err := cat.LoadTable(ctx, ident)
		if err != nil {
			return tables{}, err
		}
		if again.MetadataLocation() == main.MetadataLocation() {
			return tables{main: main, rejected: rejected}, nil
		}
		main = again
	}
	return tables{}, errors.New("the tables kept changing, stop the writer first")
}

type comparison func(arrow.RecordBatch) (func(i int, msg *jetstream.RawStreamMsg) bool, error)

// compareTable counts and checks the rows of one main snapshot.
func compareTable(ctx context.Context, tbl *table.Table, schema *iceberg.Schema, compare comparison,
	expected map[int64]*jetstream.RawStreamMsg, seen map[int64]int, differing map[int64]struct{}) (int64, error) {
	if tbl.CurrentSnapshot() == nil {
		return 0, nil
	}
	// A column added since the last publish is not in the snapshot's schema, and
	// a scan of that snapshot cannot select it. No row there has a value for it.
	written := schema
	if id := tbl.CurrentSnapshot().SchemaID; id != nil {
		if written = tbl.Schemas()[*id]; written == nil {
			return 0, fmt.Errorf("main was written with schema %d, which the table no longer lists", *id)
		}
	}
	var names []string
	for _, field := range schema.Fields() {
		if _, found := written.FindFieldByName(field.Name); found {
			names = append(names, field.Name)
		}
	}
	_, records, err := tbl.Scan(table.WithSnapshotID(tbl.CurrentSnapshot().SnapshotID),
		table.WithSelectedFields(names...)).ToArrowRecords(ctx)
	if err != nil {
		return 0, fmt.Errorf("scan main: %w", err)
	}
	var rows int64
	for record, err := range records {
		if err != nil {
			return 0, fmt.Errorf("read main records: %w", err)
		}
		rows += record.NumRows()
		err = compareRecords(record, compare, expected, seen, differing)
		record.Release()
		if err != nil {
			return 0, err
		}
	}
	return rows, nil
}

func compareRecords(record arrow.RecordBatch, compare comparison, expected map[int64]*jetstream.RawStreamMsg, seen map[int64]int, differing map[int64]struct{}) error {
	sequences, seqOK := record.Column(0).(*array.Int64)
	subjects, subjectOK := record.Column(1).(array.StringLike)
	timestamps, tsOK := record.Column(2).(*array.Timestamp)
	types, typeOK := record.Column(3).(array.StringLike)
	if !seqOK || !subjectOK || !tsOK || !typeOK {
		return fmt.Errorf("unexpected main Arrow schema: %s", record.Schema())
	}
	tsType := timestamps.DataType().(*arrow.TimestampType)
	if tsType.Unit != arrow.Microsecond || tsType.TimeZone == "" {
		return fmt.Errorf("unexpected published_at type: %s", tsType)
	}
	same, err := compare(record)
	if err != nil {
		return err
	}
	for i := 0; i < sequences.Len(); i++ {
		if sequences.IsNull(i) {
			return errors.New("main has a null stream_seq")
		}
		seq := sequences.Value(i)
		seen[seq]++
		msg := expected[seq]
		if msg == nil {
			continue
		}
		contentTypes := msg.Header.Values("Content-Type")
		sameType := types.IsNull(i)
		if len(contentTypes) != 0 {
			sameType = !types.IsNull(i) && types.Value(i) == contentTypes[0]
		}
		if subjects.IsNull(i) || subjects.Value(i) != msg.Subject ||
			timestamps.IsNull(i) || !timestamps.Value(i).ToTime(tsType.Unit).Equal(msg.Time.Truncate(time.Microsecond)) ||
			!sameType || !same(i, msg) {
			differing[seq] = struct{}{}
		}
	}
	return nil
}

func compareRaw(record arrow.RecordBatch) (func(int, *jetstream.RawStreamMsg) bool, error) {
	payloads, ok := record.Column(4).(interface{ Value(int) []byte })
	if !ok {
		return nil, fmt.Errorf("unexpected main Arrow schema: %s", record.Schema())
	}
	return func(i int, msg *jetstream.RawStreamMsg) bool {
		return !record.Column(4).IsNull(i) && bytes.Equal(payloads.Value(i), msg.Data)
	}, nil
}

// compareOrder reads the message without the writer's decoder and checks each
// typed column against the field of the same name.
func compareOrder(record arrow.RecordBatch) (func(int, *jetstream.RawStreamMsg) bool, error) {
	names := make([]string, record.NumCols())
	for c := 4; c < len(names); c++ {
		names[c] = record.ColumnName(c)
		switch record.Column(c).(type) {
		case array.StringLike, *array.Int64, *array.Decimal128, *array.Timestamp, *array.Boolean:
		default:
			return nil, fmt.Errorf("unexpected type of %s: %s", names[c], record.Column(c).DataType())
		}
	}
	return func(i int, msg *jetstream.RawStreamMsg) bool {
		var fields map[string]any
		dec := json.NewDecoder(bytes.NewReader(msg.Data))
		dec.UseNumber()
		if dec.Decode(&fields) != nil {
			return false
		}
		for c := 4; c < len(names); c++ {
			want := fields[names[c]]
			delete(fields, names[c])
			if record.Column(c).IsNull(i) || want == nil {
				if !record.Column(c).IsNull(i) || want != nil {
					return false
				}
				continue
			}
			text, isText := want.(string)
			number, isNumber := want.(json.Number)
			same := false
			switch column := record.Column(c).(type) {
			case array.StringLike:
				same = isText && column.Value(i) == text
			case *array.Int64:
				same = isNumber && fmt.Sprint(column.Value(i)) == number.String()
			case *array.Decimal128:
				exact, ok := new(big.Rat).SetString(number.String())
				scale := column.DataType().(*arrow.Decimal128Type).Scale
				stored, storedOK := new(big.Rat).SetString(column.Value(i).ToString(scale))
				same = isNumber && ok && storedOK && exact.Cmp(stored) == 0
			case *array.Timestamp:
				at, err := time.Parse(time.RFC3339, text)
				same = isText && err == nil && column.Value(i).ToTime(column.DataType().(*arrow.TimestampType).Unit).Equal(at)
			case *array.Boolean:
				same = column.Value(i) == want
			}
			if !same {
				return false
			}
		}
		return len(fields) == 0
	}, nil
}
