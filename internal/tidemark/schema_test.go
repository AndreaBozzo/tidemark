package tidemark

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

func TestDecodeAddedColumns(t *testing.T) {
	t.Parallel()
	added := []iceberg.NestedField{
		{Name: "channel", Type: iceberg.PrimitiveTypes.String},
		{Name: "points", Type: iceberg.PrimitiveTypes.Int64},
		{Name: "express", Type: iceberg.PrimitiveTypes.Bool},
	}
	with := func(fields string) []byte {
		return []byte(strings.TrimSuffix(goodOrder, "}") + fields + "}")
	}
	for _, trial := range []struct {
		fields string
		want   []any
	}{
		{"", []any{nil, nil, nil}},
		{`,"channel":null,"express":null`, []any{nil, nil, nil}},
		{`,"express":true,"channel":"web","points":-3`, []any{"web", int64(-3), true}},
	} {
		o, err := decodeOrder(with(trial.fields), added)
		must(t, err)
		if !slices.Equal(o.added, trial.want) {
			t.Errorf("%s became %v, want %v", trial.fields, o.added, trial.want)
		}
	}
	for fields, want := range map[string]string{
		`,"channel":5`:             "channel: not a string",
		`,"points":1.5`:            "points: not a 64-bit integer",
		`,"express":"yes"`:         "express: not true or false",
		`,"channel":"w","other":1`: `unknown field "other"`,
	} {
		if _, err := decodeOrder(with(fields), added); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", fields, err, want)
		}
	}
}

// alter changes the columns of the orders table, as an operator would.
func (f fixture) alter(change func(*table.UpdateSchema)) {
	f.t.Helper()
	txn := f.load().NewTransaction()
	update := txn.UpdateSchema(true, true)
	change(update)
	must(f.t, update.Commit())
	_, err := txn.Commit(f.ctx)
	must(f.t, err)
}

func addChannel(u *table.UpdateSchema) {
	u.AddColumn([]string{"channel"}, iceberg.PrimitiveTypes.String, "", false, nil)
}

// sendChannel publishes orders with the new field.
func (f fixture) sendChannel(values ...string) {
	f.t.Helper()
	for _, v := range values {
		order := strings.Replace(goodOrder, "o-1", uuid.NewString(), 1)
		f.send("orders", "application/json", []byte(strings.TrimSuffix(order, "}")+`,"channel":"`+v+`"}`))
	}
}

// channels returns what main holds, by sequence. A null is "-".
func (f fixture) channels() map[int64]string {
	f.t.Helper()
	_, records, err := f.load().Scan(table.WithSelectedFields("stream_seq", "channel")).ToArrowRecords(f.ctx)
	must(f.t, err)
	out := map[int64]string{}
	for record, err := range records {
		must(f.t, err)
		seqs, values := record.Column(0).(*array.Int64), record.Column(1).(array.StringLike)
		for i := range seqs.Len() {
			out[seqs.Value(i)] = "-"
			if !values.IsNull(i) {
				out[seqs.Value(i)] = strings.Clone(values.Value(i))
			}
		}
		record.Release()
	}
	return out
}

func (f fixture) requireChannels(want map[int64]string) {
	f.t.Helper()
	got := f.channels()
	if len(got) != len(want) {
		f.t.Fatalf("channels %v, want %v", got, want)
	}
	for seq, v := range want {
		if got[seq] != v {
			f.t.Fatalf("channels %v, want %v", got, want)
		}
	}
}

// One writer runs through all of it: a new field, then a column for it.
func TestSchemaChangeWhileRunning(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	opts := f.opts
	opts.Drain = false
	opts.Limits.Age = 100 * time.Millisecond
	var details []string
	opts.OnRejected = func(r Rejection) { details = append(details, r.Detail) }
	ctx, stop := context.WithCancel(f.ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, f.cat, f.ident, f.stream, opts) }()
	reach := func(last uint64) {
		t.Helper()
		for {
			if p, err := readPosition(f.load()); err == nil && p != nil && p.Last >= last {
				return
			}
			select {
			case err := <-done:
				t.Fatalf("the writer stopped before %d: %v", last, err)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	f.orders("gg")
	reach(2)
	f.sendChannel("web", "app")
	reach(4)
	f.alter(addChannel)
	f.sendChannel("web", "app")
	f.orders("gb")
	reach(8)
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("the writer ended with %v", err)
	}
	f.requireSplit([]int64{1, 2, 5, 6, 7}, []int64{3, 4, 8})
	f.requireChannels(map[int64]string{1: "-", 2: "-", 5: "web", 6: "app", 7: "-"})
	if len(details) == 0 || details[0] != `unknown field "channel"` {
		t.Fatalf("reported %q", details)
	}
}

// The new column is not in the snapshot yet, but verify must still read it.
func TestVerifyRightAfterColumnAdded(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.orders("g")
	f.sendChannel("web")
	f.run()
	f.alter(addChannel)
	f.requireSplit([]int64{1}, []int64{2})
	f.sendChannel("app")
	f.run()
	f.requireSplit([]int64{1, 3}, []int64{2})
}

// The column appears after the batch was parsed and staged. Nothing of the
// first parse may be published.
func TestSchemaChangeDuringPublish(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name string
		omit bool
	}{{"parsed_again", false}, {"control", true}} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.sendChannel("web", "app")
			attempts := 0
			w := publisher{catalog: f.cat, ident: f.ident, omitSchemaRequirement: trial.omit, beforePublish: func(context.Context) error {
				if attempts++; attempts == 1 {
					f.alter(addChannel)
				}
				return nil
			}}
			must(t, run(f.ctx, w, f.stream, f.opts))
			if trial.omit {
				f.requireSplit(nil, []int64{1, 2})
				return
			}
			if attempts != 2 {
				t.Fatalf("publish made %d attempts, want two", attempts)
			}
			f.requireSplit([]int64{1, 2}, nil)
			f.requireChannels(map[int64]string{1: "web", 2: "app"})
		})
	}
}

// A dropped column must not take values with it.
func TestSchemaDropDuringPublish(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name string
		omit bool
	}{{"rejected", false}, {"control", true}} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.alter(addChannel)
			f.sendChannel("web", "app")
			attempts := 0
			w := publisher{catalog: f.cat, ident: f.ident, omitSchemaRequirement: trial.omit, beforePublish: func(context.Context) error {
				if attempts++; attempts == 1 {
					f.alter(func(u *table.UpdateSchema) { u.DeleteColumn([]string{"channel"}) })
				}
				return nil
			}}
			must(t, run(f.ctx, w, f.stream, f.opts))
			if !trial.omit {
				f.requireSplit(nil, []int64{1, 2})
				return
			}
			if v := f.verify(); !slices.Equal(v.Differing, []int64{1, 2}) {
				t.Fatalf("verify = %+v, want the control to lose both values", v)
			}
		})
	}
}

// A table the writer cannot fill stops it, at the start and between batches.
func TestSchemaRefusals(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name   string
		change func(*table.UpdateSchema)
		want   string
	}{
		{"renamed", func(u *table.UpdateSchema) { u.RenameColumn([]string{"email"}, "mail") }, "column 12 is not email string"},
		{"dropped", func(u *table.UpdateSchema) { u.DeleteColumn([]string{"gift"}) }, "column 14 is not gift boolean"},
		{"wider_amount", func(u *table.UpdateSchema) {
			wider, _ := iceberg.DecimalTypeOf(14, 2)
			u.UpdateColumn([]string{"amount"}, table.ColumnUpdate{FieldType: iceberg.Optional[iceberg.Type]{Val: wider, Valid: true}})
		}, "column 9 is not amount decimal(12, 2)"},
		{"unknown_type", func(u *table.UpdateSchema) {
			u.AddColumn([]string{"weight"}, iceberg.PrimitiveTypes.Float64, "", false, nil)
		}, "cannot fill weight of type double"},
		{"required", func(u *table.UpdateSchema) {
			u.AddColumn([]string{"channel"}, iceberg.PrimitiveTypes.String, "", true, nil)
		}, "channel is required"},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.orders("gggg")
			attempts := 0
			w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
				if attempts++; attempts == 2 {
					f.alter(trial.change)
				}
				return nil
			}}
			err := run(f.ctx, w, f.stream, f.opts)
			if err == nil || !strings.Contains(err.Error(), trial.want) {
				t.Fatalf("got %v, want %q", err, trial.want)
			}
			if p, err := readPosition(f.load()); err != nil || p.Last != 2 {
				t.Fatalf("position %+v, %v, want it to stay at 2", p, err)
			}
			if attempts != 2 {
				t.Fatalf("%d publishes were tried, want two", attempts)
			}
			f.requireRefusal(trial.want)
		})
	}
}

// Optional is a harmless change, and policies keep seeing the ten order fields.
func TestSchemaHarmlessChanges(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.alter(func(u *table.UpdateSchema) {
		u.UpdateColumn([]string{"email"}, table.ColumnUpdate{Required: iceberg.Optional[bool]{Val: false, Valid: true}})
		addChannel(u)
	})
	f.opts.Policy = []byte(`{"unique_columns": ["order_id"], "max_null_percentage": {"amount": 50}}`)
	f.orders("g")
	f.sendChannel("web")
	f.run()
	f.requireSplit([]int64{1, 2}, nil)
	f.requireChannels(map[int64]string{1: "-", 2: "web"})
}

func TestEncodeOrdersLeavesOutAddedColumns(t *testing.T) {
	t.Parallel()
	added := iceberg.NestedField{ID: 15, Name: "channel", Type: iceberg.PrimitiveTypes.String}
	schema, err := table.SchemaToArrowSchema(iceberg.NewSchema(0, append(OrdersSchema.Fields(), added)...), nil, true, false)
	must(t, err)
	columns := make([]arrow.Array, len(schema.Fields()))
	for i, f := range schema.Fields() {
		columns[i] = array.MakeArrayOfNull(memory.DefaultAllocator, f.Type, 1)
		defer columns[i].Release()
	}
	record := array.NewRecordBatch(schema, columns, 1)
	defer record.Release()
	body, err := encodeOrders(record)
	must(t, err)
	if strings.Contains(string(body), "channel") || !strings.Contains(string(body), "gift") {
		t.Fatal("the check must get the ten order fields and no other")
	}
}
