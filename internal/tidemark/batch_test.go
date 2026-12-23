package tidemark

import (
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go/table"
)

func TestBatchLimits(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name   string
		limits Limits
		check  func(*testing.T, *batch, time.Time)
	}{
		{"rows", Limits{2, 1024, time.Second}, func(t *testing.T, b *batch, now time.Time) {
			if b.full() {
				t.Fatal("one row reached a two-row limit")
			}
			b.add(now, 2, "s", now, nil, nil)
			if !b.full() {
				t.Fatal("two rows did not reach the row limit")
			}
		}},
		{"bytes", Limits{10, 34, time.Second}, func(t *testing.T, b *batch, now time.Time) {
			size := rowBytes("s", nil, nil)
			if b.full() || b.wouldExceed(size) || !b.wouldExceed(size+1) {
				t.Fatal("byte limit failed to distinguish exact fit from overflow")
			}
			b.add(now, 2, "s", now, nil, nil)
			if !b.full() {
				t.Fatal("exact fit did not reach the byte limit")
			}
		}},
		{"age", Limits{10, 1024, time.Millisecond}, func(t *testing.T, b *batch, now time.Time) {
			b.add(now.Add(500*time.Microsecond), 2, "s", now, nil, nil)
			if b.expired(now.Add(999*time.Microsecond)) || !b.expired(now.Add(time.Millisecond)) {
				t.Fatal("age limit did not use the first row's deadline")
			}
		}},
		{"oversize", Limits{10, 16, time.Second}, func(t *testing.T, b *batch, _ time.Time) {
			if !b.full() {
				t.Fatal("an oversized message must close its own batch")
			}
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			t.Cleanup(func() { mem.AssertSize(t, 0) })
			schema, err := table.SchemaToArrowSchema(Schema, nil, true, false)
			if err != nil {
				t.Fatal(err)
			}
			b := newBatch(mem, schema, trial.limits)
			defer b.builder.Release()
			now := time.Now()
			if b.wouldExceed(1 << 20) {
				t.Fatal("empty batch refused an oversized message")
			}
			b.add(now, 1, "s", now, nil, nil)
			trial.check(t, b, now)
			rows := b.take()
			defer rows.Release()
			if !b.empty() || b.full() || b.expired(now) || b.bytes != 0 {
				t.Fatal("taking a batch left its limits active")
			}
			if rows.Column(4).IsNull(0) || len(rows.Column(4).(*array.Binary).Value(0)) != 0 {
				t.Fatal("empty payload became null")
			}
			// Also exercise dropping an open batch.
			b.add(now, 3, "s", now, nil, []byte{0xff})
		})
	}
}
