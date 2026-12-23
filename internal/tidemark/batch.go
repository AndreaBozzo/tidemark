package tidemark

import (
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/nats-io/nats.go"
)

var Schema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "stream_seq", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "subject", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 3, Name: "published_at", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	iceberg.NestedField{ID: 4, Name: "content_type", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 5, Name: "payload", Type: iceberg.PrimitiveTypes.Binary, Required: true},
)

type Limits struct {
	Rows  int
	Bytes int
	Age   time.Duration
}

type batch struct {
	builder  *array.RecordBuilder
	limits   Limits
	deadline time.Time
	bytes    int
}

func newBatch(mem memory.Allocator, schema *arrow.Schema, limits Limits) *batch {
	return &batch{builder: array.NewRecordBuilder(mem, schema), limits: limits}
}

func (b *batch) empty() bool { return b.builder.Field(0).Len() == 0 }

// Count the stored field values, excluding Arrow buffers and offset overhead.
func rowBytes(subject string, header nats.Header, payload []byte) int {
	return 16 + len(subject) + len(header.Get("Content-Type")) + len(payload)
}

func (b *batch) wouldExceed(size int) bool {
	return !b.empty() && size > b.limits.Bytes-b.bytes
}

func (b *batch) add(now time.Time, seq uint64, subject string, published time.Time, header nats.Header, payload []byte) {
	if b.empty() {
		b.deadline = now.Add(b.limits.Age)
	}
	fields := b.builder.Fields()
	fields[0].(*array.Int64Builder).Append(int64(seq))
	fields[1].(*array.StringBuilder).Append(subject)
	fields[2].(*array.TimestampBuilder).Append(arrow.Timestamp(published.UnixMicro()))
	types := header.Values("Content-Type")
	if len(types) == 0 {
		fields[3].AppendNull()
	} else {
		fields[3].(*array.StringBuilder).Append(types[0])
	}
	fields[4].(*array.BinaryBuilder).Append(payload)
	b.bytes += rowBytes(subject, header, payload)
}

func (b *batch) full() bool {
	return b.builder.Field(0).Len() >= b.limits.Rows || b.bytes >= b.limits.Bytes
}

func (b *batch) expired(now time.Time) bool {
	return !b.empty() && !now.Before(b.deadline)
}

func (b *batch) take() arrow.RecordBatch {
	b.bytes = 0
	b.deadline = time.Time{}
	return b.builder.NewRecordBatch()
}
