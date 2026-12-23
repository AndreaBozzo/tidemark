package tidemark

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

var amountType = func() iceberg.DecimalType {
	t, err := iceberg.DecimalTypeOf(12, 2)
	if err != nil {
		panic(err)
	}
	return t
}()

// OrdersSchema holds order events parsed into typed columns.
var OrdersSchema = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "stream_seq", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 2, Name: "subject", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 3, Name: "published_at", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	iceberg.NestedField{ID: 4, Name: "content_type", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 5, Name: "order_id", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 6, Name: "customer_id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 7, Name: "status", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 8, Name: "currency", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 9, Name: "amount", Type: amountType},
	iceberg.NestedField{ID: 10, Name: "quantity", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	iceberg.NestedField{ID: 11, Name: "ordered_at", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	iceberg.NestedField{ID: 12, Name: "email", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 13, Name: "coupon", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 14, Name: "gift", Type: iceberg.PrimitiveTypes.Bool, Required: true},
)

// RejectedSchema holds messages kept out of the orders table, bytes unchanged.
var RejectedSchema = iceberg.NewSchema(0, append(Schema.Fields(),
	iceberg.NestedField{ID: 6, Name: "reason", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 7, Name: "detail", Type: iceberg.PrimitiveTypes.String, Required: true},
	iceberg.NestedField{ID: 8, Name: "batch_id", Type: iceberg.PrimitiveTypes.String, Required: true},
)...)

const (
	reasonPayload = "invalid_payload"
	reasonRule    = "failed_rule"
)

// RejectedIdent names the table that receives what ident refuses.
func RejectedIdent(ident table.Identifier) table.Identifier {
	out := append(table.Identifier(nil), ident...)
	out[len(out)-1] += "_rejected"
	return out
}

type order struct {
	orderID    string
	customerID int64
	status     string
	currency   string
	cents      *int64
	quantity   int64
	orderedAt  int64
	email      string
	coupon     *string
	gift       bool
	added      []any // one per added column; nil, string, int64 or bool
}

// addedColumns returns the columns a table has after those of OrdersSchema. The
// writer fills them from the fields of the same name, so a new field needs a new
// column and no new writer. They must be optional: older messages lack them.
func addedColumns(schema *iceberg.Schema) ([]iceberg.NestedField, error) {
	fields, want := schema.Fields(), OrdersSchema.Fields()
	for i, w := range want {
		if i >= len(fields) || fields[i].Name != w.Name || !fields[i].Type.Equals(w.Type) || (fields[i].Required && !w.Required) {
			return nil, fmt.Errorf("the orders table changed: column %d is not %s %s", i+1, w.Name, w.Type)
		}
	}
	added := fields[len(want):]
	for _, f := range added {
		switch f.Type.(type) {
		case iceberg.StringType, iceberg.Int64Type, iceberg.BooleanType:
		default:
			return nil, fmt.Errorf("the orders table changed: cannot fill %s of type %s, only string, long and boolean", f.Name, f.Type)
		}
		if f.Required {
			return nil, fmt.Errorf("the orders table changed: %s is required, and older messages do not have it", f.Name)
		}
	}
	return added, nil
}

var amountPattern = regexp.MustCompile(`^-?[0-9]{1,10}(\.[0-9]{1,2})?$`)

// decodeOrder accepts only what the typed columns can hold exactly. Anything
// else, unknown fields included, is an error, so nothing is dropped unnoticed.
func decodeOrder(payload []byte, added []iceberg.NestedField) (order, error) {
	var o order
	if !utf8.Valid(payload) {
		return o, errors.New("not valid UTF-8") // encoding/json would replace the bytes
	}
	dec := json.NewDecoder(bytes.NewReader(payload))
	if start, err := dec.Token(); err != nil || start != json.Delim('{') {
		return o, errors.New("not a JSON object")
	}
	fields := make(map[string]json.RawMessage, 10)
	for dec.More() {
		// Token reads keys exactly. Struct decoding ignores their case and lets
		// a repeated key win silently.
		key, err := dec.Token()
		if err != nil {
			return o, errors.New("malformed JSON")
		}
		name, _ := key.(string)
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return o, errors.New("malformed JSON")
		}
		if _, found := fields[name]; found {
			return o, fmt.Errorf("%.64q appears twice", name)
		}
		fields[name] = value
	}
	if _, err := dec.Token(); err != nil {
		return o, errors.New("malformed JSON")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return o, errors.New("data after the JSON object")
	}

	var failed error
	field := func(name string, required bool, parse func(raw string) error) {
		raw, found := fields[name]
		delete(fields, name)
		if failed != nil {
			return
		}
		if !found || string(raw) == "null" {
			if required {
				failed = fmt.Errorf("%s: missing or null", name)
			}
			return
		}
		if err := parse(string(raw)); err != nil {
			failed = fmt.Errorf("%s: %w", name, err)
		}
	}
	text := func(out *string) func(string) error {
		return func(raw string) error {
			if err := json.Unmarshal([]byte(raw), out); err != nil {
				return errors.New("not a string")
			}
			if strings.ContainsRune(*out, utf8.RuneError) {
				return errors.New("holds a replacement character") // also from a broken escape
			}
			return nil
		}
	}
	integer := func(out *int64) func(string) error {
		return func(raw string) (err error) {
			if *out, err = strconv.ParseInt(raw, 10, 64); err != nil {
				return errors.New("not a 64-bit integer")
			}
			return nil
		}
	}
	field("order_id", true, text(&o.orderID))
	field("customer_id", true, integer(&o.customerID))
	field("status", true, text(&o.status))
	field("currency", true, text(&o.currency))
	field("amount", false, func(raw string) error {
		if !amountPattern.MatchString(raw) {
			return errors.New("not a number with at most 10 digits and 2 decimals")
		}
		whole, decimals, _ := strings.Cut(raw, ".")
		cents, err := strconv.ParseInt(whole+(decimals + "00")[:2], 10, 64)
		o.cents = &cents
		return err
	})
	field("quantity", true, integer(&o.quantity))
	field("ordered_at", true, func(raw string) error {
		var s string
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			return errors.New("not a string")
		}
		at, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return errors.New("not an RFC 3339 time")
		}
		if at.Nanosecond()%1000 != 0 {
			return errors.New("finer than a microsecond")
		}
		o.orderedAt = at.UnixMicro()
		return nil
	})
	field("email", true, text(&o.email))
	field("coupon", false, func(raw string) error {
		o.coupon = new(string)
		return text(o.coupon)(raw)
	})
	boolean := func(out *bool) func(string) error {
		return func(raw string) error {
			if raw != "true" && raw != "false" {
				return errors.New("not true or false")
			}
			*out = raw == "true"
			return nil
		}
	}
	field("gift", true, boolean(&o.gift))
	o.added = make([]any, len(added))
	for i, column := range added {
		field(column.Name, false, func(raw string) (err error) {
			switch column.Type.(type) {
			case iceberg.StringType:
				var v string
				err = text(&v)(raw)
				o.added[i] = v
			case iceberg.Int64Type:
				var v int64
				err = integer(&v)(raw)
				o.added[i] = v
			default:
				var v bool
				err = boolean(&v)(raw)
				o.added[i] = v
			}
			return err
		})
	}
	if failed == nil {
		for name := range fields {
			return o, fmt.Errorf("unknown field %.64q", name)
		}
	}
	return o, failed
}

// split sends each raw row to exactly one of the two records. With broken rules,
// rows that parse are rejected too. A record without rows is nil. The caller
// releases both.
func split(mem memory.Allocator, raw arrow.RecordBatch, added []iceberg.NestedField, batchID, broken string) (accepted, rejected arrow.RecordBatch, err error) {
	orders := iceberg.NewSchema(0, append(OrdersSchema.Fields(), added...)...)
	goodSchema, err := table.SchemaToArrowSchema(orders, nil, true, false)
	if err != nil {
		return nil, nil, fmt.Errorf("build orders Arrow schema: %w", err)
	}
	badSchema, err := table.SchemaToArrowSchema(RejectedSchema, nil, true, false)
	if err != nil {
		return nil, nil, fmt.Errorf("build rejected Arrow schema: %w", err)
	}
	good, bad := array.NewRecordBuilder(mem, goodSchema), array.NewRecordBuilder(mem, badSchema)
	defer good.Release()
	defer bad.Release()
	sequences := raw.Column(0).(*array.Int64)
	subjects := raw.Column(1).(*array.String)
	times := raw.Column(2).(*array.Timestamp)
	types := raw.Column(3).(*array.String)
	payloads := raw.Column(4).(*array.Binary)
	source := func(fields []array.Builder, i int) {
		fields[0].(*array.Int64Builder).Append(sequences.Value(i))
		fields[1].(*array.StringBuilder).Append(subjects.Value(i))
		fields[2].(*array.TimestampBuilder).Append(times.Value(i))
		if types.IsNull(i) {
			fields[3].AppendNull()
		} else {
			fields[3].(*array.StringBuilder).Append(types.Value(i))
		}
	}
	for i := range int(raw.NumRows()) {
		o, err := decodeOrder(payloads.Value(i), added)
		if reason := reasonPayload; err != nil || broken != "" {
			detail := broken
			if err != nil {
				detail = err.Error()
			} else {
				reason = reasonRule
			}
			f := bad.Fields()
			source(f, i)
			f[4].(*array.BinaryBuilder).Append(payloads.Value(i))
			f[5].(*array.StringBuilder).Append(reason)
			f[6].(*array.StringBuilder).Append(detail)
			f[7].(*array.StringBuilder).Append(batchID)
			continue
		}
		f := good.Fields()
		source(f, i)
		f[4].(*array.StringBuilder).Append(o.orderID)
		f[5].(*array.Int64Builder).Append(o.customerID)
		f[6].(*array.StringBuilder).Append(o.status)
		f[7].(*array.StringBuilder).Append(o.currency)
		if o.cents == nil {
			f[8].AppendNull()
		} else {
			f[8].(*array.Decimal128Builder).Append(decimal128.FromI64(*o.cents))
		}
		f[9].(*array.Int64Builder).Append(o.quantity)
		f[10].(*array.TimestampBuilder).Append(arrow.Timestamp(o.orderedAt))
		f[11].(*array.StringBuilder).Append(o.email)
		if o.coupon == nil {
			f[12].AppendNull()
		} else {
			f[12].(*array.StringBuilder).Append(*o.coupon)
		}
		f[13].(*array.BooleanBuilder).Append(o.gift)
		for c, value := range o.added {
			switch v := value.(type) {
			case nil:
				f[14+c].AppendNull()
			case string:
				f[14+c].(*array.StringBuilder).Append(v)
			case int64:
				f[14+c].(*array.Int64Builder).Append(v)
			case bool:
				f[14+c].(*array.BooleanBuilder).Append(v)
			}
		}
	}
	if good.Field(0).Len() > 0 {
		accepted = good.NewRecordBatch()
	}
	if bad.Field(0).Len() > 0 {
		rejected = bad.NewRecordBatch()
	}
	return accepted, rejected, nil
}
