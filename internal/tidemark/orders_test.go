package tidemark

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

const goodOrder = `{"order_id":"o-1","customer_id":7,"status":"paid","currency":"EUR","amount":12.5,"quantity":2,` +
	`"ordered_at":"2026-12-23T10:00:00.123456+01:00","email":"a@example.com","coupon":null,"gift":false}`

func TestDecodeOrder(t *testing.T) {
	t.Parallel()
	o, err := decodeOrder([]byte(goodOrder), nil)
	must(t, err)
	at := time.Date(2026, 12, 23, 9, 0, 0, 123456000, time.UTC).UnixMicro()
	if o.orderID != "o-1" || o.customerID != 7 || *o.cents != 1250 || o.orderedAt != at || o.coupon != nil || o.gift {
		t.Fatalf("decoded %+v", o)
	}
	for _, trial := range []struct {
		amount string
		cents  int64
	}{{"0", 0}, {"-0.05", -5}, {"3", 300}, {"9999999999.99", 999999999999}} {
		o, err := decodeOrder([]byte(strings.Replace(goodOrder, "12.5", trial.amount, 1)), nil)
		must(t, err)
		if *o.cents != trial.cents {
			t.Fatalf("amount %s became %d cents", trial.amount, *o.cents)
		}
	}
	for _, optional := range []string{`"amount":12.5,`, `"coupon":null,`} {
		if _, err := decodeOrder([]byte(strings.Replace(goodOrder, optional, "", 1)), nil); err != nil {
			t.Fatalf("without %s: %v", optional, err)
		}
	}
	for _, trial := range []struct{ old, new, want string }{
		{goodOrder, "", "not a JSON object"},
		{goodOrder, "null", "not a JSON object"},
		{goodOrder, "[1]", "not a JSON object"},
		{goodOrder, goodOrder[:40], "malformed JSON"},
		{goodOrder, goodOrder + "{}", "data after"},
		{"o-1", "o-\xff", "not valid UTF-8"},
		{"o-1", `o-\ud800`, "order_id: holds a replacement character"},
		{`"o-1"`, "null", "order_id: missing or null"},
		{`"o-1"`, "5", "order_id: not a string"},
		{`"order_id":"o-1",`, "", "order_id: missing or null"},
		{`"order_id"`, `"Order_ID"`, "order_id: missing or null"},
		{`"gift":false`, `"gift":false,"gift":true`, `"gift" appears twice`},
		{`"gift":false`, `"gift":false,"channel":"web"`, `unknown field "channel"`},
		{`"gift":false`, `"gift":0`, "gift: not true or false"},
		{`"quantity":2`, `"quantity":2.0`, "quantity: not a 64-bit integer"},
		{`"quantity":2`, `"quantity":"2"`, "quantity: not a 64-bit integer"},
		{`"customer_id":7`, `"customer_id":9223372036854775808`, "customer_id: not a 64-bit integer"},
		{"12.5", "12.345", "amount: not a number"},
		{"12.5", "1e3", "amount: not a number"},
		{"12.5", "10000000000", "amount: not a number"},
		{"12.5", `"12.5"`, "amount: not a number"},
		{"123456+01:00", "1234567+01:00", "ordered_at: finer than a microsecond"},
		{"+01:00", "", "ordered_at: not an RFC 3339 time"},
	} {
		_, err := decodeOrder([]byte(strings.Replace(goodOrder, trial.old, trial.new, 1)), nil)
		if err == nil || !strings.Contains(err.Error(), trial.want) {
			t.Errorf("%q in place of %.20q: got %v, want %q", trial.new, trial.old, err, trial.want)
		}
	}
}

func TestSplitReleasesMemory(t *testing.T) {
	t.Parallel()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	schema, err := table.SchemaToArrowSchema(Schema, nil, true, false)
	must(t, err)
	b := newBatch(mem, schema, Limits{})
	defer b.builder.Release()
	for i, payload := range []string{goodOrder, "bad", goodOrder} {
		b.add(time.Now(), uint64(i+1), "s", time.Now(), nil, []byte(payload))
	}
	raw := b.take()
	defer raw.Release()
	good, bad, err := split(mem, raw, nil, "id", "")
	must(t, err)
	defer good.Release()
	defer bad.Release()
	if good.NumRows() != 2 || bad.NumRows() != 1 {
		t.Fatalf("split 3 rows into %d and %d", good.NumRows(), bad.NumRows())
	}
}

// newOrdersFixture has a typed destination, its table of rejected rows and
// batches of two.
func newOrdersFixture(t *testing.T) fixture {
	t.Helper()
	f := newMemoryFixture(t, 45*time.Second)
	f.ident = table.Identifier{f.ident[0], "orders"}
	f.opts.Orders = true
	_, err := f.cat.CreateTable(f.ctx, f.ident, OrdersSchema)
	must(t, err)
	_, err = f.cat.CreateTable(f.ctx, RejectedIdent(f.ident), RejectedSchema)
	must(t, err)
	return f
}

// orders publishes one message per letter: g parses, b does not, and n parses
// but has no amount.
func (f fixture) orders(pattern string) {
	f.t.Helper()
	for _, kind := range pattern {
		payload := strings.Replace(goodOrder, "o-1", uuid.NewString(), 1)
		if kind == 'b' {
			payload = strings.Replace(payload, `"quantity":2`, `"quantity":"two"`, 1)
		}
		if kind == 'n' {
			payload = strings.Replace(payload, `"amount":12.5`, `"amount":null`, 1)
		}
		f.send("orders", "application/json", []byte(payload))
	}
}

func (f fixture) loadRejected() *table.Table {
	f.t.Helper()
	tbl, err := f.cat.LoadTable(f.ctx, RejectedIdent(f.ident))
	must(f.t, err)
	return tbl
}

// requireOrders checks both tables against the pattern without using Verify's
// comparison, then requires Verify to agree.
func (f fixture) requireOrders(pattern string) {
	f.t.Helper()
	var good, bad []int64
	for i, kind := range pattern {
		if kind == 'g' {
			good = append(good, int64(i+1))
		} else {
			bad = append(bad, int64(i+1))
		}
	}
	f.requireSplit(good, bad)
}

func (f fixture) requireSplit(good, bad []int64) {
	f.t.Helper()
	accepted, err := scanMainSeqs(f.ctx, f.load())
	must(f.t, err)
	rejected, err := scanMainSeqs(f.ctx, f.loadRejected())
	must(f.t, err)
	if !slices.Equal(accepted, good) || !slices.Equal(rejected, bad) {
		f.t.Fatalf("accepted %v and rejected %v, want %v and %v", accepted, rejected, good, bad)
	}
	f.requireClean(1, uint64(len(good)+len(bad)))
	if v := f.verify(); v.Rejected != int64(len(bad)) {
		f.t.Fatalf("verify counts %d rejected rows, want %d", v.Rejected, len(bad))
	}
}

func TestOrders(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	var reports []Rejection
	f.opts.OnRejected = func(r Rejection) { reports = append(reports, r) }
	f.orders("bbgg")
	f.run()
	f.requireOrders("bbgg")
	f.orders("gbbbg")
	f.run()
	f.requireOrders("bbgggbbbg")
	var got []string
	for _, r := range reports {
		got = append(got, fmt.Sprintf("%d/%d %d-%d %s", r.Rows, r.Of, r.First, r.Last, r.Detail))
	}
	why := " quantity: not a 64-bit integer"
	if want := []string{"2/2 1-2" + why, "1/2 6-6" + why, "2/2 7-8" + why}; !slices.Equal(got, want) {
		t.Fatalf("reported %q, want %q", got, want)
	}
	for _, tbl := range []*table.Table{f.load(), f.loadRejected()} {
		if refs := stagingRefs(tbl); len(refs) != 0 {
			t.Fatalf("published stage refs were left behind: %v", refs)
		}
	}
}

// Every kind of batch must survive a commit whose result the writer never learns.
func TestOrdersUnclearCommit(t *testing.T) {
	t.Parallel()
	for _, batch := range []string{"gg", "gb", "bb"} {
		for name, mode := range map[string]fault{
			"applied_504": gatewayTimeout, "applied_closed": dropConnection, "applied_replayed": dropWithKeepAlive,
			"not_applied_504": timeoutBeforeForward, "not_applied_closed": dropBeforeForward,
		} {
			t.Run(batch+"_"+name, func(t *testing.T) {
				t.Parallel()
				f := newOrdersFixture(t)
				f.orders("gb")
				f.run()
				f.orders(batch + "gb")
				proxy := newCommitProxy(t, mode)
				rejected := int64(0)
				f.opts.OnRejected = func(r Rejection) { rejected += r.Rows }
				must(t, run(f.ctx, publisher{catalog: f.openCatalog(proxy.catalogURL), ident: f.ident}, f.stream, f.opts))
				select {
				case <-proxy.applied:
				case <-proxy.preemptedC:
				default:
					t.Fatal("the fault never happened")
				}
				f.requireOrders("gb" + batch + "gb")
				if want := int64(strings.Count(batch+"gb", "b")); rejected != want {
					t.Fatalf("reported %d rejected rows, want %d", rejected, want)
				}
			})
		}
	}
}

// A commit that arrives late must fail, whichever table it would move.
func TestOrdersDelayedCommit(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name    string
		pattern string
		change  func(*publisher)
		status  int
	}{
		{"accepted", "gggg", nil, http.StatusConflict},
		{"rejected", "bbbb", nil, http.StatusConflict},
		{"accepted_control", "gggg", func(w *publisher) { w.omitMainRequirement = true }, http.StatusOK},
		{"rejected_control", "bbbb", func(w *publisher) { w.omitRejectedRequirement = true }, http.StatusOK},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.orders(trial.pattern)
			proxy := newCommitProxy(t, holdBeforeForward)
			w := publisher{catalog: f.openCatalog(proxy.catalogURL), ident: f.ident}
			if trial.change != nil {
				trial.change(&w)
			}
			must(t, run(f.ctx, w, f.stream, f.opts))
			status, err := proxy.forwardSaved(f.ctx)
			must(t, err)
			if status != trial.status {
				t.Fatalf("late commit returned HTTP %d, want %d", status, trial.status)
			}
			if trial.change == nil {
				f.requireOrders(trial.pattern)
				return
			}
			moved := f.load()
			if trial.pattern[0] == 'b' {
				moved = f.loadRejected()
			}
			seqs, err := scanMainSeqs(f.ctx, moved)
			must(t, err)
			if !slices.Equal(seqs, []int64{1, 2}) {
				t.Fatalf("without the requirement the late commit left %v, want rows 3 and 4 lost", seqs)
			}
		})
	}
}

// A peer that rejects its whole batch moves only the table of rejected rows.
func TestOrdersPeerBetweenLoads(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name      string
		seed      string
		mainFirst bool
	}{{"first_batch", "", false}, {"later_batch", "gg", false}, {"control", "gg", true}} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.orders(trial.seed)
			f.run()
			f.orders("bb")
			loads := 0
			w := publisher{catalog: f.cat, ident: f.ident, loadMainFirst: trial.mainFirst, betweenLoads: func() {
				if loads++; loads == 2 { // the first load is the start of the run
					f.run()
				}
			}}
			must(t, run(f.ctx, w, f.stream, f.opts))
			if !trial.mainFirst {
				f.requireOrders(trial.seed + "bb")
				return
			}
			if v := f.verify(); !slices.Equal(v.Duplicate, []int64{3, 4}) {
				t.Fatalf("verify = %+v, want the control to store 3 and 4 twice", v)
			}
		})
	}
}

// A peer publishes the first two rows of a staged batch of five.
func TestOrdersPartialOverlap(t *testing.T) {
	t.Parallel()
	for _, pattern := range []string{"bbgbg", "ggbbb", "gbgbb"} {
		t.Run(pattern, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.orders(pattern)
			stop := errors.New("peer stops")
			attempts := 0
			w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
				if attempts++; attempts > 1 {
					return nil
				}
				batches := 0
				peer := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
					if batches++; batches > 1 {
						return stop
					}
					return nil
				}}
				if err := run(f.ctx, peer, f.stream, f.opts); !errors.Is(err, stop) {
					t.Errorf("peer ended with %v", err)
				}
				return nil
			}}
			opts := f.opts
			opts.Limits.Rows, opts.Limits.Age = 5, 10*time.Second
			reported := int64(0)
			opts.OnRejected = func(r Rejection) { reported += r.Rows }
			must(t, run(f.ctx, w, f.stream, opts))
			if attempts != 2 {
				t.Fatalf("publish made %d attempts, want two", attempts)
			}
			f.requireOrders(pattern)
			if want := int64(strings.Count(pattern[2:], "b")); reported != want {
				t.Fatalf("reported %d rejected rows, want its own %d", reported, want)
			}
		})
	}
}

func TestOrdersKill(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name string
		mode fault
	}{{"staged", holdBeforeForward}, {"applied", holdResponse}} {
		for _, pattern := range []string{"gbbbgg", "bbggbb"} {
			t.Run(trial.name+"_"+pattern, func(t *testing.T) {
				t.Parallel()
				f := newOrdersFixture(t)
				f.orders(pattern)
				proxy := newCommitProxy(t, trial.mode)
				proc := f.startCLI(proxy.port, "-orders", "-drain", "-batch-rows", "2")
				reached := proxy.held
				if trial.mode == holdResponse {
					reached = proxy.applied
				}
				select {
				case <-reached:
				case <-proc.done:
					t.Fatalf("writer exited early: %v\n%s", proc.err, proc.stderr.String())
				case <-f.ctx.Done():
					t.Fatal("the first publish never came")
				}
				if err := proc.kill(t); err == nil {
					t.Fatal("hard kill exited cleanly")
				}
				proxy.releaseHold()
				f.runCLIDrain("", "-orders", "-batch-rows", "2")
				f.requireOrders(pattern)
				if v := f.runCLIVerify(); !v.Clean() {
					t.Fatalf("verify = %+v", v)
				}
			})
		}
	}
}

func TestOrdersLog(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.orders("gbbbgg")
	proc := f.startCLI("", "-orders", "-drain", "-batch-rows", "2")
	must(t, proc.wait(t, 30*time.Second))
	for _, want := range []string{
		"rejected 1 of 2 rows, sequences 2 to 2, batch ", "rejected 2 of 2 rows, sequences 3 to 4, batch ",
		"first: quantity: not a 64-bit integer", "this run rejected 3 rows in 2 batches",
	} {
		if !strings.Contains(proc.stderr.String(), want) {
			t.Fatalf("no %q in the log:\n%s", want, proc.stderr.String())
		}
	}
}

func TestOrdersRefusals(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name   string
		change func(*fixture)
		want   string
	}{
		{"raw_writer", func(f *fixture) { f.opts.Orders = false }, "typed orders, not raw messages"},
		{"other_rejected_table", func(f *fixture) {
			f.editPosition(func(p *position) { p.Rejected = uuid.NewString() })
		}, "another table of rejected rows"},
		{"no_position", func(f *fixture) {
			f.changeProperties(table.NewRemovePropertiesUpdate([]string{positionKey}))
		}, "rejected rows exist but no tidemark.position"},
		{"version", func(f *fixture) {
			f.editPosition(func(p *position) { p.Rejected = "" })
		}, "invalid tidemark.position"},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.orders("bb")
			f.run()
			trial.change(&f)
			f.requireRefusal(trial.want)
		})
	}
	t.Run("raw_table", func(t *testing.T) {
		t.Parallel()
		f := newMemoryFixture(t, 45*time.Second)
		f.orders("g")
		f.run()
		_, err := f.cat.CreateTable(f.ctx, RejectedIdent(f.ident), RejectedSchema)
		must(t, err)
		f.opts.Orders = true
		f.requireRefusal("raw messages, not typed orders")
	})
}

// overwrite replaces what a table's main holds, keeping the position.
func (f fixture) overwrite(ident table.Identifier, record arrow.RecordBatch) {
	f.t.Helper()
	rows, err := array.NewRecordReader(record.Schema(), []arrow.RecordBatch{record})
	must(f.t, err)
	defer rows.Release()
	tbl, err := f.cat.LoadTable(f.ctx, ident)
	must(f.t, err)
	txn := tbl.NewTransaction()
	must(f.t, txn.Overwrite(f.ctx, rows, iceberg.Properties{}))
	_, err = txn.Commit(f.ctx)
	must(f.t, err)
}

func TestOrdersVerifyFindings(t *testing.T) {
	t.Parallel()
	for column, edit := range map[string][2]string{
		"order_id": {"", ""}, "customer_id": {`:7,`, `:8,`}, "status": {"paid", "Paid"}, "currency": {"EUR", "USD"},
		"amount": {"12.5", "12.51"}, "amount_null": {"12.5", "null"}, "quantity": {`:2,`, `:3,`},
		"ordered_at": {"123456", "123457"}, "email": {"a@", "b@"}, "coupon": {`"coupon":null`, `"coupon":""`},
		"gift": {"false", "true"}, "payload": {"two", "Two"},
	} {
		t.Run(column, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.orders("gb")
			f.run()
			f.requireOrders("gb")
			schema, err := table.SchemaToArrowSchema(Schema, nil, true, false)
			must(t, err)
			b := newBatch(memory.DefaultAllocator, schema, f.opts.Limits)
			defer b.builder.Release()
			for seq := uint64(1); seq <= 2; seq++ {
				msg, err := f.stream.GetMsg(f.ctx, seq)
				must(t, err)
				data := string(msg.Data)
				if edit[0] == "" {
					data = strings.Replace(data, `"order_id":"`, `"order_id":"x`, 1)
				} else {
					data = strings.Replace(data, edit[0], edit[1], 1)
				}
				b.add(time.Now(), seq, msg.Subject, msg.Time, msg.Header, []byte(data))
			}
			raw := b.take()
			defer raw.Release()
			good, bad, err := split(memory.DefaultAllocator, raw, nil, "id", "")
			must(t, err)
			defer good.Release()
			defer bad.Release()
			want := int64(1)
			if column == "payload" {
				want = 2
				f.overwrite(RejectedIdent(f.ident), bad)
			} else {
				f.overwrite(f.ident, good)
			}
			if v := f.verify(); !slices.Equal(v.Differing, []int64{want}) || len(v.Missing)+len(v.Extra)+len(v.Duplicate) != 0 {
				t.Fatalf("verify = %+v, want only sequence %d differing", v, want)
			}
		})
	}
	t.Run("both_tables_or_none", func(t *testing.T) {
		t.Parallel()
		f := newOrdersFixture(t)
		f.orders("gb")
		f.run()
		schema, err := table.SchemaToArrowSchema(Schema, nil, true, false)
		must(t, err)
		b := newBatch(memory.DefaultAllocator, schema, f.opts.Limits)
		defer b.builder.Release()
		msg, err := f.stream.GetMsg(f.ctx, 1)
		must(t, err)
		b.add(time.Now(), 1, msg.Subject, msg.Time, msg.Header, []byte("not an order"))
		raw := b.take()
		defer raw.Release()
		_, bad, err := split(memory.DefaultAllocator, raw, nil, "id", "")
		must(t, err)
		defer bad.Release()
		f.overwrite(RejectedIdent(f.ident), bad)
		if v := f.verify(); !slices.Equal(v.Duplicate, []int64{1}) || !slices.Equal(v.Missing, []int64{2}) {
			t.Fatalf("verify = %+v, want 1 in both tables and 2 in neither", v)
		}
	})
}

// beforeLoad runs once, before the given table is first loaded.
type beforeLoad struct {
	catalog.Catalog
	name string
	act  func()
}

func (c *beforeLoad) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	if c.act != nil && ident[len(ident)-1] == c.name {
		act := c.act
		c.act = nil
		act()
	}
	return c.Catalog.LoadTable(ctx, ident)
}

func TestOrdersVerifyBesideWriter(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.orders("gb")
	f.run()
	f.orders("bb")
	cat := &beforeLoad{f.cat, "orders_rejected", f.run}
	v, err := Verify(f.ctx, cat, f.ident, f.stream)
	must(t, err)
	if !v.Clean() || v.Last != 4 || v.Rejected != 3 {
		t.Fatalf("verify = %+v, want clean through 4 with 3 rejected", v)
	}
}

// Rows that only a peer published are the peer's to report.
func TestOrdersReportOwnBatchesOnly(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.orders("bb")
	peer := 0
	w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
		peer++
		f.run()
		return nil
	}}
	opts := f.opts
	opts.OnRejected = func(r Rejection) { t.Errorf("reported a peer's batch: %+v", r) }
	must(t, run(f.ctx, w, f.stream, opts))
	if peer != 1 {
		t.Fatalf("the peer ran %d times, want once", peer)
	}
	f.requireOrders("bb")
}
