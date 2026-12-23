package tidemark

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AndreaBozzo/tidemark/internal/lab"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var labCatalog = sync.OnceValues(func() (*rest.Catalog, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cfg := lab.Defaults()
	if err := cfg.Bootstrap(ctx); err != nil {
		return nil, err
	}
	return cfg.Open(ctx)
})

type fixture struct {
	t      *testing.T
	ctx    context.Context
	cat    *rest.Catalog
	ident  table.Identifier
	js     jetstream.JetStream
	stream jetstream.Stream
	topic  string
	name   string
	opts   RunOptions
}

func newFixture(t *testing.T, retention jetstream.RetentionPolicy, maxMsgs int64) fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	t.Cleanup(cancel)
	cat, err := labCatalog()
	must(t, err)
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	ident := table.Identifier{"test_" + id, "messages"}
	must(t, cat.CreateNamespace(ctx, ident[:1], nil))
	_, err = cat.CreateTable(ctx, ident, Schema)
	must(t, err)
	conn, err := nats.Connect(lab.NATSURL(), nats.Timeout(3*time.Second))
	must(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	must(t, err)
	name := "TM_" + id
	topic := "tm." + id
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: name, Subjects: []string{topic + ".>"}, Retention: retention,
		Storage: jetstream.MemoryStorage, MaxMsgs: maxMsgs,
	})
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if err := js.DeleteStream(ctx, name); err != nil {
			t.Error(err)
		}
	})
	return fixture{t, ctx, cat, ident, js, stream, topic, name,
		RunOptions{Filter: ">", Drain: true, Limits: Limits{Rows: 2, Bytes: 4096, Age: 100 * time.Millisecond}}}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (f fixture) send(subject, contentType string, data []byte) {
	f.t.Helper()
	msg := &nats.Msg{Subject: f.topic + "." + subject, Data: data}
	if contentType != "" {
		msg.Header = nats.Header{"Content-Type": []string{contentType}}
	}
	_, err := f.js.PublishMsg(f.ctx, msg, jetstream.WithExpectStream(f.name))
	must(f.t, err)
}

func (f fixture) run() {
	f.t.Helper()
	must(f.t, Run(f.ctx, f.cat, f.ident, f.stream, f.opts))
}

func (f fixture) load() *table.Table {
	f.t.Helper()
	tbl, err := f.cat.LoadTable(f.ctx, f.ident)
	must(f.t, err)
	return tbl
}

func (f fixture) verify() Verification {
	f.t.Helper()
	result, err := Verify(f.ctx, f.cat, f.ident, f.stream)
	must(f.t, err)
	return result
}

func (f fixture) requireClean(first, last uint64) {
	f.t.Helper()
	v := f.verify()
	if !v.Clean() || v.First != first || v.Last != last {
		f.t.Fatalf("verify = %+v, want clean position %d to %d", v, first, last)
	}
}

func TestDrainRestart(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	for range 5 {
		f.send("data", "application/json", []byte(`{"ok":true}`))
	}
	f.run()
	tbl := f.load()
	if len(tbl.Metadata().Snapshots()) != 3 {
		t.Fatalf("got %d snapshots for five messages at two rows per batch", len(tbl.Metadata().Snapshots()))
	}
	for ref := range tbl.Metadata().Refs() {
		if ref != table.MainBranch {
			t.Fatalf("published stage ref %q was left behind", ref)
		}
	}
	f.requireClean(1, 5)
	for range 3 {
		f.send("data", "", []byte("more"))
	}
	f.run()
	f.requireClean(1, 8)
	main := *mainID(f.load())
	f.run()
	if *mainID(f.load()) != main {
		t.Fatal("a completed drain changed main")
	}
}

func TestFilterAndPayload(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.opts.Filter = f.topic + ".data.*"
	f.send("other", "", []byte("ignore"))
	f.run()
	f.requireClean(0, 0)
	f.send("data.one", "application/octet-stream", []byte{0xff, 0x00, 0x80})
	f.send("other", "", nil)
	f.send("data.two", "", nil)
	f.send("other", "", nil)
	f.run()
	f.requireClean(1, 4)
	f.send("data.one", "", []byte("not JSON"))
	f.send("other", "", nil)
	f.run()
	f.requireClean(1, 6)
}

func TestCleanStop(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.send("data", "", []byte("before stop"))
	opts := f.opts
	opts.Drain = false
	ctx, stop := context.WithCancel(f.ctx)
	defer stop()
	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = Run(ctx, f.cat, f.ident, f.stream, opts)
		close(done)
	}()
	defer func() {
		stop()
		select {
		case <-done:
		case <-f.ctx.Done():
			t.Error("writer did not stop by the deadline")
		}
	}()
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for f.load().CurrentSnapshot() == nil {
		select {
		case <-poll.C:
		case <-done:
			t.Fatalf("continuous writer stopped before publishing: %v", runErr)
		case <-f.ctx.Done():
			t.Fatal("the age limit did not flush an idle batch")
		}
	}
	stop()
	select {
	case <-done:
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("continuous writer stopped with %v", runErr)
		}
	case <-f.ctx.Done():
		t.Fatal("writer did not stop")
	}
	f.send("data", "", []byte("after stop"))
	f.run()
	f.requireClean(1, 2)
}

func TestDrainStartupBound(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.send("data", "", []byte("in bound"))
	w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
		f.send("data", "", []byte("beyond bound"))
		return nil
	}}
	must(t, run(f.ctx, w, f.stream, f.opts))
	f.requireClean(1, 1)
	f.run()
	f.requireClean(1, 2)
}

func TestRefusals(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name   string
		change func(fixture)
		want   string
	}{
		{"stream", func(f fixture) {
			f.editPosition(func(p *position) { p.Stream += "_elsewhere" })
		}, "position stream"},
		{"creation", func(f fixture) {
			f.editPosition(func(p *position) { p.Created = p.Created.Add(-time.Hour) })
		}, "stream creation time differs"},
		{"filter", func(f fixture) {
			f.editPosition(func(p *position) { p.Filter = f.topic + ".other" })
		}, "position filter"},
		{"malformed", func(f fixture) {
			f.changeProperties(table.NewSetPropertiesUpdate(iceberg.Properties{positionKey: "{"}))
		}, "decode tidemark.position"},
		{"invalid", func(f fixture) {
			f.editPosition(func(p *position) { p.Version++ })
		}, "invalid tidemark.position"},
		{"no_position", func(f fixture) {
			f.changeProperties(table.NewRemovePropertiesUpdate([]string{positionKey}))
		}, "main has a snapshot but no tidemark.position"},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, jetstream.LimitsPolicy, -1)
			f.send("data", "", nil)
			f.run()
			trial.change(f)
			f.requireRefusal(trial.want)
		})
	}
	t.Run("no_main", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, jetstream.LimitsPolicy, -1)
		info, err := f.stream.Info(f.ctx)
		must(t, err)
		f.setPosition(position{1, f.name, info.Created, f.opts.Filter, 1, 1, ""})
		f.requireRefusal("tidemark.position exists without a main snapshot")
	})
	t.Run("front_expiry", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, jetstream.LimitsPolicy, 1)
		f.send("data", "", nil)
		f.run()
		f.send("data", "", nil)
		f.send("data", "", nil)
		f.requireRefusal("stream starts at 3 after the next sequence 2")
	})
	for _, retention := range []jetstream.RetentionPolicy{jetstream.WorkQueuePolicy, jetstream.InterestPolicy} {
		t.Run(retention.String(), func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, retention, -1)
			f.requireRefusal("require limits retention")
		})
	}
}

func (f fixture) requireRefusal(want string) {
	f.t.Helper()
	before := f.load().MetadataLocation()
	err := Run(f.ctx, f.cat, f.ident, f.stream, f.opts)
	if err == nil || !strings.Contains(err.Error(), want) {
		f.t.Fatalf("run error = %v, want refusal containing %q", err, want)
	}
	if f.load().MetadataLocation() != before {
		f.t.Fatal("refusal changed the table")
	}
}

func (f fixture) changeProperties(update table.Update) {
	f.t.Helper()
	requirements := []table.Requirement{table.AssertTableUUID(f.load().Metadata().TableUUID())}
	_, _, err := f.cat.CommitTable(f.ctx, f.ident, requirements, []table.Update{update})
	must(f.t, err)
}

func (f fixture) setPosition(p position) {
	f.t.Helper()
	raw, err := json.Marshal(p)
	must(f.t, err)
	f.changeProperties(table.NewSetPropertiesUpdate(iceberg.Properties{positionKey: string(raw)}))
}

func (f fixture) editPosition(edit func(*position)) {
	f.t.Helper()
	p, err := readPosition(f.load())
	must(f.t, err)
	edit(p)
	f.setPosition(*p)
}

func TestOtherMainCommit(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.send("data", "", []byte("first"))
	f.run()
	firstPosition := f.load().Properties()[positionKey]
	peer := f.rewriteMain([]uint64{1}, 0)
	if peer.Properties()[positionKey] != firstPosition {
		t.Fatal("the other main commit lost the position")
	}
	f.send("data", "", []byte("second"))
	f.run()
	f.requireClean(1, 2)
}

func TestPublishConflict(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.send("data", "", []byte("first"))
	f.run()
	f.send("data", "", []byte("second"))
	var attempts int
	var peerID int64
	w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
		attempts++
		if attempts == 1 {
			peerID = *mainID(f.rewriteMain([]uint64{1}, 0))
		}
		return nil
	}}
	var lost []int
	f.opts.OnRetry = func(n int, _ error) { lost = append(lost, n) }
	must(t, run(f.ctx, w, f.stream, f.opts))
	if len(lost) != 1 || lost[0] != 1 {
		t.Fatalf("reported lost tries %v, want the first", lost)
	}
	parent := f.load().CurrentSnapshot().ParentSnapshotID
	if attempts != 2 {
		t.Fatalf("publish made %d attempts, want two", attempts)
	}
	if parent == nil || *parent != peerID {
		t.Fatalf("publish did not use peer snapshot %d as its parent", peerID)
	}
	f.requireClean(1, 2)
}

func TestIgnorePositionControl(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.send("data", "", []byte("one"))
	f.send("data", "", []byte("two"))
	f.run()
	f.requireClean(1, 2)
	tbl := f.load()
	p, err := readPosition(tbl)
	must(t, err)
	w := publisher{catalog: f.cat, ident: f.ident, uuid: tbl.Metadata().TableUUID()}
	// Start at first instead of running the resume check.
	must(t, w.consume(f.ctx, f.stream, p.Last, f.opts, *p, p.First))
	result := f.verify()
	if !slices.Equal(result.Duplicate, []int64{1, 2}) || len(result.Missing)+len(result.Differing)+len(result.Extra) != 0 {
		t.Fatalf("replayed rows yielded %+v", result)
	}
}

func TestVerifyFindings(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.opts.Filter = f.topic + ".data"
	for _, subject := range []string{"data", "data", "data", "other", "data"} {
		f.send(subject, "", []byte("original"))
	}
	f.run()
	f.requireClean(1, 5)
	f.rewriteMain([]uint64{2, 2, 3, 4, 5}, 3)
	v := f.verify()
	if !slices.Equal(v.Missing, []int64{1}) || !slices.Equal(v.Duplicate, []int64{2}) ||
		!slices.Equal(v.Differing, []int64{3}) || !slices.Equal(v.Extra, []int64{4}) {
		t.Fatalf("verify findings = %+v", v)
	}
}

// Rows on main past the stored position mean a commit moved main without it.
func TestVerifyBeyondPosition(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.send("data", "", []byte("one"))
	f.run()
	f.send("data", "", []byte("two"))
	f.rewriteMain([]uint64{1, 2}, 0)
	if v := f.verify(); !slices.Equal(v.Extra, []int64{2}) {
		t.Fatalf("verify = %+v, want sequence 2 reported as extra", v)
	}
}

// A writer that started after the front expired must not move the position
// over messages an earlier writer has read but not yet published.
func TestColdStartGap(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, 2)
	f.send("data", "", []byte("one"))
	f.send("data", "", []byte("two"))
	var peer sync.Once
	late := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
		peer.Do(func() {
			info, err := f.stream.Info(f.ctx)
			must(t, err)
			f.rewriteMain([]uint64{3}, 0)
			f.setPosition(position{1, f.name, info.Created, f.opts.Filter, 1, 1, ""})
		})
		return nil
	}}
	f.send("data", "", []byte("three"))
	f.send("data", "", []byte("four"))
	err := run(f.ctx, late, f.stream, f.opts)
	if err == nil || !strings.Contains(err.Error(), "gap") {
		p, _ := readPosition(f.load())
		t.Fatalf("run error = %v, position %+v: sequence 2 was skipped", err, p)
	}
}

// A peer publishes the first two rows of this writer's staged batch of five.
// The retry must publish only the other three.
func TestPartialOverlap(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.opts.Limits.Rows = 5
	f.opts.Limits.Age = 10 * time.Second
	for range 5 {
		f.send("data", "", []byte("row"))
	}
	info, err := f.stream.Info(f.ctx)
	must(t, err)
	attempts := 0
	w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
		attempts++
		if attempts == 1 {
			f.rewriteMain([]uint64{1, 2}, 0)
			f.setPosition(position{1, f.name, info.Created, f.opts.Filter, 1, 2, ""})
		}
		return nil
	}}
	must(t, run(f.ctx, w, f.stream, f.opts))
	if attempts != 2 {
		t.Fatalf("publish made %d attempts, want two", attempts)
	}
	f.requireClean(1, 5)
}

func (f fixture) rewriteMain(sequences []uint64, alter uint64) *table.Table {
	f.t.Helper()
	schema, err := table.SchemaToArrowSchema(Schema, nil, true, false)
	must(f.t, err)
	b := newBatch(memory.DefaultAllocator, schema, f.opts.Limits)
	defer b.builder.Release()
	for _, seq := range sequences {
		msg, err := f.stream.GetMsg(f.ctx, seq)
		must(f.t, err)
		data := msg.Data
		if seq == alter {
			data = []byte("altered")
		}
		b.add(time.Now(), seq, msg.Subject, msg.Time, msg.Header, data)
	}
	record := b.take()
	defer record.Release()
	rows, err := array.NewRecordReader(schema, []arrow.RecordBatch{record})
	must(f.t, err)
	defer rows.Release()
	txn := f.load().NewTransaction()
	must(f.t, txn.Overwrite(f.ctx, rows, nil))
	result, err := txn.Commit(f.ctx)
	must(f.t, err)
	return result
}
