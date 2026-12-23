// Command catchup measures how a tidemark writer recovers from an outage while
// messages keep arriving. It prints one JSON result.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/AndreaBozzo/tidemark/internal/drill"
	"github.com/AndreaBozzo/tidemark/internal/lab"
	"github.com/AndreaBozzo/tidemark/internal/tidemark"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type config struct {
	Rate      int           `json:"rate"`
	Payload   int           `json:"payload_bytes"`
	Warm      time.Duration `json:"warm_ns"`
	Outage    time.Duration `json:"outage_ns"`
	Tail      time.Duration `json:"tail_ns"`
	Fresh     time.Duration `json:"fresh_target_ns"`
	BatchRows int           `json:"batch_rows"`
	MaxMsgs   int64         `json:"max_msgs"`
	Orders    bool          `json:"orders,omitempty"`
	Policy    string        `json:"policy,omitempty"`
	Change    bool          `json:"schema_change,omitempty"`
	binary    string
}

// schemaChange describes a new field during the warm phase: at a third of it the
// orders get the field, at two thirds the table gets a column for it.
type schemaChange struct {
	FieldFrom     uint64 `json:"first_message_with_field"`
	ColumnAt      uint64 `json:"stream_tail_when_column_added"`
	RejectedRows  int    `json:"rows_rejected_for_field"`
	FirstRejected int64  `json:"first_rejected_for_field"`
	LastRejected  int64  `json:"last_rejected_for_field"`
}

type result struct {
	Config        config   `json:"config"`
	Outcome       string   `json:"outcome"`
	WriterError   string   `json:"writer_error,omitempty"`
	Sent          uint64   `json:"sent"`
	AchievedRate  float64  `json:"achieved_rate"`
	Backlog       uint64   `json:"backlog_at_restart"`
	FirstPublish  *float64 `json:"restart_to_first_publish_s"`
	Drained       *float64 `json:"restart_to_backlog_drained_s"`
	FreshAgain    *float64 `json:"restart_to_fresh_s"`
	SteadyLagP50  float64  `json:"steady_lag_p50_s"`
	SteadyLagMax  float64  `json:"steady_lag_max_s"`
	PeakLag       float64  `json:"peak_lag_s"`
	Snapshots     int      `json:"snapshots"`
	Position      uint64   `json:"position"`
	Rows          int      `json:"stopped_rows,omitempty"`
	Distinct      int      `json:"stopped_distinct_sequences,omitempty"`
	HighestRow    int64    `json:"stopped_highest_sequence,omitempty"`
	Missing       int      `json:"missing"`
	Extra         int      `json:"extra"`
	Duplicate     int      `json:"duplicate"`
	Differing     int      `json:"differing"`
	VerifySeconds float64  `json:"verify_s"`
	Rejected      int64    `json:"rejected,omitempty"`
	BadSent       int64    `json:"bad_orders_sent,omitempty"`

	Change *schemaChange `json:"schema_change,omitempty"`
}

func main() {
	var c config
	flag.IntVar(&c.Rate, "rate", 1000, "messages per second")
	flag.IntVar(&c.Payload, "payload", 200, "padding bytes per message")
	flag.DurationVar(&c.Warm, "warm", 15*time.Second, "load before the kill")
	flag.DurationVar(&c.Outage, "outage", 60*time.Second, "time the writer is down; zero runs a control")
	flag.DurationVar(&c.Tail, "tail", 20*time.Second, "load after the restart")
	flag.DurationVar(&c.Fresh, "fresh", 3*time.Second, "freshness target")
	flag.IntVar(&c.BatchRows, "batch-rows", 1000, "rows per batch")
	flag.Int64Var(&c.MaxMsgs, "max-msgs", -1, "stream limit; older messages expire")
	flag.StringVar(&c.binary, "binary", "", "tidemark binary")
	flag.BoolVar(&c.Orders, "orders", false, "send orders to a typed table")
	flag.StringVar(&c.Policy, "policy", "", "dataprof policy file; needs -orders")
	flag.BoolVar(&c.Change, "change", false, "add a field, then a column for it, during -warm; needs -orders")
	flag.Parse()
	if !c.Orders && (c.Policy != "" || c.Change) {
		fmt.Fprintln(os.Stderr, "-policy and -change need -orders")
		os.Exit(2)
	}
	r, err := measure(c)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(r)
	if r.Outcome != "converged" {
		os.Exit(1)
	}
}

func measure(c config) (r result, err error) {
	r.Config = c
	ctx, cancel := context.WithTimeout(context.Background(), c.Warm+c.Outage+c.Tail+6*time.Minute)
	defer cancel()
	conn, err := nats.Connect(lab.NATSURL())
	if err != nil {
		return r, err
	}
	defer conn.Close()
	js, err := jetstream.New(conn, jetstream.WithPublishAsyncMaxPending(1<<15))
	if err != nil {
		return r, err
	}
	cfg := lab.Defaults()
	if err := cfg.Bootstrap(ctx); err != nil {
		return r, err
	}
	cat, err := cfg.Open(ctx)
	if err != nil {
		return r, err
	}
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	name, namespace := "CATCHUP_"+id, "catchup_"+id
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: name, Subjects: []string{"catchup." + id}, Retention: jetstream.LimitsPolicy,
		Storage: jetstream.FileStorage, MaxMsgs: c.MaxMsgs,
	})
	if err != nil {
		return r, err
	}
	defer func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		err = errors.Join(err, js.DeleteStream(clean, name))
	}()

	var more []string
	if c.Orders {
		more = append(more, "-orders")
	}
	if c.Policy != "" {
		more = append(more, "-policy", c.Policy)
	}
	w, err := drill.Start(c.binary, name, namespace, c.BatchRows, more...)
	if err != nil {
		return r, err
	}
	defer func() { w.Kill() }()
	ident := table.Identifier{namespace, "events"}
	position := func() (uint64, int, error) {
		tbl, err := cat.LoadTable(ctx, ident)
		if errors.Is(err, catalog.ErrNoSuchTable) || errors.Is(err, catalog.ErrNoSuchNamespace) {
			return 0, 0, nil // the writer creates it
		}
		if err != nil {
			return 0, 0, err
		}
		raw, found := tbl.Properties()["tidemark.position"]
		if !found {
			return 0, 0, nil
		}
		var p struct {
			Last uint64 `json:"last_sequence"`
		}
		err = json.Unmarshal([]byte(raw), &p)
		return p.Last, len(tbl.Metadata().Snapshots()), err
	}

	var l drill.Load
	loading, stopLoad := context.WithCancel(ctx)
	defer stopLoad()
	loaded := make(chan error, 1)
	begin := time.Now()
	var fieldFrom atomic.Uint64 // first sequence with the new field
	if c.Orders {
		l.Body = func(n int) []byte {
			if c.Change && fieldFrom.Load() == 0 && time.Since(begin) >= c.Warm/3 {
				fieldFrom.Store(uint64(n) + 1)
			}
			return drill.Order(n, fieldFrom.Load() != 0)
		}
	}
	if c.Change {
		r.Change = &schemaChange{}
	}
	go func() { loaded <- l.Run(loading, js, "catchup."+id, c.Rate, c.Payload) }()

	const (
		warm = iota
		down
		back
		settle
	)
	phase, phaseStart := warm, begin
	var restart time.Time
	var target, before uint64
	var steady []float64
	since := func() *float64 { v := time.Since(restart).Seconds(); return &v }
	sample := time.NewTicker(200 * time.Millisecond)
	defer sample.Stop()
	for {
		select {
		case <-ctx.Done():
			r.Outcome = "not converged by the deadline"
			return r, nil
		case err := <-loaded:
			if phase != settle || err != nil {
				return r, fmt.Errorf("load stopped early: %w", err)
			}
			loaded = nil
		case <-w.Done:
			if phase != down {
				r.Outcome, r.WriterError = "writer stopped", strings.TrimSpace(w.Stderr.String())
				r.Position, r.Snapshots, err = position()
				r.Sent = l.Acked.Load()
				if err == nil {
					r.Rows, r.Distinct, r.HighestRow, err = countRows(ctx, cat, ident)
				}
				stopLoad()
				if loaded != nil {
					<-loaded
				}
				return r, err
			}
		case <-sample.C:
		}
		// Reading the tail before the position can only understate the position.
		tail := l.Acked.Load()
		at := time.Now()
		pos, snapshots, err := position()
		if err != nil {
			return r, err
		}
		lag := 0.0
		if sent, ok := l.Sent(pos + 1); ok {
			lag = max(0, at.Sub(sent).Seconds())
		}
		r.Position, r.Snapshots = pos, snapshots
		r.PeakLag = max(r.PeakLag, lag)
		switch phase {
		case warm:
			// Skip process start and table creation.
			if time.Since(phaseStart) > 5*time.Second {
				steady = append(steady, lag)
			}
			if c.Change && r.Change.ColumnAt == 0 && time.Since(phaseStart) >= 2*c.Warm/3 {
				if err := addColumn(ctx, cat, ident); err != nil {
					return r, err
				}
				r.Change.ColumnAt = l.Acked.Load()
			}
			if time.Since(phaseStart) >= c.Warm {
				if c.Outage == 0 {
					phase, phaseStart = back, time.Now()
					continue
				}
				phase, phaseStart = down, time.Now()
				w.Kill()
			}
		case down:
			if time.Since(phaseStart) >= c.Outage {
				restart = time.Now()
				target, before = l.Acked.Load(), pos
				r.Backlog = target - before
				if w, err = drill.Start(c.binary, name, namespace, c.BatchRows, more...); err != nil {
					return r, err
				}
				phase, phaseStart = back, time.Now()
			}
		case back:
			if c.Outage == 0 {
				steady = append(steady, lag)
			} else {
				if r.FirstPublish == nil && pos > before {
					r.FirstPublish = since()
				}
				if r.Drained == nil && pos >= target {
					r.Drained = since()
				}
				if r.Drained != nil && r.FreshAgain == nil && lag <= c.Fresh.Seconds() {
					r.FreshAgain = since()
				}
			}
			if time.Since(phaseStart) >= c.Tail && (c.Outage == 0 || r.FreshAgain != nil) {
				r.AchievedRate = float64(tail) / time.Since(begin).Seconds()
				stopLoad()
				phase = settle
			}
		case settle:
			if loaded == nil && pos == l.Acked.Load() {
				goto verify
			}
		}
	}
verify:
	r.Sent = l.Acked.Load()
	slices.Sort(steady)
	if n := len(steady); n > 0 {
		r.SteadyLagP50, r.SteadyLagMax = steady[n/2], steady[n-1]
	}
	checked := time.Now()
	v, err := tidemark.Verify(ctx, cat, ident, stream)
	if err != nil {
		return r, err
	}
	r.VerifySeconds = time.Since(checked).Seconds()
	r.Missing, r.Extra, r.Duplicate, r.Differing = len(v.Missing), len(v.Extra), len(v.Duplicate), len(v.Differing)
	r.Rejected = v.Rejected
	r.Outcome = "converged"
	if c.Orders {
		for n := range int(r.Sent) {
			if drill.BadOrder(n) {
				r.BadSent++
			}
		}
		want := r.BadSent
		if c.Change {
			r.Change.FieldFrom = fieldFrom.Load()
			bad := 0
			if err := r.Change.count(ctx, cat, tidemark.RejectedIdent(ident), &bad); err != nil {
				return r, err
			}
			want = int64(bad + r.Change.RejectedRows)
			if int64(bad) != r.BadSent {
				r.Outcome = "diverged"
			}
		}
		if r.Rejected != want {
			r.Outcome = "diverged"
		}
	}
	if !v.Clean() || v.First != 1 || v.Last != r.Sent {
		r.Outcome = "diverged"
	}
	return r, nil
}

// addColumn retries: the writer commits to the same table several times a second.
func addColumn(ctx context.Context, cat catalog.Catalog, ident table.Identifier) error {
	var failed error
	for range 10 {
		tbl, err := cat.LoadTable(ctx, ident)
		if err != nil {
			return err
		}
		txn := tbl.NewTransaction()
		update := txn.UpdateSchema(true, false).AddColumn([]string{"channel"}, iceberg.PrimitiveTypes.String, "", false, nil)
		if err := update.Commit(); err != nil {
			return err
		}
		if _, failed = txn.Commit(ctx); failed == nil {
			return nil
		}
	}
	return fmt.Errorf("add column: %w", failed)
}

// count separates the rows rejected for the new field from the bad orders.
func (s *schemaChange) count(ctx context.Context, cat catalog.Catalog, ident table.Identifier, bad *int) error {
	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return err
	}
	_, records, err := tbl.Scan(table.WithSelectedFields("stream_seq", "detail")).ToArrowRecords(ctx)
	if err != nil {
		return err
	}
	for record, err := range records {
		if err != nil {
			return err
		}
		seqs, details := record.Column(0).(*array.Int64), record.Column(1).(array.StringLike)
		for i := range seqs.Len() {
			if drill.BadOrder(int(seqs.Value(i)) - 1) {
				*bad++
				continue
			}
			if !strings.Contains(details.Value(i), `unknown field "channel"`) {
				return fmt.Errorf("sequence %d was rejected for %q", seqs.Value(i), details.Value(i))
			}
			s.RejectedRows++
			if s.FirstRejected == 0 || seqs.Value(i) < s.FirstRejected {
				s.FirstRejected = seqs.Value(i)
			}
			s.LastRejected = max(s.LastRejected, seqs.Value(i))
		}
		record.Release()
	}
	return nil
}

// countRows describes main after a stop, when expired messages can no longer be
// compared: an unbroken load has rows = distinct = highest = position.
func countRows(ctx context.Context, cat catalog.Catalog, ident table.Identifier) (rows, distinct int, highest int64, err error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return 0, 0, 0, err
	}
	_, records, err := tbl.Scan(table.WithSelectedFields("stream_seq")).ToArrowRecords(ctx)
	if err != nil {
		return 0, 0, 0, err
	}
	seen := make(map[int64]struct{})
	for record, err := range records {
		if err != nil {
			return 0, 0, 0, err
		}
		for _, seq := range record.Column(0).(*array.Int64).Int64Values() {
			rows++
			seen[seq] = struct{}{}
			highest = max(highest, seq)
		}
		record.Release()
	}
	return rows, len(seen), highest, nil
}
