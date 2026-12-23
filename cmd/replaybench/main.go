// Command replaybench measures what a replay costs a writer that is under load.
// Orders arrive with a field the table has no column for, the column is added,
// and the replay runs while more orders arrive. It prints one JSON result.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AndreaBozzo/tidemark/internal/drill"
	"github.com/AndreaBozzo/tidemark/internal/lab"
	"github.com/AndreaBozzo/tidemark/internal/tidemark"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type config struct {
	Rate       int     `json:"rate"`
	BatchRows  int     `json:"batch_rows"`
	CommitRows int     `json:"commit_rows"`
	Policy     string  `json:"policy,omitempty"`
	Reject     float64 `json:"reject_s"`
	Steady     float64 `json:"steady_s"`
	binary     string
}

type lag struct {
	P50 float64 `json:"p50_s"`
	P95 float64 `json:"p95_s"`
	Max float64 `json:"max_s"`
}

// lost counts the tries that a peer beat, and the most in a row.
type lost struct {
	Total int `json:"total"`
	InRow int `json:"most_in_a_row"`
}

func lostTries(log string) (l lost) {
	for _, m := range lostTry.FindAllStringSubmatch(log, -1) {
		n, _ := strconv.Atoi(m[1])
		l.Total++
		l.InRow = max(l.InRow, n)
	}
	return l
}

var lostTry = regexp.MustCompile(`lost try (\d+), trying again`)

type result struct {
	Config        config                `json:"config"`
	Clean         bool                  `json:"clean"`
	Sent          uint64                `json:"sent"`
	Replay        tidemark.ReplayResult `json:"replay"`
	ReplayError   string                `json:"replay_error,omitempty"`
	ReplaySeconds float64               `json:"replay_s"`
	ReplayCommits int                   `json:"replay_commits"`
	Before        lag                   `json:"lag_before"`
	During        lag                   `json:"lag_during"`
	After         lag                   `json:"lag_after"`
	WriterCommits int                   `json:"writer_commits_during"`
	ReplayLost    lost                  `json:"replay_lost_tries"`
	WriterLost    lost                  `json:"writer_lost_tries"`
}

func main() {
	var c config
	var reject, steady time.Duration
	flag.IntVar(&c.Rate, "rate", 4000, "orders per second")
	flag.IntVar(&c.BatchRows, "batch-rows", 10000, "rows per batch of the writer")
	flag.IntVar(&c.CommitRows, "commit-rows", 20000, "-commit-rows of the replay")
	flag.StringVar(&c.Policy, "policy", "", "dataprof policy file for both")
	flag.DurationVar(&reject, "reject", 40*time.Second, "time before the column is added")
	flag.DurationVar(&steady, "steady", 20*time.Second, "time to measure before and after the replay")
	flag.StringVar(&c.binary, "binary", "", "tidemark binary")
	flag.Parse()
	c.Reject, c.Steady = reject.Seconds(), steady.Seconds()
	r, err := measure(c, reject, steady)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(r)
	if !r.Clean || r.ReplayError != "" {
		os.Exit(1)
	}
}

func measure(c config, reject, steady time.Duration) (r result, err error) {
	r.Config = c
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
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
	name, namespace := "REPLAY_"+id, "replay_"+id
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: name, Subjects: []string{"replay." + id}, Retention: jetstream.LimitsPolicy, Storage: jetstream.FileStorage,
	})
	if err != nil {
		return r, err
	}
	defer func() {
		clean, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		err = errors.Join(err, js.DeleteStream(clean, name))
	}()
	ident := table.Identifier{namespace, "events"}
	more := []string{"-orders"}
	replayArgs := []string{"replay", "-namespace", namespace, "-table", "events", "-commit-rows", fmt.Sprint(c.CommitRows)}
	if c.Policy != "" {
		more = append(more, "-policy", c.Policy)
		replayArgs = append(replayArgs, "-policy", c.Policy)
	}
	w, err := drill.Start(c.binary, name, namespace, c.BatchRows, more...)
	if err != nil {
		return r, err
	}
	defer func() { w.Kill() }()
	l := drill.Load{Body: func(n int) []byte { return drill.Order(n, true) }}
	loading, stopLoad := context.WithCancel(ctx)
	defer stopLoad()
	loaded := make(chan error, 1)
	go func() { loaded <- l.Run(loading, js, "replay."+id, c.Rate, 0) }()

	// watch samples the lag until done, and returns the publishes it saw.
	watch := func(done <-chan struct{}) (lag, int, error) {
		var lags []float64
		commits, previous := 0, uint64(0)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return lag{}, 0, ctx.Err()
			case <-w.Done:
				return lag{}, 0, fmt.Errorf("the writer stopped: %s", strings.TrimSpace(w.Stderr.String()))
			case <-done:
				if len(lags) == 0 {
					return lag{}, 0, errors.New("no samples")
				}
				slices.Sort(lags)
				n := len(lags)
				return lag{lags[n/2], lags[n*95/100], lags[n-1]}, commits, nil
			case <-tick.C:
			}
			at := time.Now()
			pos, err := position(ctx, cat, ident)
			if err != nil {
				return lag{}, 0, err
			}
			behind := 0.0
			if sent, ok := l.Sent(pos + 1); ok {
				behind = max(0, at.Sub(sent).Seconds())
			}
			lags = append(lags, behind)
			if previous != 0 && pos > previous {
				commits++
			}
			previous = pos
		}
	}
	after := func(d time.Duration) <-chan struct{} {
		done := make(chan struct{})
		time.AfterFunc(d, func() { close(done) })
		return done
	}
	if _, _, err := watch(after(reject)); err != nil {
		return r, err
	}
	if err := addColumn(ctx, cat, ident); err != nil {
		return r, err
	}
	if _, _, err := watch(after(5 * time.Second)); err != nil {
		return r, err
	}
	if r.Before, _, err = watch(after(steady)); err != nil {
		return r, err
	}

	cmd := exec.CommandContext(ctx, c.binary, replayArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	start := time.Now()
	if err := cmd.Start(); err != nil {
		return r, err
	}
	finished := make(chan struct{})
	var replayErr error
	go func() {
		replayErr = cmd.Wait()
		r.ReplaySeconds = time.Since(start).Seconds()
		close(finished)
	}()
	if r.During, r.WriterCommits, err = watch(finished); err != nil {
		return r, err
	}
	if replayErr != nil {
		r.ReplayError = strings.TrimSpace(stderr.String())
	}
	r.ReplayCommits = strings.Count(stderr.String(), " moved ")
	if err := json.Unmarshal(stdout.Bytes(), &r.Replay); err != nil {
		return r, fmt.Errorf("replay printed %q: %w\n%s", stdout.String(), err, stderr.String())
	}
	if r.After, _, err = watch(after(steady)); err != nil {
		return r, err
	}
	stopLoad()
	if err := <-loaded; err != nil {
		return r, err
	}
	r.Sent = l.Acked.Load()
	for {
		pos, err := position(ctx, cat, ident)
		if err != nil {
			return r, err
		}
		if pos == r.Sent {
			break
		}
		select {
		case <-w.Done:
			return r, fmt.Errorf("the writer stopped: %s", strings.TrimSpace(w.Stderr.String()))
		case <-ctx.Done():
			return r, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	w.Kill()
	// The column is added under load too, so some of these may predate the replay.
	r.ReplayLost, r.WriterLost = lostTries(stderr.String()), lostTries(w.Stderr.String())
	v, err := tidemark.Verify(ctx, cat, ident, stream)
	if err != nil {
		return r, err
	}
	bad := int64(0)
	for n := range int(r.Sent) {
		if drill.BadOrder(n) {
			bad++
		}
	}
	// Without a replay error, only the orders that never parse are left.
	r.Clean = v.Clean() && v.First == 1 && v.Last == r.Sent && (r.ReplayError != "" || v.Rejected == bad)
	return r, nil
}

func position(ctx context.Context, cat catalog.Catalog, ident table.Identifier) (uint64, error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if errors.Is(err, catalog.ErrNoSuchTable) || errors.Is(err, catalog.ErrNoSuchNamespace) {
		return 0, nil // the writer creates it
	}
	if err != nil {
		return 0, err
	}
	raw, found := tbl.Properties()["tidemark.position"]
	if !found {
		return 0, nil
	}
	var p struct {
		Last uint64 `json:"last_sequence"`
	}
	err = json.Unmarshal([]byte(raw), &p)
	return p.Last, err
}

// addColumn retries: the writer commits to the same table.
func addColumn(ctx context.Context, cat catalog.Catalog, ident table.Identifier) error {
	var failed error
	for range 10 {
		tbl, err := cat.LoadTable(ctx, ident)
		if err != nil {
			return err
		}
		txn := tbl.NewTransaction()
		if err := txn.UpdateSchema(true, false).AddColumn([]string{"channel"}, iceberg.PrimitiveTypes.String, "", false, nil).Commit(); err != nil {
			return err
		}
		if _, failed = txn.Commit(ctx); failed == nil {
			return nil
		}
	}
	return fmt.Errorf("add column: %w", failed)
}
