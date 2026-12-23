// Command soak keeps a tidemark writer under steady load while the iceberg
// command expires snapshots on a schedule. It logs JSON lines and ends with a
// check of every row against the generator, since the stream no longer holds
// most messages by then.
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
	"strings"
	"time"

	"github.com/AndreaBozzo/tidemark/internal/drill"
	"github.com/AndreaBozzo/tidemark/internal/lab"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type config struct {
	Duration, Every, Outage time.Duration
	Keep                    string
	Rate, Payload, Rows     int
	MaxMsgs                 int64
	Binary, Iceberg         string
	KillAt                  []time.Duration
}

type sample struct {
	Kind      string  `json:"kind"`
	At        float64 `json:"at_s"`
	Lag       float64 `json:"lag_s"`
	Position  uint64  `json:"position"`
	Tail      uint64  `json:"tail"`
	Snapshots int     `json:"snapshots"`
	Refs      int     `json:"refs"`
	Load      float64 `json:"load_s"`
}

type event struct {
	Kind    string  `json:"kind"`
	At      float64 `json:"at_s"`
	Seconds float64 `json:"seconds,omitempty"`
	Note    string  `json:"note,omitempty"`
}

type audit struct {
	Kind      string `json:"kind"`
	Sent      uint64 `json:"sent"`
	Position  uint64 `json:"position"`
	Rows      int    `json:"rows"`
	Missing   int    `json:"missing"`
	Extra     int    `json:"extra"`
	Duplicate int    `json:"duplicate"`
	Differing int    `json:"differing"`
	Stops     int    `json:"unplanned_writer_stops"`
	Clean     bool   `json:"clean"`
}

func main() {
	var c config
	flag.DurationVar(&c.Duration, "duration", time.Hour, "time under load")
	flag.DurationVar(&c.Every, "expire-every", 2*time.Minute, "time between expiries")
	flag.StringVar(&c.Keep, "keep", "10m", "snapshot age to keep")
	flag.DurationVar(&c.Outage, "outage", 30*time.Second, "time down after each kill")
	killAt := flag.String("kill-at", "", "comma-separated times of the kills (default: one and two thirds of the duration)")
	flag.IntVar(&c.Rate, "rate", 4000, "messages per second")
	flag.IntVar(&c.Payload, "payload", 200, "padding bytes per message")
	flag.IntVar(&c.Rows, "batch-rows", 10000, "rows per batch")
	flag.Int64Var(&c.MaxMsgs, "max-msgs", 2_000_000, "messages the stream keeps")
	flag.StringVar(&c.Binary, "binary", "", "tidemark binary")
	flag.StringVar(&c.Iceberg, "iceberg", "", "iceberg binary from iceberg-go")
	flag.Parse()
	c.KillAt = []time.Duration{c.Duration / 3, 2 * c.Duration / 3}
	if *killAt != "" {
		c.KillAt = nil
		for _, text := range strings.Split(*killAt, ",") {
			at, err := time.ParseDuration(text)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
			c.KillAt = append(c.KillAt, at)
		}
	}
	clean, err := soak(c)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	if err != nil || !clean {
		os.Exit(1)
	}
}

func soak(c config) (clean bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), c.Duration+20*time.Minute)
	defer cancel()
	conn, err := nats.Connect(lab.NATSURL())
	if err != nil {
		return false, err
	}
	defer conn.Close()
	js, err := jetstream.New(conn, jetstream.WithPublishAsyncMaxPending(1<<15))
	if err != nil {
		return false, err
	}
	cfg := lab.Defaults()
	if err := cfg.Bootstrap(ctx); err != nil {
		return false, err
	}
	cat, err := cfg.Open(ctx)
	if err != nil {
		return false, err
	}
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	name, namespace, subject := "SOAK_"+id, "soak_"+id, "soak."+id
	ident := table.Identifier{namespace, "events"}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: name, Subjects: []string{subject}, Retention: jetstream.LimitsPolicy,
		Storage: jetstream.FileStorage, MaxMsgs: c.MaxMsgs,
	}); err != nil {
		return false, err
	}
	defer func() {
		tidy, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		err = errors.Join(err, js.DeleteStream(tidy, name))
	}()

	begin := time.Now()
	out := json.NewEncoder(os.Stdout)
	log := func(kind, note string, took time.Duration) {
		_ = out.Encode(event{kind, time.Since(begin).Seconds(), took.Seconds(), note})
	}
	log("start", namespace, 0)
	w, err := drill.Start(c.Binary, name, namespace, c.Rows)
	if err != nil {
		return false, err
	}
	defer func() { w.Kill() }()
	var l drill.Load
	loading, stopLoad := context.WithCancel(ctx)
	defer stopLoad()
	loaded := make(chan error, 1)
	go func() { loaded <- l.Run(loading, js, subject, c.Rate, c.Payload) }()

	type expiry struct {
		note string
		took time.Duration
	}
	expired := make(chan expiry, 1)
	expiring := false
	nextExpiry := begin.Add(c.Every)
	runExpiry := func() {
		start := time.Now()
		bounded, stop := context.WithTimeout(ctx, 5*time.Minute)
		defer stop()
		cmd := exec.CommandContext(bounded, c.Iceberg, "--uri", cfg.CatalogURL(), "--warehouse", "tidemark", "--output", "json",
			"expire-snapshots", namespace+".events", "--older-than", c.Keep, "--retain-last", "5", "--yes")
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		runErr := cmd.Run()
		var parsed struct {
			Count *int `json:"expired_snapshot_count"`
		}
		note := ""
		if decodeErr := json.Unmarshal(stdout.Bytes(), &parsed); runErr != nil || decodeErr != nil || parsed.Count == nil {
			text := stdout.String() + stderr.String()
			note = fmt.Sprintf("FAILED: %v: %s", runErr, text[:min(len(text), 600)])
		} else {
			note = fmt.Sprintf("expired %d", *parsed.Count)
		}
		expired <- expiry{note, time.Since(start)}
	}

	// Each kill lands between expiries, except the last, which waits for one.
	killAt := c.KillAt
	var downSince, restart time.Time
	var target uint64
	var stops int
	down, recovering, stopping := false, false, false
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return false, errors.New("soak hit its deadline")
		case err := <-loaded:
			if !stopping || err != nil {
				return false, fmt.Errorf("load stopped early: %w", err)
			}
			loaded = nil
			continue
		case e := <-expired:
			expiring = false
			log("expiry", e.note, e.took)
			continue
		case <-tick.C:
		}
		now := time.Now()
		elapsed := now.Sub(begin)
		if !down {
			select {
			case <-w.Done:
				stops++
				log("writer_stopped", strings.TrimSpace(w.Stderr.String()), 0)
				if stops > 20 {
					return false, errors.New("writer stopped by itself more than 20 times")
				}
				if w, err = drill.Start(c.Binary, name, namespace, c.Rows); err != nil {
					return false, err
				}
			default:
			}
		}
		if !expiring && !stopping && now.After(nextExpiry) {
			expiring = true
			nextExpiry = now.Add(c.Every)
			go runExpiry()
		}
		if len(killAt) > 0 && !down && !recovering && elapsed >= killAt[0] && expiring == (len(killAt) == 1) {
			killAt = killAt[1:]
			w.Kill()
			down, downSince = true, now
			log("kill", fmt.Sprintf("expiry running: %v", expiring), 0)
		}
		if down && now.Sub(downSince) >= c.Outage {
			target = l.Acked.Load()
			if w, err = drill.Start(c.Binary, name, namespace, c.Rows); err != nil {
				return false, err
			}
			down, recovering, restart = false, true, now
			log("restart", "", 0)
		}

		tail := l.Acked.Load()
		at := time.Now()
		tbl, err := cat.LoadTable(ctx, ident)
		if errors.Is(err, catalog.ErrNoSuchTable) || errors.Is(err, catalog.ErrNoSuchNamespace) {
			continue
		}
		if err != nil {
			return false, err
		}
		loadTime := time.Since(at).Seconds()
		pos, err := position(tbl)
		if err != nil {
			return false, err
		}
		lag := 0.0
		if sent, ok := l.Sent(pos + 1); ok {
			lag = max(0, at.Sub(sent).Seconds())
		}
		_ = out.Encode(sample{"sample", at.Sub(begin).Seconds(), lag, pos, tail,
			len(tbl.Metadata().Snapshots()), countRefs(tbl), loadTime})
		if recovering && pos >= target && lag <= 3 {
			recovering = false
			log("fresh_again", "", time.Since(restart))
		}
		if elapsed >= c.Duration && !stopping && !down {
			stopping = true
			stopLoad()
		}
		if stopping && loaded == nil && !expiring && pos == l.Acked.Load() {
			w.Kill()
			a, err := check(ctx, tbl, l.Acked.Load(), pos, subject)
			if err != nil {
				return false, err
			}
			a.Stops = stops
			return a.Clean, out.Encode(a)
		}
	}
}

func countRefs(tbl *table.Table) (n int) {
	for range tbl.Metadata().Refs() {
		n++
	}
	return n
}

func position(tbl *table.Table) (uint64, error) {
	raw, found := tbl.Properties()["tidemark.position"]
	if !found {
		return 0, nil
	}
	var p struct {
		Last uint64 `json:"last_sequence"`
	}
	err := json.Unmarshal([]byte(raw), &p)
	return p.Last, err
}

// check expects each sequence from 1 to sent once, holding the message the
// generator numbered sequence-1.
func check(ctx context.Context, tbl *table.Table, sent, pos uint64, subject string) (audit, error) {
	a := audit{Kind: "audit", Sent: sent, Position: pos}
	_, records, err := tbl.Scan(table.WithSelectedFields("stream_seq", "subject", "payload")).ToArrowRecords(ctx)
	if err != nil {
		return a, err
	}
	seen := make([]bool, sent+1)
	for record, err := range records {
		if err != nil {
			return a, err
		}
		subjects, subjectOK := record.Column(1).(array.StringLike)
		payloads, payloadOK := record.Column(2).(interface{ Value(int) []byte })
		if !subjectOK || !payloadOK {
			return a, fmt.Errorf("unexpected schema: %s", record.Schema())
		}
		for i, seq := range record.Column(0).(*array.Int64).Int64Values() {
			a.Rows++
			if seq < 1 || uint64(seq) > sent {
				a.Extra++
				continue
			}
			if seen[seq] {
				a.Duplicate++
			}
			seen[seq] = true
			prefix := []byte(fmt.Sprintf(`{"n":%d,"pad":"`, seq-1))
			body := payloads.Value(i)
			if subjects.Value(i) != subject || !bytes.HasPrefix(body, prefix) ||
				!bytes.HasSuffix(body, []byte(`x"}`)) {
				a.Differing++
			}
		}
		record.Release()
	}
	for _, ok := range seen[1:] {
		if !ok {
			a.Missing++
		}
	}
	a.Clean = a.Missing+a.Extra+a.Duplicate+a.Differing == 0 && pos == sent && uint64(a.Rows) == sent
	return a, nil
}
