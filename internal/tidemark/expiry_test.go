package tidemark

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func (f fixture) sendMany(subject string, n int) {
	f.t.Helper()
	for range n {
		f.send(subject, "", []byte("x"))
	}
}

// expire removes everything below keep, as age or size limits would.
func (f fixture) expire(keep uint64) {
	f.t.Helper()
	must(f.t, f.stream.Purge(f.ctx, jetstream.WithPurgeSequence(keep)))
}

// requirePrefix checks that main holds exactly 1..position, all below limit.
func (f fixture) requirePrefix(limit uint64) {
	f.t.Helper()
	tbl := f.load()
	p, err := readPosition(tbl)
	must(f.t, err)
	seqs, err := scanMainSeqs(f.ctx, tbl)
	must(f.t, err)
	if p == nil || p.Last >= limit || uint64(len(seqs)) != p.Last {
		f.t.Fatalf("position %+v with %d rows, want an unbroken prefix below %d", p, len(seqs), limit)
	}
	for i, seq := range seqs {
		if seq != int64(i+1) {
			f.t.Fatalf("row %d has sequence %d", i, seq)
		}
	}
}

func requireExpired(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("got error %v, want expired messages to stop the writer", err)
	}
}

// The broker skips expired messages without an error, so the writer must notice.
func TestExpiryWhileRunning(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name  string
		drain bool
		keep  uint64
		after int
	}{
		{"drain", true, 150, 0},
		{"continuous", false, 150, 0},
		{"everything_then_new", true, 201, 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, jetstream.LimitsPolicy, -1)
			f.opts.Drain = trial.drain
			f.sendMany("data", 200)
			done := false
			w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
				if !done {
					done = true
					f.expire(trial.keep)
					f.sendMany("data", trial.after)
				}
				return nil
			}}
			requireExpired(t, run(f.ctx, w, f.stream, f.opts))
			f.requirePrefix(trial.keep)
		})
	}
}

func TestExpiryBeforeDrainConsumer(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.sendMany("data", 2)
	f.run()
	f.sendMany("data", 3)
	p, err := readPosition(f.load())
	must(t, err)
	// The front expires after run read the stream info.
	f.expire(6)
	w := publisher{catalog: f.cat, ident: f.ident, uuid: f.load().Metadata().TableUUID()}
	requireExpired(t, w.consume(f.ctx, f.stream, 5, f.opts, *p, 3))
	f.requirePrefix(3)
}

// An empty table owes nothing yet: it starts at the first message it reaches.
func TestFreshStartOnMovingFront(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	f.sendMany("data", 60)
	info, err := f.stream.Info(f.ctx)
	must(t, err)
	f.expire(50)
	w := publisher{catalog: f.cat, ident: f.ident, uuid: f.load().Metadata().TableUUID()}
	known := position{Version: 1, Stream: f.name, Created: info.Created, Filter: ">", First: 1}
	must(t, w.consume(f.ctx, f.stream, 60, f.opts, known, 1))
	f.requireClean(50, 60)
}

// Messages outside the filter may expire while a caught-up writer waits.
func TestQuietFilter(t *testing.T) {
	t.Parallel()
	f := newMemoryFixture(t, 50*time.Second)
	f.opts.Drain = false
	f.opts.Filter = f.topic + ".data"
	f.send("data", "", nil)
	f.sendMany("other", 5)
	ctx, stop := context.WithCancel(f.ctx)
	defer stop()
	caught := make(chan uint64, 16)
	w := publisher{catalog: f.cat, ident: f.ident, onCaughtUp: func(seq uint64) { caught <- seq }}
	done := make(chan error, 1)
	go func() { done <- run(ctx, w, f.stream, f.opts) }()
	select {
	case seq := <-caught:
		if seq != 6 {
			t.Fatalf("caught up to %d, want 6", seq)
		}
	case err := <-done:
		t.Fatal(err)
	case <-f.ctx.Done():
		t.Fatal("writer never reported being caught up")
	}
	f.expire(7)
	f.send("data", "", nil)
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for {
		p, err := readPosition(f.load())
		must(t, err)
		if p != nil && p.Last == 7 {
			break
		}
		select {
		case <-poll.C:
		case err := <-done:
			t.Fatalf("writer stopped: %v", err)
		case <-f.ctx.Done():
			t.Fatal("message after the quiet period was not published")
		}
	}
	stop()
	<-done
}

// An empty backlog is no proof of delivery when it emptied by expiring.
func TestCaughtUpNeedsRetainedFront(t *testing.T) {
	t.Parallel()
	f := newFixture(t, jetstream.LimitsPolicy, -1)
	consumer, err := f.stream.OrderedConsumer(f.ctx, jetstream.OrderedConsumerConfig{
		DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: 1,
	})
	must(t, err)
	through, err := caughtUp(f.ctx, f.stream, consumer, 1, jetstream.MsgMetadata{})
	must(t, err)
	if through != 0 {
		t.Fatalf("empty stream caught up to %d", through)
	}
	f.sendMany("data", 3)
	f.expire(4)
	info, err := consumer.Info(f.ctx)
	must(t, err)
	if info.NumPending != 0 {
		t.Fatalf("%d pending after expiry, the test needs none", info.NumPending)
	}
	through, err = caughtUp(f.ctx, f.stream, consumer, 1, jetstream.MsgMetadata{})
	must(t, err)
	if through != 0 {
		t.Fatalf("caught up to %d over expired messages", through)
	}
}
