// Package drill holds the load generator and writer process that the
// measurement commands share.
package drill

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Load publishes at a fixed rate. It is the only producer, so message n has
// stream sequence n+1; every ack is checked against that.
type Load struct {
	mu    sync.Mutex
	times []time.Time
	Acked atomic.Uint64
	// Body makes the payload of message n. Nil sends a number and padding.
	Body func(n int) []byte
}

// Order is a typed order event of about 220 bytes. One in a thousand does not
// parse, so that most batches write to both tables, and 1% have no amount.
func Order(n int, channel bool) []byte {
	amount, quantity, extra := fmt.Sprintf("%d.%02d", n%500, n%100), "2", ""
	if n%100 == 7 {
		amount = "null"
	}
	if BadOrder(n) {
		quantity = `"two"`
	}
	if channel {
		extra = `,"channel":"web"`
	}
	return fmt.Appendf(nil, `{"order_id":"order-%012d","customer_id":%d,"status":"paid","currency":"EUR","amount":%s,"quantity":%s,`+
		`"ordered_at":"%s","email":"customer%d@example.com","coupon":null,"gift":false%s}`,
		n, n%9973, amount, quantity, time.Now().UTC().Format("2006-01-02T15:04:05.000000Z"), n%9973, extra)
}

func BadOrder(n int) bool { return n%1000 == 500 }

func (l *Load) Sent(seq uint64) (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if seq == 0 || seq > uint64(len(l.times)) {
		return time.Time{}, false
	}
	return l.times[seq-1], true
}

func (l *Load) Run(ctx context.Context, js jetstream.JetStream, subject string, rate, size int) error {
	futures := make(chan jetstream.PubAckFuture, 1<<16)
	done := make(chan error, 1)
	go func() {
		var want uint64
		var failed error
		for future := range futures {
			want++
			if failed != nil {
				continue
			}
			select {
			case ack := <-future.Ok():
				if ack.Sequence != want {
					failed = fmt.Errorf("message %d stored at sequence %d", want, ack.Sequence)
				}
				l.Acked.Store(ack.Sequence)
			case err := <-future.Err():
				failed = fmt.Errorf("publish message %d: %w", want, err)
			}
		}
		done <- failed
	}()
	body := l.Body
	if body == nil {
		pad := strings.Repeat("x", size)
		body = func(n int) []byte { return fmt.Appendf(nil, `{"n":%d,"pad":"%s"}`, n, pad) }
	}
	start := time.Now()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	var err error
loop:
	for n := 0; ; {
		select {
		case <-ctx.Done():
			break loop
		case <-tick.C:
		}
		for due := int(time.Since(start).Seconds() * float64(rate)); n < due; n++ {
			l.mu.Lock()
			l.times = append(l.times, time.Now())
			l.mu.Unlock()
			var future jetstream.PubAckFuture
			future, err = js.PublishAsync(subject, body(n))
			if err != nil {
				break loop
			}
			futures <- future
		}
	}
	close(futures)
	return errors.Join(err, <-done)
}

// Writer is a running tidemark process.
type Writer struct {
	cmd    *exec.Cmd
	Stderr strings.Builder
	Done   chan struct{}
	err    error
}

func Start(binary, stream, namespace string, rows int, more ...string) (*Writer, error) {
	w := &Writer{Done: make(chan struct{})}
	w.cmd = exec.Command(binary, "run", "-stream", stream, "-namespace", namespace, "-table", "events", "-batch-rows", fmt.Sprint(rows))
	w.cmd.Args = append(w.cmd.Args, more...)
	w.cmd.Stderr = &w.Stderr
	if err := w.cmd.Start(); err != nil {
		return nil, err
	}
	go func() { w.err = w.cmd.Wait(); close(w.Done) }()
	return w, nil
}

func (w *Writer) Kill() {
	_ = w.cmd.Process.Kill()
	<-w.Done
}
