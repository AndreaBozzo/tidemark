package tidemark

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go/table"
)

//go:embed gate.py
var gateSource string

const (
	gateAttempts = 3
	gateStart    = 2 * time.Minute // may include downloading dataprof
	gateTimeout  = 30 * time.Second
	gateGrace    = 5 * time.Second // the process should end itself first
)

var errPolicy = errors.New("policy refused")

// gate judges batches in a separate Python process that it keeps running.
// Only a decided failure is a rejection. A crash, a timeout or an undecided rule
// is an error, so that the writer stops with the position where it was.
type gate struct {
	source  string
	policy  []byte
	probes  [][]byte
	timeout time.Duration
	proc    *gateProcess
}

type gateProcess struct {
	cmd    *exec.Cmd
	in     io.WriteCloser
	out    io.Reader
	stderr *tail
}

type gateAnswer struct {
	Refused   string   `json:"refused"`
	Dataprof  string   `json:"dataprof"`
	Rows      int64    `json:"rows"`
	Failed    []string `json:"failed"`
	Undecided []string `json:"undecided"`
}

// The policy must decide both, so that no batch can be too small for it.
const (
	fullOrder = `{"order_id":"probe","customer_id":1,"status":"paid","currency":"EUR","amount":1.00,"quantity":1,` +
		`"ordered_at":"%s","email":"probe@example.com","coupon":"PROBE","gift":false}`
	sparseOrder = `{"order_id":"probe","customer_id":1,"status":"paid","currency":"EUR","quantity":1,` +
		`"ordered_at":"%s","email":"probe@example.com","gift":false}`
)

func openGate(ctx context.Context, source string, policy []byte, timeout time.Duration) (*gate, error) {
	g := &gate{source: source, policy: policy, timeout: timeout}
	schema, err := table.SchemaToArrowSchema(Schema, nil, true, false)
	if err != nil {
		return nil, fmt.Errorf("build Arrow schema: %w", err)
	}
	now := time.Now()
	for _, payload := range []string{fullOrder, sparseOrder} {
		b := newBatch(memory.DefaultAllocator, schema, Limits{})
		b.add(now, 1, "probe", now, nil, fmt.Appendf(nil, payload, now.UTC().Format("2006-01-02T15:04:05Z")))
		raw := b.take()
		b.builder.Release()
		accepted, rejected, err := split(memory.DefaultAllocator, raw, nil, "", "")
		raw.Release()
		if err != nil {
			return nil, err
		}
		if rejected != nil {
			return nil, errors.New("the probe order does not parse")
		}
		body, err := encodeOrders(accepted)
		accepted.Release()
		if err != nil {
			return nil, err
		}
		g.probes = append(g.probes, body)
	}
	return g, g.start(ctx)
}

func (g *gate) start(ctx context.Context) error {
	// uv resolves the pinned packages from its cache after the first time.
	cmd := exec.Command("uv", "run", "--isolated", "--no-project", "--python", "3.13",
		"--with", "dataprof==0.16.0", "--with", "pyarrow==27.0.0", "python", "-I", "-c", g.source, fmt.Sprint(g.timeout.Seconds()))
	p := &gateProcess{cmd: cmd, stderr: &tail{}}
	cmd.Stderr = p.stderr
	cmd.WaitDelay = time.Second
	var err error
	if p.in, err = cmd.StdinPipe(); err != nil {
		return err
	}
	if p.out, err = cmd.StdoutPipe(); err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start the dataprof check: %w", err)
	}
	g.proc = p
	answer, err := g.ask(ctx, gateStart, append([][]byte{g.policy}, g.probes...)...)
	if err != nil {
		return err
	}
	if answer.Refused != "" {
		g.close()
		return fmt.Errorf("%w: %s", errPolicy, answer.Refused)
	}
	return nil
}

func (g *gate) close() {
	if g.proc == nil {
		return
	}
	p := g.proc
	g.proc = nil
	_ = p.in.Close() // the process ends at the end of its input
	done := make(chan struct{})
	go func() { _ = p.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		_ = p.cmd.Process.Kill()
		<-done
	}
}

// ask sends frames and waits for one answer. After an error the process is gone.
func (g *gate) ask(ctx context.Context, timeout time.Duration, frames ...[]byte) (gateAnswer, error) {
	p := g.proc
	type outcome struct {
		answer gateAnswer
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		var o outcome
		o.err = func() error {
			for _, frame := range frames {
				if err := binary.Write(p.in, binary.BigEndian, uint64(len(frame))); err != nil {
					return fmt.Errorf("send to the dataprof check: %w", err)
				}
				if _, err := p.in.Write(frame); err != nil {
					return fmt.Errorf("send to the dataprof check: %w", err)
				}
			}
			var size uint64
			if err := binary.Read(p.out, binary.BigEndian, &size); err != nil {
				return fmt.Errorf("the dataprof check ended without an answer: %w", err)
			}
			body, err := io.ReadAll(io.LimitReader(p.out, int64(size)))
			if err == nil && uint64(len(body)) != size {
				err = io.ErrUnexpectedEOF
			}
			if err != nil {
				return fmt.Errorf("read the dataprof answer: %w", err)
			}
			return json.Unmarshal(body, &o.answer)
		}()
		done <- o
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var o outcome
	select {
	case o = <-done:
	case <-timer.C:
		o.err = fmt.Errorf("the dataprof check took longer than %s", timeout)
	case <-ctx.Done():
		o.err = ctx.Err()
	}
	if o.err != nil {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
		g.proc = nil
		if text := p.stderr.String(); text != "" {
			o.err = fmt.Errorf("%w\n%s", o.err, text)
		}
	}
	return o.answer, o.err
}

// check returns the broken rules, or nothing when the batch passed.
func (g *gate) check(ctx context.Context, orders arrow.RecordBatch) (string, error) {
	body, err := encodeOrders(orders)
	if err != nil {
		return "", err
	}
	var failures error
	for range gateAttempts {
		if g.proc == nil {
			if err := g.start(ctx); err != nil {
				failures = errors.Join(failures, err)
				if ctx.Err() != nil || errors.Is(err, errPolicy) {
					break
				}
				continue
			}
		}
		answer, err := g.ask(ctx, g.timeout+gateGrace, body)
		if err != nil {
			failures = errors.Join(failures, err)
			if ctx.Err() != nil {
				break
			}
			continue
		}
		if answer.Rows != orders.NumRows() {
			return "", fmt.Errorf("dataprof judged %d rows of %d", answer.Rows, orders.NumRows())
		}
		if len(answer.Failed) != 0 {
			return strings.Join(answer.Failed, "; "), nil
		}
		if len(answer.Undecided) != 0 {
			return "", fmt.Errorf("dataprof could not decide: %s", strings.Join(answer.Undecided, "; "))
		}
		return "", nil
	}
	return "", fmt.Errorf("check batch: %w", failures)
}

// encodeOrders leaves out the message columns. Rules are about orders, and with
// the stream sequence in every row no two rows would count as duplicates. It also
// leaves out added columns: the policy was tried on orders without them.
func encodeOrders(orders arrow.RecordBatch) ([]byte, error) {
	first := len(Schema.Fields()) - 1 // the payload's place
	end := len(OrdersSchema.Fields())
	schema := arrow.NewSchema(orders.Schema().Fields()[first:end], nil)
	fields := array.NewRecordBatch(schema, orders.Columns()[first:end], orders.NumRows())
	defer fields.Release()
	var body bytes.Buffer
	w := ipc.NewWriter(&body, ipc.WithSchema(schema))
	if err := errors.Join(w.Write(fields), w.Close()); err != nil {
		return nil, fmt.Errorf("encode batch for dataprof: %w", err)
	}
	return body.Bytes(), nil
}

// tail keeps the end of what a process wrote.
type tail struct {
	mu   sync.Mutex
	data []byte
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.data = append(t.data, p...)
	if extra := len(t.data) - 2000; extra > 0 {
		t.data = t.data[extra:]
	}
	return len(p), nil
}

func (t *tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(string(t.data))
}
