// Command gatebench times a dataprof check of typed Arrow batches in a
// separate long-lived process, transfer included.
package main

import (
	"bytes"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/google/uuid"
)

//go:embed worker.py
var worker string

const distinctBatches = 20

type reply struct {
	Rows        int64    `json:"rows"`
	Verdict     string   `json:"verdict"`
	Failed      []string `json:"failed"`
	Unevaluated []string `json:"unevaluated"`
	ReadMS      float64  `json:"read_ms"`
	ProfileMS   float64  `json:"profile_ms"`
	CheckMS     float64  `json:"check_ms"`
	RSS         float64  `json:"rss_mb"`
}

type spread struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	Max float64 `json:"max"`
}

type result struct {
	Rows       int     `json:"rows"`
	Columns    int     `json:"columns"`
	Metrics    string  `json:"metrics"`
	PauseMS    int64   `json:"pause_ms"`
	Batches    int     `json:"batches"`
	Bytes      int     `json:"ipc_bytes"`
	StartMS    float64 `json:"start_ms"`
	FirstMS    float64 `json:"first_batch_ms"`
	TotalMS    spread  `json:"total_ms"`
	ProfileMS  spread  `json:"profile_ms"`
	CheckMS    spread  `json:"check_ms"`
	TransferMS spread  `json:"transfer_ms"`
	RSSFirst   float64 `json:"rss_first_mb"`
	RSSLast    float64 `json:"rss_last_mb"`
	Bad        reply   `json:"bad_batch"`
}

func summarize(values []float64) spread {
	s := slices.Sorted(slices.Values(values))
	at := func(q float64) float64 { return s[int(q*float64(len(s)-1)+0.5)] }
	return spread{at(0.5), at(0.95), s[len(s)-1]}
}

// orders builds a typed event batch. Every group after the first repeats the
// same ten types under other names.
func orders(rng *rand.Rand, rows, groups int, bad bool) arrow.RecordBatch {
	var fields []arrow.Field
	for g := range groups {
		suffix := ""
		if g > 0 {
			suffix = fmt.Sprintf("_%d", g)
		}
		for _, f := range []arrow.Field{
			{Name: "order_id", Type: arrow.BinaryTypes.String},
			{Name: "customer_id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "status", Type: arrow.BinaryTypes.String},
			{Name: "currency", Type: arrow.BinaryTypes.String},
			{Name: "amount", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
			{Name: "quantity", Type: arrow.PrimitiveTypes.Int64},
			{Name: "ordered_at", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
			{Name: "email", Type: arrow.BinaryTypes.String},
			{Name: "coupon", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "gift", Type: arrow.FixedWidthTypes.Boolean},
		} {
			f.Name += suffix
			fields = append(fields, f)
		}
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(fields, nil))
	defer b.Release()
	statuses := []string{"placed", "paid", "shipped", "delivered", "cancelled"}
	now := time.Now().UnixMicro()
	for i := range rows {
		for g := range groups {
			f := b.Fields()[g*10:]
			f[0].(*array.StringBuilder).Append(uuid.NewString())
			f[1].(*array.Int64Builder).Append(rng.Int64N(500_000))
			f[2].(*array.StringBuilder).Append(statuses[rng.IntN(len(statuses))])
			f[3].(*array.StringBuilder).Append([]string{"EUR", "USD", "GBP"}[rng.IntN(3)])
			if bad && rng.IntN(5) == 0 {
				f[4].AppendNull()
			} else {
				f[4].(*array.Float64Builder).Append(float64(rng.IntN(100_000)) / 100)
			}
			f[5].(*array.Int64Builder).Append(1 + rng.Int64N(9))
			f[6].(*array.TimestampBuilder).Append(arrow.Timestamp(now + int64(i)*250))
			f[7].(*array.StringBuilder).Append(fmt.Sprintf("user%d@example.com", rng.IntN(500_000)))
			if rng.IntN(10) == 0 {
				f[8].(*array.StringBuilder).Append(fmt.Sprintf("SAVE%d", rng.IntN(50)))
			} else {
				f[8].AppendNull()
			}
			f[9].(*array.BooleanBuilder).Append(rng.IntN(8) == 0)
		}
	}
	return b.NewRecordBatch()
}

type gate struct {
	in  io.Writer
	out io.Reader
}

// check returns the reply, the bytes sent and the whole wait in milliseconds,
// from encoding the batch to decoding the reply.
func (g gate) check(batch arrow.RecordBatch) (reply, int, float64, error) {
	var r reply
	start := time.Now()
	var body bytes.Buffer
	w := ipc.NewWriter(&body, ipc.WithSchema(batch.Schema()))
	if err := w.Write(batch); err != nil {
		return r, 0, 0, fmt.Errorf("encode batch: %w", err)
	}
	if err := w.Close(); err != nil {
		return r, 0, 0, fmt.Errorf("close batch stream: %w", err)
	}
	if err := binary.Write(g.in, binary.BigEndian, uint64(body.Len())); err != nil {
		return r, 0, 0, fmt.Errorf("send batch size: %w", err)
	}
	size := body.Len()
	if _, err := body.WriteTo(g.in); err != nil {
		return r, 0, 0, fmt.Errorf("send batch: %w", err)
	}
	var length uint64
	if err := binary.Read(g.out, binary.BigEndian, &length); err != nil {
		return r, 0, 0, fmt.Errorf("read reply size: %w", err)
	}
	answer := make([]byte, length)
	if _, err := io.ReadFull(g.out, answer); err != nil {
		return r, 0, 0, fmt.Errorf("read reply: %w", err)
	}
	if err := json.Unmarshal(answer, &r); err != nil {
		return r, 0, 0, fmt.Errorf("decode reply: %w", err)
	}
	if r.Rows != batch.NumRows() {
		return r, 0, 0, fmt.Errorf("sent %d rows, dataprof saw %d", batch.NumRows(), r.Rows)
	}
	if len(r.Unevaluated) != 0 {
		return r, 0, 0, fmt.Errorf("rules not evaluated: %v", r.Unevaluated)
	}
	return r, size, float64(time.Since(start)) / 1e6, nil
}

func run() error {
	rows := flag.Int("rows", 10_000, "rows per batch")
	groups := flag.Int("groups", 1, "groups of ten columns")
	metrics := flag.String("metrics", "lean", "lean or full")
	batches := flag.Int("batches", 200, "timed batches")
	pause := flag.Duration("pause", 0, "wait between batches")
	version := flag.String("dataprof", "0.16.0", "dataprof release")
	flag.Parse()

	start := time.Now()
	cmd := exec.Command("uv", "run", "--isolated", "--no-project", "--python", "3.13",
		"--with", "dataprof=="+*version, "--with", "pyarrow", "--with", "psutil",
		"python", "-c", worker, *metrics)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start worker: %w", err)
	}
	g := gate{in, out}
	res := result{Rows: *rows, Columns: *groups * 10, Metrics: *metrics, PauseMS: pause.Milliseconds(), Batches: *batches}

	rng := rand.New(rand.NewPCG(1, 2))
	good := make([]arrow.RecordBatch, distinctBatches)
	for i := range good {
		good[i] = orders(rng, *rows, *groups, false)
	}
	var total, profile, check, transfer []float64
	for i := range *batches + 1 {
		r, size, ms, err := g.check(good[i%distinctBatches])
		if err != nil {
			return err
		}
		if r.Verdict != "pass" {
			return fmt.Errorf("a good batch got %q: %v", r.Verdict, r.Failed)
		}
		if i == 0 {
			res.StartMS, res.FirstMS, res.Bytes, res.RSSFirst = float64(time.Since(start))/1e6-ms, ms, size, r.RSS
			continue
		}
		total = append(total, ms)
		profile = append(profile, r.ProfileMS)
		check = append(check, r.CheckMS)
		transfer = append(transfer, ms-r.ProfileMS-r.CheckMS)
		res.RSSLast = r.RSS
		time.Sleep(*pause)
	}
	res.TotalMS, res.ProfileMS, res.CheckMS, res.TransferMS = summarize(total), summarize(profile), summarize(check), summarize(transfer)
	if res.Bad, _, _, err = g.check(orders(rng, *rows, *groups, true)); err != nil {
		return err
	}
	if res.Bad.Verdict != "fail" {
		return fmt.Errorf("a batch with 20%% null amounts got %q", res.Bad.Verdict)
	}
	if err := binary.Write(in, binary.BigEndian, uint64(0)); err != nil {
		return fmt.Errorf("stop worker: %w", err)
	}
	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("worker: %w", err)
	}
	return json.NewEncoder(os.Stdout).Encode(res)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "gatebench:", err)
		os.Exit(1)
	}
}
