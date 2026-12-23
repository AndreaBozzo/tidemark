package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/AndreaBozzo/tidemark/internal/lab"
	"github.com/AndreaBozzo/tidemark/internal/tidemark"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const usage = `Copies a NATS JetStream stream into an Iceberg table.

  tidemark run    -stream NAME -namespace NAME -table NAME   copy messages into the table
  tidemark verify -stream NAME -namespace NAME -table NAME   compare the table with the stream
  tidemark replay -namespace NAME -table NAME                move rejected orders that are accepted now

"tidemark COMMAND -h" lists the options.`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	code, err := execute(ctx, os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	if code != 0 {
		stop()
		os.Exit(code)
	}
}

func execute(ctx context.Context, args []string) (int, error) {
	if len(args) != 0 && args[0] == "replay" {
		return replay(ctx, args[1:])
	}
	if len(args) == 1 && slices.Contains([]string{"-h", "-help", "--help", "help"}, args[0]) {
		fmt.Println(usage)
		return 0, nil
	}
	if len(args) == 0 || (args[0] != "run" && args[0] != "verify") {
		return 2, errors.New(usage)
	}
	write := args[0] == "run"
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	streamName := flags.String("stream", "", "JetStream stream; must exist")
	namespace := flags.String("namespace", "", "Iceberg namespace")
	tableName := flags.String("table", "", "Iceberg table; run creates it")
	natsURL := flags.String("nats", lab.NATSURL(), "NATS URL")
	var opts tidemark.RunOptions
	var limit time.Duration
	var policy string
	if !write {
		flags.DurationVar(&limit, "timeout", 10*time.Minute, "stop with an error after this time")
	} else {
		flags.StringVar(&opts.Filter, "filter", ">", "copy only messages with a matching subject")
		flags.BoolVar(&opts.Drain, "drain", false, "stop at the last message that is in the stream now")
		flags.IntVar(&opts.Limits.Rows, "batch-rows", 10000, "close a batch at this many messages")
		flags.IntVar(&opts.Limits.Bytes, "batch-bytes", 8<<20, "close a batch at this many bytes")
		flags.BoolVar(&opts.Orders, "orders", false, "parse messages as orders; the others go to TABLE_rejected")
		flags.StringVar(&policy, "policy", "", "dataprof policy `file` that each batch must pass; needs -orders")
		flags.DurationVar(&opts.Limits.Age, "batch-age", time.Second, "close a batch after this time")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, nil
		}
		return 2, err
	}
	if *streamName == "" || *namespace == "" || *tableName == "" || flags.NArg() != 0 {
		return 2, errors.New("specify -stream, -namespace and -table")
	}
	if write && (opts.Filter == "" || opts.Limits.Rows <= 0 || opts.Limits.Bytes <= 0 || opts.Limits.Age <= 0) {
		return 2, errors.New("specify a subject filter and positive batch limits")
	}
	if policy != "" {
		if !opts.Orders {
			return 2, errors.New("-policy needs -orders")
		}
		var err error
		if opts.Policy, err = readPolicy(policy); err != nil {
			return 2, err
		}
	}
	if !write && limit <= 0 {
		return 2, errors.New("specify a positive -timeout")
	}

	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	conn, err := nats.Connect(*natsURL, nats.Timeout(3*time.Second))
	if err != nil {
		return 1, fmt.Errorf("connect to NATS: %w", err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		return 1, err
	}
	stream, err := js.Stream(setup, *streamName)
	if err != nil {
		return 1, fmt.Errorf("open stream: %w", err)
	}
	cfg := lab.Defaults()
	if write {
		if err := cfg.Bootstrap(setup); err != nil {
			return 1, fmt.Errorf("initialize local warehouse: %w", err)
		}
	}
	cat, err := cfg.Open(setup)
	if err != nil {
		return 1, fmt.Errorf("open catalog: %w", err)
	}
	ident := table.Identifier{*namespace, *tableName}
	if write {
		opts.OnRetry = logRetry
		schema := tidemark.Schema
		if opts.Orders {
			schema = tidemark.OrdersSchema
			if err := ensureTable(setup, cat, tidemark.RejectedIdent(ident), tidemark.RejectedSchema); err != nil {
				return 1, fmt.Errorf("prepare table of rejected rows: %w", err)
			}
			var batches, rows int64
			opts.OnRejected = func(r tidemark.Rejection) {
				batches++
				rows += r.Rows
				log.Printf("rejected %d of %d rows, sequences %d to %d, batch %s, first: %s", r.Rows, r.Of, r.First, r.Last, r.BatchID, r.Detail)
			}
			defer func() { log.Printf("this run rejected %d rows in %d batches", rows, batches) }()
		}
		if err := ensureTable(setup, cat, ident, schema); err != nil {
			return 1, fmt.Errorf("prepare table: %w", err)
		}
		cancel()
		if err := tidemark.Run(ctx, cat, ident, stream, opts); err != nil {
			if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
				return 0, nil
			}
			return 1, err
		}
		return 0, nil
	}
	cancel()
	verify, stop := context.WithTimeout(ctx, limit)
	defer stop()
	result, err := tidemark.Verify(verify, cat, ident, stream)
	if err != nil {
		return 1, err
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return 1, err
	}
	if !result.Clean() {
		return 1, nil
	}
	return 0, nil
}

// logRetry says how close a command is to giving up: the writer stops after five
// lost tries of one batch, a replay after ten of one commit.
func logRetry(lost int, err error) {
	log.Printf("lost try %d, trying again: %v", lost, err)
}

func readPolicy(path string) ([]byte, error) {
	policy, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read policy: %w", err)
	}
	log.Printf("checking batches with %s, SHA-256 %x", path, sha256.Sum256(policy))
	return policy, nil
}

// replay needs no stream: the rejected rows hold the original bytes.
func replay(ctx context.Context, args []string) (int, error) {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	namespace := flags.String("namespace", "", "Iceberg namespace")
	tableName := flags.String("table", "", "Iceberg table that run -orders wrote")
	var opts tidemark.ReplayOptions
	flags.StringVar(&opts.BatchID, "batch", "", "replay only this batch `ID`")
	flags.IntVar(&opts.CommitRows, "commit-rows", 20000, "add batches to a commit until it has this many rows")
	policy := flags.String("policy", "", "dataprof policy `file` to check against; also replays batches that a rule rejected")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, nil
		}
		return 2, err
	}
	if *namespace == "" || *tableName == "" || flags.NArg() != 0 || opts.CommitRows <= 0 {
		return 2, errors.New("specify -namespace, -table and a positive -commit-rows")
	}
	if *policy == "" {
		log.Print("no -policy: moving orders without checking them, and leaving those that a rule rejected")
	} else {
		var err error
		if opts.Policy, err = readPolicy(*policy); err != nil {
			return 2, err
		}
	}
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cat, err := lab.Defaults().Open(setup)
	if err != nil {
		return 1, fmt.Errorf("open catalog: %w", err)
	}
	opts.OnMoved = func(rows int64) { log.Printf("moved %d rows", rows) }
	opts.OnRetry = logRetry
	opts.OnRefused = func(batchID string, rows int64, rule string) {
		log.Printf("batch %s keeps %d rows rejected: %s", batchID, rows, rule)
	}
	result, err := tidemark.Replay(ctx, cat, table.Identifier{*namespace, *tableName}, opts)
	if printErr := json.NewEncoder(os.Stdout).Encode(result); err != nil || printErr != nil {
		return 1, errors.Join(err, printErr)
	}
	return 0, nil
}

func ensureTable(ctx context.Context, cat catalog.Catalog, ident table.Identifier, schema *iceberg.Schema) error {
	if _, err := cat.LoadTable(ctx, ident); !errors.Is(err, catalog.ErrNoSuchTable) {
		return err
	}
	if err := cat.CreateNamespace(ctx, ident[:len(ident)-1], nil); err != nil && !errors.Is(err, catalog.ErrNamespaceAlreadyExists) {
		return err
	}
	_, err := cat.CreateTable(ctx, ident, schema)
	if errors.Is(err, catalog.ErrTableAlreadyExists) {
		return nil
	}
	return err
}
