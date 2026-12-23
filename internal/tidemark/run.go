package tidemark

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/nats-io/nats.go/jetstream"
)

type RunOptions struct {
	Filter string
	Drain  bool
	Limits Limits
	// Orders parses payloads into OrdersSchema and moves the rows that do not
	// parse to RejectedIdent, in the same commit.
	Orders bool
	// Policy is a dataprof policy file each batch of parsed orders must pass.
	// A batch that breaks a rule is rejected whole.
	Policy []byte
	// OnRejected reports each published batch that had rejected rows.
	OnRejected func(Rejection)
	// OnRetry reports a publish that is about to be tried again, most often
	// because a peer published first. After five lost tries the writer stops.
	OnRetry func(lost int, err error)
}

type Rejection struct {
	BatchID     string
	Rows, Of    int64
	First, Last int64 // sequences of the first and last rejected row
	Detail      string
}

func Run(ctx context.Context, cat catalog.Catalog, ident table.Identifier, stream jetstream.Stream, opts RunOptions) error {
	return run(ctx, publisher{catalog: cat, ident: ident}, stream, opts)
}

func run(ctx context.Context, w publisher, stream jetstream.Stream, opts RunOptions) error {
	if opts.Filter == "" || opts.Limits.Rows <= 0 || opts.Limits.Bytes <= 0 || opts.Limits.Age <= 0 {
		return errors.New("need a subject filter and positive batch limits")
	}
	w.onRejected, w.onRetry = opts.OnRejected, opts.OnRetry
	if opts.Policy != nil {
		if !opts.Orders {
			return errors.New("a policy needs typed orders")
		}
		if err := w.openChecks(ctx, opts.Policy); err != nil {
			return err
		}
		defer w.checks.close()
	}
	if opts.Orders {
		w.rejected = RejectedIdent(w.ident)
	}
	t, err := w.load(ctx)
	if err != nil {
		return fmt.Errorf("load table: %w", err)
	}
	w.uuid = t.main.Metadata().TableUUID()
	if t.rejected != nil {
		w.rejectedUUID = t.rejected.Metadata().TableUUID()
	}
	saved, err := t.position()
	if err != nil {
		return err
	}
	request, cancel := context.WithTimeout(ctx, requestTimeout)
	info, err := stream.Info(request)
	cancel()
	if err != nil {
		return fmt.Errorf("read stream info: %w", err)
	}
	if info.Config.Retention != jetstream.LimitsPolicy {
		return fmt.Errorf("stream retention %s is unsupported, require limits retention", info.Config.Retention)
	}
	next := max(uint64(1), info.State.FirstSeq)
	known := position{Version: 1, Stream: info.Config.Name, Created: info.Created, Filter: opts.Filter, First: next}
	if opts.Orders {
		known.Version, known.Rejected = 2, w.rejectedUUID.String()
	}
	if saved != nil {
		next, err = saved.resume(info, opts.Filter)
		if err != nil {
			return err
		}
		known = *saved
	}
	return w.consume(ctx, stream, info.State.LastSeq, opts, known, next)
}

// openChecks starts the process that checks orders. The caller closes it.
func (w *publisher) openChecks(ctx context.Context, policy []byte) (err error) {
	if w.gateSource == "" {
		w.gateSource = gateSource
	}
	if w.gateTimeout == 0 {
		w.gateTimeout = gateTimeout
	}
	w.checks, err = openGate(ctx, w.gateSource, policy, w.gateTimeout)
	return err
}

func (w publisher) consume(ctx context.Context, stream jetstream.Stream, end uint64, opts RunOptions, known position, next uint64) error {
	if opts.Drain && next > end {
		return nil
	}
	request, cancel := context.WithTimeout(ctx, requestTimeout)
	consumer, err := stream.OrderedConsumer(request, jetstream.OrderedConsumerConfig{
		FilterSubjects:    []string{opts.Filter},
		DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:       next,
		InactiveThreshold: time.Minute,
		// The SDK's reset uses its own request timeout and defaults to unlimited retries.
		MaxResetAttempts: 1,
	})
	cancel()
	if err != nil {
		return fmt.Errorf("create ordered consumer: %w", err)
	}
	// A filtered consumer may never deliver the stream's last sequence.
	// Its creation-time pending count also includes any racing newer messages,
	// which are excluded by the separate end-sequence bound below.
	created := consumer.CachedInfo()
	if created == nil {
		return errors.New("ordered consumer creation omitted consumer info")
	}
	remaining := created.NumPending
	if opts.Drain && remaining == 0 {
		// Nothing matched, or it expired before the consumer existed.
		if known.Last != 0 {
			return checkFront(ctx, stream, next)
		}
		return nil
	}
	messages, err := consumer.Messages(jetstream.PullMaxMessages(32))
	if err != nil {
		return fmt.Errorf("open ordered message iterator: %w", err)
	}
	defer messages.Stop()
	schema, err := table.SchemaToArrowSchema(Schema, nil, true, false)
	if err != nil {
		return fmt.Errorf("build Arrow schema: %w", err)
	}
	b := newBatch(memory.DefaultAllocator, schema, opts.Limits)
	defer b.builder.Release()
	fresh := known.Last == 0
	gap := uint64(0) // first skipped sequence since the last flush, or zero
	var last jetstream.MsgMetadata
	flush := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Skipped sequences are normal with a filter, unless the front has
		// passed them. This read must follow the delivery that skipped them.
		var expired error
		if gap != 0 {
			expired = checkFront(ctx, stream, gap)
		}
		if b.empty() {
			gap = 0
			return expired
		}
		rows := b.take()
		defer rows.Release()
		if expired != nil {
			// Rows before the gap are complete, and may not be readable again.
			sequences := rows.Column(0).(*array.Int64)
			keep := sort.Search(sequences.Len(), func(i int) bool { return uint64(sequences.Value(i)) >= gap })
			if keep == 0 {
				return expired
			}
			prefix := rows.NewSlice(0, int64(keep))
			defer prefix.Release()
			_, err := w.publish(ctx, prefix, known)
			return errors.Join(expired, err)
		}
		gap = 0
		var err error
		known, err = w.publish(ctx, rows, known)
		next = max(next, known.Last+1)
		return err
	}
	for {
		now := time.Now()
		if b.expired(now) {
			if err := flush(); err != nil {
				return err
			}
		}
		waitUntil := now.Add(requestTimeout)
		if !b.empty() && b.deadline.Before(waitUntil) {
			waitUntil = b.deadline
		}
		wait, cancel := context.WithDeadline(ctx, waitUntil)
		msg, err := messages.Next(jetstream.NextContext(wait))
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) && (b.expired(time.Now()) || !opts.Drain) {
				if b.empty() {
					through, err := caughtUp(ctx, stream, consumer, next, last)
					if err != nil {
						return err
					}
					if through != 0 {
						next = max(next, through+1)
						if w.onCaughtUp != nil {
							w.onCaughtUp(through)
						}
					}
				}
				continue
			}
			return fmt.Errorf("read ordered message: %w", err)
		}
		meta, err := msg.Metadata()
		if err != nil {
			return fmt.Errorf("read message metadata: %w", err)
		}
		seq := meta.Sequence.Stream
		last = *meta
		if fresh {
			// An empty table owes nothing yet: if the front moved before the
			// first delivery, coverage starts at this message.
			fresh = false
			if seq > next {
				if err := checkFront(ctx, stream, next); errors.Is(err, errExpired) {
					next = seq
					known.First = seq
				} else if err != nil {
					return err
				}
			}
		}
		if seq > next && gap == 0 {
			gap = next
		}
		if opts.Drain && seq > end {
			return flush()
		}
		if seq > math.MaxInt64 {
			return fmt.Errorf("stream sequence %d does not fit Iceberg long", seq)
		}
		now = time.Now()
		if seq >= next {
			if b.expired(now) || b.wouldExceed(rowBytes(msg.Subject(), msg.Headers(), msg.Data())) {
				if err := flush(); err != nil {
					return err
				}
			}
			if seq >= next {
				b.add(time.Now(), seq, msg.Subject(), meta.Timestamp, msg.Headers(), msg.Data())
				next = seq + 1
				if b.full() {
					if err := flush(); err != nil {
						return err
					}
				}
			}
		}
		if opts.Drain {
			remaining--
			if remaining == 0 || seq == end {
				return flush()
			}
		}
	}
}

var errExpired = errors.New("messages expired before they were read")

// checkFront reports errExpired when the stream no longer retains seq. With a
// filter, the lost range may hold only other subjects; the broker cannot say.
func checkFront(ctx context.Context, stream jetstream.Stream, seq uint64) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	info, err := stream.Info(ctx)
	if err != nil {
		return fmt.Errorf("read stream front: %w", err)
	}
	if info.State.FirstSeq > seq {
		return fmt.Errorf("%w: next is %d, stream starts at %d", errExpired, seq, info.State.FirstSeq)
	}
	return nil
}

// caughtUp returns the stream sequence through which every matching message has
// been delivered, or zero when that is not certain. Without it, a quiet filter
// would look like a loss once other subjects expire.
func caughtUp(ctx context.Context, stream jetstream.Stream, consumer jetstream.Consumer, next uint64, last jetstream.MsgMetadata) (uint64, error) {
	request, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	before, err := stream.Info(request)
	if err != nil {
		return 0, fmt.Errorf("read stream tail: %w", err)
	}
	state, err := consumer.Info(request)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return 0, nil // the SDK is about to replace it
	}
	if err != nil {
		return 0, fmt.Errorf("read consumer state: %w", err)
	}
	// A replaced consumer restarts its count after the last message we read.
	seen := state.Delivered.Consumer == 0 ||
		(state.Name == last.Consumer && state.Delivered.Consumer == last.Sequence.Consumer)
	if state.NumPending != 0 || !seen {
		return 0, nil
	}
	// Nothing pending proves delivery only if nothing could have expired.
	if err := checkFront(ctx, stream, next); errors.Is(err, errExpired) {
		return 0, nil
	} else if err != nil {
		return 0, err
	}
	return before.State.LastSeq, nil
}
