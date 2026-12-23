package tidemark

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go/table"
)

// At most 40% of a batch may lack an amount.
const amountPolicy = `{"max_null_percentage":{"amount":40},"min_value":{"amount":0},"unique_columns":["order_id"]}`

func (f fixture) rejections() map[int64]string {
	f.t.Helper()
	tbl := f.loadRejected()
	_, records, err := tbl.Scan(table.WithSelectedFields("stream_seq", "reason", "detail")).ToArrowRecords(f.ctx)
	must(f.t, err)
	out := make(map[int64]string)
	for record, err := range records {
		must(f.t, err)
		for i := range int(record.NumRows()) {
			out[record.Column(0).(*array.Int64).Value(i)] = record.Column(1).(array.StringLike).Value(i) +
				" " + record.Column(2).(array.StringLike).Value(i)
		}
		record.Release()
	}
	return out
}

func TestPolicyRejectsWholeBatch(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.opts.Policy = []byte(amountPolicy)
	f.opts.Limits.Rows, f.opts.Limits.Age = 3, 5*time.Second
	var reports []Rejection
	f.opts.OnRejected = func(r Rejection) { reports = append(reports, r) }
	f.orders("ggn" + "gnn" + "bgg" + "bnn" + "bbb")
	f.run()
	f.requireSplit([]int64{1, 2, 3, 8, 9}, []int64{4, 5, 6, 7, 10, 11, 12, 13, 14, 15})
	got := f.rejections()
	parse := "invalid_payload quantity: not a 64-bit integer"
	rule := "failed_rule max_null_percentage on amount: observed "
	for seq, want := range map[int64]string{4: rule, 5: rule, 6: rule, 7: parse, 10: parse, 11: rule, 12: rule, 13: parse} {
		if !strings.HasPrefix(got[seq], want) {
			t.Errorf("row %d has %q, want %q", seq, got[seq], want)
		}
	}
	if !strings.Contains(got[4], "observed 66.67, ") || !strings.HasSuffix(got[4], "at_most 40.0") {
		t.Errorf("row 4 has %q, want the observed value and the limit", got[4])
	}
	if len(reports) != 4 || reports[2].Rows != 3 || !strings.HasPrefix(reports[2].Detail, "max_null_percentage") {
		t.Fatalf("reported %+v", reports)
	}
}

func TestPolicyDuplicateOrders(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.opts.Policy = []byte(`{"max_duplicate_rows":0}`)
	for range 2 {
		f.send("orders", "", []byte(goodOrder))
	}
	f.run()
	f.requireSplit(nil, []int64{1, 2})
}

// A lone order without an amount gives min_value nothing to judge. Stopping on
// it would stop the writer again on every restart.
func TestPolicyRuleWithoutValues(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.opts.Policy = []byte(`{"min_value":{"amount":0},"column_types":{"amount":"float","coupon":"string"},` +
		`"max_invalid_count":{"amount":0},"max_date_age":{"ordered_at":36500},"max_date_gap":{"ordered_at":1}}`)
	f.opts.Limits.Rows = 1
	f.orders("ng")
	f.run()
	f.requireSplit([]int64{1, 2}, nil)
}

func TestPolicyRefused(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct{ policy, want string }{
		{`{"min_value":{"amout":0}}`, "min_value on amout"},
		{`{"max_null_count":{"stream_seq":0}}`, "max_null_count on stream_seq"},
		{`{"min_value":{"status":0}}`, "min_value on status"},
		{`{"max_row_count_drop":5}`, "a rule about change"},
		{`{"min_rows":10}`, "min_rows above 1"},
		{`{"min_rows":1,"min_rows":1}`, "min_rows"},
		{`{"min_dimension_scores":{"accuracy":50}}`, "min_dimension_score on accuracy"},
		{`{}`, "states no requirement"},
		{`not JSON`, "policy"},
	} {
		t.Run(trial.want, func(t *testing.T) {
			t.Parallel()
			g, err := openGate(t.Context(), gateSource, []byte(trial.policy), gateTimeout)
			if g != nil {
				defer g.close()
			}
			if !errors.Is(err, errPolicy) || !strings.Contains(err.Error(), trial.want) {
				t.Fatalf("policy %s: got %v, want a refusal with %q", trial.policy, err, trial.want)
			}
		})
	}
	f := newOrdersFixture(t)
	f.orders("g")
	f.opts.Policy = []byte(`{"min_rows":10}`)
	f.requireRefusal("min_rows above 1")
	f.opts.Orders = false
	f.requireRefusal("a policy needs typed orders")
}

// broken replaces the checking process's work on a real batch with code of the
// test. Its start-up stays as it is.
func broken(t *testing.T, body string) string {
	t.Helper()
	const loop = "        send(judge(policy, table, groups))\n"
	if strings.Count(gateSource, loop) != 1 {
		t.Fatal("gate.py changed, update this test")
	}
	return strings.Replace(gateSource, loop, body, 1)
}

// Whatever goes wrong in the check, the batch is neither accepted nor rejected,
// and a healthy run continues from there.
func TestPolicyCheckBreaks(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct{ name, body, want string }{
		{"crash", "        import os; os._exit(3)\n", "ended without an answer"},
		{"exception", "        raise RuntimeError('boom')\n", "RuntimeError: boom"},
		{"garbage", "        sys.stdout.buffer.write(b'garbage!' * 9); sys.stdout.buffer.flush(); import time; time.sleep(60)\n", "Timeout (0:00:02)"},
		{"undecided", "        send({'rows': table.num_rows, 'failed': [], 'undecided': ['some rule']})\n", "could not decide: some rule"},
		{"other_rows", "        send({'rows': 1, 'failed': [], 'undecided': []})\n", "judged 1 rows of 2"},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newOrdersFixture(t)
			f.opts.Policy = []byte(amountPolicy)
			f.orders("gg")
			f.run()
			f.orders("nn")
			before, beforeRejected := f.load().MetadataLocation(), f.loadRejected().MetadataLocation()
			w := publisher{catalog: f.cat, ident: f.ident, gateSource: broken(t, trial.body), gateTimeout: 2 * time.Second}
			err := run(f.ctx, w, f.stream, f.opts)
			if err == nil || !strings.Contains(err.Error(), trial.want) {
				t.Fatalf("run ended with %v, want %q", err, trial.want)
			}
			if f.load().MetadataLocation() != before || f.loadRejected().MetadataLocation() != beforeRejected {
				t.Fatal("a check without a verdict changed a table")
			}
			f.run()
			f.requireSplit([]int64{1, 2}, []int64{3, 4})
		})
	}
}

func TestPolicyCheckRecovers(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.opts.Policy = []byte(amountPolicy)
	f.orders("ggnn")
	marker := filepath.ToSlash(filepath.Join(t.TempDir(), "crashed"))
	source := broken(t, fmt.Sprintf(`        import os
        if not os.path.exists(%q):
            open(%q, "w").close()
            os._exit(3)
        send(judge(policy, table, groups))
`, marker, marker))
	must(t, run(f.ctx, publisher{catalog: f.cat, ident: f.ident, gateSource: source}, f.stream, f.opts))
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("the check never crashed")
	}
	f.requireSplit([]int64{1, 2}, []int64{3, 4})
}

// A process that hangs must not outlive the writer.
func TestPolicyHangingCheckIsKilled(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.opts.Policy = []byte(amountPolicy)
	f.orders("g")
	beat := filepath.ToSlash(filepath.Join(t.TempDir(), "beat"))
	source := broken(t, fmt.Sprintf(`        import time
        for _ in range(200):
            with open(%q, "a") as out:
                out.write("x")
            time.sleep(0.1)
`, beat))
	w := publisher{catalog: f.cat, ident: f.ident, gateSource: source, gateTimeout: time.Second}
	if err := run(f.ctx, w, f.stream, f.opts); err == nil || !strings.Contains(err.Error(), "Timeout (0:00:01)") {
		t.Fatalf("run ended with %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	first, err := os.Stat(beat)
	must(t, err)
	time.Sleep(time.Second)
	second, err := os.Stat(beat)
	must(t, err)
	if first.Size() != second.Size() {
		t.Fatal("the checking process is still running")
	}
}

// The batch breaks the rule as a whole. After a peer published its first half,
// the rest does not.
func TestPolicyChecksTheRestAgain(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.orders("nngg")
	stop := errors.New("peer stops")
	attempts := 0
	w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
		if attempts++; attempts > 1 {
			return nil
		}
		batches := 0
		peer := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
			if batches++; batches > 1 {
				return stop
			}
			return nil
		}}
		if err := run(f.ctx, peer, f.stream, f.opts); !errors.Is(err, stop) {
			t.Errorf("peer ended with %v", err)
		}
		return nil
	}}
	opts := f.opts
	opts.Policy = []byte(amountPolicy)
	opts.Limits.Rows, opts.Limits.Age = 4, 10*time.Second
	opts.OnRejected = func(r Rejection) { t.Errorf("reported %+v", r) }
	must(t, run(f.ctx, w, f.stream, opts))
	if attempts != 2 {
		t.Fatalf("publish made %d attempts, want two", attempts)
	}
	f.requireSplit([]int64{1, 2, 3, 4}, nil)
}

func TestPolicyCLI(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.orders("ggnnbg")
	policy := filepath.Join(t.TempDir(), "policy.json")
	must(t, os.WriteFile(policy, []byte(amountPolicy), 0o600))
	proxy := newCommitProxy(t, holdBeforeForward)
	proc := f.startCLI(proxy.port, "-orders", "-policy", policy, "-drain", "-batch-rows", "2")
	select {
	case <-proxy.held:
	case <-proc.done:
		t.Fatalf("writer exited early: %v\n%s", proc.err, proc.stderr.String())
	case <-f.ctx.Done():
		t.Fatal("the first publish never came")
	}
	if err := proc.kill(t); err == nil {
		t.Fatal("hard kill exited cleanly")
	}
	proxy.releaseHold()
	proc = f.startCLI("", "-orders", "-policy", policy, "-drain", "-batch-rows", "2")
	must(t, proc.wait(t, 30*time.Second))
	f.requireSplit([]int64{1, 2, 6}, []int64{3, 4, 5})
	for _, want := range []string{"checking batches with ", "first: max_null_percentage on amount: observed 100", "this run rejected 3 rows in 2 batches"} {
		if !strings.Contains(proc.stderr.String(), want) {
			t.Fatalf("no %q in the log:\n%s", want, proc.stderr.String())
		}
	}
	if !slices.Contains(proc.cmd.Args, "-policy") {
		t.Fatal("the policy was not passed")
	}
}

func TestExamplePolicy(t *testing.T) {
	t.Parallel()
	policy, err := os.ReadFile("../../policies/orders.json")
	must(t, err)
	g, err := openGate(t.Context(), gateSource, policy, gateTimeout)
	must(t, err)
	g.close()
}
