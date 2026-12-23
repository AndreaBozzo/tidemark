package tidemark

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

// newReplayFixture has orders 2, 3, 5 and 6 rejected for a field that the table
// has a column for by now, and order 4 for good. They are in three batches.
func newReplayFixture(t *testing.T) fixture {
	t.Helper()
	f := newOrdersFixture(t)
	f.orders("g")
	f.sendChannel("two", "three")
	f.orders("b")
	f.sendChannel("five", "six")
	f.run()
	f.requireSplit([]int64{1}, []int64{2, 3, 4, 5, 6})
	f.alter(addChannel)
	return f
}

var replayedChannels = map[int64]string{1: "-", 2: "two", 3: "three", 5: "five", 6: "six"}

// allInOne puts all batches of the fixture in one commit.
var allInOne = ReplayOptions{CommitRows: 100}

func (f fixture) replay(change func(*publisher), opts ReplayOptions) ReplayResult {
	f.t.Helper()
	w := publisher{catalog: f.cat, ident: f.ident}
	if change != nil {
		change(&w)
	}
	result, err := replay(f.ctx, w, opts)
	must(f.t, err)
	return result
}

func requireResult(t *testing.T, got ReplayResult, moved, still, rule int64) {
	t.Helper()
	if want := (ReplayResult{moved, still, rule}); got != want {
		t.Fatalf("replay reported %+v, want %+v", got, want)
	}
}

func TestReplay(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{table.WriteModeCopyOnWrite, table.WriteModeMergeOnRead} {
		for name, rows := range map[string]int{"one_commit": 100, "one_per_batch": 1} {
			t.Run(mode+"_"+name, func(t *testing.T) {
				t.Parallel()
				f := newReplayFixture(t)
				txn := f.loadRejected().NewTransaction()
				must(t, txn.SetProperties(iceberg.Properties{table.WriteDeleteModeKey: mode}))
				_, err := txn.Commit(f.ctx)
				must(t, err)
				before := f.load().Properties()[positionKey]
				var commits []int64
				opts := ReplayOptions{CommitRows: rows, OnMoved: func(n int64) { commits = append(commits, n) }}
				requireResult(t, f.replay(nil, opts), 4, 1, 0)
				if want := map[string][]int64{"one_commit": {4}, "one_per_batch": {1, 1, 2}}[name]; !slices.Equal(commits, want) {
					t.Fatalf("commits moved %v rows, want %v", commits, want)
				}
				f.requireSplit([]int64{1, 2, 3, 5, 6}, []int64{4})
				f.requireChannels(replayedChannels)
				if after := f.load().Properties()[positionKey]; after != before {
					t.Fatalf("position went from %s to %s", before, after)
				}
				for _, tbl := range []*table.Table{f.load(), f.loadRejected()} {
					if refs := stagingRefs(tbl); len(refs) != 0 {
						t.Fatalf("stage refs were left behind: %v", refs)
					}
				}
				snapshots := len(f.load().Metadata().Snapshots())
				requireResult(t, f.replay(nil, opts), 0, 1, 0)
				if got := len(f.load().Metadata().Snapshots()); got != snapshots {
					t.Fatal("a replay with nothing to move published a snapshot")
				}
				f.orders("gb")
				f.run()
				f.requireSplit([]int64{1, 2, 3, 5, 6, 7}, []int64{4, 8})
			})
		}
	}
}

// Most rows of the batch stay, so the delete lists the ones that leave.
func TestReplayFewOfBatch(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.opts.Limits.Rows, f.opts.Limits.Age = 5, 10*time.Second
	f.orders("bbb")
	f.sendChannel("web")
	f.orders("b")
	f.run()
	f.alter(addChannel)
	requireResult(t, f.replay(nil, allInOne), 1, 4, 0)
	f.requireSplit([]int64{4}, []int64{1, 2, 3, 5})
}

func TestReplayOneBatch(t *testing.T) {
	t.Parallel()
	f := newReplayFixture(t)
	batches, _, err := listRejected(f.ctx, f.loadRejected(), "", false)
	must(t, err)
	opts := allInOne
	opts.BatchID = batches[1].id // orders 3 and 4
	requireResult(t, f.replay(nil, opts), 1, 1, 0)
	f.requireSplit([]int64{1, 3}, []int64{2, 4, 5, 6})
}

// Rows that a rule rejected parse, but nothing has checked them again.
func TestReplayLeavesRuleRows(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	f.opts.Policy = []byte(amountPolicy)
	f.opts.Limits.Rows, f.opts.Limits.Age = 3, 10*time.Second
	f.orders("nn")
	f.sendChannel("web")
	f.run()
	f.requireSplit(nil, []int64{1, 2, 3})
	f.alter(addChannel)
	requireResult(t, f.replay(nil, allInOne), 1, 0, 2)
	f.requireSplit([]int64{3}, []int64{1, 2})
}

// Whatever a peer publishes after the stage, the replay must start again from
// what is rejected then. The controls lose rows without the requirement.
func TestReplayConflict(t *testing.T) {
	t.Parallel()
	drop := func(f fixture) { f.alter(func(u *table.UpdateSchema) { u.DeleteColumn([]string{"channel"}) }) }
	accepted := func(f fixture) { f.orders("gg"); f.run() }
	// A batch that is rejected whole moves only the table of rejected rows.
	rejected := func(f fixture) { f.orders("bb"); f.run() }
	for _, trial := range []struct {
		name   string
		peer   func(fixture)
		good   []int64
		bad    []int64
		result ReplayResult
	}{
		{"accepted_batch", accepted, []int64{1, 2, 3, 5, 6, 7, 8}, []int64{4}, ReplayResult{4, 1, 0}},
		{"rejected_batch", rejected, []int64{1, 2, 3, 5, 6}, []int64{4, 7, 8}, ReplayResult{4, 1, 0}},
		{"other_replay_of_all", func(f fixture) { f.replay(nil, allInOne) }, []int64{1, 2, 3, 5, 6}, []int64{4}, ReplayResult{0, 1, 0}},
		{"other_replay_of_some", func(f fixture) {
			batches, _, err := listRejected(f.ctx, f.loadRejected(), "", false)
			must(f.t, err)
			f.replay(nil, ReplayOptions{CommitRows: 100, BatchID: batches[1].id})
		}, []int64{1, 2, 3, 5, 6}, []int64{4}, ReplayResult{3, 1, 0}},
		{"column_dropped", drop, []int64{1}, []int64{2, 3, 4, 5, 6}, ReplayResult{0, 5, 0}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newReplayFixture(t)
			attempts := 0
			result := f.replay(func(w *publisher) {
				w.beforePublish = func(context.Context) error {
					if attempts++; attempts == 1 {
						trial.peer(f)
					}
					return nil
				}
			}, allInOne)
			requireResult(t, result, trial.result.Moved, trial.result.StillRejected, trial.result.RejectedByRule)
			f.requireSplit(trial.good, trial.bad)
		})
	}
	for _, trial := range []struct {
		name      string
		peer      func(fixture)
		omit      func(*publisher)
		missing   []int64
		differing []int64
	}{
		{"control_main", accepted, func(w *publisher) { w.omitMainRequirement = true }, []int64{7, 8}, nil},
		{"control_rejected", rejected, func(w *publisher) { w.omitRejectedRequirement = true }, []int64{7, 8}, nil},
		{"control_schema", drop, func(w *publisher) { w.omitSchemaRequirement = true }, nil, []int64{2, 3, 5, 6}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newReplayFixture(t)
			f.replay(func(w *publisher) {
				trial.omit(w)
				w.beforePublish = func(context.Context) error { trial.peer(f); return nil }
			}, allInOne)
			if v := f.verify(); !slices.Equal(v.Missing, trial.missing) || !slices.Equal(v.Differing, trial.differing) {
				t.Fatalf("verify = %+v, want missing %v and differing %v", v, trial.missing, trial.differing)
			}
		})
	}
}

// Between two commits, a running writer gets to publish. Without one, only the
// first wait is spent.
func TestReplayYields(t *testing.T) {
	t.Parallel()
	t.Run("writer", func(t *testing.T) {
		t.Parallel()
		f := newReplayFixture(t)
		var last string
		var peers sync.WaitGroup
		opts := ReplayOptions{CommitRows: 1, OnMoved: func(int64) {
			last = f.load().Properties()[positionKey]
			f.orders("gg")
			peers.Go(func() {
				time.Sleep(300 * time.Millisecond)
				if err := Run(f.ctx, f.cat, f.ident, f.stream, f.opts); err != nil {
					t.Error(err)
				}
			})
		}}
		commits := 0
		f.replay(func(w *publisher) {
			w.yield = 20 * time.Second
			w.beforePublish = func(context.Context) error {
				if commits++; commits > 1 && f.load().Properties()[positionKey] == last {
					t.Errorf("commit %d did not let the writer publish", commits)
				}
				return nil
			}
		}, opts)
		peers.Wait()
		if commits < 3 {
			t.Fatalf("%d commits, want three", commits)
		}
	})
	t.Run("no_writer", func(t *testing.T) {
		t.Parallel()
		f := newReplayFixture(t)
		start := time.Now()
		requireResult(t, f.replay(func(w *publisher) { w.yield = 6 * time.Second }, ReplayOptions{CommitRows: 1}), 4, 1, 0)
		if took := time.Since(start); took < 6*time.Second || took >= 12*time.Second {
			t.Fatalf("took %v, want one wait of 6 s", took)
		}
	})
}

func TestReplayUnclearCommit(t *testing.T) {
	t.Parallel()
	for name, mode := range map[string]fault{
		"applied_504": gatewayTimeout, "applied_closed": dropConnection, "applied_replayed": dropWithKeepAlive,
		"not_applied_504": timeoutBeforeForward, "not_applied_closed": dropBeforeForward,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newReplayFixture(t)
			proxy := newCommitProxy(t, mode)
			cat := f.openCatalog(proxy.catalogURL)
			// The first of three commits is the unclear one.
			result := f.replay(func(w *publisher) { w.catalog = cat }, ReplayOptions{CommitRows: 1})
			select {
			case <-proxy.applied:
			case <-proxy.preemptedC:
			default:
				t.Fatal("the fault never happened")
			}
			requireResult(t, result, 4, 1, 0)
			f.requireSplit([]int64{1, 2, 3, 5, 6}, []int64{4})
			f.requireChannels(replayedChannels)
		})
	}
}

// The first commit reaches the catalog after the second one moved the rows.
func TestReplayDelayedCommit(t *testing.T) {
	t.Parallel()
	f := newReplayFixture(t)
	proxy := newCommitProxy(t, holdBeforeForward)
	cat := f.openCatalog(proxy.catalogURL)
	requireResult(t, f.replay(func(w *publisher) { w.catalog = cat }, allInOne), 4, 1, 0)
	status, err := proxy.forwardSaved(f.ctx)
	must(t, err)
	if status != http.StatusConflict {
		t.Fatalf("late commit returned HTTP %d, want 409", status)
	}
	f.requireSplit([]int64{1, 2, 3, 5, 6}, []int64{4})
}

// A late commit that arrives between a reload and the next publish wins, and
// its rows count once.
func TestReplayLateCommitWins(t *testing.T) {
	t.Parallel()
	f := newReplayFixture(t)
	proxy := newCommitProxy(t, holdBeforeForward)
	cat := f.openCatalog(proxy.catalogURL)
	attempts := 0
	result := f.replay(func(w *publisher) {
		w.catalog = cat
		w.beforePublish = func(ctx context.Context) error {
			if attempts++; attempts == 2 {
				status, err := proxy.forwardSaved(ctx)
				if err != nil || status/100 != 2 {
					t.Errorf("late commit returned HTTP %d, %v", status, err)
				}
			}
			return nil
		}
	}, allInOne)
	requireResult(t, result, 4, 1, 0)
	f.requireSplit([]int64{1, 2, 3, 5, 6}, []int64{4})
}

func TestReplaysAtOnce(t *testing.T) {
	t.Parallel()
	f := newOrdersFixture(t)
	var all []int64
	for i := range int64(16) {
		f.sendChannel(uuid.NewString())
		all = append(all, i+1)
	}
	f.run()
	f.requireSplit(nil, all)
	f.alter(addChannel)
	// Both hold their first stage until the other has one too.
	var results [2]ReplayResult
	var staged sync.WaitGroup
	staged.Add(2)
	var attempts atomic.Int64
	var group errgroup.Group
	for i := range results {
		var once sync.Once
		w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
			attempts.Add(1)
			once.Do(func() { staged.Done(); staged.Wait() })
			return nil
		}}
		group.Go(func() (err error) {
			results[i], err = replay(f.ctx, w, ReplayOptions{CommitRows: 2})
			return err
		})
	}
	must(t, group.Wait())
	t.Logf("moved %d and %d in %d attempts", results[0].Moved, results[1].Moved, attempts.Load())
	if attempts.Load() <= 8 {
		t.Fatalf("%d attempts for 8 commits, so the two never met", attempts.Load())
	}
	if results[0].Moved+results[1].Moved != 16 {
		t.Fatalf("the two moved %+v, want 16 rows in all", results)
	}
	f.requireSplit(all, nil)
}

func TestReplayKill(t *testing.T) {
	t.Parallel()
	for name, mode := range map[string]fault{"staged": holdBeforeForward, "applied": holdResponse} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newReplayFixture(t)
			proxy := newCommitProxy(t, mode)
			args := []string{"replay", "-namespace", f.ident[0], "-table", f.ident[1], "-commit-rows", "1"}
			proc := f.startCommand(proxy.port, args...)
			reached := proxy.held
			if mode == holdResponse {
				reached = proxy.applied
			}
			select {
			case <-reached:
			case <-proc.done:
				t.Fatalf("replay exited early: %v\n%s", proc.err, proc.stderr.String())
			case <-f.ctx.Done():
				t.Fatal("the first commit never came")
			}
			if err := proc.kill(t); err == nil {
				t.Fatal("hard kill exited cleanly")
			}
			proxy.releaseHold()
			// The writer does not mind what the killed replay left.
			f.orders("gb")
			f.runCLIDrain("", "-orders", "-batch-rows", "2")
			again := f.startCommand("", args...)
			if err := again.wait(t, 30*time.Second); err != nil {
				t.Fatalf("replay failed: %v\n%s", err, again.stderr.String())
			}
			var result ReplayResult
			must(t, json.Unmarshal(again.stdout.Bytes(), &result))
			want := int64(4)
			if mode == holdResponse {
				want = 3 // the killed one had moved order 2
			}
			requireResult(t, result, want, 2, 0)
			if !strings.Contains(again.stderr.String(), "moved 2 rows") {
				t.Fatalf("the log misses the last commit:\n%s", again.stderr.String())
			}
			f.requireSplit([]int64{1, 2, 3, 5, 6, 7}, []int64{4, 8})
		})
	}
}

func TestReplayRefusals(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name   string
		change func(*fixture, *ReplayOptions)
		want   string
	}{
		{"unknown_batch", func(_ *fixture, o *ReplayOptions) { o.BatchID = "nope" }, "no rejected rows of batch nope"},
		{"other_rejected_table", func(f *fixture, _ *ReplayOptions) {
			f.editPosition(func(p *position) { p.Rejected = uuid.NewString() })
		}, "another table of rejected rows"},
		{"column_renamed", func(f *fixture, _ *ReplayOptions) {
			f.alter(func(u *table.UpdateSchema) { u.RenameColumn([]string{"email"}, "mail") })
		}, "column 12 is not email string"},
		{"no_rejected_table", func(f *fixture, _ *ReplayOptions) { f.ident = table.Identifier{f.ident[0], "messages"} }, "load the orders table"},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newReplayFixture(t)
			opts, broken := allInOne, f
			trial.change(&broken, &opts)
			result, err := Replay(f.ctx, f.cat, broken.ident, opts)
			if err == nil || !strings.Contains(err.Error(), trial.want) || result.Moved != 0 {
				t.Fatalf("got %+v, %v, want %q", result, err, trial.want)
			}
		})
	}
	t.Run("stops_after_ten_conflicts", func(t *testing.T) {
		t.Parallel()
		f := newReplayFixture(t)
		attempts := 0
		opts := allInOne
		var lost []int
		opts.OnRetry = func(n int, _ error) { lost = append(lost, n) }
		w := publisher{catalog: f.cat, ident: f.ident, beforePublish: func(context.Context) error {
			attempts++
			f.orders("bb")
			f.run()
			return nil
		}}
		_, err := replay(f.ctx, w, opts)
		if len(lost) != replayAttempts || lost[replayAttempts-1] != replayAttempts {
			t.Fatalf("reported lost tries %v", lost)
		}
		if err == nil || !errors.Is(err, table.ErrCommitFailed) || attempts != replayAttempts {
			t.Fatalf("%d attempts ended with %v", attempts, err)
		}
		if v := f.verify(); !v.Clean() || v.Rejected != 5+2*replayAttempts {
			t.Fatalf("verify = %+v, want all rows still rejected", v)
		}
	})
}

// Batches of four. The first breaks the rule, the second had one order with the
// new field, and the third broke the rule only because two orders did not parse.
func newRuleFixture(t *testing.T) fixture {
	t.Helper()
	f := newOrdersFixture(t)
	f.opts.Policy = []byte(amountPolicy)
	f.opts.Limits.Rows, f.opts.Limits.Age = 4, 10*time.Second
	f.orders("nngb" + "ggg")
	f.sendChannel("eight")
	f.orders("n")
	f.sendChannel("ten", "eleven")
	f.orders("b")
	f.run()
	f.requireSplit([]int64{5, 6, 7}, []int64{1, 2, 3, 4, 8, 9, 10, 11, 12})
	f.alter(addChannel)
	return f
}

func TestReplayPolicy(t *testing.T) {
	t.Parallel()
	for name, rows := range map[string]int{"one_commit": 100, "one_per_batch": 1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newRuleFixture(t)
			var refused []string
			opts := ReplayOptions{CommitRows: rows, Policy: []byte(amountPolicy), OnRefused: func(_ string, n int64, rule string) {
				refused = append(refused, fmt.Sprintf("%d %s", n, rule))
			}}
			requireResult(t, f.replay(nil, opts), 4, 2, 3)
			f.requireSplit([]int64{5, 6, 7, 8, 9, 10, 11}, []int64{1, 2, 3, 4, 12})
			if len(refused) != 1 || !strings.HasPrefix(refused[0], "3 max_null_percentage on amount: observed 66.67") {
				t.Fatalf("refused %q", refused)
			}
			// The operator decides that the rule was too strict.
			opts.Policy = []byte(strings.Replace(amountPolicy, "40", "70", 1))
			requireResult(t, f.replay(nil, opts), 3, 2, 0)
			f.requireSplit([]int64{1, 2, 3, 5, 6, 7, 8, 9, 10, 11}, []int64{4, 12})
		})
	}
}

// A peer takes the two orders with an amount out of a batch that passed. The
// order that is left breaks the rule by itself.
func TestReplayPolicyChecksTheRestAgain(t *testing.T) {
	t.Parallel()
	f := newRuleFixture(t)
	attempts := 0
	result := f.replay(func(w *publisher) {
		w.beforePublish = func(context.Context) error {
			if attempts++; attempts == 1 {
				requireResult(t, f.replay(nil, allInOne), 3, 2, 4)
			}
			return nil
		}
	}, ReplayOptions{CommitRows: 100, Policy: []byte(amountPolicy)})
	requireResult(t, result, 0, 2, 4)
	f.requireSplit([]int64{5, 6, 7, 8, 10, 11}, []int64{1, 2, 3, 4, 9, 12})
}

// A conflict that leaves the rows alone does not cost a second check.
func TestReplayPolicyKeepsVerdicts(t *testing.T) {
	t.Parallel()
	f := newRuleFixture(t)
	marks := filepath.ToSlash(filepath.Join(t.TempDir(), "marks"))
	source := broken(t, fmt.Sprintf(`        with open(%q, "a") as out:
            out.write("x")
        send(judge(policy, table, groups))
`, marks))
	attempts := 0
	result := f.replay(func(w *publisher) {
		w.gateSource = source
		w.beforePublish = func(context.Context) error {
			if attempts++; attempts == 1 {
				f.orders("gggg")
				f.run()
			}
			return nil
		}
	}, ReplayOptions{CommitRows: 100, Policy: []byte(amountPolicy)})
	requireResult(t, result, 4, 2, 3)
	checks, err := os.ReadFile(marks)
	must(t, err)
	if attempts != 2 || len(checks) != 3 {
		t.Fatalf("%d attempts ran %d checks, want 2 and one per batch", attempts, len(checks))
	}
}

// A check that breaks is no verdict: the replay stops and moves nothing.
func TestReplayPolicyCheckBreaks(t *testing.T) {
	t.Parallel()
	for name, trial := range map[string]struct{ body, want string }{
		"crash":     {"        import os; os._exit(3)\n", "ended without an answer"},
		"undecided": {"        send({'rows': table.num_rows, 'failed': [], 'undecided': ['some rule']})\n", "could not decide: some rule"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newRuleFixture(t)
			w := publisher{catalog: f.cat, ident: f.ident, gateSource: broken(t, trial.body)}
			result, err := replay(f.ctx, w, ReplayOptions{CommitRows: 100, Policy: []byte(amountPolicy)})
			if err == nil || !strings.Contains(err.Error(), trial.want) {
				t.Fatalf("replay ended with %v, want %q", err, trial.want)
			}
			requireResult(t, result, 0, 0, 0)
			f.requireSplit([]int64{5, 6, 7}, []int64{1, 2, 3, 4, 8, 9, 10, 11, 12})
		})
	}
}

func TestReplayPolicyCLI(t *testing.T) {
	t.Parallel()
	f := newRuleFixture(t)
	policy := filepath.Join(t.TempDir(), "policy.json")
	must(t, os.WriteFile(policy, []byte(amountPolicy), 0o600))
	proc := f.startCommand("", "replay", "-namespace", f.ident[0], "-table", f.ident[1], "-policy", policy)
	if err := proc.wait(t, 30*time.Second); err != nil {
		t.Fatalf("replay failed: %v\n%s", err, proc.stderr.String())
	}
	if got := strings.TrimSpace(proc.stdout.String()); got != `{"moved":4,"still_rejected":2,"rejected_by_rule":3}` {
		t.Fatalf("printed %s", got)
	}
	for _, want := range []string{"checking batches with ", "keeps 3 rows rejected: max_null_percentage on amount", "moved 4 rows"} {
		if !strings.Contains(proc.stderr.String(), want) {
			t.Fatalf("no %q in the log:\n%s", want, proc.stderr.String())
		}
	}
	f.requireSplit([]int64{5, 6, 7, 8, 9, 10, 11}, []int64{1, 2, 3, 4, 12})
}
