package tidemark

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

func exerciseLostAfterApply(t *testing.T, mode fault, configure func(*publisher)) (fixture, *commitProxy, error) {
	t.Helper()
	f := newMemoryFixture(t, 45*time.Second)
	// Seed batch 1 so the faulted batch exercises steady-state position recovery.
	for i := range 2 {
		f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
	}
	f.run()
	f.requireClean(1, 2)

	for i := range 4 {
		f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+3))
	}
	proxy := newCommitProxy(t, mode)
	w := publisher{catalog: f.openCatalog(proxy.catalogURL), ident: f.ident}
	if configure != nil {
		configure(&w)
	}
	err := run(f.ctx, w, f.stream, f.opts)
	return f, proxy, err
}

func TestLostResponseAfterApply(t *testing.T) {
	t.Parallel()

	for _, trial := range []struct {
		name      string
		mode      fault
		keepAlive bool
	}{
		{"504", gatewayTimeout, false},
		{"closed_no_keepalive", dropConnection, false},
		{"closed_keepalive", dropWithKeepAlive, true},
		{"client_deadline", holdResponse, false},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f, proxy, err := exerciseLostAfterApply(t, trial.mode, nil)
			must(t, err)
			select {
			case <-proxy.applied:
			default:
				t.Fatal("proxy did not observe upstream application before fault")
			}
			if trial.keepAlive {
				statuses := proxy.mainStatuses()
				keys := proxy.mainKeys()
				t.Logf("keep-alive main statuses=%v keys=%v", statuses, keys)
				// With Idempotency-Key on a reused connection, net/http replays the
				// first POST (Lakekeeper returns 200 again with the same key).
				if len(statuses) == 3 {
					proxy.requireMainStatuses(t, 200, 200, 200)
					if keys[0] == "" || keys[0] != keys[1] {
						t.Fatalf("expected replayed POST to reuse idempotency key, got %v", keys)
					}
				} else {
					proxy.requireMainStatuses(t, 200, 200)
				}
			} else {
				proxy.requireMainStatuses(t, 200, 200)
			}
			final := f.load()
			if len(final.Metadata().Snapshots()) != 3 {
				t.Fatalf("got %d snapshots for 3 batches, want 3", len(final.Metadata().Snapshots()))
			}
			if len(stagingRefs(final)) != 0 {
				t.Fatalf("expected no leftover staging refs, got %v", stagingRefs(final))
			}
			f.requireClean(1, 6)
		})
	}
}

func TestFaultBeforeCatalog(t *testing.T) {
	t.Parallel()

	for _, trial := range []struct {
		name      string
		mode      fault
		keepAlive bool
	}{
		{"504_before_forward", timeoutBeforeForward, false},
		{"closed_no_keepalive_before_forward", dropBeforeForward, false},
		{"closed_keepalive_before_forward", dropWithKeepAliveBeforeForward, true},
		{"client_deadline_before_forward", holdBeforeForward, false},
	} {
		t.Run(trial.name, func(t *testing.T) {
			t.Parallel()
			f := newMemoryFixture(t, 45*time.Second)
			for i := range 2 {
				f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
			}
			f.run()
			f.requireClean(1, 2)

			for i := range 4 {
				f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+3))
			}
			proxy := newCommitProxy(t, trial.mode)
			w := publisher{catalog: f.openCatalog(proxy.catalogURL), ident: f.ident}
			must(t, run(f.ctx, w, f.stream, f.opts))

			if !proxy.wasPreempted() {
				t.Fatal("proxy did not preempt the first main commit before forwarding")
			}
			// Upstream Lakekeeper only received the retried batch 2 and batch 3.
			proxy.requireMainStatuses(t, 200, 200)
			f.requireClean(1, 6)

			final := f.load()
			commits := proxy.allCommits()
			var preemptedKey string
			var preemptedRef string
			for _, c := range commits {
				if c.Preempted {
					preemptedKey = c.Key
					if len(c.RemovedRefs) == 1 {
						preemptedRef = c.RemovedRefs[0]
					}
					break
				}
			}
			if trial.keepAlive {
				keys := proxy.mainKeys()
				t.Logf("keep-alive before-forward preemptedKey=%q upstreamKeys=%v", preemptedKey, keys)
				if preemptedKey != "" && len(keys) > 0 && keys[0] == preemptedKey {
					// net/http replayed the same POST (same stage ref), so no leftover stage ref.
					if len(stagingRefs(final)) != 0 {
						t.Fatalf("expected 0 staging refs after keep-alive replay, got %v", stagingRefs(final))
					}
				}
			} else {
				// Writer reloaded and staged a fresh branch; the preempted stage ref never reached main.
				stages := stagingRefs(final)
				snapID, ok := stages[preemptedRef]
				if !ok {
					t.Fatalf("expected preempted stage ref %q to remain unused, got %v", preemptedRef, stages)
				}
				if mainAncestry(final)[snapID] || snapshotLogIDs(final)[snapID] {
					t.Fatalf("preempted stage ref %q (snapshot %d) reached main", preemptedRef, snapID)
				}
			}
		})
	}
}

func exerciseDelayedCommit(t *testing.T, configure func(*publisher)) (fixture, *commitProxy, int, error) {
	t.Helper()
	f := newMemoryFixture(t, 45*time.Second)
	for i := range 4 {
		f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
	}
	// Hold batch 1's first publish until the client times out, reloads, retries
	// batch 1, and also publishes batch 2; then forward the stale request.
	proxy := newCommitProxy(t, holdBeforeForward)
	w := publisher{catalog: f.openCatalog(proxy.catalogURL), ident: f.ident}
	if configure != nil {
		configure(&w)
	}
	err := run(f.ctx, w, f.stream, f.opts)
	if err != nil {
		return f, proxy, 0, err
	}
	lateStatus, fwdErr := proxy.forwardSaved(f.ctx)
	must(t, fwdErr)
	return f, proxy, lateStatus, nil
}

func TestDelayedCommit(t *testing.T) {
	t.Parallel()
	f, proxy, lateStatus, err := exerciseDelayedCommit(t, nil)
	must(t, err)
	if !proxy.wasPreempted() {
		t.Fatal("proxy did not hold the first publish request")
	}
	proxy.requireMainStatuses(t, 200, 200)
	if lateStatus != http.StatusConflict {
		t.Fatalf("delayed commit returned HTTP %d, want 409 Conflict", lateStatus)
	}
	t.Logf("delayed commit rejected with HTTP %d", lateStatus)
	f.requireClean(1, 4)

	final := f.load()
	ancestors := mainAncestry(final)
	logIDs := snapshotLogIDs(final)
	stages := stagingRefs(final)
	if len(stages) != 1 {
		t.Fatalf("expected 1 leftover staging ref from the timed-out attempt, got %v", stages)
	}
	for name, snapID := range stages {
		if ancestors[snapID] || logIDs[snapID] {
			t.Fatalf("delayed stage ref %q (snapshot %d) reached main", name, snapID)
		}
	}
}
