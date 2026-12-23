package tidemark

import (
	"fmt"
	"testing"
	"time"
)

func TestKillSteps(t *testing.T) {
	t.Parallel()

	t.Run("batch_open", func(t *testing.T) {
		t.Parallel()
		f := newMemoryFixture(t, 45*time.Second)
		for i := range 2 {
			f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
		}
		// Large row and age limits keep the 2 messages in an open batch until killed.
		proc := f.startCLI("", "-batch-rows", "5", "-batch-age", "30s")

		// Wait on broker consumer state: both messages delivered and consumer back in pull wait.
		poll := time.NewTicker(25 * time.Millisecond)
		defer poll.Stop()
		for {
			var delivered uint64
			var waiting int
			list := f.stream.ListConsumers(f.ctx)
			for info := range list.Info() {
				if info.Delivered.Stream > delivered {
					delivered = info.Delivered.Stream
					waiting = info.NumWaiting
				}
			}
			must(t, list.Err())
			if delivered == 2 && waiting >= 1 {
				break
			}
			select {
			case <-proc.done:
				t.Fatalf("tidemark exited before holding open batch: %v\nstderr: %s", proc.err, proc.stderr.String())
			case <-poll.C:
			case <-f.ctx.Done():
				t.Fatalf("timed out waiting for open batch on broker (delivered=%d waiting=%d)", delivered, waiting)
			}
		}

		// Prove from catalog state that nothing was staged or published before kill.
		before := f.load()
		if before.CurrentSnapshot() != nil || len(stagingRefs(before)) != 0 {
			t.Fatalf("expected empty table while batch open, got main=%v stages=%v", before.CurrentSnapshot(), stagingRefs(before))
		}

		// Hard kill (no signal handler).
		if err := proc.kill(t); err == nil {
			t.Fatal("hard kill unexpectedly exited cleanly")
		}

		// Still nothing on catalog after kill.
		afterKill := f.load()
		if afterKill.CurrentSnapshot() != nil || len(stagingRefs(afterKill)) != 0 {
			t.Fatalf("killed open batch left catalog changes: main=%v stages=%v", afterKill.CurrentSnapshot(), stagingRefs(afterKill))
		}

		for i := range 2 {
			f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+3))
		}
		f.runCLIDrain("", "-batch-rows", "2")
		v := f.runCLIVerify()
		if !v.Clean() || v.First != 1 || v.Last != 4 {
			t.Fatalf("verify after open-batch kill = %+v, want clean 1..4", v)
		}
	})

	t.Run("stage_written_not_published", func(t *testing.T) {
		t.Parallel()
		f := newMemoryFixture(t, 45*time.Second)
		for i := range 4 {
			f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
		}
		proxy := newCommitProxy(t, holdBeforeForward)
		proc := f.startCLI(proxy.port, "-drain", "-batch-rows", "2")

		select {
		case <-proxy.held:
		case <-proc.done:
			t.Fatalf("tidemark exited before stage publish was held: %v\nstderr: %s", proc.err, proc.stderr.String())
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for held main commit after stage")
		}

		// Prove from catalog state: staging branch exists, main has not moved.
		atHold := f.load()
		stages := stagingRefs(atHold)
		if atHold.CurrentSnapshot() != nil || len(stages) != 1 {
			t.Fatalf("expected 1 staging ref and no main snapshot, got main=%v stages=%v", atHold.CurrentSnapshot(), stages)
		}

		killErr := proc.kill(t)
		proxy.releaseHold()
		if killErr == nil {
			t.Fatal("hard kill unexpectedly exited cleanly")
		}

		// Main still absent and staging ref still present after kill.
		afterKill := f.load()
		if afterKill.CurrentSnapshot() != nil || len(stagingRefs(afterKill)) != 1 {
			t.Fatalf("after kill expected 1 stage ref and nil main, got main=%v stages=%v", afterKill.CurrentSnapshot(), stagingRefs(afterKill))
		}

		f.runCLIDrain("", "-batch-rows", "2")
		f.requireClean(1, 4)

		// Prove the killed writer's staging ref never reached main.
		final := f.load()
		ancestors := mainAncestry(final)
		logIDs := snapshotLogIDs(final)
		for name, snapID := range stages {
			if ancestors[snapID] || logIDs[snapID] {
				t.Fatalf("killed stage ref %q (snapshot %d) reached main", name, snapID)
			}
		}
	})

	t.Run("publish_applied_response_not_received", func(t *testing.T) {
		t.Parallel()
		f := newMemoryFixture(t, 45*time.Second)
		for i := range 4 {
			f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
		}
		proxy := newCommitProxy(t, holdResponse)
		proc := f.startCLI(proxy.port, "-drain", "-batch-rows", "2")

		select {
		case <-proxy.applied:
		case <-proc.done:
			t.Fatalf("tidemark exited before publish applied: %v\nstderr: %s", proc.err, proc.stderr.String())
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for publish to apply at catalog")
		}

		// Prove from catalog state: batch 1 is already on main and its stage ref is removed.
		atApply := f.load()
		p, err := readPosition(atApply)
		must(t, err)
		if p == nil || p.First != 1 || p.Last != 2 {
			t.Fatalf("expected catalog position 1..2 when response held, got %+v", p)
		}
		if len(stagingRefs(atApply)) != 0 {
			t.Fatalf("expected stage ref removed on applied publish, got %v", stagingRefs(atApply))
		}
		firstMain := *mainID(atApply)

		killErr := proc.kill(t)
		proxy.releaseHold()
		if killErr == nil {
			t.Fatal("hard kill unexpectedly exited cleanly")
		}
		proxy.requireMainStatuses(t, 200)

		f.runCLIDrain("", "-batch-rows", "2")
		f.requireClean(1, 4)

		// Batch 1 was not re-published: exactly 2 snapshots (batch 1 + batch 2), parent is firstMain.
		final := f.load()
		if len(final.Metadata().Snapshots()) != 2 {
			t.Fatalf("got %d snapshots, want 2 (no duplicate batch 1)", len(final.Metadata().Snapshots()))
		}
		if final.CurrentSnapshot().ParentSnapshotID == nil || *final.CurrentSnapshot().ParentSnapshotID != firstMain {
			t.Fatalf("batch 2 parent = %v, want firstMain %d", final.CurrentSnapshot().ParentSnapshotID, firstMain)
		}
	})

	t.Run("publish_acknowledged", func(t *testing.T) {
		t.Parallel()
		f := newMemoryFixture(t, 45*time.Second)
		for i := range 4 {
			f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
		}
		proxy := newCommitProxy(t, blockAfterMainAck)
		proc := f.startCLI(proxy.port, "-drain", "-batch-rows", "2")

		// afterAck fires on the table request for batch 2, which only runs after batch 1's 200 OK was processed.
		select {
		case <-proxy.afterAck:
		case <-proc.done:
			t.Fatalf("tidemark exited before batch 2 request after batch 1 ack: %v\nstderr: %s", proc.err, proc.stderr.String())
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for batch 2 after batch 1 acknowledgement")
		}

		// Prove catalog state: batch 1 published and no batch 2 stage yet.
		atAck := f.load()
		p, err := readPosition(atAck)
		must(t, err)
		if p == nil || p.First != 1 || p.Last != 2 {
			t.Fatalf("expected catalog position 1..2 after ack, got %+v", p)
		}
		if len(stagingRefs(atAck)) != 0 {
			t.Fatalf("expected no staging refs after ack, got %v", stagingRefs(atAck))
		}
		firstMain := *mainID(atAck)

		killErr := proc.kill(t)
		proxy.releaseHold()
		if killErr == nil {
			t.Fatal("hard kill unexpectedly exited cleanly")
		}
		proxy.requireMainStatuses(t, 200)

		f.runCLIDrain("", "-batch-rows", "2")
		f.requireClean(1, 4)

		final := f.load()
		if len(final.Metadata().Snapshots()) != 2 {
			t.Fatalf("got %d snapshots, want 2", len(final.Metadata().Snapshots()))
		}
		if final.CurrentSnapshot().ParentSnapshotID == nil || *final.CurrentSnapshot().ParentSnapshotID != firstMain {
			t.Fatalf("batch 2 parent = %v, want firstMain %d", final.CurrentSnapshot().ParentSnapshotID, firstMain)
		}
	})
}
