package tidemark

import (
	"fmt"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func assertDisjointStages(t *testing.T, commitsA, commitsB []recordedCommit) {
	t.Helper()
	stagedA := make(map[string]bool)
	stagedB := make(map[string]bool)
	for _, c := range commitsA {
		for _, r := range c.StagedRefs {
			stagedA[r] = true
		}
	}
	for _, c := range commitsB {
		for _, r := range c.StagedRefs {
			if stagedA[r] {
				t.Fatalf("both writers staged the same ref %q", r)
			}
			stagedB[r] = true
		}
	}
	for _, c := range commitsA {
		for _, r := range c.RemovedRefs {
			if stagedB[r] {
				t.Fatalf("writer A removed writer B's staging ref %q", r)
			}
			if !stagedA[r] {
				t.Fatalf("writer A removed unknown staging ref %q", r)
			}
		}
	}
	for _, c := range commitsB {
		for _, r := range c.RemovedRefs {
			if stagedA[r] {
				t.Fatalf("writer B removed writer A's staging ref %q", r)
			}
			if !stagedB[r] {
				t.Fatalf("writer B removed unknown staging ref %q", r)
			}
		}
	}
}

func TestTwoWriters(t *testing.T) {
	t.Parallel()

	t.Run("started_together_real_409", func(t *testing.T) {
		t.Parallel()
		f := newMemoryFixture(t, 45*time.Second)
		for i := range 10 {
			f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
		}

		// Hold both writers' first main commits so both stage from main=nil,
		// then let writer A commit first and verify B's live stage survives
		// before releasing B into a real 409 Conflict.
		aAtMain := make(chan struct{})
		bAtMain := make(chan struct{})
		releaseB := make(chan struct{})
		var aOnce, bOnce sync.Once
		var aFirstDone atomic.Bool

		proxyA := newCommitProxy(t, passThrough, withBeforeMainForward(func(_ *http.Request, _ []byte) {
			aOnce.Do(func() {
				close(aAtMain)
				select {
				case <-bAtMain:
				case <-f.ctx.Done():
				}
			})
		}))
		proxyB := newCommitProxy(t, passThrough, withBeforeMainForward(func(_ *http.Request, _ []byte) {
			bOnce.Do(func() {
				close(bAtMain)
				select {
				case <-releaseB:
				case <-f.ctx.Done():
				}
			})
		}))

		procA := f.startCLI(proxyA.port, "-drain", "-batch-rows", "2")
		procB := f.startCLI(proxyB.port, "-drain", "-batch-rows", "2")

		// Wait for both writers to stage and reach their first moveMain.
		select {
		case <-aAtMain:
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for writer A first main commit")
		}
		select {
		case <-bAtMain:
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for writer B first main commit")
		}

		// Wait for writer A's first main commit to succeed while B is still held.
		poll := time.NewTicker(15 * time.Millisecond)
		for !aFirstDone.Load() {
			if statuses := proxyA.mainStatuses(); len(statuses) >= 1 {
				aFirstDone.Store(true)
				break
			}
			select {
			case <-poll.C:
			case <-f.ctx.Done():
				poll.Stop()
				t.Fatal("timed out waiting for writer A first main commit status")
			}
		}
		poll.Stop()

		// Right after A moved main, B's live staging ref must still exist on the table.
		afterA := f.load()
		stagesAfterA := stagingRefs(afterA)
		var bStageRef string
		for _, c := range proxyB.allCommits() {
			if len(c.StagedRefs) > 0 {
				bStageRef = c.StagedRefs[0]
				break
			}
		}
		if bStageRef == "" {
			t.Fatal("proxy B did not record writer B's staging ref")
		}
		if _, ok := stagesAfterA[bStageRef]; !ok {
			t.Fatalf("writer A deleted or published writer B's live stage %q; remaining refs: %v", bStageRef, stagesAfterA)
		}

		// Release writer B into its first moveMain -> must receive 409 Conflict.
		close(releaseB)

		if err := procA.wait(t, 30*time.Second); err != nil {
			t.Fatalf("writer A failed: %v\nstderr: %s", err, procA.stderr.String())
		}
		if err := procB.wait(t, 30*time.Second); err != nil {
			t.Fatalf("writer B failed: %v\nstderr: %s", err, procB.stderr.String())
		}

		statusesA := proxyA.mainStatuses()
		statusesB := proxyB.mainStatuses()
		t.Logf("writer A main statuses=%v, writer B main statuses=%v", statusesA, statusesB)
		if !slices.Contains(statusesA, http.StatusConflict) && !slices.Contains(statusesB, http.StatusConflict) {
			t.Fatalf("expected at least one real 409 Conflict, got A=%v B=%v", statusesA, statusesB)
		}

		assertDisjointStages(t, proxyA.allCommits(), proxyB.allCommits())
		f.requireClean(1, 10)

		// B's conflicted stage ref must never have reached main.
		final := f.load()
		bSnapID := stagesAfterA[bStageRef]
		if mainAncestry(final)[bSnapID] || snapshotLogIDs(final)[bSnapID] {
			t.Fatalf("conflicted stage ref %q (snapshot %d) reached main", bStageRef, bSnapID)
		}
	})

	t.Run("unequal_batch_sizes_partial_overlap", func(t *testing.T) {
		t.Parallel()
		f := newMemoryFixture(t, 45*time.Second)
		for i := range 10 {
			ct := ""
			if i%2 == 0 {
				ct = "application/octet-stream"
			}
			var payload []byte
			if i%3 != 0 {
				payload = []byte{byte(i), 0x00, 0xff, byte('a' + i)}
			}
			f.send(fmt.Sprintf("sub.%d", i%3), ct, payload)
		}

		// Writer A publishes [1,2] first while Writer B has staged [1..5] from empty table.
		// On 409, Writer B must reload, slice [3,4,5] with start=2, and publish without corruption.
		aAtMain := make(chan struct{})
		bAtMain := make(chan struct{})
		releaseB := make(chan struct{})
		var aOnce, bOnce sync.Once

		proxyA := newCommitProxy(t, passThrough, withBeforeMainForward(func(_ *http.Request, _ []byte) {
			aOnce.Do(func() {
				close(aAtMain)
				select {
				case <-bAtMain:
				case <-f.ctx.Done():
				}
			})
		}))
		proxyB := newCommitProxy(t, passThrough, withBeforeMainForward(func(_ *http.Request, _ []byte) {
			bOnce.Do(func() {
				close(bAtMain)
				select {
				case <-releaseB:
				case <-f.ctx.Done():
				}
			})
		}))

		procA := f.startCLI(proxyA.port, "-drain", "-batch-rows", "2")
		procB := f.startCLI(proxyB.port, "-drain", "-batch-rows", "5")

		select {
		case <-aAtMain:
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for writer A")
		}
		select {
		case <-bAtMain:
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for writer B")
		}

		poll := time.NewTicker(15 * time.Millisecond)
		for len(proxyA.mainStatuses()) == 0 {
			select {
			case <-poll.C:
			case <-f.ctx.Done():
				poll.Stop()
				t.Fatal("timed out waiting for writer A batch 1")
			}
		}
		poll.Stop()
		close(releaseB)

		if err := procA.wait(t, 30*time.Second); err != nil {
			t.Fatalf("writer A failed: %v\nstderr: %s", err, procA.stderr.String())
		}
		if err := procB.wait(t, 30*time.Second); err != nil {
			t.Fatalf("writer B failed: %v\nstderr: %s", err, procB.stderr.String())
		}

		t.Logf("unequal batches: A main=%v, B main=%v", proxyA.mainStatuses(), proxyB.mainStatuses())
		if !slices.Contains(proxyB.mainStatuses(), http.StatusConflict) {
			t.Fatalf("expected writer B to hit 409 on overlapping batch, got %v", proxyB.mainStatuses())
		}
		assertDisjointStages(t, proxyA.allCommits(), proxyB.allCommits())
		f.requireClean(1, 10)
	})

	t.Run("one_killed_while_other_continues", func(t *testing.T) {
		t.Parallel()
		f := newMemoryFixture(t, 45*time.Second)
		for i := range 10 {
			f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
		}

		// Hold writer A after it writes its stage ref and before moveMain reaches Lakekeeper.
		proxyA := newCommitProxy(t, holdBeforeForward)
		procA := f.startCLI(proxyA.port, "-drain", "-batch-rows", "2")

		select {
		case <-proxyA.held:
		case <-procA.done:
			t.Fatalf("writer A exited before stage was held: %v\nstderr: %s", procA.err, procA.stderr.String())
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for writer A to hold its stage")
		}

		stagesA := stagingRefs(f.load())
		if len(stagesA) != 1 {
			t.Fatalf("expected 1 live stage from writer A, got %v", stagesA)
		}
		var aRef string
		var aSnap int64
		for k, v := range stagesA {
			aRef, aSnap = k, v
		}

		// Start writer B; pause B right before its 2nd main commit so we can verify
		// B left A's live stage intact while A is alive, then kill A while B continues.
		var bMainCount atomic.Int32
		bAtBatch2 := make(chan struct{})
		aKilled := make(chan struct{})
		proxyB := newCommitProxy(t, passThrough, withBeforeMainForward(func(_ *http.Request, _ []byte) {
			if bMainCount.Add(1) == 2 {
				close(bAtBatch2)
				select {
				case <-aKilled:
				case <-f.ctx.Done():
				}
			}
		}))
		procB := f.startCLI(proxyB.port, "-drain", "-batch-rows", "2")

		select {
		case <-bAtBatch2:
		case <-procB.done:
			t.Fatalf("writer B exited before batch 2: %v\nstderr: %s", procB.err, procB.stderr.String())
		case <-f.ctx.Done():
			t.Fatal("timed out waiting for writer B to reach batch 2")
		}

		// While A is still alive and B already published batch 1, A's stage ref must still exist.
		mid := f.load()
		if _, ok := stagingRefs(mid)[aRef]; !ok {
			t.Fatalf("writer B deleted writer A's live stage %q while A was running", aRef)
		}
		if mainAncestry(mid)[aSnap] {
			t.Fatalf("writer B published writer A's live stage %q (snapshot %d)", aRef, aSnap)
		}

		// Hard kill writer A while writer B continues draining the remaining batches.
		killErr := procA.kill(t)
		proxyA.releaseHold()
		if killErr == nil {
			t.Fatal("hard kill of writer A unexpectedly exited cleanly")
		}
		close(aKilled)

		if err := procB.wait(t, 30*time.Second); err != nil {
			t.Fatalf("writer B failed after writer A was killed: %v\nstderr: %s", err, procB.stderr.String())
		}

		assertDisjointStages(t, proxyA.allCommits(), proxyB.allCommits())
		f.requireClean(1, 10)

		final := f.load()
		if _, ok := stagingRefs(final)[aRef]; !ok {
			t.Fatalf("killed writer A's stage %q was unexpectedly removed", aRef)
		}
		if mainAncestry(final)[aSnap] || snapshotLogIDs(final)[aSnap] {
			t.Fatalf("killed writer A's stage %q (snapshot %d) reached main", aRef, aSnap)
		}
	})
}

func TestLeftoverStagingRefs(t *testing.T) {
	t.Parallel()
	f := newMemoryFixture(t, 45*time.Second)
	for i := range 6 {
		f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+1))
	}

	leftovers := make(map[string]int64)
	for killNum := 1; killNum <= 2; killNum++ {
		proxy := newCommitProxy(t, holdBeforeForward)
		proc := f.startCLI(proxy.port, "-drain", "-batch-rows", "2")
		select {
		case <-proxy.held:
		case <-proc.done:
			t.Fatalf("kill %d: tidemark exited before hold: %v\nstderr: %s", killNum, proc.err, proc.stderr.String())
		case <-f.ctx.Done():
			t.Fatalf("kill %d: timed out waiting for stage hold", killNum)
		}
		killErr := proc.kill(t)
		proxy.releaseHold()
		if killErr == nil {
			t.Fatalf("kill %d: hard kill unexpectedly exited cleanly", killNum)
		}
		stages := stagingRefs(f.load())
		if len(stages) != killNum {
			t.Fatalf("after kill %d: got %d staging refs %v, want %d", killNum, len(stages), stages, killNum)
		}
		for k, v := range stages {
			leftovers[k] = v
		}
	}

	// Drain initial 6 messages, then append 2 more and drain again.
	f.runCLIDrain("", "-batch-rows", "2")
	f.requireClean(1, 6)
	for i := range 2 {
		f.send("data", "text/plain", fmt.Appendf(nil, "msg-%d", i+7))
	}
	f.runCLIDrain("", "-batch-rows", "2")
	f.requireClean(1, 8)

	// Leftover staging refs remain untouched on the table (tidemark never deletes
	// another run's stage ref) and none of their snapshots ever appear on main.
	final := f.load()
	finalStages := stagingRefs(final)
	if len(finalStages) != len(leftovers) {
		t.Fatalf("expected only the %d killed staging refs to remain, got %v", len(leftovers), finalStages)
	}
	ancestors := mainAncestry(final)
	logIDs := snapshotLogIDs(final)
	if len(ancestors) != 4 {
		t.Fatalf("expected 4 snapshots in main ancestry for 4 published batches, got %d", len(ancestors))
	}
	for name, snapID := range leftovers {
		gotSnap, ok := finalStages[name]
		if !ok || gotSnap != snapID {
			t.Fatalf("leftover stage ref %q changed: got %d (present=%t), want %d", name, gotSnap, ok, snapID)
		}
		if ancestors[snapID] || logIDs[snapID] {
			t.Fatalf("leftover stage ref %q (snapshot %d) reached main", name, snapID)
		}
	}
}
