package tidemark

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/catalog/rest"
)

func TestNegativeControls(t *testing.T) {
	t.Parallel()

	t.Run("no_main_snapshot_requirement", func(t *testing.T) {
		t.Parallel()
		f, proxy, lateStatus, err := exerciseDelayedCommit(t, func(w *publisher) {
			w.omitMainRequirement = true
		})
		must(t, err)
		if !proxy.wasPreempted() {
			t.Fatal("proxy did not hold the first publish request")
		}
		if lateStatus != http.StatusOK {
			t.Fatalf("control expected stale delayed commit to succeed without main requirement, got HTTP %d", lateStatus)
		}
		seqs, err := scanMainSeqs(f.ctx, f.load())
		must(t, err)
		v := f.verify()
		t.Logf("no_main_snapshot_requirement: lateStatus=%d, main seqs=%v, verify=%+v", lateStatus, seqs, v)
		if !slices.Equal(seqs, []int64{1, 2}) || v.Last != 2 {
			t.Fatalf("control did not drop rows 3 and 4 as expected: seqs=%v verify=%+v", seqs, v)
		}
	})

	t.Run("no_reload_after_unclear_result", func(t *testing.T) {
		t.Parallel()
		f, proxy, err := exerciseLostAfterApply(t, gatewayTimeout, func(w *publisher) {
			w.omitUnclearReload = true
		})
		select {
		case <-proxy.applied:
		default:
			t.Fatal("proxy did not observe upstream application before 504")
		}
		if err == nil || !errors.Is(err, rest.ErrCommitStateUnknown) {
			t.Fatalf("control expected writer to stop on unclear 504, got err=%v", err)
		}
		seqs, scanErr := scanMainSeqs(f.ctx, f.load())
		must(t, scanErr)
		v := f.verify()
		t.Logf("no_reload_after_unclear_result: err=%v, main seqs=%v, verify=%+v", err, seqs, v)
		if !slices.Equal(seqs, []int64{1, 2, 3, 4}) || v.Last != 4 {
			t.Fatalf("control did not leave writer stuck before batch 3: seqs=%v verify=%+v", seqs, v)
		}
	})

	t.Run("no_position_update_in_publish", func(t *testing.T) {
		t.Parallel()
		f, proxy, err := exerciseLostAfterApply(t, gatewayTimeout, func(w *publisher) {
			w.omitPositionUpdate = true
		})
		if err == nil || !strings.Contains(err.Error(), "position moved backwards") {
			t.Fatalf("control expected writer to fail on stale position after retry, got err=%v", err)
		}
		select {
		case <-proxy.applied:
		default:
			t.Fatal("proxy did not observe upstream application before 504")
		}
		seqs, scanErr := scanMainSeqs(f.ctx, f.load())
		must(t, scanErr)
		v := f.verify()
		t.Logf("no_position_update_in_publish: err=%v, main seqs=%v, verify=%+v", err, seqs, v)
		if v.Clean() || !slices.Equal(v.Duplicate, []int64{3, 4}) || !slices.Equal(v.Extra, []int64{3, 4}) ||
			!slices.Equal(seqs, []int64{1, 2, 3, 3, 4, 4}) {
			t.Fatalf("control expected duplicate [3 4] and extra [3 4] with seqs [1 2 3 3 4 4], got verify=%+v seqs=%v", v, seqs)
		}
	})
}
