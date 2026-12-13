package cron

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo/gen"
)

func TestFailedPagesYieldWorkersAndResumeAtCursor(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC))
	base := NewMemoryStore()
	for shard := uint32(0); shard < 3; shard++ {
		for j := 0; j < 3; j++ {
			base.SeedRecurring(RecurringJob{Shard: shard, ID: fmt.Sprint(j), Schedule: "0 12 * * *", Target: "sink"})
		}
	}
	var fail atomic.Bool
	fail.Store(true)
	var first, retries atomic.Int32
	store := &hookStore{MemoryStore: base, onRecurring: func(ctx context.Context, ids []uint32, cur *JobCursor, n int) ([]RecurringJob, error) {
		if cur == nil {
			first.Add(1)
		} else if ids[0] < 2 && fail.Load() {
			retries.Add(1)
			return nil, context.DeadlineExceeded
		}
		return base.Recurring(ctx, ids, cur, n)
	}}
	opts := drainTestOptions(clk, nil)
	opts.ShardCount = 3
	opts.ScanShardBatchSize = 1
	opts.ScanPageSize = 2
	opts.ScanMaxPagesPerSec = 10000
	node := startTestNode(t, "pages@localhost")
	pid, err := node.Spawn(Factory(store, testBook(node.Name()), opts), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 2*time.Second, func() bool { return retries.Load() >= 2 && getStats(t, node, pid).ActiveShards == 1 }, "healthy group activated while both other groups fail")
	fail.Store(false)
	waitCond(t, 2*time.Second, func() bool { st := getStats(t, node, pid); return st.ActiveShards == 3 && st.LoadedRecurringJobs == 9 }, "failed pages recovered")
	if first.Load() != 3 {
		t.Fatalf("read first pages %d times, want 3", first.Load())
	}
}

func TestCatchUpRetryKeepsLoadedRows(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC))
	base := NewMemoryStore()
	for i := 0; i < 5; i++ {
		base.SeedRecurring(RecurringJob{Shard: 0, ID: fmt.Sprint(i), Schedule: "0 12 * * *", Target: "sink"})
	}
	var failed atomic.Bool
	store := &hookStore{MemoryStore: base, onChanges: func(ctx context.Context, c []ShardSyncCursor, n int) ([]Bound, []ChangeRow, error) {
		if n > 0 && failed.CompareAndSwap(false, true) {
			base.UpsertRecurring(RecurringJob{Shard: 0, ID: "late", Schedule: "0 12 * * *", Target: "sink"})
			return nil, nil, context.DeadlineExceeded
		}
		return base.Changes(ctx, c, n)
	}}
	opts := drainTestOptions(clk, nil)
	opts.ScanPageSize = 2
	node := startTestNode(t, "catch@localhost")
	pid, err := node.Spawn(Factory(store, testBook(node.Name()), opts), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 2*time.Second, func() bool { st := getStats(t, node, pid); return st.ActiveShards == 1 && st.LoadedRecurringJobs == 6 }, "incremental retry applies concurrent change")
	if got := base.Metrics.RecurringCalls.Load(); got != 3 {
		t.Fatalf("cold scan pages=%d, want 3", got)
	}
}

func TestOnceContinuationLetsActivePollRun(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC))
	slot := SlotOf(clk.Now())
	base := NewMemoryStore()
	for i := 0; i < 4; i++ {
		base.PutOnce(OnceJob{ID: fmt.Sprint(i), Slot: slot + 1, Target: "sink"})
	}
	first := make(chan struct{})
	release := make(chan struct{})
	var polled, early atomic.Bool
	store := &hookStore{MemoryStore: base, onScanOnce: func(ctx context.Context, s int64, ids []uint32, cur *JobCursor, n int) ([]OnceJob, error) {
		if s == slot+1 {
			if cur == nil {
				close(first)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			} else if polled.Load() {
				early.Store(true)
			}
		}
		return base.Once(ctx, s, ids, cur, n)
	}, onChanges: func(ctx context.Context, c []ShardSyncCursor, n int) ([]Bound, []ChangeRow, error) {
		b, rows, err := base.Changes(ctx, c, n)
		if len(rows) > 0 {
			polled.Store(true)
		}
		return b, rows, err
	}}
	var received atomic.Int32
	opts := drainTestOptions(clk, TriggerFunc(func(_ context.Context, _ gen.Process, _ RouteLocator, items []DispatchItem) (int, int, error) {
		for _, item := range items {
			if item.JobID == "new" && item.ScheduledAt.Equal(SlotTime(slot+2)) {
				received.Add(1)
			}
		}
		return len(items), 0, nil
	}))
	opts.SyncWorkers = 1
	opts.ScanPageSize = 1
	node := startTestNode(t, "poll@localhost")
	pid, err := node.Spawn(Factory(store, testBook(node.Name()), opts), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 2*time.Second, func() bool { return persistedSlot(base, 0) == slot }, "initial minute")
	clk.Advance(time.Minute)
	_ = node.Send(pid, msgMinuteTick{})
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		t.Fatal("missing first page")
	}
	base.UpsertRecurring(RecurringJob{ID: "new", Schedule: "2 10 * * *", Target: "sink"})
	_ = node.Send(pid, msgSyncTick{})
	_ = getStats(t, node, pid)
	close(release)
	waitCond(t, 2*time.Second, func() bool { return persistedSlot(base, 0) == slot+1 }, "all once pages")
	if !early.Load() {
		t.Fatal("recurring change was starved by one-shot pages")
	}
	clk.Advance(time.Minute)
	_ = node.Send(pid, msgMinuteTick{})
	waitCond(t, 2*time.Second, func() bool { return received.Load() == 1 }, "new recurring job at 10:02")
}
