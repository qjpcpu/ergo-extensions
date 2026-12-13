package cron

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"ergo.services/ergo/testing/unit"
	"github.com/qjpcpu/ergo-extensions/v2/system/internal/core"
)

func TestShutdownFlushesUnacknowledgedInFlightSave(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore()

	advanceEntered := make(chan struct{})
	var firstBlocked atomic.Bool
	store := &hookStore{
		MemoryStore: base,
		onSave: func(ctx context.Context, marks map[uint32]Watermark) error {
			if firstBlocked.CompareAndSwap(false, true) {
				close(advanceEntered)
				<-ctx.Done() // Simulate slow in-flight save canceled by Terminate!
				return ctx.Err()
			}
			return base.SaveWatermarks(ctx, marks)
		},
	}

	node := startTestNode(t, "shutdown-flush@localhost")
	schedPID, err := node.Spawn(Factory(store, testBook(node.Name()), SchedulerOptions{
		ShardCount:        1,
		RetryInterval:     50 * time.Millisecond,
		SyncInterval:      5 * time.Second,
		SlotFlushInterval: 30 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = schedPID

	// Wait until flushDirtySlots has started the first (blocked) save call.
	select {
	case <-advanceEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight save")
	}

	// Shut down node while save is still unacknowledged: Terminate must still flush slot0!
	node.Stop()
	node.Wait()

	if persisted := persistedSlot(base, 0); persisted != slot0 {
		t.Fatalf("expected Terminate to flush unacknowledged slot %d, got %d", slot0, persisted)
	}
}

func TestDrainDueEnforcesPersistedWatermarkAheadOfLocalClock(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore()

	// Shard 0 already completed slot0+1 on a clock-ahead peer; Shard 1 is behind at slot0-1.
	if err := store.SaveWatermarks(context.Background(), map[uint32]Watermark{0: checkpoint(slot0+1, false), 1: checkpoint(slot0-1, false)}); err != nil {
		t.Fatal(err)
	}

	store.UpsertRecurring(RecurringJob{ID: "job-s0", Shard: 0, Schedule: "* * * * *", Target: "receiver"})
	store.UpsertRecurring(RecurringJob{ID: "job-s1", Shard: 1, Schedule: "* * * * *", Target: "receiver"})

	node := startTestNode(t, "watermark-ahead@localhost")
	var mu sync.Mutex
	var msgs []MessageTrigger
	if _, err := node.SpawnRegister("receiver", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu, msgs: &msgs}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	schedPID, err := node.Spawn(Factory(store, testBook(node.Name()), SchedulerOptions{
		ShardCount:        2,
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      5 * time.Second,
		SlotFlushInterval: 40 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// At slot0: only job-s1 should fire; job-s0 MUST NOT fire.
	waitCond(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(msgs) == 1
	}, "job-s1 fired at slot0")

	// Advance to slot0+1: job-s1 fires again, triggering drainDue across all active shards.
	// job-s0 STILL has lastSlot = slot0+1, so job-s0 MUST NOT fire at slot0+1!
	clk.Set(SlotTime(slot0 + 1))
	_ = node.Send(schedPID, msgMinuteTick{})
	waitCond(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(msgs) == 2
	}, "job-s1 fired at slot0+1")

	mu.Lock()
	for _, m := range msgs {
		if m.JobID == "job-s0" {
			mu.Unlock()
			t.Fatalf("shard 0 fired at slot %d despite persisted lastSlot=%d", SlotOf(m.ScheduledAt), slot0+1)
		}
	}
	mu.Unlock()

	// Advance to slot0+2: NOW both job-s0 and job-s1 fire!
	clk.Set(SlotTime(slot0 + 2))
	_ = node.Send(schedPID, msgMinuteTick{})
	waitCond(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(msgs) == 4
	}, "both job-s0 and job-s1 fired at slot0+2")
}

// Keep dispatch workers tracked after a failed send so MessageDownPID replaces them.
func TestDispatchWorkerTrackedAndReplacedAfterFailedSend(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore()

	node := startTestNode(t, "disp-track@localhost")
	var delivered atomic.Int32
	var trigMu sync.Mutex
	customTrig := TriggerFunc(func(ctx context.Context, proc gen.Process, loc RouteLocator, items []DispatchItem) (int, int, error) {
		trigMu.Lock()
		defer trigMu.Unlock()
		delivered.Add(int32(len(items)))
		return len(items), 0, nil
	})

	schedPID, err := node.Spawn(Factory(store, testBook(node.Name()), SchedulerOptions{
		ShardCount:        1,
		DispatchWorkers:   1, // single dispatch worker!
		Trigger:           customTrig,
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      5 * time.Second,
		SlotFlushInterval: 40 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, node, schedPID).ActiveShards == 1
	}, "scheduler active")

	// Also directly verify Process state machine when Send fails to a dead worker before MessageDownPID arrives:
	uNode := unit.StartNode(t, "disp-unit@localhost", gen.NodeOptions{})
	pSubj, err := uNode.Spawn(Factory(store, testBook(uNode.Name()), SchedulerOptions{
		ShardCount:      1,
		DispatchWorkers: 1,
		InitDelay:       time.Hour,
		Clock:           clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := pSubj.Behavior().(*Process)
	p.dispatchQueue = newBoundedDispatchQueue(16)

	deadPID := gen.PID{Node: uNode.Name(), ID: 999999}
	p.dispatchWorkers[deadPID] = struct{}{}
	p.idleDispatch = []gen.PID{deadPID}
	p.dispatchQueue.Push(DispatchItem{JobID: "j1", TargetKind: TargetActorRoute, Target: "a"}, 0)

	// pumpDispatch pops deadPID from idleDispatch and p.Send fails -> deadPID MUST remain in p.dispatchWorkers!
	p.pumpDispatch()
	if _, stillTracked := p.dispatchWorkers[deadPID]; !stillTracked {
		t.Fatal("dead dispatch worker was dropped from dispatchWorkers before MessageDownPID")
	}
	if len(p.idleDispatch) != 0 {
		t.Fatalf("expected dead worker removed from idleDispatch, got %v", p.idleDispatch)
	}

	// Now kill all children on the live node simultaneously with emitting jobs and verify replacement delivers new jobs!
	allPIDs, _ := node.ProcessList()
	for _, pid := range allPIDs {
		info, ierr := node.ProcessInfo(pid)
		if ierr == nil && info.Parent == schedPID {
			_ = node.Kill(pid)
		}
	}
	store.PutOnce(OnceJob{ID: "after-kill", Shard: 0, Slot: slot0 + 1, Target: "x"})
	clk.Set(SlotTime(slot0 + 1))
	_ = node.Send(schedPID, msgMinuteTick{})

	waitCond(t, 3*time.Second, func() bool {
		return delivered.Load() >= 1
	}, "replaced single dispatch worker delivered job after crash")
}

// Late scan/sync replies from an older task/request must not clobber a worker's new assignment.
func TestStaleScanAndSyncRepliesDoNotClobberNewAssignments(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	uNode := unit.StartNode(t, "stale-reply@localhost", gen.NodeOptions{})
	pSubj, err := uNode.Spawn(Factory(NewMemoryStore(), testBook(uNode.Name()), SchedulerOptions{
		ShardCount: 2,
		InitDelay:  time.Hour,
		Clock:      clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := pSubj.Behavior().(*Process)

	scanW := gen.PID{Node: uNode.Name(), ID: 101}
	syncW := gen.PID{Node: uNode.Name(), ID: 102}
	p.scanWorkers[scanW] = 2
	p.syncWorkers[syncW] = &syncAssignment{reqID: 2, kind: syncKindPoll, shards: []uint32{0}}

	// Deliver stale replies for taskID=1 / reqID=1 from a previous assignment.
	p.handleScanPageResp(msgScanPageResp{worker: scanW, taskID: 1})
	p.handleSyncPollResp(msgSyncPollResp{worker: syncW, reqID: 1, kind: syncKindPoll})
	p.handleScanOnceResp(msgScanOnceResp{worker: syncW, reqID: 1})
	p.handleCompactResp(msgCompactResp{worker: syncW, reqID: 1, kind: syncKindCompactOnce})

	if p.scanWorkers[scanW] != 2 {
		t.Fatalf("stale scan reply clobbered worker assignment: got %d want 2", p.scanWorkers[scanW])
	}
	if p.syncWorkers[syncW] == nil || p.syncWorkers[syncW].reqID != 2 {
		t.Fatalf("stale sync reply clobbered worker assignment: got %+v", p.syncWorkers[syncW])
	}
}

// A hot shard continuously returning HasMore must not starve other active shards from polling.
func TestHotShardFollowUpDoesNotStarveOtherActiveShards(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	base := NewMemoryStore()
	base.UpsertRecurring(RecurringJob{ID: "hot-0", Shard: 0, Schedule: "* * * * *", Target: "sink"})
	base.UpsertRecurring(RecurringJob{ID: "cold-1", Shard: 1, Schedule: "* * * * *", Target: "sink"})

	var hotActive atomic.Bool
	store := &hookStore{
		MemoryStore: base,
		onChanges: func(ctx context.Context, c []ShardSyncCursor, n int) ([]Bound, []ChangeRow, error) {
			if n > 0 && hotActive.Load() && c[0].Shard == 0 {
				base.UpsertRecurring(RecurringJob{ID: "hot-0", Shard: 0, Schedule: "* * * * *", Target: "sink"})
				base.DeleteRecurring(0, "tombstone")
			}
			return base.Changes(ctx, c, n)
		},
	}

	node := startTestNode(t, "hot-poll@localhost")
	schedPID, err := node.Spawn(Factory(store, testBook(node.Name()), SchedulerOptions{
		ShardCount:        2,
		ScanPageSize:      1,
		ShardOpBatchSize:  1, // strictest possible case: only 1 shard per poll call!
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      30 * time.Millisecond,
		SlotFlushInterval: 50 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		return st.ActiveShards == 2 && st.LoadedRecurringJobs == 2
	}, "both shards loaded")

	// Turn shard 0 into a perpetually HasMore hot shard, then delete cold-1 on shard 1!
	hotActive.Store(true)
	base.DeleteRecurring(1, "cold-1")

	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, node, schedPID).LoadedRecurringJobs == 1
	}, "shard 1 polled and observed delete despite shard 0 continuously returning HasMore")
}

// Bounded compaction resumes at an unchanged cursor AND shares a single sync worker fairly.
func TestBoundedCompactionResumesAtUnchangedCursorAndFairWithSingleSyncWorker(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	// Small compactBatchSize=3 so 10 changes require 4 calls at the exact same appliedCursor!
	store := NewMemoryStore().WithCompactBatchSize(3)

	for i := 0; i < 10; i++ {
		store.UpsertRecurring(RecurringJob{
			ID:       fmt.Sprintf("imp-%02d", i),
			Shard:    0,
			Schedule: "* * * * *",
			Target:   "sink",
		})
	}
	store.PutOnce(OnceJob{ID: "old-once", Shard: 0, Slot: slot0 - 10, Target: "sink"})

	node := startTestNode(t, "compact-fair@localhost")
	schedPID, err := node.Spawn(Factory(store, testBook(node.Name()), SchedulerOptions{
		ShardCount:        1,
		SyncWorkers:       1, // single sync worker must run BOTH CompactOnce and CompactChanges!
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      5 * time.Second,
		SlotFlushInterval: 50 * time.Millisecond,
		OnceRetention:     2 * time.Minute,
		CleanupInterval:   30 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, node, schedPID).ActiveShards == 1
	}, "shard 0 active")

	// With ZERO further mutations (cursor unchanged), repeated cleanup ticks must:
	// 1. Run CompactOnce AND delete old-once;
	// 2. Resume CompactChanges across >= 4 batches until minSeq reaches 10!
	waitCond(t, 4*time.Second, func() bool {
		store.mu.Lock()
		st := store.seq[0]
		remChanges := 0
		var minSeq uint64
		if st != nil {
			remChanges = len(st.changes)
			minSeq = st.minSeq
		}
		remOldOnce := len(store.once[slot0-10])
		store.mu.Unlock()
		return store.Metrics.CompactOnceCalls.Load() >= 1 &&
			store.Metrics.CompactChangesCalls.Load() >= 4 &&
			remOldOnce == 0 &&
			remChanges == 0 &&
			minSeq == 10
	}, "single sync worker compacted both CompactOnce and all 10 changes across batches at unchanged cursor")
}

// Disabled cron (nil store) must not allocate the dispatch queue buffer.
func TestDisabledCronDoesNotAllocateDispatchQueue(t *testing.T) {
	uNode := unit.StartNode(t, "disabled-cron@localhost", gen.NodeOptions{})
	pSubj, err := uNode.Spawn(Factory(nil, nil, SchedulerOptions{}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := pSubj.Behavior().(*Process)
	if p.dispatchQueue != nil {
		t.Fatal("disabled cron scheduler must not allocate dispatchQueue buffer")
	}
	st := p.snapshotStats()
	if st.PendingDispatches != 0 || st.OwnedShards != 0 {
		t.Fatalf("unexpected disabled stats: %+v", st)
	}
	insp := p.inspect()
	if insp["pending_dispatches"] != "0" {
		t.Fatalf("expected pending_dispatches=0, got %q", insp["pending_dispatches"])
	}
}

// Count exact successful one-shot sends rather than min(attemptedOnce, totalSent).
func TestOnceDispatchedTotalCountsExactSuccessfulOnceSends(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore()

	// 1. Local path: 1 recurring to existing "good_sink" + 1 one-shot to non-existent "missing_sink".
	store.UpsertRecurring(RecurringJob{ID: "rec-ok", Shard: 0, Schedule: "* * * * *", TargetKind: TargetLocalProcess, Target: "good_sink"})
	store.PutOnce(OnceJob{ID: "once-fail", Shard: 0, Slot: slot0, TargetKind: TargetLocalProcess, Target: "missing_sink"})

	// 2. Routed/dispatchWorker path: 1 recurring to routable "route/ok" + 1 one-shot to unroutable "route/missing".
	store.UpsertRecurring(RecurringJob{ID: "rec-route-ok", Shard: 0, Schedule: "* * * * *", TargetKind: TargetActorRoute, Target: "route/ok"})
	store.PutOnce(OnceJob{ID: "once-route-fail", Shard: 0, Slot: slot0, TargetKind: TargetActorRoute, Target: "route/missing"})

	node := startTestNode(t, "exact-once-cnt@localhost")
	var mu sync.Mutex
	var received int
	sinkPID, err := node.SpawnRegister("good_sink", func() gen.ProcessBehavior {
		return &countReceiver{mu: &mu, count: &received}
	}, gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	loc := blockingLocator{
		locate: func(ctx context.Context, key gen.Atom) (gen.PID, bool, error) {
			if key == "route/ok" {
				return sinkPID, true, nil
			}
			return gen.PID{}, false, nil
		},
	}

	schedPID, err := node.Spawn(Factory(store, testTopology{testBook(node.Name()), loc}, SchedulerOptions{
		ShardCount:        1,
		DispatchWorkers:   1,
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      5 * time.Second,
		SlotFlushInterval: 40 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		return st.DispatchedTotal == 2 && st.LocalSendFailures == 1 && st.RemoteDispatchErrors == 1 && st.InFlightDispatches == 0
	}, "both recurring sends succeeded and both one-shot sends failed")

	st := getStats(t, node, schedPID)
	if st.OnceDispatchedTotal != 0 {
		t.Fatalf("expected OnceDispatchedTotal=0 when all one-shot sends failed, got %d (stats=%+v)", st.OnceDispatchedTotal, st)
	}
}

// hookStore wraps MemoryStore with optional method interceptors for targeted fault tests.
type hookStore struct {
	*MemoryStore
	onSave      func(context.Context, map[uint32]Watermark) error
	onChanges   func(context.Context, []ShardSyncCursor, int) ([]Bound, []ChangeRow, error)
	onScanOnce  func(context.Context, int64, []uint32, *JobCursor, int) ([]OnceJob, error)
	onCompact   func(context.Context, []ShardSyncCursor) error
	onRecurring func(context.Context, []uint32, *JobCursor, int) ([]RecurringJob, error)
}

func (h *hookStore) SaveWatermarks(ctx context.Context, marks map[uint32]Watermark) error {
	if h.onSave != nil {
		return h.onSave(ctx, marks)
	}
	return h.MemoryStore.SaveWatermarks(ctx, marks)
}
func (h *hookStore) Changes(ctx context.Context, c []ShardSyncCursor, n int) ([]Bound, []ChangeRow, error) {
	if h.onChanges != nil {
		return h.onChanges(ctx, c, n)
	}
	return h.MemoryStore.Changes(ctx, c, n)
}
func (h *hookStore) Once(ctx context.Context, slot int64, ids []uint32, after *JobCursor, n int) ([]OnceJob, error) {
	if h.onScanOnce != nil {
		return h.onScanOnce(ctx, slot, ids, after, n)
	}
	return h.MemoryStore.Once(ctx, slot, ids, after, n)
}
func (h *hookStore) Recurring(ctx context.Context, ids []uint32, after *JobCursor, n int) ([]RecurringJob, error) {
	if h.onRecurring != nil {
		return h.onRecurring(ctx, ids, after, n)
	}
	return h.MemoryStore.Recurring(ctx, ids, after, n)
}
func (h *hookStore) CompactChanges(ctx context.Context, through []ShardSyncCursor) error {
	if h.onCompact != nil {
		return h.onCompact(ctx, through)
	}
	return h.MemoryStore.CompactChanges(ctx, through)
}

func TestCompactionYieldsSyncWorkersToOnceScansAndPolling(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 30, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore()
	const shards = 40
	for i := 0; i < shards; i++ {
		base.UpsertRecurring(RecurringJob{ID: fmt.Sprintf("r-%02d", i), Shard: uint32(i), Schedule: "0 0 1 1 *", Target: "sink"})
	}
	base.PutOnce(OnceJob{ID: "once-next", Shard: 0, Slot: slot0 + 1, Target: "sink"})
	store := &hookStore{
		MemoryStore: base,
		onCompact: func(ctx context.Context, through []ShardSyncCursor) error {
			time.Sleep(100 * time.Millisecond)
			return base.CompactChanges(ctx, through)
		},
	}

	node := startTestNode(t, "compact-yield@localhost")
	var mu sync.Mutex
	var msgs []MessageTrigger
	if _, err := node.SpawnRegister("sink", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu, msgs: &msgs}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	schedPID, err := node.Spawn(Factory(store, testBook(node.Name()), SchedulerOptions{
		ShardCount:        shards,
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      50 * time.Millisecond,
		SlotFlushInterval: 50 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		OnceRetention:     -1,
		CleanupInterval:   50 * time.Millisecond, // shorter than a compaction round: compaction never goes idle
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 5*time.Second, func() bool {
		return getStats(t, node, schedPID).ActiveShards == shards && base.Metrics.CompactChangesCalls.Load() >= 2
	}, "all shards active while compaction runs")

	base.UpsertRecurring(RecurringJob{ID: "added", Shard: 1, Schedule: "0 0 1 1 *", Target: "sink"})
	waitCond(t, 2*time.Second, func() bool {
		return getStats(t, node, schedPID).LoadedRecurringJobs == shards+1
	}, "active poll applied a new job during compaction")

	clk.Set(SlotTime(slot0 + 1))
	_ = node.Send(schedPID, msgMinuteTick{})
	waitCond(t, time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(msgs) == 1 && msgs[0].JobID == "once-next"
	}, "current-minute one-shot job fired during compaction")
}

// An upsert whose latest version is invalid unloads the previously loaded job.
func TestInvalidRecurringUpsertUnloadsActiveJob(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore()
	base.UpsertRecurring(RecurringJob{ID: "job", Shard: 0, Schedule: "* * * * *", Target: "sink"})

	node := startTestNode(t, "invalid-upsert@localhost")
	var mu sync.Mutex
	var msgs []MessageTrigger
	if _, err := node.SpawnRegister("sink", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu, msgs: &msgs}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	schedPID, err := node.Spawn(Factory(base, testBook(node.Name()), SchedulerOptions{
		ShardCount:        1,
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      30 * time.Millisecond,
		SlotFlushInterval: 50 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(msgs) == 1
	}, "initial firing")

	clk.Advance(10 * time.Second)
	base.UpsertRecurring(RecurringJob{ID: "job", Shard: 0, Schedule: "bad spec", Target: "sink"})
	waitCond(t, 3*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		return st.LoadedRecurringJobs == 0 && st.InvalidRecurringJobs == 1
	}, "invalid upsert unloaded the job and was counted")

	clk.Set(SlotTime(slot0 + 1))
	_ = node.Send(schedPID, msgMinuteTick{})
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(msgs) != 1 {
		t.Fatalf("job fired after its latest version became invalid: total=%d", len(msgs))
	}
}

// A minute burst larger than the dispatch queue waits in the heap instead of being dropped.
func TestRecurringBurstLargerThanDispatchQueueIsNotDropped(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	base := NewMemoryStore()
	for i := 0; i < 3000; i++ {
		base.UpsertRecurring(RecurringJob{ID: fmt.Sprintf("j-%04d", i), Shard: 0, Schedule: "* * * * *", TargetKind: TargetActorRoute, Target: gen.Atom(fmt.Sprintf("t-%d", i))})
	}
	var fired atomic.Int64
	trig := TriggerFunc(func(ctx context.Context, p gen.Process, l RouteLocator, items []DispatchItem) (int, int, error) {
		time.Sleep(2 * time.Millisecond)
		fired.Add(int64(len(items)))
		return len(items), 0, nil
	})
	node := startTestNode(t, "burst-backpressure@localhost")
	schedPID, err := node.Spawn(Factory(base, testBook(node.Name()), SchedulerOptions{
		ShardCount:           1,
		MaxPendingDispatches: 1000,
		Trigger:              trig,
		RetryInterval:        40 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 5*time.Second, func() bool { return fired.Load() == 3000 }, "all 3000 due jobs dispatched")
	st := getStats(t, node, schedPID)
	if st.DroppedDispatches != 0 {
		t.Fatalf("burst dropped %d items", st.DroppedDispatches)
	}
	waitCond(t, 3*time.Second, func() bool {
		persisted := persistedSlot(base, 0)
		return persisted == SlotOf(clk.Now())
	}, "slot completes after the paced drain")
}

func routedBurstStore(n int) *MemoryStore {
	store := NewMemoryStore()
	for i := 0; i < n; i++ {
		store.UpsertRecurring(RecurringJob{ID: fmt.Sprintf("r-%03d", i), Shard: 0, Schedule: "* * * * *", TargetKind: TargetActorRoute, Target: gen.Atom(fmt.Sprintf("t-%d", i))})
	}
	return store
}

func drainTestOptions(clk *testClock, trig Trigger) SchedulerOptions {
	return SchedulerOptions{
		ShardCount:        1,
		Trigger:           trig,
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      5 * time.Second,
		SlotFlushInterval: 30 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
	}
}

// The persisted watermark never covers a slot whose routed triggers are still queued or in flight.
func TestWatermarkWaitsForRoutedTriggersToLeaveDispatch(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := routedBurstStore(10)
	release := make(chan struct{})
	var fired atomic.Int64
	trig := TriggerFunc(func(ctx context.Context, p gen.Process, l RouteLocator, items []DispatchItem) (int, int, error) {
		select {
		case <-release:
		case <-ctx.Done():
			return 0, len(items), ctx.Err()
		}
		fired.Add(int64(len(items)))
		return len(items), 0, nil
	})
	opts := drainTestOptions(clk, trig)
	opts.DispatchTimeout = time.Minute
	node := startTestNode(t, "watermark-delivery@localhost")
	if _, err := node.Spawn(Factory(store, testBook(node.Name()), opts), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		return store.Metrics.OnceCalls.Load() > 0
	}, "one-shot scan started")
	time.Sleep(300 * time.Millisecond) // many flush intervals while the slot's triggers are blocked
	if persisted := persistedSlot(store, 0); persisted >= slot0 {
		t.Fatalf("watermark %d covers slot %d before its triggers were delivered", persisted, slot0)
	}

	close(release)
	waitCond(t, 3*time.Second, func() bool {
		persisted := persistedSlot(store, 0)
		return fired.Load() == 10 && persisted == slot0
	}, "watermark advances once triggers are delivered")
}

func TestShardHandoffRefiresInFlightSlot(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	store := NewMemoryStore()
	opts := drainTestOptions(clk, TriggerFunc(func(ctx context.Context, _ gen.Process, _ RouteLocator, items []DispatchItem) (int, int, error) {
		<-ctx.Done()
		return 0, len(items), ctx.Err()
	}))
	opts.ShardCount = 8
	opts.DispatchTimeout = time.Minute
	for id := uint32(0); id < opts.ShardCount; id++ {
		store.PutOnce(OnceJob{ID: fmt.Sprint(id), Shard: id, Slot: SlotOf(clk.Now()), TargetKind: TargetActorRoute, Target: "sink"})
	}

	first := startTestNode(t, "handoff-first@localhost")
	book := testBook(first.Name())
	pid, err := first.Spawn(Factory(store, book, opts), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, first, pid).InFlightDispatches == int(opts.ShardCount)
	}, "one trigger in flight per shard")

	second := startTestNode(t, "handoff-second@localhost")
	opts.Trigger = TriggerFunc(func(_ context.Context, _ gen.Process, _ RouteLocator, items []DispatchItem) (int, int, error) {
		return len(items), 0, nil
	})
	book.SetAvailableNodes(core.NewNodeList(first.Name(), second.Name()))
	next, err := second.Spawn(Factory(store, book, opts), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool {
		st := getStats(t, second, next)
		return st.ActiveShards > 0 && st.ActiveShards == st.OwnedShards && st.OnceDispatchedTotal == uint64(st.ActiveShards)
	}, "new owner refired the current slot for every transferred shard")
}

// Drain finishes the current minute's routed backlog, then the scheduler starts no new minute.
func TestDrainDeliversBacklogAndStopsProducing(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := routedBurstStore(500)
	var fired atomic.Int64
	trig := TriggerFunc(func(ctx context.Context, p gen.Process, l RouteLocator, items []DispatchItem) (int, int, error) {
		time.Sleep(5 * time.Millisecond)
		fired.Add(int64(len(items)))
		return len(items), 0, nil
	})
	opts := drainTestOptions(clk, trig)
	opts.MaxPendingDispatches = 100
	opts.DispatchWorkers = 2
	node := startTestNode(t, "drain-backlog@localhost")
	schedPID, err := node.SpawnRegister(ProcessName, Factory(store, testBook(node.Name()), opts), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool { return fired.Load() > 0 }, "slot0 started firing")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := Drain(ctx, node); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if fired.Load() != 500 {
		t.Fatalf("drain returned with %d of 500 triggers delivered", fired.Load())
	}
	if st := getStats(t, node, schedPID); st.DroppedDispatches != 0 || st.PendingDispatches != 0 || st.InFlightDispatches != 0 {
		t.Fatalf("unexpected dispatch state after drain: %+v", st)
	}

	clk.Set(SlotTime(slot0 + 1))
	_ = node.Send(schedPID, msgMinuteTick{})
	time.Sleep(100 * time.Millisecond)
	if fired.Load() != 500 {
		t.Fatalf("drained scheduler fired the next minute: %d", fired.Load())
	}
	if err := Drain(ctx, node); err != nil {
		t.Fatalf("repeated drain: %v", err)
	}
	waitCond(t, 3*time.Second, func() bool {
		persisted := persistedSlot(store, 0)
		return persisted == slot0
	}, "drained slot persisted")
}

// Triggers still undelivered when a node stops are fired again by the next owner instead of being lost.
func TestStopWithUndeliveredTriggersLetsNextOwnerRefireSlot(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	store := routedBurstStore(20)
	stuck := TriggerFunc(func(ctx context.Context, p gen.Process, l RouteLocator, items []DispatchItem) (int, int, error) {
		<-ctx.Done()
		return 0, len(items), ctx.Err()
	})
	opts1 := drainTestOptions(clk, stuck)
	opts1.DispatchTimeout = time.Minute
	node1 := startTestNode(t, "stop-stuck@localhost")
	if _, err := node1.SpawnRegister(ProcessName, Factory(store, testBook(node1.Name()), opts1), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool {
		return store.Metrics.OnceCalls.Load() > 0
	}, "node1 owns shard 0")
	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := Drain(ctx, node1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain with stuck dispatch should time out, got %v", err)
	}
	node1.Stop()

	var fired atomic.Int64
	ok := TriggerFunc(func(ctx context.Context, p gen.Process, l RouteLocator, items []DispatchItem) (int, int, error) {
		fired.Add(int64(len(items)))
		return len(items), 0, nil
	})
	node2 := startTestNode(t, "stop-next-owner@localhost")
	if _, err := node2.Spawn(Factory(store, testBook(node2.Name()), drainTestOptions(clk, ok)), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool { return fired.Load() == 20 }, "next owner refired the undelivered slot")
}

func TestDrainWithoutSchedulerReturnsImmediately(t *testing.T) {
	node := startTestNode(t, "drain-none@localhost")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := Drain(ctx, node); err != nil {
		t.Fatalf("drain without scheduler: %v", err)
	}
	if _, err := node.SpawnRegister(ProcessName, Factory(nil, nil, SchedulerOptions{}), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := Drain(ctx, node); err != nil {
		t.Fatalf("drain of disabled scheduler: %v", err)
	}
}
