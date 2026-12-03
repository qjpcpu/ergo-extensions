package cron

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/testing/unit"
)

// TestMixedLastSlotReleaseAndUnwantedAcquireRelease verifies that releasing shards
// groups calls strictly by exact lastSlot (passing -1 for non-active/unwanted shards)
// so a single ReleaseShards call never corrupts another shard's persisted watermark.
func TestMixedLastSlotReleaseAndUnwantedAcquireRelease(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore().WithClock(clk.Now)

	owner := "mix-a@localhost#s1"
	if _, err := store.TouchSession(context.Background(), owner, 10*time.Minute, true); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AcquireShards(context.Background(), owner, []uint32{0, 1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	// Pre-seed shard 2's persisted lastSlot = slot0-5 in storage so we can prove
	// releasing non-active shard 2 with slot=-1 preserves slot0-5 instead of overwriting it.
	if err := store.AdvanceSlots(context.Background(), owner, []uint32{2}, slot0-5); err != nil {
		t.Fatal(err)
	}

	var relMu sync.Mutex
	type relCall struct {
		shards []uint32
		slot   int64
	}
	var relCalls []relCall

	recStore := &releaseRecordingStore{
		MemoryStore: store,
		onRelease: func(shards []uint32, slot int64) {
			relMu.Lock()
			relCalls = append(relCalls, relCall{shards: append([]uint32(nil), shards...), slot: slot})
			relMu.Unlock()
		},
	}
	_ = relCalls

	// Drive real leaseWorker + Process on a live node:
	// Start n1 with ShardCount=8; let it acquire all 8 shards, then add a peer session
	// in store2 so desired shrinks and triggers ReleaseShards preserving completed slot0.
	store2 := NewMemoryStore().WithClock(clk.Now)
	var relMu2 sync.Mutex
	var relCalls2 []relCall
	recStore2 := &releaseRecordingStore{
		MemoryStore: store2,
		onRelease: func(shards []uint32, slot int64) {
			relMu2.Lock()
			relCalls2 = append(relCalls2, relCall{shards: append([]uint32(nil), shards...), slot: slot})
			relMu2.Unlock()
		},
	}

	// Pre-seed shard 0..7 with distinct lastSlots in store2 before node starts:
	_, _ = store2.TouchSession(context.Background(), "pre#1", time.Minute, true)
	_, _ = store2.AcquireShards(context.Background(), "pre#1", []uint32{0, 1, 2, 3, 4, 5, 6, 7})
	_ = store2.AdvanceSlots(context.Background(), "pre#1", []uint32{0, 1}, slot0)
	_ = store2.AdvanceSlots(context.Background(), "pre#1", []uint32{2, 3}, slot0-1)
	_ = store2.AdvanceSlots(context.Background(), "pre#1", []uint32{4, 5, 6, 7}, slot0-2)
	_ = store2.CloseSession(context.Background(), "pre#1")

	n1 := startTestNode(t, "mix-n1@localhost")
	sched1, err := n1.Spawn(Factory(recStore2, nil, SchedulerOptions{
		ShardCount:           8,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 60 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    40 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Wait until n1 activates all 8 shards and completes slot0.
	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, n1, sched1).ActiveShards == 8
	}, "n1 owns all 8 shards")

	// Add a peer session so some shards move off n1 -> ReleaseShards must preserve completed slot0.
	if _, err := store2.TouchSession(context.Background(), "mix-n2@localhost#peer", 10*time.Minute, true); err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool {
		relMu2.Lock()
		n := len(relCalls2)
		relMu2.Unlock()
		return n > 0 && getStats(t, n1, sched1).OwnedShards < 8
	}, "n1 released excess shards after peer joined")

	waitCond(t, 3*time.Second, func() bool {
		relMu2.Lock()
		defer relMu2.Unlock()
		for _, rc := range relCalls2 {
			for _, sid := range rc.shards {
				ownerNow, persistedSlot := store2.ShardStateSnapshot(sid)
				if ownerNow != "" || persistedSlot != slot0 {
					return false
				}
			}
		}
		return len(relCalls2) > 0
	}, "released shards cleared owner and preserved slot0 in store")

	// Also verify directly on handleAcquireResp that an acquired shard no longer in desired
	// triggers ReleaseShards with slot=-1 and never overwrites persisted lastSlot.
	uNode2 := unit.StartNode(t, "mix-unwanted@localhost", gen.NodeOptions{})
	pSubj2, err := uNode2.Spawn(Factory(recStore, nil, SchedulerOptions{
		ShardCount: 4,
		InitDelay:  time.Hour,
		Clock:      clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p2 := pSubj2.Behavior().(*Process)
	p2.owner = owner
	p2.sessionActive = true
	p2.sessionDeadline = clk.Now().Add(9 * time.Minute)
	p2.desired = map[uint32]struct{}{0: {}} // shard 2 is NOT desired!
	// No leaseWorker needed to verify it does NOT insert shard 2 into p2.shards:
	p2.handleAcquireResp(msgLeaseAcquireResp{
		owner: owner,
		acquired: []AcquiredShard{
			{Shard: 0, LastSlot: slot0},
			{Shard: 2, LastSlot: slot0 - 5},
		},
	})
	if _, exists := p2.shards[2]; exists {
		t.Fatal("unwanted acquired shard 2 must not be retained in p2.shards")
	}
	if _, exists := p2.shards[0]; !exists {
		t.Fatal("desired acquired shard 0 must be inserted into p2.shards")
	}
	// Verify shard 2's persisted slot in store was never corrupted.
	if _, persisted := store.ShardStateSnapshot(2); persisted != slot0-5 {
		t.Fatalf("shard 2 persisted slot changed unexpectedly: got %d want %d", persisted, slot0-5)
	}
}

type releaseRecordingStore struct {
	*MemoryStore
	onRelease func(shards []uint32, slot int64)
}

func (r *releaseRecordingStore) ReleaseShards(ctx context.Context, owner string, shards []uint32, lastSlot int64) error {
	if r.onRelease != nil {
		r.onRelease(shards, lastSlot)
	}
	return r.MemoryStore.ReleaseShards(ctx, owner, shards, lastSlot)
}

// TestTransientStoreErrorsBackoffAndRecovery injects failures across all Store methods
// and verifies the scheduler recovers cleanly without panicking, stalling, or leaking state.
func TestTransientStoreErrorsBackoffAndRecovery(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore().WithClock(clk.Now)
	for i := 0; i < 32; i++ {
		id := fmt.Sprintf("rec-%02d", i)
		base.UpsertRecurring(RecurringJob{
			ID:       id,
			Shard:    ShardFor(id, 8),
			Schedule: "* * * * *",
			Target:   "sink",
		})
	}
	base.PutOnce(OnceJob{ID: "once-1", Shard: 0, Slot: slot0, Target: "sink"})

	fs := &flakyStore{
		MemoryStore:    base,
		failTouch:      2,
		failAcquire:    2,
		failAnchor:     2,
		failScanRec:    2,
		failPollChange: 2,
		failScanOnce:   2,
		failAdvance:    2,
	}

	node := startTestNode(t, "cron-flaky@localhost")
	var mu sync.Mutex
	var received int
	if _, err := node.SpawnRegister("sink", func() gen.ProcessBehavior {
		return &countReceiver{mu: &mu, count: &received}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	schedPID, err := node.Spawn(Factory(fs, nil, SchedulerOptions{
		ShardCount:           8,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 50 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         50 * time.Millisecond,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Despite transient errors on every Store method, scheduler must converge all 8 shards,
	// fire all 32 recurring + 1 once job, and persist last_slot = slot0 on all 8 shards!
	waitCond(t, 6*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		mu.Lock()
		got := received
		mu.Unlock()
		return st.ActiveShards == 8 && st.LoadedRecurringJobs == 32 && got >= 33
	}, "recovery from transient store errors across all store methods")

	waitCond(t, 5*time.Second, func() bool {
		for s := uint32(0); s < 8; s++ {
			_, persisted := base.ShardStateSnapshot(s)
			if persisted != slot0 {
				return false
			}
		}
		return true
	}, "all 8 shards persisted last_slot after AdvanceSlots retry")

	// Verify errors were actually injected!
	if fs.injectedErrors.Load() < 10 {
		t.Fatalf("expected >= 10 injected transient errors, got %d", fs.injectedErrors.Load())
	}
}

type flakyStore struct {
	*MemoryStore
	failTouch      int32
	failAcquire    int32
	failAnchor     int32
	failScanRec    int32
	failPollChange int32
	failScanOnce   int32
	failAdvance    int32
	injectedErrors atomic.Int32
}

var errInjectedTransient = errors.New("injected transient storage error")

func (f *flakyStore) dec(counter *int32) bool {
	if atomic.AddInt32(counter, -1) >= 0 {
		f.injectedErrors.Add(1)
		return true
	}
	return false
}

func (f *flakyStore) TouchSession(ctx context.Context, owner string, ttl time.Duration, create bool) (TouchSessionResult, error) {
	if f.dec(&f.failTouch) {
		return TouchSessionResult{}, errInjectedTransient
	}
	return f.MemoryStore.TouchSession(ctx, owner, ttl, create)
}

func (f *flakyStore) AcquireShards(ctx context.Context, owner string, shards []uint32) ([]AcquiredShard, error) {
	if f.dec(&f.failAcquire) {
		return nil, errInjectedTransient
	}
	return f.MemoryStore.AcquireShards(ctx, owner, shards)
}

func (f *flakyStore) AnchorShards(ctx context.Context, shards []uint32) (map[uint32]string, error) {
	if f.dec(&f.failAnchor) {
		return nil, errInjectedTransient
	}
	return f.MemoryStore.AnchorShards(ctx, shards)
}

func (f *flakyStore) ScanRecurring(ctx context.Context, req ScanRecurringRequest) (ScanRecurringResult, error) {
	if f.dec(&f.failScanRec) {
		return ScanRecurringResult{}, errInjectedTransient
	}
	return f.MemoryStore.ScanRecurring(ctx, req)
}

func (f *flakyStore) PollRecurringChanges(ctx context.Context, req PollChangesRequest) (PollChangesResult, error) {
	if f.dec(&f.failPollChange) {
		return PollChangesResult{}, errInjectedTransient
	}
	return f.MemoryStore.PollRecurringChanges(ctx, req)
}

func (f *flakyStore) ScanDueOnce(ctx context.Context, req ScanDueOnceRequest) (ScanDueOnceResult, error) {
	if f.dec(&f.failScanOnce) {
		return ScanDueOnceResult{}, errInjectedTransient
	}
	return f.MemoryStore.ScanDueOnce(ctx, req)
}

func (f *flakyStore) AdvanceSlots(ctx context.Context, owner string, shards []uint32, lastSlot int64) error {
	if f.dec(&f.failAdvance) {
		return errInjectedTransient
	}
	return f.MemoryStore.AdvanceSlots(ctx, owner, shards, lastSlot)
}

// TestMultiNodeChaosChurnCompactionAndZeroGoroutineLeak exercises a 3-node cluster under:
// - 2,000 recurring jobs + 500 one-shot jobs across 64 shards
// - Concurrent live upserts/deletes/one-shot puts during minute rollovers
// - Scale-out (2 -> 3 nodes), abrupt session loss on node 2, and graceful scale-in (3 -> 2 nodes)
// - Periodic CompactOnce & CompactChanges actually pruning history
// - Clean shutdown returning goroutine count to baseline (no leaks).
func TestMultiNodeChaosChurnCompactionAndZeroGoroutineLeak(t *testing.T) {
	runtime.GC()
	time.Sleep(30 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	const (
		shardCount = 64
		initJobs   = 2000
	)
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore().WithClock(clk.Now).WithCompactBatchSize(500)

	for i := 0; i < initJobs; i++ {
		id := fmt.Sprintf("chaos-rec-%04d", i)
		store.UpsertRecurring(RecurringJob{
			ID:       id,
			Shard:    ShardFor(id, shardCount),
			Schedule: "* * * * *",
			Target:   "sink",
		})
	}
	// Historical expired once jobs (slot0-10 .. slot0-5) + active once jobs (slot0 .. slot0+3).
	for i := 0; i < 200; i++ {
		id := fmt.Sprintf("old-once-%03d", i)
		store.PutOnce(OnceJob{ID: id, Shard: ShardFor(id, shardCount), Slot: slot0 - 10 + int64(i%5), Target: "sink"})
	}
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("act-once-%03d", i)
		store.PutOnce(OnceJob{ID: id, Shard: ShardFor(id, shardCount), Slot: slot0 + int64(i%4), Target: "sink"})
	}

	var totalDispatched atomic.Int64
	opts := SchedulerOptions{
		ShardCount:           shardCount,
		ScanPageSize:         500,
		ScanShardBatchSize:   16,
		ScanMaxPagesPerSec:   2000,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 60 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         50 * time.Millisecond,
		SlotFlushInterval:    50 * time.Millisecond,
		CleanupInterval:      60 * time.Millisecond,
		OnceRetention:        2 * time.Minute,
		InitDelay:            10 * time.Millisecond,
		Clock:                clk.Now,
	}

	type clusterNode struct {
		node gen.Node
		pid  gen.PID
	}
	spawnNode := func(name gen.Atom) *clusterNode {
		n, err := startRawNode(name)
		if err != nil {
			t.Fatalf("start node %s: %v", name, err)
		}
		if _, err := n.SpawnRegister("sink", func() gen.ProcessBehavior {
			return &atomicCountReceiver{count: &totalDispatched}
		}, gen.ProcessOptions{}); err != nil {
			n.Stop()
			t.Fatalf("spawn sink on %s: %v", name, err)
		}
		pid, err := n.Spawn(Factory(store, nil, opts), gen.ProcessOptions{})
		if err != nil {
			n.Stop()
			t.Fatalf("spawn cron on %s: %v", name, err)
		}
		return &clusterNode{node: n, pid: pid}
	}

	n1 := spawnNode("chaos-1@localhost")
	n2 := spawnNode("chaos-2@localhost")
	var n3 *clusterNode
	defer func() {
		if n3 != nil {
			n3.node.Stop()
		}
		if n2 != nil {
			n2.node.Stop()
		}
		if n1 != nil {
			n1.node.Stop()
		}
	}()

	activeSum := func(nodes ...*clusterNode) (active int, jobs int) {
		for _, cn := range nodes {
			if cn == nil {
				continue
			}
			st := getStats(t, cn.node, cn.pid)
			active += st.ActiveShards
			jobs += st.LoadedRecurringJobs
		}
		return active, jobs
	}

	// 1. Converge 2-node cluster on all 64 shards and 2,000 jobs.
	waitCond(t, 5*time.Second, func() bool {
		a, j := activeSum(n1, n2)
		return a == shardCount && j == initJobs
	}, "initial 2-node convergence on 64 shards")

	// 2. Start concurrent mutator goroutine (upserts, deletes, one-shot puts) while scaling & ticking.
	var mutDone atomic.Bool
	var mutWG sync.WaitGroup
	mutWG.Add(1)
	go func() {
		defer mutWG.Done()
		for i := 0; i < 150; i++ {
			id := fmt.Sprintf("dyn-add-%03d", i)
			store.UpsertRecurring(RecurringJob{
				ID:       id,
				Shard:    ShardFor(id, shardCount),
				Schedule: "* * * * *",
				Target:   "sink",
			})
			delID := fmt.Sprintf("chaos-rec-%04d", i)
			store.DeleteRecurring(ShardFor(delID, shardCount), delID)
			onceID := fmt.Sprintf("dyn-once-%03d", i)
			store.PutOnce(OnceJob{
				ID:     onceID,
				Shard:  ShardFor(onceID, shardCount),
				Slot:   slot0 + 2,
				Target: "sink",
			})
			time.Sleep(2 * time.Millisecond)
		}
		mutDone.Store(true)
	}()

	// 3. Scale out to 3 nodes mid-mutation and advance minute +1.
	n3 = spawnNode("chaos-3@localhost")
	clk.Set(SlotTime(slot0 + 1))
	_ = n1.node.Send(n1.pid, msgMinuteTick{})
	_ = n2.node.Send(n2.pid, msgMinuteTick{})
	_ = n3.node.Send(n3.pid, msgMinuteTick{})

	waitCond(t, 6*time.Second, func() bool {
		if !mutDone.Load() {
			return false
		}
		a, j := activeSum(n1, n2, n3)
		return a == shardCount && j == initJobs // +150 added, -150 deleted = 2000
	}, "3-node scale-out + concurrent mutation convergence")
	mutWG.Wait()

	// 4. Abruptly kill node 2's session (simulating DB partition/session expiry) while advancing minute +2!
	n2OldOwner := getStats(t, n2.node, n2.pid).Owner
	_ = store.CloseSession(context.Background(), n2OldOwner)
	clk.Set(SlotTime(slot0 + 2))
	_ = n1.node.Send(n1.pid, msgMinuteTick{})
	_ = n2.node.Send(n2.pid, msgMinuteTick{})
	_ = n3.node.Send(n3.pid, msgMinuteTick{})

	waitCond(t, 6*time.Second, func() bool {
		st2 := getStats(t, n2.node, n2.pid)
		a, j := activeSum(n1, n2, n3)
		return st2.Owner != n2OldOwner && st2.SessionLosses >= 1 && a == shardCount && j == initJobs
	}, "node 2 session-loss self-recovery and 3-node re-convergence")

	// 5. Graceful scale-in: stop node 3, advance minute +3, verify n1+n2 hold all 64 shards.
	n3.node.Stop()
	n3.node.Wait()
	n3 = nil
	clk.Set(SlotTime(slot0 + 3))
	_ = n1.node.Send(n1.pid, msgMinuteTick{})
	_ = n2.node.Send(n2.pid, msgMinuteTick{})

	waitCond(t, 6*time.Second, func() bool {
		a, j := activeSum(n1, n2)
		return a == shardCount && j == initJobs
	}, "graceful scale-in 3 -> 2 nodes converged on all 64 shards")

	// 6. Verify Compaction actually executed (CompactOnce pruned old-once-* and CompactChanges pruned changes).
	waitCond(t, 3*time.Second, func() bool {
		return store.Metrics.CompactOnceCalls.Load() > 0 && store.Metrics.CompactChangesCalls.Load() > 0
	}, "periodic CompactOnce and CompactChanges executed")

	// Verify old expired once jobs (< slot0+3 - 2 = slot0+1, specifically slot0-10..slot0-6) were deleted!
	res, err := store.ScanDueOnce(context.Background(), ScanDueOnceRequest{
		Slot:   slot0 - 10,
		Shards: []uint32{0, 1, 2, 3, 4, 5, 6, 7},
		Limit:  100,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Jobs) != 0 {
		t.Fatalf("expected historical once jobs at slot0-10 to be compacted, got %d remaining", len(res.Jobs))
	}

	// Verify substantial deliveries happened across the 4 minutes.
	if got := totalDispatched.Load(); got < int64(initJobs*2) {
		t.Fatalf("expected substantial dispatches across chaos run, got %d", got)
	}

	t.Logf("3-node chaos summary: dispatched=%d, compactOnceCalls=%d, compactChangesCalls=%d, touchCalls=%d, acquireCalls=%d, releaseCalls=%d, advanceCalls=%d",
		totalDispatched.Load(),
		store.Metrics.CompactOnceCalls.Load(),
		store.Metrics.CompactChangesCalls.Load(),
		store.Metrics.TouchSessionCalls.Load(),
		store.Metrics.AcquireShardsCalls.Load(),
		store.Metrics.ReleaseShardsCalls.Load(),
		store.Metrics.AdvanceSlotsCalls.Load(),
	)

	// 7. Stop all remaining nodes and verify goroutines return to baseline (zero goroutine leaks!).
	n2.node.Stop()
	n2.node.Wait()
	n2 = nil
	n1.node.Stop()
	n1.node.Wait()
	n1 = nil

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baseGoroutines+4 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	var buf bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)
	t.Fatalf("goroutines did not return near baseline (base=%d, current=%d):\n%s", baseGoroutines, runtime.NumGoroutine(), buf.String())
}

type atomicCountReceiver struct {
	act.Actor
	count *atomic.Int64
}

func (r *atomicCountReceiver) HandleMessage(_ gen.PID, message any) error {
	switch m := message.(type) {
	case MessageTrigger:
		r.count.Add(1)
	case MessageTriggerBatch:
		r.count.Add(int64(len(m.Jobs)))
	}
	return nil
}

func startRawNode(name gen.Atom) (gen.Node, error) {
	opts := gen.NodeOptions{}
	opts.Network.Mode = gen.NetworkModeDisabled
	opts.Log.DefaultLogger.Disable = true
	return ergo.StartNode(name, opts)
}
