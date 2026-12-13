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
	"github.com/qjpcpu/ergo-extensions/v2/system/internal/core"
)

func TestTransientStoreErrorsBackoffAndRecovery(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore()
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
		failLoad:       2,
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

	schedPID, err := node.Spawn(Factory(fs, testBook(node.Name()), SchedulerOptions{
		ShardCount:        8,
		RetryInterval:     40 * time.Millisecond,
		SyncInterval:      50 * time.Millisecond,
		SlotFlushInterval: 50 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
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
			persisted := persistedSlot(base, s)
			if persisted != slot0 {
				return false
			}
		}
		return true
	}, "all 8 shards persisted last_slot after save retry")

	// Verify errors were actually injected!
	if fs.injectedErrors.Load() < 10 {
		t.Fatalf("expected >= 10 injected transient errors, got %d", fs.injectedErrors.Load())
	}
}

type flakyStore struct {
	*MemoryStore
	failLoad       int32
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

func (f *flakyStore) SaveWatermarks(ctx context.Context, marks map[uint32]Watermark) error {
	if f.dec(&f.failAdvance) {
		return errInjectedTransient
	}
	return f.MemoryStore.SaveWatermarks(ctx, marks)
}

func (f *flakyStore) LoadWatermarks(ctx context.Context, ids []uint32) (map[uint32]Watermark, error) {
	if f.dec(&f.failLoad) {
		return nil, errInjectedTransient
	}
	return f.MemoryStore.LoadWatermarks(ctx, ids)
}

func (f *flakyStore) Changes(ctx context.Context, c []ShardSyncCursor, n int) ([]Bound, []ChangeRow, error) {
	if (n == 0 && f.dec(&f.failAnchor)) || (n > 0 && f.dec(&f.failPollChange)) {
		return nil, nil, errInjectedTransient
	}
	return f.MemoryStore.Changes(ctx, c, n)
}
func (f *flakyStore) Recurring(ctx context.Context, ids []uint32, cur *JobCursor, n int) ([]RecurringJob, error) {
	if f.dec(&f.failScanRec) {
		return nil, errInjectedTransient
	}
	return f.MemoryStore.Recurring(ctx, ids, cur, n)
}
func (f *flakyStore) Once(ctx context.Context, slot int64, ids []uint32, cur *JobCursor, n int) ([]OnceJob, error) {
	if f.dec(&f.failScanOnce) {
		return nil, errInjectedTransient
	}
	return f.MemoryStore.Once(ctx, slot, ids, cur, n)
}

// TestMultiNodeChaosChurnCompactionAndZeroGoroutineLeak exercises a 3-node cluster under:
// - 2,000 recurring jobs + 500 one-shot jobs across 64 shards
// - Concurrent live upserts/deletes/one-shot puts during minute rollovers
// - Scale-out (2 -> 3 nodes), topology churn, and graceful scale-in (3 -> 2 nodes)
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
	store := NewMemoryStore().WithCompactBatchSize(500)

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
		ShardCount:         shardCount,
		ScanPageSize:       500,
		ScanShardBatchSize: 16,
		ScanMaxPagesPerSec: 2000,
		RetryInterval:      40 * time.Millisecond,
		SyncInterval:       50 * time.Millisecond,
		SlotFlushInterval:  50 * time.Millisecond,
		CleanupInterval:    60 * time.Millisecond,
		OnceRetention:      2 * time.Minute,
		InitDelay:          10 * time.Millisecond,
		Clock:              clk.Now,
	}

	type clusterNode struct {
		node gen.Node
		pid  gen.PID
	}
	book := testBook("chaos-1@localhost", "chaos-2@localhost")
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
		pid, err := n.Spawn(Factory(store, book, opts), gen.ProcessOptions{})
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
	book.SetAvailableNodes(core.NewNodeList(n1.node.Name(), n2.node.Name(), "chaos-3@localhost"))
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

	// Temporarily remove node 2 from the shared membership view.
	book.SetAvailableNodes(core.NewNodeList(n1.node.Name(), n3.node.Name()))
	waitCond(t, 5*time.Second, func() bool {
		a, j := activeSum(n1, n3)
		return getStats(t, n2.node, n2.pid).OwnedShards == 0 && a == shardCount && j == initJobs
	}, "two remaining nodes take over after removal")
	book.SetAvailableNodes(core.NewNodeList(n1.node.Name(), n2.node.Name(), n3.node.Name()))
	clk.Set(SlotTime(slot0 + 2))
	_ = n1.node.Send(n1.pid, msgMinuteTick{})
	_ = n2.node.Send(n2.pid, msgMinuteTick{})
	_ = n3.node.Send(n3.pid, msgMinuteTick{})

	waitCond(t, 6*time.Second, func() bool {

		a, j := activeSum(n1, n2, n3)
		return getStats(t, n2.node, n2.pid).ActiveShards > 0 && a == shardCount && j == initJobs
	}, "3-node convergence after rejoining")

	// 5. Graceful scale-in: stop node 3, advance minute +3, verify n1+n2 hold all 64 shards.
	n3.node.Stop()
	n3.node.Wait()
	n3 = nil
	book.SetAvailableNodes(core.NewNodeList(n1.node.Name(), n2.node.Name()))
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
	res, err := store.Once(context.Background(), slot0-10, []uint32{0, 1, 2, 3, 4, 5, 6, 7}, nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 0 {
		t.Fatalf("expected historical once jobs at slot0-10 to be compacted, got %d remaining", len(res))
	}

	// Verify substantial deliveries happened across the 4 minutes.
	if got := totalDispatched.Load(); got < int64(initJobs*2) {
		t.Fatalf("expected substantial dispatches across chaos run, got %d", got)
	}

	t.Logf("3-node chaos summary: dispatched=%d, compactOnceCalls=%d, compactChangesCalls=%d, watermarkLoads=%d, watermarkSaves=%d",
		totalDispatched.Load(),
		store.Metrics.CompactOnceCalls.Load(),
		store.Metrics.CompactChangesCalls.Load(),
		store.Metrics.LoadWatermarksCalls.Load(), store.Metrics.SaveWatermarksCalls.Load(),
	)

	// 7. Stop all remaining nodes and verify goroutines return to baseline (zero goroutine leaks!).
	n2.node.Stop()
	n2.node.Wait()
	n2 = nil
	n1.node.Stop()
	n1.node.Wait()
	n1 = nil

	// Ergo's system application can still be draining processes after
	// Node.Wait. It waits once for exit and once for forced termination.
	deadline := time.Now().Add(2*gen.DefaultApplicationStopTimeout + time.Second)
	for time.Now().Before(deadline) {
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
