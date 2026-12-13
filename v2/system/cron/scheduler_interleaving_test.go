package cron

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo"
	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"ergo.services/ergo/testing/unit"
)

type testClock struct {
	mu  sync.RWMutex
	now time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{now: t.UTC()}
}

func (c *testClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}

type captureReceiver struct {
	act.Actor
	mu   *sync.Mutex
	msgs *[]MessageTrigger
}

func (r *captureReceiver) HandleMessage(_ gen.PID, message any) error {
	switch m := message.(type) {
	case MessageTrigger:
		r.mu.Lock()
		*r.msgs = append(*r.msgs, m)
		r.mu.Unlock()
	case MessageTriggerBatch:
		r.mu.Lock()
		*r.msgs = append(*r.msgs, m.Jobs...)
		r.mu.Unlock()
	}
	return nil
}

type blockingLocator struct {
	locate func(ctx context.Context, key gen.Atom) (gen.PID, bool, error)
}

func (b blockingLocator) Locate(ctx context.Context, key gen.Atom) (gen.PID, bool, error) {
	return b.locate(ctx, key)
}

func waitCond(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for condition: %s", msg)
}

func startTestNode(t *testing.T, name string) gen.Node {
	t.Helper()
	var opts gen.NodeOptions
	opts.Network.Mode = gen.NetworkModeDisabled
	opts.Log.Level = gen.LogLevelWarning
	opts.Log.DefaultLogger.DisableBanner = true
	n, err := ergo.StartNode(gen.Atom(name), opts)
	if err != nil {
		t.Fatalf("start node %s: %v", name, err)
	}
	t.Cleanup(func() { n.Stop() })
	return n
}

func getStats(t *testing.T, node gen.Node, pid gen.PID) Stats {
	t.Helper()
	res, err := node.Call(pid, StatsRequest{})
	if err != nil {
		t.Fatalf("StatsRequest failed: %v", err)
	}
	st, ok := res.(Stats)
	if !ok {
		t.Fatalf("unexpected stats type: %T", res)
	}
	return st
}

func TestCronRegistersNetworkTypesAndFailsOnError(t *testing.T) {
	node := unit.StartNode(t, "cron-net@localhost", gen.NodeOptions{})
	if _, err := node.Spawn(Factory(nil, nil, SchedulerOptions{}), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, value := range []any{InspectRequest{}, StatsRequest{}, Stats{}, MessageTrigger{}, MessageTriggerBatch{}} {
		want := reflect.TypeOf(value)
		got, ok := node.Network().LookupType("#" + want.PkgPath() + "/" + want.Name())
		if !ok || got != want {
			t.Fatalf("type %v not registered", want)
		}
	}

	nodeFail := unit.StartNode(t, "cron-net-fail@localhost", gen.NodeOptions{})
	nodeFail.Network().FailRegisterTypes(gen.ErrUnsupported)
	if _, err := nodeFail.Spawn(Factory(nil, nil, SchedulerOptions{}), gen.ProcessOptions{}); err == nil {
		t.Fatal("expected registration error to fail Init")
	}
}

// Scenario 2 + Scenario 3: Late-committing delete eventually stops the job,
// and compaction raising min_seq triggers ResyncRequired reload to converge on deleted state.
func TestLateCommitDisableAndCompactionResyncEventuallyStopJob(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore().WithCompactBatchSize(10)
	store.UpsertRecurring(RecurringJob{
		ID:       "job-stop",
		Shard:    0,
		Schedule: "* * * * *",
		Target:   "receiver",
	})

	node := startTestNode(t, "cron-late@localhost")
	var mu sync.Mutex
	var msgs []MessageTrigger
	if _, err := node.SpawnRegister("receiver", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu, msgs: &msgs}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	schedPID, err := node.Spawn(Factory(store, testBook(node.Name()), SchedulerOptions{
		ShardCount:        1,
		RetryInterval:     50 * time.Millisecond,
		SyncInterval:      50 * time.Millisecond,
		SlotFlushInterval: 50 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1, // disable automatic cleanup so we control compaction explicitly
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Wait until active and slot0 fires.
	waitCond(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(msgs) == 1
	}, "initial job-stop firing")

	// Simulate a late-committing disable transaction:
	// First let a poll run at 12:00:05 while tx is still uncommitted, then commit delete at 12:00:06.
	clk.Advance(5 * time.Second)
	time.Sleep(80 * time.Millisecond) // allow a poll cycle before commit
	store.DeleteRecurring(0, "job-stop")

	// Next poll sees the delete and removes job-stop from active shard.
	waitCond(t, 3*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		return st.LoadedRecurringJobs == 0
	}, "late-committed delete observed and job removed")

	// Advance to next minute (slot0+1) and send tick: job-stop must NOT fire again.
	clk.Set(SlotTime(slot0 + 1))
	_ = node.Send(schedPID, msgMinuteTick{})
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	count := len(msgs)
	mu.Unlock()
	if count != 1 {
		t.Fatalf("deleted job fired again: total msgs=%d want 1", count)
	}

	// Now test compaction raising min_seq past a shard's syncCursor -> triggers ResyncRequired!
	store.UpsertRecurring(RecurringJob{ID: "job-resync", Shard: 0, Schedule: "* * * * *", Target: "receiver"})
	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, node, schedPID).LoadedRecurringJobs == 1
	}, "job-resync loaded")

	// Add 2 more changes and compact past the current shard cursor to force ResyncRequired on a stale cursor.
	s2 := store.DeleteRecurring(0, "job-resync")
	s3 := store.UpsertRecurring(RecurringJob{ID: "job-final", Shard: 0, Schedule: "* * * * *", Target: "receiver"})
	_ = s2
	if err := store.CompactChanges(context.Background(), []ShardSyncCursor{{0, fmt.Sprint(s3)}}); err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		return st.ResyncCount >= 1 && st.LoadedRecurringJobs == 1
	}, "compaction triggered ResyncRequired and converged on job-final")
}

// Scenario 4: Restart after a partially drained minute.
func TestHalfBatchDrainRestartDeliversRemainingTasks(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot := SlotOf(clk.Now())
	store := NewMemoryStore()

	// Pre-set lastSlot = slot-1 on shard 0 with 300 due tasks.
	if err := store.SaveWatermarks(context.Background(), map[uint32]Watermark{0: checkpoint(slot-1, true)}); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 300; i++ {
		store.UpsertRecurring(RecurringJob{
			ID:       fmt.Sprintf("j-%03d", i),
			Shard:    0,
			Schedule: "* * * * *",
			Target:   "receiver",
		})
	}

	// Node 1 starts with MaxDispatchPerStep = 200; stop it right after first batch of 200.
	node1 := startTestNode(t, "cron-hb1@localhost")
	var mu1 sync.Mutex
	var msgs1 []MessageTrigger
	if _, err := node1.SpawnRegister("receiver", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu1, msgs: &msgs1}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	// Step 1: verify normal node1 drains all 300 tasks across two micro-batches (200 + 100).
	sched1, err := node1.Spawn(Factory(store, testBook(node1.Name()), SchedulerOptions{
		ShardCount:         1,
		MaxDispatchPerStep: 200,
		RetryInterval:      50 * time.Millisecond,
		SyncInterval:       5 * time.Second,
		SlotFlushInterval:  50 * time.Millisecond,
		InitDelay:          10 * time.Millisecond,
		CleanupInterval:    -1,
		Clock:              clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Wait until shard 0 is active and completes all 300 in normal mode OR test directly on Process unit.
	// Let's also verify directly via a unit-controlled Process where we call drainDue ONCE (200 of 300) and Terminate!
	waitCond(t, 3*time.Second, func() bool {
		mu1.Lock()
		defer mu1.Unlock()
		return len(msgs1) == 300
	}, "node1 drained all 300 tasks across two micro-batches")

	// Now explicitly verify half-batch abort BEFORE step 2 using direct Process unit control.
	store2 := NewMemoryStore()
	if err := store2.SaveWatermarks(context.Background(), map[uint32]Watermark{0: checkpoint(slot-1, true)}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		store2.UpsertRecurring(RecurringJob{
			ID:       fmt.Sprintf("hb-%03d", i),
			Shard:    0,
			Schedule: "* * * * *",
			Target:   "receiver",
		})
	}
	uNode := unit.StartNode(t, "cron-hb-unit@localhost", gen.NodeOptions{})
	var muU sync.Mutex
	var msgsU []MessageTrigger
	if _, err := uNode.SpawnRegister("receiver", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &muU, msgs: &msgsU}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	pSubj, err := uNode.Spawn(Factory(store2, testBook(uNode.Name()), SchedulerOptions{
		ShardCount:         1,
		MaxDispatchPerStep: 200,
		InitDelay:          time.Hour, // manual control
		Clock:              clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := pSubj.Behavior().(*Process)
	p.activeSlot = slot
	rt := newShardRuntime(0, slot-1)
	rt.beginScan(1)
	for i := 0; i < 300; i++ {
		cj, _ := compileRecurring(RecurringJob{ID: fmt.Sprintf("hb-%03d", i), Shard: 0, Schedule: "* * * * *", Target: "receiver"})
		rt.addStaging(cj)
	}
	rt.activate(slot)
	rt.onceDoneSlot = slot
	p.shards[0] = rt

	// Execute ONLY step 1 (200 of 300), then immediately Terminate!
	p.drainDue()
	p.Terminate(gen.TerminateReasonShutdown)

	// Persisted lastSlot in store2 MUST still be slot-1 (NOT slot)!
	if persistedSlot := persistedSlot(store2, 0); persistedSlot != slot-1 {
		t.Fatalf("half-batch restart corrupted persisted last_slot: got %d want %d", persistedSlot, slot-1)
	}

	// Now start Node 2 within the SAME minute (10:00:15): it must take over and deliver all 300 (including remaining 100)!
	clk.Advance(15 * time.Second)
	node2 := startTestNode(t, "cron-hb2@localhost")
	var mu2 sync.Mutex
	var msgs2 []MessageTrigger
	if _, err := node2.SpawnRegister("receiver", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu2, msgs: &msgs2}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := node2.Spawn(Factory(store2, testBook(node2.Name()), SchedulerOptions{
		ShardCount:         1,
		MaxDispatchPerStep: 200,
		RetryInterval:      50 * time.Millisecond,
		SyncInterval:       5 * time.Second,
		SlotFlushInterval:  50 * time.Millisecond,
		InitDelay:          10 * time.Millisecond,
		CleanupInterval:    -1,
		Clock:              clk.Now,
	}), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		mu2.Lock()
		defer mu2.Unlock()
		return len(msgs2) == 300
	}, "node2 recovered within same minute and delivered all 300 tasks")

	waitCond(t, 3*time.Second, func() bool {
		persisted := persistedSlot(store2, 0)
		return persisted == slot
	}, "node2 flushed completed last_slot after draining all 300 tasks")
	_ = sched1
}

// Scenario 5: Option A OnceJob cutoff + Cross-minute late Once page dropped cleanly without blocking next minute.
func TestOnceJobOptionACutoffAndCrossMinuteLatePageDrop(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	baseStore := NewMemoryStore()
	baseStore.PutOnce(OnceJob{ID: "once-1000-p1", Shard: 0, Slot: slot0, Target: "receiver"})
	baseStore.PutOnce(OnceJob{ID: "once-1000-p2", Shard: 0, Slot: slot0, Target: "receiver"})
	baseStore.PutOnce(OnceJob{ID: "once-1001-ok", Shard: 0, Slot: slot0 + 1, Target: "receiver"})

	page2Started := make(chan struct{})
	releasePage2 := make(chan struct{})
	var pageCalls atomic.Int32
	fs := &hookStore{MemoryStore: baseStore}
	fs.onScanOnce = func(ctx context.Context, slot int64, ids []uint32, cur *JobCursor, n int) ([]OnceJob, error) {
		if slot == slot0 && cur != nil {
			if pageCalls.Add(1) == 1 {
				close(page2Started)
				<-releasePage2
				// Return page 2 AFTER clock has already moved to slot0+1!
				return baseStore.Once(context.Background(), slot, ids, cur, n)
			}
		}
		return baseStore.Once(ctx, slot, ids, cur, n)
	}

	node := startTestNode(t, "cron-once-roll@localhost")
	var mu sync.Mutex
	var msgs []MessageTrigger
	if _, err := node.SpawnRegister("receiver", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu, msgs: &msgs}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	schedPID, err := node.Spawn(Factory(fs, testBook(node.Name()), SchedulerOptions{
		ShardCount:        1,
		ScanPageSize:      1, // force 2 pages for slot0
		RetryInterval:     50 * time.Millisecond,
		SyncInterval:      5 * time.Second,
		SlotFlushInterval: 50 * time.Millisecond,
		InitDelay:         10 * time.Millisecond,
		CleanupInterval:   -1,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Wait until page 1 fires and page 2 is blocked in flight.
	select {
	case <-page2Started:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for slot0 page 2 to start")
	}

	// Roll clock into next minute slot0+1 (10:01:00) and fire minute tick BEFORE releasing old slot0 page 2!
	clk.Set(SlotTime(slot0 + 1))
	_ = node.Send(schedPID, msgMinuteTick{})

	// Wait for slot0+1 task to fire and slot0+1 to complete.
	waitCond(t, 3*time.Second, func() bool {
		persisted := persistedSlot(baseStore, 0)
		return persisted == slot0+1
	}, "slot0+1 completed cleanly")

	// Now release stale slot0 page 2: it MUST be discarded under Skip and NOT fire once-1000-p2!
	close(releasePage2)
	time.Sleep(100 * time.Millisecond)

	// Option A: Inserting a new OnceJob for slot0+1 AFTER Once(slot0+1) already finished
	// will NOT be re-scanned in slot0+1 and will be skipped at slot0+2.
	baseStore.PutOnce(OnceJob{ID: "once-1001-late", Shard: 0, Slot: slot0 + 1, Target: "receiver"})
	clk.Set(SlotTime(slot0 + 2))
	_ = node.Send(schedPID, msgMinuteTick{})
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	seen := make(map[string]int)
	for _, m := range msgs {
		seen[m.JobID]++
	}
	if seen["once-1000-p1"] != 1 {
		t.Fatalf("expected once-1000-p1=1, got %v", seen)
	}
	if seen["once-1000-p2"] != 0 {
		t.Fatalf("stale cross-minute once-1000-p2 should have been skipped, got %v", seen)
	}
	if seen["once-1001-ok"] != 1 {
		t.Fatalf("expected once-1001-ok=1, got %v", seen)
	}
	if seen["once-1001-late"] != 0 {
		t.Fatalf("Option A late-committed once-1001-late should not have fired, got %v", seen)
	}
}

// Scenario 6: Bounded dispatch queue backpressure & stalled DispatchWorker honoring deadline cancellation.
func TestBoundedDispatchBackpressureAndStalledLocateCancel(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore()

	for i := 0; i < 40; i++ {
		store.PutOnce(OnceJob{
			ID:         fmt.Sprintf("remote-%02d", i),
			Shard:      0,
			Slot:       slot0,
			TargetKind: TargetActorRoute,
			Target:     gen.Atom(fmt.Sprintf("actor/%02d", i)),
		})
	}

	var locateCtxCanceled atomic.Int32
	var locateCalls atomic.Int32
	unblock := make(chan struct{})
	loc := blockingLocator{
		locate: func(ctx context.Context, key gen.Atom) (gen.PID, bool, error) {
			locateCalls.Add(1)
			select {
			case <-ctx.Done():
				locateCtxCanceled.Add(1)
				return gen.PID{}, false, ctx.Err()
			case <-unblock:
				return gen.PID{}, false, gen.ErrProcessUnknown
			}
		},
	}

	node := startTestNode(t, "cron-bound@localhost")
	schedPID, err := node.Spawn(Factory(store, testTopology{testBook(node.Name()), loc}, SchedulerOptions{
		ShardCount:           1,
		DispatchWorkers:      2,
		MaxPendingDispatches: 10, // 40 due items must flow through a 10-item queue without drops
		DispatchTimeout:      150 * time.Millisecond,
		RetryInterval:        50 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Scheduler remains responsive to StatsRequest while dispatch workers are blocked in Locate,
	// keeps the queue within its cap, and pages the remaining due jobs in as capacity frees.
	waitCond(t, 5*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		if st.PendingDispatches+st.InFlightDispatches > 10 || st.DroppedDispatches != 0 {
			t.Fatalf("dispatch queue cap violated or items dropped: %+v", st)
		}
		return st.RemoteDispatchErrors == 40 && st.PendingDispatches == 0 && st.InFlightDispatches == 0
	}, "all 40 due jobs dispatched through the bounded queue")

	if locateCtxCanceled.Load() == 0 || locateCalls.Load() == 0 {
		t.Fatalf("stalled locate calls must be canceled by DispatchTimeout: calls=%d canceled=%d", locateCalls.Load(), locateCtxCanceled.Load())
	}
	close(unblock)
}

func TestWorkerCrashRecoveryAndBatchConsistency(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore()
	store.UpsertRecurring(RecurringJob{
		ID:       "solo-batch",
		Shard:    0,
		Schedule: "* * * * *",
		Target:   "batch_receiver",
	})

	node := startTestNode(t, "cron-batch@localhost")
	var mu sync.Mutex
	var batchEvents int
	var singleEvents int
	if _, err := node.SpawnRegister("batch_receiver", func() gen.ProcessBehavior {
		return &strictBatchReceiver{mu: &mu, batches: &batchEvents, singles: &singleEvents}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	var procMu sync.Mutex
	var procRef *Process
	baseFac := Factory(store, testBook(node.Name()), SchedulerOptions{
		ShardCount:         1,
		EnableBatchTrigger: true,
		RetryInterval:      50 * time.Millisecond,
		SyncInterval:       50 * time.Millisecond,
		SlotFlushInterval:  50 * time.Millisecond,
		InitDelay:          10 * time.Millisecond,
		CleanupInterval:    -1,
		Clock:              clk.Now,
	})
	schedPID, err := node.Spawn(func() gen.ProcessBehavior {
		b := baseFac()
		procMu.Lock()
		procRef = b.(*Process)
		procMu.Unlock()
		return b
	}, gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return batchEvents == 1
	}, "single item delivered as MessageTriggerBatch when EnableBatchTrigger=true")
	mu.Lock()
	if singleEvents != 0 {
		t.Fatalf("expected 0 single MessageTrigger when EnableBatchTrigger=true, got %d", singleEvents)
	}
	mu.Unlock()

	// Kill all child workers spawned by schedPID using Node().ProcessList() to verify MessageDownPID recovery.
	_ = procRef
	allPIDs, err := node.ProcessList()
	if err != nil {
		t.Fatal(err)
	}
	for _, pid := range allPIDs {
		info, ierr := node.ProcessInfo(pid)
		if ierr == nil && info.Parent == schedPID {
			_ = node.Kill(pid)
		}
	}
	time.Sleep(150 * time.Millisecond)

	clk.Set(SlotTime(slot0 + 1))
	_ = node.Send(schedPID, msgMinuteTick{})
	waitCond(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return batchEvents >= 2
	}, "scheduler recovered from worker kills and fired next minute")
}

type strictBatchReceiver struct {
	act.Actor
	mu      *sync.Mutex
	batches *int
	singles *int
}

func (r *strictBatchReceiver) HandleMessage(_ gen.PID, message any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch message.(type) {
	case MessageTriggerBatch:
		*r.batches++
	case MessageTrigger:
		*r.singles++
	}
	return nil
}

// TriggerFunc adapts a function into Trigger for tests.
type TriggerFunc func(ctx context.Context, process gen.Process, locator RouteLocator, items []DispatchItem) (int, int, error)

func (f TriggerFunc) Fire(ctx context.Context, process gen.Process, locator RouteLocator, items []DispatchItem) (int, int, error) {
	return f(ctx, process, locator, items)
}
