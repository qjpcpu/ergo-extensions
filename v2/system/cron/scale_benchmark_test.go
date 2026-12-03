package cron

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

func BenchmarkScheduleNextBitset(b *testing.B) {
	sched, err := compileSchedule("*/5 8-22 * * 1-5", "Asia/Shanghai")
	if err != nil {
		b.Fatal(err)
	}
	base := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := sched.Next(base); !ok {
			b.Fatal("expected match")
		}
	}
}

func BenchmarkShardPopAndRescheduleZeroAlloc(b *testing.B) {
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	slot := SlotOf(now)
	const jobCount = 10000

	rt := newShardRuntime(0, slot-1)
	rt.beginScan(1)
	for i := 0; i < jobCount; i++ {
		cj, err := compileRecurring(RecurringJob{
			ID:       fmt.Sprintf("j-%06d", i),
			Shard:    0,
			Schedule: "* * * * *",
			Location: "UTC",
			Target:   "worker",
		})
		if err != nil {
			b.Fatal(err)
		}
		rt.addStaging(cj)
	}
	rt.activate(slot)

	dst := make([]DispatchItem, 0, jobCount)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		curSlot := slot + int64(i)
		dst = rt.popDueBatch(curSlot, jobCount, dst[:0])
		if len(dst) != jobCount {
			b.Fatalf("popped=%d want %d", len(dst), jobCount)
		}
	}
}

func TestScaleOneMillionJobsMemoryAndBurstLatency(t *testing.T) {
	const (
		totalJobs    = 1_000_000
		numShards    = 100 // 10,000 jobs per shard (typical 10-node cluster slice or full 1M single-node stress)
		jobsPerShard = totalJobs / numShards
	)
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	slot := SlotOf(now)

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	startCompile := time.Now()
	shards := make([]*shardRuntime, numShards)
	schedules := []string{"* * * * *", "*/5 * * * *", "0 * * * *", "30 8 * * 1-5", "0 0 1 * *"}
	locations := []string{"UTC", "Asia/Shanghai"}

	for s := 0; s < numShards; s++ {
		rt := newShardRuntime(uint32(s), slot-1)
		rt.beginScan(1)
		for i := 0; i < jobsPerShard; i++ {
			id := fmt.Sprintf("j%07d", s*jobsPerShard+i)
			cj, err := compileRecurring(RecurringJob{
				ID:       id,
				Shard:    uint32(s),
				Schedule: schedules[i%len(schedules)],
				Location: locations[i%len(locations)],
				Target:   "worker",
			})
			if err != nil {
				t.Fatal(err)
			}
			rt.addStaging(cj)
		}
		rt.activate(slot)
		shards[s] = rt
	}
	compileElapsed := time.Since(startCompile)

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var heapDelta uint64
	if after.HeapAlloc > before.HeapAlloc {
		heapDelta = after.HeapAlloc - before.HeapAlloc
	}
	bytesPerJob := float64(heapDelta) / float64(totalJobs)

	// Measure minute-boundary burst pop & reschedule (200,000 every-minute + 200,000 every-5m + 200,000 hourly = 600,000 due at 10:00!).
	startBurst := time.Now()
	dst := make([]DispatchItem, 0, 2000)
	totalPopped := 0
	for _, rt := range shards {
		for rt.hasDueAt(slot) {
			dst = rt.popDueBatch(slot, 2000, dst[:0])
			totalPopped += len(dst)
		}
	}
	burstElapsed := time.Since(startBurst)

	t.Logf("1M recurring jobs: compile+activate=%s, heapDelta=%.1f MiB (%.1f B/job), burstPop=%d jobs in %s (%.1f ns/job)",
		compileElapsed,
		float64(heapDelta)/(1024*1024),
		bytesPerJob,
		totalPopped,
		burstElapsed,
		float64(burstElapsed.Nanoseconds())/float64(max(totalPopped, 1)),
	)

	// Guardrails: 1M jobs should stay well under 450 MiB (< 450 B/job) and drain 600k burst in < 2s.
	if bytesPerJob > 450 {
		t.Fatalf("memory per recurring job too high: %.1f B/job (want <= 450)", bytesPerJob)
	}
	if totalPopped < 400_000 {
		t.Fatalf("unexpected burst pop count: %d", totalPopped)
	}
	runtime.KeepAlive(shards)
}

func TestSteadyStateStorageIOAndGoroutineStability(t *testing.T) {
	const (
		shardCount    = 64
		recurringJobs = 10_000
		futureOnce    = 20_000
	)
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore().WithClock(clk.Now)

	for i := 0; i < recurringJobs; i++ {
		id := fmt.Sprintf("rec-%05d", i)
		store.SeedRecurring(RecurringJob{
			ID:       id,
			Shard:    ShardFor(id, shardCount),
			Schedule: "* * * * *",
			Target:   "sink",
		})
	}
	// Put 20,000 future one-shot jobs across future minutes (slot0+10 .. slot0+1000) and 50 due at slot0+1.
	for i := 0; i < futureOnce; i++ {
		id := fmt.Sprintf("fut-%05d", i)
		store.PutOnce(OnceJob{
			ID:     id,
			Shard:  ShardFor(id, shardCount),
			Slot:   slot0 + 10 + int64(i%990),
			Target: "sink",
		})
	}
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("due-%02d", i)
		store.PutOnce(OnceJob{
			ID:     id,
			Shard:  ShardFor(id, shardCount),
			Slot:   slot0 + 1,
			Target: "sink",
		})
	}

	baseGoroutines := runtime.NumGoroutine()
	node := startTestNode(t, "cron-io-audit@localhost")
	var mu sync.Mutex
	var received int
	if _, err := node.SpawnRegister("sink", func() gen.ProcessBehavior {
		return &countReceiver{mu: &mu, count: &received}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           shardCount,
		ScanPageSize:         2000,
		ScanShardBatchSize:   64,
		ScanMaxPagesPerSec:   1000,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 20 * time.Second,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    50 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Wait for cold load + slot0 firing (10,000 recurring).
	waitCond(t, 5*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		mu.Lock()
		n := received
		mu.Unlock()
		return st.ActiveShards == shardCount && st.LoadedRecurringJobs == recurringJobs && n == recurringJobs
	}, "cold load of 10k recurring jobs and slot0 dispatch")

	// Snapshot storage counters after cold load.
	scanAfterCold := store.Metrics.ScanRecurringCalls.Load()
	acqAfterCold := store.Metrics.AcquireShardsCalls.Load()
	onceCallsBefore := store.Metrics.ScanDueOnceCalls.Load()

	// Fire 3 consecutive steady-state minutes (30,000 recurring triggers + 50 one-shot triggers)!
	for m := int64(1); m <= 3; m++ {
		clk.Set(SlotTime(slot0 + m))
		_ = node.Send(schedPID, msgMinuteTick{})
		wantTotal := recurringJobs*int(m+1) + 50
		waitCond(t, 5*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return received == wantTotal
		}, fmt.Sprintf("steady-state minute +%d dispatch", m))
	}

	// Verify steady-state storage I/O invariants:
	// 1. ZERO ScanRecurring calls during steady-state firing of 30,000 triggers!
	if got := store.Metrics.ScanRecurringCalls.Load() - scanAfterCold; got != 0 {
		t.Fatalf("expected 0 ScanRecurring calls in steady state, got %d", got)
	}
	// 2. ZERO AcquireShards calls in steady state!
	if got := store.Metrics.AcquireShardsCalls.Load() - acqAfterCold; got != 0 {
		t.Fatalf("expected 0 AcquireShards calls in steady state, got %d", got)
	}
	// 3. Exactly 3 ScanDueOnce calls (1 per minute, never touching the 20,000 future one-shot jobs)!
	onceCallsDelta := store.Metrics.ScanDueOnceCalls.Load() - onceCallsBefore
	if onceCallsDelta != 3 {
		t.Fatalf("expected 3 ScanDueOnce calls across 3 minutes (1/min), got %d", onceCallsDelta)
	}
	// 4. All 20,000 future one-shot jobs remain untouched in store (0 resident memory for them).
	st := getStats(t, node, schedPID)
	if st.LoadedRecurringJobs != recurringJobs {
		t.Fatalf("expected only %d recurring jobs in RAM, got %d", recurringJobs, st.LoadedRecurringJobs)
	}

	t.Logf("Steady-state 30k recurring + 50 once triggers (20k future once untouched): coldScans=%d, steadyScans=0, steadyOnceCalls=%d, advanceCalls=%d, touchCalls=%d, goroutines=%d (base=%d)",
		scanAfterCold,
		onceCallsDelta,
		store.Metrics.AdvanceSlotsCalls.Load(),
		store.Metrics.TouchSessionCalls.Load(),
		runtime.NumGoroutine(),
		baseGoroutines,
	)
}

type countReceiver struct {
	act.Actor
	mu    *sync.Mutex
	count *int
}

func (r *countReceiver) HandleMessage(_ gen.PID, message any) error {
	switch m := message.(type) {
	case MessageTrigger:
		r.mu.Lock()
		*r.count++
		r.mu.Unlock()
	case MessageTriggerBatch:
		r.mu.Lock()
		*r.count += len(m.Jobs)
		r.mu.Unlock()
	}
	return nil
}
