package cron

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"ergo.services/ergo/testing/unit"
)

// [P1 #1] Retry shard releases until the store confirms handoff, preserving exact watermarks.
func TestPendingReleaseRetriedUntilStoreConfirmsHandoff(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore().WithClock(clk.Now)

	var remainingFails atomic.Int32
	remainingFails.Store(3)
	var releaseAttempts atomic.Int32
	store := &hookStore{
		MemoryStore: base,
		onRelease: func(ctx context.Context, owner string, shards []uint32, slot int64) error {
			releaseAttempts.Add(1)
			if remainingFails.Add(-1) >= 0 {
				return errors.New("transient release failure")
			}
			return base.ReleaseShards(ctx, owner, shards, slot)
		},
	}

	n1 := startTestNode(t, "rel-retry-1@localhost")
	sched1, err := n1.Spawn(Factory(store, nil, SchedulerOptions{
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

	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, n1, sched1).ActiveShards == 8
	}, "n1 owns all 8 shards")

	// Start node 2: n1 must release a subset of shards, retrying past 3 transient failures so n2 acquires them!
	n2 := startTestNode(t, "rel-retry-2@localhost")
	sched2, err := n2.Spawn(Factory(base, nil, SchedulerOptions{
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

	waitCond(t, 5*time.Second, func() bool {
		s1 := getStats(t, n1, sched1)
		s2 := getStats(t, n2, sched2)
		return s1.ActiveShards > 0 && s2.ActiveShards > 0 && s1.ActiveShards+s2.ActiveShards == 8
	}, "n1 retried ReleaseShards past transient failures and n2 acquired handed-off shards")

	if releaseAttempts.Load() < 4 {
		t.Fatalf("expected >= 4 ReleaseShards attempts (3 fails + >=1 success), got %d", releaseAttempts.Load())
	}
	for s := uint32(0); s < 8; s++ {
		if _, persisted := base.ShardStateSnapshot(s); persisted != slot0 {
			t.Fatalf("shard %d expected preserved last_slot=%d, got %d", s, slot0, persisted)
		}
	}
}

// [P1 #2] Stop dispatching queued work when session is lost and cancel in-flight dispatch contexts.
func TestSessionLossDiscardsQueuedDispatchesAndCancelsInFlightContext(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore().WithClock(clk.Now)

	// Put 120 one-shot routed jobs (> workerBatchLimit=64) so batch 1 (64) is in-flight and batch 2 (56) sits queued!
	for i := 0; i < 120; i++ {
		base.PutOnce(OnceJob{
			ID:         fmt.Sprintf("once-q-%03d", i),
			Shard:      0,
			Slot:       slot0,
			TargetKind: TargetActorRoute,
			Target:     gen.Atom(fmt.Sprintf("route/target-%03d", i)),
		})
	}

	batch1InFlight := make(chan struct{})
	inFlightCanceled := make(chan struct{})
	var locateCalls atomic.Int32
	var postLossDispatches atomic.Int32
	var sessionLostFlag atomic.Bool

	loc := blockingLocator{
		locate: func(ctx context.Context, key gen.Atom) (gen.PID, bool, error) {
			n := locateCalls.Add(1)
			if sessionLostFlag.Load() {
				postLossDispatches.Add(1)
			}
			if n == 1 {
				close(batch1InFlight)
				<-ctx.Done()
				close(inFlightCanceled)
				return gen.PID{}, false, ctx.Err()
			}
			return gen.PID{}, false, ctx.Err()
		},
	}

	// Block reopen after session loss so only the lost session's queue could ever be pumped.
	var blockReopen atomic.Bool
	store := &hookStore{
		MemoryStore: base,
		onTouch: func(ctx context.Context, owner string, ttl time.Duration, create bool) (TouchSessionResult, error) {
			if create && blockReopen.Load() {
				return TouchSessionResult{}, errors.New("blocked reopen")
			}
			return base.TouchSession(ctx, owner, ttl, create)
		},
	}

	node := startTestNode(t, "sess-loss-q@localhost")
	schedPID, err := node.Spawn(Factory(store, loc, SchedulerOptions{
		ShardCount:           1,
		DispatchWorkers:      1, // 1 worker -> batch 1 in-flight, batch 2 queued
		DispatchTimeout:      30 * time.Second,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 50 * time.Millisecond,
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

	select {
	case <-batch1InFlight:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for batch 1 to enter Locate")
	}

	// Verify batch 2 is queued before session loss.
	waitCond(t, 2*time.Second, func() bool {
		return getStats(t, node, schedPID).PendingDispatches > 0
	}, "batch 2 queued before session loss")

	// Force session loss via CloseSession (next touch returns ErrSessionLost).
	owner := getStats(t, node, schedPID).Owner
	blockReopen.Store(true)
	sessionLostFlag.Store(true)
	_ = base.CloseSession(context.Background(), owner)

	// 1. In-flight Locate context MUST be canceled promptly (well before 30s DispatchTimeout!).
	select {
	case <-inFlightCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Locate context was NOT canceled on session loss")
	}

	// 2. Queued batch 2 MUST be discarded and NEVER dispatched after session loss.
	waitCond(t, 2*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		return st.SessionLosses >= 1 && st.PendingDispatches == 0 && st.InFlightDispatches == 0
	}, "pending queue discarded and in-flight drained on session loss")
	time.Sleep(100 * time.Millisecond)

	if got := postLossDispatches.Load(); got != 0 {
		t.Fatalf("queued items from lost session were dispatched after session loss: %d calls", got)
	}
}

// [P1 #3] Bind recovered one-shot scans to the new session context within the same minute.
func TestSameMinuteSessionLossRecoveryStillScansOnceJobs(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore().WithClock(clk.Now)

	// Fail the first ScanDueOnce (in session 1) and simultaneously lose session 1, then allow session 2
	// to recover within the SAME minute (slot0) and verify ScanDueOnce succeeds with a live context!
	base.PutOnce(OnceJob{ID: "once-recover-same-min", Shard: 0, Slot: slot0, Target: "receiver"})

	var onceAttempts atomic.Int32
	var ownerMu sync.Mutex
	var firstOwner string
	store := &hookStore{
		MemoryStore: base,
		onTouch: func(ctx context.Context, owner string, ttl time.Duration, create bool) (TouchSessionResult, error) {
			if create {
				ownerMu.Lock()
				if firstOwner == "" {
					firstOwner = owner
				}
				ownerMu.Unlock()
			}
			return base.TouchSession(ctx, owner, ttl, create)
		},
		onScanOnce: func(ctx context.Context, req ScanDueOnceRequest) (ScanDueOnceResult, error) {
			n := onceAttempts.Add(1)
			if n == 1 {
				// Force session 1 loss before slot0 completes!
				ownerMu.Lock()
				fo := firstOwner
				ownerMu.Unlock()
				_ = base.CloseSession(context.Background(), fo)
				return ScanDueOnceResult{}, errors.New("transient error before session loss")
			}
			// In recovered session 2, ctx MUST NOT be canceled!
			if err := ctx.Err(); err != nil {
				return ScanDueOnceResult{}, fmt.Errorf("recovered ScanDueOnce received canceled ctx: %w", err)
			}
			return base.ScanDueOnce(ctx, req)
		},
	}

	node := startTestNode(t, "once-same-min@localhost")
	var mu sync.Mutex
	var msgs []MessageTrigger
	if _, err := node.SpawnRegister("receiver", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu, msgs: &msgs}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           1,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 50 * time.Millisecond,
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

	waitCond(t, 4*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		mu.Lock()
		n := len(msgs)
		mu.Unlock()
		return st.SessionLosses >= 1 && n == 1 && msgs[0].JobID == "once-recover-same-min"
	}, "recovered session scanned and delivered once-recover-same-min within same minute")
}

// [P1 #4] Honor ErrSessionLost returned by AdvanceSlots and ReleaseShards.
func TestAdvanceSlotsAndReleaseShardsHonorErrSessionLost(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	uNode := unit.StartNode(t, "err-lost@localhost", gen.NodeOptions{})
	pSubj, err := uNode.Spawn(Factory(NewMemoryStore().WithClock(clk.Now), nil, SchedulerOptions{
		ShardCount: 2,
		InitDelay:  time.Hour,
		Clock:      clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := pSubj.Behavior().(*Process)

	// Case 1: handleAdvanceResp receives ErrSessionLost.
	p.newSessionIdentity()
	p.resetOnceRound()
	owner1 := p.owner
	p.sessionActive = true
	p.sessionDeadline = clk.Now().Add(time.Minute)
	p.shards[0] = newShardRuntime(0, slot0-1)
	p.advanceInFlight = true
	p.handleAdvanceResp(msgLeaseAdvanceResp{
		owner:  owner1,
		shards: []uint32{0},
		slot:   slot0,
		err:    ErrSessionLost,
	})
	if p.sessionActive || p.owner == owner1 || len(p.shards) != 0 || p.stats.SessionLosses != 1 {
		t.Fatalf("AdvanceSlots ErrSessionLost did not trigger session loss: active=%v ownerSame=%v shards=%d losses=%d",
			p.sessionActive, p.owner == owner1, len(p.shards), p.stats.SessionLosses)
	}

	// Case 2: handleReleaseResp receives ErrSessionLost.
	owner2 := p.owner
	p.sessionActive = true
	p.sessionDeadline = clk.Now().Add(time.Minute)
	p.shards[1] = newShardRuntime(1, slot0-1)
	p.pendingReleases[0] = slot0
	p.releaseInFlight = true
	p.handleReleaseResp(msgLeaseReleaseResp{
		owner:  owner2,
		shards: []uint32{0},
		slot:   slot0,
		err:    ErrSessionLost,
	})
	if p.sessionActive || p.owner == owner2 || len(p.shards) != 0 || len(p.pendingReleases) != 0 || p.stats.SessionLosses != 2 {
		t.Fatalf("ReleaseShards ErrSessionLost did not trigger session loss: active=%v ownerSame=%v shards=%d pending=%d losses=%d",
			p.sessionActive, p.owner == owner2, len(p.shards), len(p.pendingReleases), p.stats.SessionLosses)
	}
}

// [P1 #5] Do not extend a lease when TouchSession returns non-positive or exhausted ValidFor.
func TestTouchSessionNonPositiveValidForDoesNotExtendLease(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	uNode := unit.StartNode(t, "validfor-zero@localhost", gen.NodeOptions{})
	pSubj, err := uNode.Spawn(Factory(NewMemoryStore().WithClock(clk.Now), nil, SchedulerOptions{
		ShardCount:        1,
		SessionTTL:        60 * time.Second,
		LeaseSafetyMargin: 5 * time.Second,
		InitDelay:         time.Hour,
		Clock:             clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := pSubj.Behavior().(*Process)
	p.newSessionIdentity()
	p.resetOnceRound()
	owner1 := p.owner
	p.sessionActive = true
	p.sessionDeadline = clk.Now().Add(30 * time.Second)
	p.shards[0] = newShardRuntime(0, -1)

	// Store returns ValidFor=0 on renew -> MUST expire/drop session, NOT extend by SessionTTL!
	p.touchInFlight = true
	p.handleTouchResp(msgLeaseTouchResp{
		owner:    owner1,
		create:   false,
		reqStart: clk.Now(),
		result:   TouchSessionResult{ValidFor: 0, ActiveOwners: []string{owner1}},
	})
	if p.sessionActive || p.owner == owner1 || len(p.shards) != 0 || p.stats.SessionLosses != 1 {
		t.Fatalf("ValidFor=0 wrongly extended session: active=%v ownerSame=%v shards=%d losses=%d",
			p.sessionActive, p.owner == owner1, len(p.shards), p.stats.SessionLosses)
	}
}

// [P2 #6] Shutdown flushes unacknowledged in-flight AdvanceSlots watermarks before closing session.
func TestShutdownFlushesUnacknowledgedInFlightAdvanceSlots(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore().WithClock(clk.Now)

	advanceEntered := make(chan struct{})
	var firstBlocked atomic.Bool
	store := &hookStore{
		MemoryStore: base,
		onAdvance: func(ctx context.Context, owner string, shards []uint32, slot int64) error {
			if firstBlocked.CompareAndSwap(false, true) {
				close(advanceEntered)
				<-ctx.Done() // Simulate slow in-flight AdvanceSlots canceled by Terminate!
				return ctx.Err()
			}
			return base.AdvanceSlots(ctx, owner, shards, slot)
		},
	}

	node := startTestNode(t, "shutdown-flush@localhost")
	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           1,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    50 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    30 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = schedPID

	// Wait until flushDirtySlots has started the first (blocked) AdvanceSlots call.
	select {
	case <-advanceEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight AdvanceSlots")
	}

	// Shut down node while AdvanceSlots is still unacknowledged: Terminate must still flush slot0!
	node.Stop()
	node.Wait()

	if _, persisted := base.ShardStateSnapshot(0); persisted != slot0 {
		t.Fatalf("expected Terminate to flush unacknowledged slot %d, got %d", slot0, persisted)
	}
}

// [P2 #7 & #8] Cap renewal delay against remaining safe lifetime and preserve monotonic clock in p.now().
func TestRenewalDelayCapAndMonotonicClockPreserved(t *testing.T) {
	// 1. Default clock in p.now() MUST retain monotonic clock reading ("m=").
	uNodeDefault := unit.StartNode(t, "mono-check@localhost", gen.NodeOptions{})
	pDefSubj, err := uNodeDefault.Spawn(Factory(NewMemoryStore(), nil, SchedulerOptions{
		ShardCount: 1,
		InitDelay:  time.Hour,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pDef := pDefSubj.Behavior().(*Process)
	if !strings.Contains(pDef.now().String(), "m=") {
		t.Fatalf("expected p.now() to preserve monotonic clock reading, got %q", pDef.now().String())
	}

	// 2. Tight renewal config (TTL=10s, Safety=1s, Renew=8.9s) and short store-granted ValidFor=2s
	// must keep the session alive continuously without dropping shards across multiple renewals!
	base := NewMemoryStore()
	store := &hookStore{
		MemoryStore: base,
		onTouch: func(ctx context.Context, owner string, ttl time.Duration, create bool) (TouchSessionResult, error) {
			res, err := base.TouchSession(ctx, owner, ttl, create)
			if err == nil {
				// Store grants a shorter lifetime (400ms) than requested TTL (10s)!
				res.ValidFor = 400 * time.Millisecond
			}
			return res, err
		},
	}

	node := startTestNode(t, "renew-cap@localhost")
	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           1,
		SessionTTL:           10 * time.Second,
		SessionRenewInterval: 8900 * time.Millisecond, // tight interval + jitter would exceed 9s / 400ms without cap
		LeaseSafetyMargin:    50 * time.Millisecond,
		OperationTimeout:     2 * time.Second,
		ReconcileInterval:    50 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, node, schedPID).ActiveShards == 1
	}, "node active with short store-granted ValidFor")

	// Stay alive across > 2x the 400ms granted ValidFor: must keep renewing with 0 SessionLosses!
	time.Sleep(650 * time.Millisecond)
	st := getStats(t, node, schedPID)
	if !st.SessionActive || st.SessionLosses != 0 || st.ActiveShards != 1 {
		t.Fatalf("expected healthy capped renewals with 0 session losses, got %+v", st)
	}
	if base.Metrics.TouchSessionCalls.Load() < 3 {
		t.Fatalf("expected multiple capped TouchSession renewals, got %d", base.Metrics.TouchSessionCalls.Load())
	}
}

// [P2 #9] Enforce persisted watermark in drainDue when a shard's lastSlot is ahead of local activeSlot.
func TestDrainDueEnforcesPersistedWatermarkAheadOfLocalClock(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore().WithClock(clk.Now)

	// Shard 0 already completed slot0+1 on a clock-ahead peer; Shard 1 is behind at slot0-1.
	_, _ = store.TouchSession(context.Background(), "ahead#1", time.Minute, true)
	_, _ = store.AcquireShards(context.Background(), "ahead#1", []uint32{0, 1})
	_ = store.AdvanceSlots(context.Background(), "ahead#1", []uint32{0}, slot0+1)
	_ = store.AdvanceSlots(context.Background(), "ahead#1", []uint32{1}, slot0-1)
	_ = store.CloseSession(context.Background(), "ahead#1")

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

	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           2,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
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

// [P2 #10] Keep dispatch workers tracked after a failed send so MessageDownPID replaces them.
func TestDispatchWorkerTrackedAndReplacedAfterFailedSend(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore().WithClock(clk.Now)

	node := startTestNode(t, "disp-track@localhost")
	var delivered atomic.Int32
	var trigMu sync.Mutex
	customTrig := TriggerFunc(func(ctx context.Context, proc gen.Process, loc RouteLocator, items []DispatchItem) (int, int, error) {
		trigMu.Lock()
		defer trigMu.Unlock()
		delivered.Add(int32(len(items)))
		return len(items), 0, nil
	})

	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           1,
		DispatchWorkers:      1, // single dispatch worker!
		Trigger:              customTrig,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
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

	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, node, schedPID).ActiveShards == 1
	}, "scheduler active")

	// Also directly verify Process state machine when Send fails to a dead worker before MessageDownPID arrives:
	uNode := unit.StartNode(t, "disp-unit@localhost", gen.NodeOptions{})
	pSubj, err := uNode.Spawn(Factory(store, nil, SchedulerOptions{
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
	p.newSessionIdentity()
	p.sessionActive = true
	p.sessionDeadline = clk.Now().Add(time.Minute)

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

// [P2 #11] Late scan/sync replies from an older task/request must not clobber a worker's new assignment.
func TestStaleScanAndSyncRepliesDoNotClobberNewAssignments(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	uNode := unit.StartNode(t, "stale-reply@localhost", gen.NodeOptions{})
	pSubj, err := uNode.Spawn(Factory(NewMemoryStore().WithClock(clk.Now), nil, SchedulerOptions{
		ShardCount: 2,
		InitDelay:  time.Hour,
		Clock:      clk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p := pSubj.Behavior().(*Process)
	p.newSessionIdentity()
	p.sessionActive = true
	p.sessionDeadline = clk.Now().Add(time.Minute)

	scanW := gen.PID{Node: uNode.Name(), ID: 101}
	syncW := gen.PID{Node: uNode.Name(), ID: 102}
	p.scanWorkers[scanW] = 2
	p.syncWorkers[syncW] = &syncAssignment{reqID: 2, kind: syncKindPoll, shards: []uint32{0}}

	// Deliver stale replies for taskID=1 / reqID=1 from an old session.
	p.handleScanPageResp(msgScanPageResp{worker: scanW, taskID: 1, owner: "old#1"})
	p.handleSyncPollResp(msgSyncPollResp{worker: syncW, reqID: 1, kind: syncKindPoll, owner: "old#1"})
	p.handleScanOnceResp(msgScanOnceResp{worker: syncW, reqID: 1, owner: "old#1"})
	p.handleCompactResp(msgCompactResp{worker: syncW, reqID: 1, kind: syncKindCompactOnce, owner: "old#1"})

	if p.scanWorkers[scanW] != 2 {
		t.Fatalf("stale scan reply clobbered worker assignment: got %d want 2", p.scanWorkers[scanW])
	}
	if p.syncWorkers[syncW] == nil || p.syncWorkers[syncW].reqID != 2 {
		t.Fatalf("stale sync reply clobbered worker assignment: got %+v", p.syncWorkers[syncW])
	}
}

// [P2 #12] A hot shard continuously returning HasMore must not starve other active shards from polling.
func TestHotShardFollowUpDoesNotStarveOtherActiveShards(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	base := NewMemoryStore().WithClock(clk.Now)
	base.UpsertRecurring(RecurringJob{ID: "hot-0", Shard: 0, Schedule: "* * * * *", Target: "sink"})
	base.UpsertRecurring(RecurringJob{ID: "cold-1", Shard: 1, Schedule: "* * * * *", Target: "sink"})

	var hotActive atomic.Bool
	store := &hookStore{
		MemoryStore: base,
		onPoll: func(ctx context.Context, req PollChangesRequest) (PollChangesResult, error) {
			res, err := base.PollRecurringChanges(ctx, req)
			if err != nil || !hotActive.Load() {
				return res, err
			}
			// Force shard 0 to ALWAYS report HasMore=true whenever it is polled in active phase!
			found0 := false
			for i := range res.Shards {
				if res.Shards[i].Shard == 0 {
					res.Shards[i].HasMore = true
					found0 = true
				}
			}
			if !found0 {
				for _, sc := range req.Shards {
					if sc.Shard == 0 {
						res.Shards = append(res.Shards, ShardChanges{
							Shard:      0,
							NextCursor: sc.Cursor,
							HasMore:    true,
						})
					}
				}
			}
			return res, nil
		},
	}

	node := startTestNode(t, "hot-poll@localhost")
	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           2,
		ShardOpBatchSize:     1, // strictest possible case: only 1 shard per poll call!
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         30 * time.Millisecond,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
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

// [P2 #13 & #14] Bounded compaction resumes at an unchanged cursor AND shares a single sync worker fairly.
func TestBoundedCompactionResumesAtUnchangedCursorAndFairWithSingleSyncWorker(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	// Small compactBatchSize=3 so 10 changes require 4 calls at the exact same appliedCursor!
	store := NewMemoryStore().WithClock(clk.Now).WithCompactBatchSize(3)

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
	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           1,
		SyncWorkers:          1, // single sync worker must run BOTH CompactOnce and CompactChanges!
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    50 * time.Millisecond,
		OnceRetention:        2 * time.Minute,
		CleanupInterval:      30 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		Clock:                clk.Now,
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

// [P2 #15] Disabled cron (nil store) must not allocate the dispatch queue buffer.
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

// [P3 #18] Count exact successful one-shot sends rather than min(attemptedOnce, totalSent).
func TestOnceDispatchedTotalCountsExactSuccessfulOnceSends(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := NewMemoryStore().WithClock(clk.Now)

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

	schedPID, err := node.Spawn(Factory(store, loc, SchedulerOptions{
		ShardCount:           1,
		DispatchWorkers:      1,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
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
	onTouch    func(ctx context.Context, owner string, ttl time.Duration, create bool) (TouchSessionResult, error)
	onRelease  func(ctx context.Context, owner string, shards []uint32, slot int64) error
	onAdvance  func(ctx context.Context, owner string, shards []uint32, slot int64) error
	onPoll     func(ctx context.Context, req PollChangesRequest) (PollChangesResult, error)
	onScanOnce func(ctx context.Context, req ScanDueOnceRequest) (ScanDueOnceResult, error)
	onCompact  func(ctx context.Context, shard uint32, appliedCursor string) error
}

func (h *hookStore) TouchSession(ctx context.Context, owner string, ttl time.Duration, create bool) (TouchSessionResult, error) {
	if h.onTouch != nil {
		return h.onTouch(ctx, owner, ttl, create)
	}
	return h.MemoryStore.TouchSession(ctx, owner, ttl, create)
}

func (h *hookStore) ReleaseShards(ctx context.Context, owner string, shards []uint32, slot int64) error {
	if h.onRelease != nil {
		return h.onRelease(ctx, owner, shards, slot)
	}
	return h.MemoryStore.ReleaseShards(ctx, owner, shards, slot)
}

func (h *hookStore) AdvanceSlots(ctx context.Context, owner string, shards []uint32, slot int64) error {
	if h.onAdvance != nil {
		return h.onAdvance(ctx, owner, shards, slot)
	}
	return h.MemoryStore.AdvanceSlots(ctx, owner, shards, slot)
}

func (h *hookStore) PollRecurringChanges(ctx context.Context, req PollChangesRequest) (PollChangesResult, error) {
	if h.onPoll != nil {
		return h.onPoll(ctx, req)
	}
	return h.MemoryStore.PollRecurringChanges(ctx, req)
}

func (h *hookStore) ScanDueOnce(ctx context.Context, req ScanDueOnceRequest) (ScanDueOnceResult, error) {
	if h.onScanOnce != nil {
		return h.onScanOnce(ctx, req)
	}
	return h.MemoryStore.ScanDueOnce(ctx, req)
}

func (h *hookStore) CompactChanges(ctx context.Context, shard uint32, appliedCursor string) error {
	if h.onCompact != nil {
		return h.onCompact(ctx, shard, appliedCursor)
	}
	return h.MemoryStore.CompactChanges(ctx, shard, appliedCursor)
}

// Continuous compaction must not keep current-minute one-shot scans or active polling from sync workers.
func TestCompactionYieldsSyncWorkersToOnceScansAndPolling(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 30, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	base := NewMemoryStore().WithClock(clk.Now)
	const shards = 40
	for i := 0; i < shards; i++ {
		base.UpsertRecurring(RecurringJob{ID: fmt.Sprintf("r-%02d", i), Shard: uint32(i), Schedule: "0 0 1 1 *", Target: "sink"})
	}
	base.PutOnce(OnceJob{ID: "once-next", Shard: 0, Slot: slot0 + 1, Target: "sink"})
	store := &hookStore{
		MemoryStore: base,
		onCompact: func(ctx context.Context, shard uint32, appliedCursor string) error {
			time.Sleep(100 * time.Millisecond)
			return base.CompactChanges(ctx, shard, appliedCursor)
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
	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           shards,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         50 * time.Millisecond,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		OnceRetention:        -1,
		CleanupInterval:      50 * time.Millisecond, // shorter than a compaction round: compaction never goes idle
		Clock:                clk.Now,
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
	base := NewMemoryStore().WithClock(clk.Now)
	base.UpsertRecurring(RecurringJob{ID: "job", Shard: 0, Schedule: "* * * * *", Target: "sink"})

	node := startTestNode(t, "invalid-upsert@localhost")
	var mu sync.Mutex
	var msgs []MessageTrigger
	if _, err := node.SpawnRegister("sink", func() gen.ProcessBehavior {
		return &captureReceiver{mu: &mu, msgs: &msgs}
	}, gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	schedPID, err := node.Spawn(Factory(base, nil, SchedulerOptions{
		ShardCount:           1,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         30 * time.Millisecond,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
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
	base := NewMemoryStore().WithClock(clk.Now)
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
	schedPID, err := node.Spawn(Factory(base, nil, SchedulerOptions{
		ShardCount:           1,
		MaxPendingDispatches: 1000,
		Trigger:              trig,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 200 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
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
		_, persisted := base.ShardStateSnapshot(0)
		return persisted == SlotOf(clk.Now())
	}, "slot completes after the paced drain")
}

// A session that expires only locally is closed in storage, so the node reclaims its shards
// without waiting for the abandoned session's storage TTL.
func TestLocalSessionLossClosesAbandonedSessionAndReclaimsShards(t *testing.T) {
	schedClk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	storeClk := newTestClock(schedClk.Now()) // storage time stays put: the old session remains live there
	store := NewMemoryStore().WithClock(storeClk.Now)
	const shards = 8

	node := startTestNode(t, "local-loss@localhost")
	schedPID, err := node.Spawn(Factory(store, nil, SchedulerOptions{
		ShardCount:           shards,
		SessionTTL:           time.Minute,
		SessionRenewInterval: 100 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    50 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                schedClk.Now,
	}), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool {
		return getStats(t, node, schedPID).ActiveShards == shards
	}, "all shards active")
	oldOwner := getStats(t, node, schedPID).Owner

	schedClk.Advance(2 * time.Minute) // pass the local deadline only
	waitCond(t, 3*time.Second, func() bool {
		st := getStats(t, node, schedPID)
		return st.SessionLosses == 1 && st.Owner != oldOwner && st.ActiveShards == shards
	}, "node reclaimed its shards under a new session")

	if owner, _ := store.ShardStateSnapshot(0); owner == oldOwner {
		t.Fatalf("shard 0 still owned by abandoned session %s", oldOwner)
	}
	res, err := store.TouchSession(context.Background(), oldOwner, time.Minute, false)
	if !errors.Is(err, ErrSessionLost) {
		t.Fatalf("abandoned session must be closed in storage: res=%+v err=%v", res, err)
	}
}

func routedBurstStore(clk *testClock, n int) *MemoryStore {
	store := NewMemoryStore().WithClock(clk.Now)
	for i := 0; i < n; i++ {
		store.UpsertRecurring(RecurringJob{ID: fmt.Sprintf("r-%03d", i), Shard: 0, Schedule: "* * * * *", TargetKind: TargetActorRoute, Target: gen.Atom(fmt.Sprintf("t-%d", i))})
	}
	return store
}

func drainTestOptions(clk *testClock, trig Trigger) SchedulerOptions {
	return SchedulerOptions{
		ShardCount:           1,
		Trigger:              trig,
		SessionTTL:           10 * time.Minute,
		SessionRenewInterval: 100 * time.Millisecond,
		LeaseSafetyMargin:    5 * time.Second,
		ReconcileInterval:    40 * time.Millisecond,
		SyncInterval:         5 * time.Second,
		SlotFlushInterval:    30 * time.Millisecond,
		InitDelay:            10 * time.Millisecond,
		CleanupInterval:      -1,
		Clock:                clk.Now,
	}
}

// The persisted watermark never covers a slot whose routed triggers are still queued or in flight.
func TestWatermarkWaitsForRoutedTriggersToLeaveDispatch(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := routedBurstStore(clk, 10)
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
	if _, err := node.Spawn(Factory(store, nil, opts), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}

	waitCond(t, 3*time.Second, func() bool {
		owner, _ := store.ShardStateSnapshot(0)
		return owner != ""
	}, "shard acquired")
	time.Sleep(300 * time.Millisecond) // many flush intervals while the slot's triggers are blocked
	if _, persisted := store.ShardStateSnapshot(0); persisted >= slot0 {
		t.Fatalf("watermark %d covers slot %d before its triggers were delivered", persisted, slot0)
	}

	close(release)
	waitCond(t, 3*time.Second, func() bool {
		_, persisted := store.ShardStateSnapshot(0)
		return fired.Load() == 10 && persisted == slot0
	}, "watermark advances once triggers are delivered")
}

func TestShardHandoffRefiresInFlightSlot(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	store := NewMemoryStore().WithClock(clk.Now)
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
	pid, err := first.Spawn(Factory(store, nil, opts), gen.ProcessOptions{})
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
	next, err := second.Spawn(Factory(store, nil, opts), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool {
		st := getStats(t, second, next)
		return st.ActiveShards > 0 && st.ActiveShards == st.DesiredShards && st.OnceDispatchedTotal == uint64(st.ActiveShards)
	}, "new owner refired the current slot for every transferred shard")
}

// Drain finishes the current minute's routed backlog, then the scheduler starts no new minute.
func TestDrainDeliversBacklogAndStopsProducing(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	slot0 := SlotOf(clk.Now())
	store := routedBurstStore(clk, 500)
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
	schedPID, err := node.SpawnRegister(ProcessName, Factory(store, nil, opts), gen.ProcessOptions{})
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
		_, persisted := store.ShardStateSnapshot(0)
		return persisted == slot0
	}, "drained slot persisted")
}

// Triggers still undelivered when a node stops are fired again by the next owner instead of being lost.
func TestStopWithUndeliveredTriggersLetsNextOwnerRefireSlot(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC))
	store := routedBurstStore(clk, 20)
	stuck := TriggerFunc(func(ctx context.Context, p gen.Process, l RouteLocator, items []DispatchItem) (int, int, error) {
		<-ctx.Done()
		return 0, len(items), ctx.Err()
	})
	opts1 := drainTestOptions(clk, stuck)
	opts1.DispatchTimeout = time.Minute
	node1 := startTestNode(t, "stop-stuck@localhost")
	if _, err := node1.SpawnRegister(ProcessName, Factory(store, nil, opts1), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	waitCond(t, 3*time.Second, func() bool {
		owner, _ := store.ShardStateSnapshot(0)
		return owner != ""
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
	if _, err := node2.Spawn(Factory(store, nil, drainTestOptions(clk, ok)), gen.ProcessOptions{}); err != nil {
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
