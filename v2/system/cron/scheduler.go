package cron

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

type msgInit struct{}
type msgTouchSession struct{}
type msgReconcile struct{}
type msgSyncTick struct{}
type msgMinuteTick struct{}
type msgDrain struct{}
type msgFlushSlots struct{}
type msgCleanupTick struct{}
type msgRetryOnce struct {
	roundID uint64
	taskID  uint64
}

// drainRequest is a local-only bridge message; done is closed when the drain completes.
type drainRequest struct {
	done chan struct{}
}

type inFlightBatch struct {
	owner string
	items []DispatchItem
}

// Drain asks the local scheduler to stop acquiring shards, finish producing the current minute's
// triggers, and hand every routed trigger to its target, then waits until that is done or ctx ends.
// The scheduler stays drained afterwards; call it right before stopping the node. Triggers still
// undelivered when the node stops are left for the next shard owner to fire again.
func Drain(ctx context.Context, node gen.Node) error {
	done := make(chan struct{})
	if err := node.Send(ProcessName, drainRequest{done: done}); err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return nil
		}
		return err
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type scanTask struct {
	id         uint64
	shards     []uint32
	loadIDs    map[uint32]uint64
	anchors    map[uint32]string
	cursor     *JobCursor
	needAnchor bool
	ctx        context.Context
	cancel     context.CancelFunc
}

type onceTask struct {
	id      uint64
	roundID uint64
	slot    int64
	shards  []uint32
	loadIDs map[uint32]uint64
	cursor  *JobCursor
	queued  bool // waiting in onceWaiting for an idle sync worker
	// reserved is the dispatch capacity held for this task's in-flight page request.
	reserved int
}

type syncAssignment struct {
	reqID      uint64
	kind       syncKind
	scanOnceID uint64
	shards     []uint32
}

// Process is the single state-owning cron scheduler actor (registered as extensions_cron).
type Process struct {
	act.Actor

	store       Store
	compactable CompactableStore
	locator     RouteLocator
	options     SchedulerOptions
	trigger     Trigger
	useCustom   bool
	clock       func() time.Time
	limiter     *pageRateLimiter

	// Session state
	owner           string
	sessionActive   bool
	sessionDeadline time.Time
	sessionCtx      context.Context
	sessionCancel   context.CancelFunc
	touchInFlight   bool
	acquireInFlight bool
	advanceInFlight bool
	releaseInFlight bool
	acquireQueue    [][]uint32
	pendingReleases map[uint32]int64 // shards awaiting confirmed ReleaseShards -> exact release slot

	// Topology & shard ownership
	ring       *consistentRing
	desired    map[uint32]struct{}
	shards     map[uint32]*shardRuntime
	nextLoadID uint64

	// Active minute scheduling & one-shot streaming
	activeSlot   int64
	onceRoundID  uint64
	onceCtx      context.Context
	onceCancel   context.CancelFunc
	onceTasks    map[uint64]*onceTask
	onceWaiting  []uint64 // once task IDs waiting for an idle sync worker, served before other sync work
	onceReserved int      // dispatch capacity reserved by in-flight once page requests
	nextOnceID   uint64
	drainQueued  bool
	drainBlocked bool // recurring drain paused until dispatch capacity frees

	// Loading / scanning / syncing state
	activeScans          map[uint64]*scanTask
	nextScanID           uint64
	nextSyncReqID        uint64
	catchUpInFlight      map[uint32]struct{}
	pollInFlight         bool
	pollPending          bool // a sync tick requested a new active poll pass
	pollQueue            []uint32
	pollFollowUp         map[uint32]struct{}
	pollPreferFollowUp   bool
	compactOncePending   bool
	compactOnceBusy      bool
	compactChangeQueue   []uint32
	compactChangeBusy    map[uint32]struct{}
	compactPreferChanges bool

	// Monitored local worker actors
	leaseWorkerPID  gen.PID
	scanWorkers     map[gen.PID]uint64 // pid -> taskID (0 if idle)
	syncWorkers     map[gen.PID]*syncAssignment
	dispatchWorkers map[gen.PID]struct{}
	idleDispatch    []gen.PID
	busyDispatch    map[gen.PID]inFlightBatch
	dispatchQueue   *boundedDispatchQueue
	inFlightItems   int
	// undelivered counts routed items queued or in flight per shard and minute slot. Persisted
	// watermarks stay below these slots so a stopping node never records undelivered work as done.
	undelivered map[uint32]map[int64]int

	// Graceful drain
	draining     bool // no new shards are acquired or loaded
	drainStopped bool // no new triggers are produced
	drainWaiters []chan struct{}

	// Timers
	cancelTouch     gen.CancelFunc
	cancelReconcile gen.CancelFunc
	cancelSync      gen.CancelFunc
	cancelTick      gen.CancelFunc
	cancelSlotFlush gen.CancelFunc
	cancelCleanup   gen.CancelFunc

	// Rate-limited warning trackers & metrics
	localErrLogCount atomic.Uint64
	dropLogCount     atomic.Uint64
	stats            Stats
}

// Factory constructs a cron scheduler actor factory wired with store and optional RouteLocator.
func Factory(store Store, locator RouteLocator, options SchedulerOptions) gen.ProcessFactory {
	opts := options.WithDefaults()
	return func() gen.ProcessBehavior {
		clk := opts.Clock
		if clk == nil {
			clk = time.Now
		}
		var trig Trigger = DefaultTrigger{Batch: opts.EnableBatchTrigger}
		useCustom := false
		if opts.Trigger != nil {
			trig = opts.Trigger
			useCustom = true
		}
		var compactable CompactableStore
		if cs, ok := store.(CompactableStore); ok {
			compactable = cs
		}
		return &Process{
			store:             store,
			compactable:       compactable,
			locator:           locator,
			options:           opts,
			trigger:           trig,
			useCustom:         useCustom,
			clock:             clk,
			limiter:           newPageRateLimiter(opts.ScanMaxPagesPerSec, clk),
			ring:              newConsistentRing(opts.OwnerRingSalt),
			desired:           make(map[uint32]struct{}),
			shards:            make(map[uint32]*shardRuntime),
			pendingReleases:   make(map[uint32]int64),
			onceTasks:         make(map[uint64]*onceTask),
			activeScans:       make(map[uint64]*scanTask),
			catchUpInFlight:   make(map[uint32]struct{}),
			pollFollowUp:      make(map[uint32]struct{}),
			compactChangeBusy: make(map[uint32]struct{}),
			scanWorkers:       make(map[gen.PID]uint64),
			syncWorkers:       make(map[gen.PID]*syncAssignment),
			dispatchWorkers:   make(map[gen.PID]struct{}),
			busyDispatch:      make(map[gen.PID]inFlightBatch),
			undelivered:       make(map[uint32]map[int64]int),
		}
	}
}

func (p *Process) now() time.Time {
	return p.clock()
}

func (p *Process) Init(args ...any) error {
	if network := p.Node().Network(); network.Mode() != gen.NetworkModeDisabled {
		if err := network.RegisterTypes([]any{
			InspectRequest{},
			StatsRequest{},
			Stats{},
			MessageTrigger{},
			MessageTriggerBatch{},
		}); err != nil {
			return err
		}
	}
	if p.store == nil {
		return nil
	}
	_, err := p.SendAfter(p.PID(), msgInit{}, p.options.InitDelay)
	return err
}

func (p *Process) HandleCall(from gen.PID, ref gen.Ref, request any) (any, error) {
	switch req := request.(type) {
	case string:
		if req == "inspect" {
			return p.inspect(), nil
		}
	case InspectRequest:
		return p.inspect(), nil
	case StatsRequest:
		return p.snapshotStats(), nil
	}
	return nil, gen.ErrUnsupported
}

func (p *Process) HandleInspect(from gen.PID, item ...string) map[string]string {
	return p.inspect()
}

func (p *Process) HandleMessage(from gen.PID, message any) error {
	switch msg := message.(type) {
	case msgInit:
		if !p.draining {
			p.bootstrap()
		}
	case drainRequest:
		p.drainWaiters = append(p.drainWaiters, msg.done)
		p.draining = true
		p.checkDrained()
	case msgTouchSession:
		p.cancelTouch = nil
		p.startTouchSession()
	case msgLeaseTouchResp:
		p.handleTouchResp(msg)
	case msgLeaseAcquireResp:
		p.handleAcquireResp(msg)
	case msgLeaseAdvanceResp:
		p.handleAdvanceResp(msg)
	case msgLeaseReleaseResp:
		p.handleReleaseResp(msg)
	case msgReconcile:
		p.cancelReconcile = nil
		p.reconcileShards()
	case msgScanPageResp:
		p.handleScanPageResp(msg)
	case msgSyncPollResp:
		p.handleSyncPollResp(msg)
	case msgScanOnceResp:
		p.handleScanOnceResp(msg)
	case msgCompactResp:
		p.handleCompactResp(msg)
	case msgSyncTick:
		p.cancelSync = nil
		p.scheduleSyncTick()
		p.pollPending = true
		p.pumpActivePoll()
	case msgMinuteTick:
		p.cancelTick = nil
		p.scheduleNextMinuteTick()
		p.onMinuteTick(p.now())
	case msgDrain:
		p.drainQueued = false
		p.drainDue()
	case msgFlushSlots:
		p.cancelSlotFlush = nil
		p.scheduleSlotFlush()
		p.flushDirtySlots()
	case msgCleanupTick:
		p.cancelCleanup = nil
		p.scheduleCleanupTick()
		p.startCompactionRound()
	case msgRetryOnce:
		p.retryOnceTask(msg)
	case msgDispatchWorkerReady:
		if _, known := p.dispatchWorkers[msg.worker]; known {
			p.idleDispatch = append(p.idleDispatch, msg.worker)
			p.pumpDispatch()
		}
	case msgDispatchBatchResp:
		p.handleDispatchResp(msg)
	case gen.MessageDownPID:
		p.handleWorkerDown(msg)
	}
	return nil
}

func (p *Process) Terminate(reason error) {
	for _, done := range p.drainWaiters {
		close(done)
	}
	p.drainWaiters = nil
	p.cancelAllTimers()
	if p.onceCancel != nil {
		p.onceCancel()
	}
	for _, task := range p.activeScans {
		if task.cancel != nil {
			task.cancel()
		}
	}
	if p.sessionCancel != nil {
		p.sessionCancel()
	}

	if p.store == nil || p.owner == "" || !p.sessionActive {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), p.options.ShutdownTimeout)
	defer cancel()

	// Flush all unacknowledged last_slot watermarks (including in-flight AdvanceSlots and pending releases)
	// grouped by slot before closing session.
	shardFlushSlot := make(map[uint32]int64)
	for id, sh := range p.shards {
		if slot := p.persistableSlot(id, sh); slot >= 0 && slot > sh.flushedSlot {
			shardFlushSlot[id] = slot
		}
	}
	for id, slot := range p.pendingReleases {
		if slot >= 0 {
			if prev, exists := shardFlushSlot[id]; !exists || slot > prev {
				shardFlushSlot[id] = slot
			}
		}
	}
	grouped := make(map[int64][]uint32)
	for id, slot := range shardFlushSlot {
		grouped[slot] = append(grouped[slot], id)
	}
	for slot, ids := range grouped {
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for start := 0; start < len(ids); start += p.options.ShardOpBatchSize {
			batch := ids[start:min(start+p.options.ShardOpBatchSize, len(ids))]
			_ = p.store.AdvanceSlots(ctx, p.owner, batch, slot)
		}
	}
	_ = p.store.CloseSession(ctx, p.owner)
	p.sessionActive = false
}

func (p *Process) bootstrap() {
	if p.store == nil {
		return
	}
	if p.dispatchQueue == nil {
		p.dispatchQueue = newBoundedDispatchQueue(p.options.MaxPendingDispatches)
	}
	p.activeSlot = SlotOf(p.now())
	p.newSessionIdentity()
	p.resetOnceRound()
	p.ensureWorkers()
	p.startTouchSession()
	p.scheduleNextMinuteTick()
	p.scheduleSyncTick()
	p.scheduleSlotFlush()
	p.scheduleCleanupTick()
}

func (p *Process) ensureWorkers() {
	if p.leaseWorkerPID == (gen.PID{}) {
		p.spawnLeaseWorker()
	}
	for len(p.scanWorkers) < p.options.ScanWorkers {
		if !p.spawnScanWorker() {
			break
		}
	}
	for len(p.syncWorkers) < p.options.SyncWorkers {
		if !p.spawnSyncWorker() {
			break
		}
	}
	for len(p.dispatchWorkers) < p.options.DispatchWorkers {
		if !p.spawnDispatchWorker() {
			break
		}
	}
}

func (p *Process) spawnLeaseWorker() bool {
	parent, store, clk := p.PID(), p.store, p.clock
	pid, err := p.Spawn(func() gen.ProcessBehavior {
		return &leaseWorker{parent: parent, store: store, clock: clk}
	}, gen.ProcessOptions{LinkParent: true})
	if err != nil {
		p.safeLogError("spawn cron lease worker failed: %v", err)
		return false
	}
	if err := p.MonitorPID(pid); err != nil {
		p.Node().Kill(pid)
		return false
	}
	p.leaseWorkerPID = pid
	return true
}

func (p *Process) spawnScanWorker() bool {
	parent, store, lim := p.PID(), p.store, p.limiter
	pid, err := p.Spawn(func() gen.ProcessBehavior {
		return &scanWorker{parent: parent, store: store, limiter: lim}
	}, gen.ProcessOptions{LinkParent: true})
	if err != nil {
		p.safeLogError("spawn cron scan worker failed: %v", err)
		return false
	}
	if err := p.MonitorPID(pid); err != nil {
		p.Node().Kill(pid)
		return false
	}
	p.scanWorkers[pid] = 0
	return true
}

func (p *Process) spawnSyncWorker() bool {
	parent, store, comp := p.PID(), p.store, p.compactable
	pid, err := p.Spawn(func() gen.ProcessBehavior {
		return &syncWorker{parent: parent, store: store, compactable: comp}
	}, gen.ProcessOptions{LinkParent: true})
	if err != nil {
		p.safeLogError("spawn cron sync worker failed: %v", err)
		return false
	}
	if err := p.MonitorPID(pid); err != nil {
		p.Node().Kill(pid)
		return false
	}
	p.syncWorkers[pid] = nil
	return true
}

func (p *Process) spawnDispatchWorker() bool {
	parent, trig, loc, clk := p.PID(), p.trigger, p.locator, p.clock
	pid, err := p.Spawn(func() gen.ProcessBehavior {
		return &dispatchWorker{parent: parent, trigger: trig, locator: loc, clock: clk}
	}, gen.ProcessOptions{LinkParent: true})
	if err != nil {
		p.safeLogError("spawn cron dispatch worker failed: %v", err)
		return false
	}
	if err := p.MonitorPID(pid); err != nil {
		p.Node().Kill(pid)
		return false
	}
	p.dispatchWorkers[pid] = struct{}{}
	return true
}

// --- Session & Lease Management ---

func (p *Process) newSessionIdentity() {
	if p.sessionCancel != nil {
		p.sessionCancel()
	}
	p.sessionCtx, p.sessionCancel = context.WithCancel(context.Background())
	p.owner = generateOwnerID(p.Node().Name())
	p.sessionActive = false
	p.sessionDeadline = time.Time{}
	p.touchInFlight = false
	p.acquireInFlight = false
	p.advanceInFlight = false
	p.releaseInFlight = false
	p.acquireQueue = nil
	clear(p.pendingReleases)
}

func (p *Process) isSessionValidLocally(now time.Time) bool {
	return p.sessionActive && now.Before(p.sessionDeadline)
}

func (p *Process) handleSessionLost(reason string) {
	if p.sessionActive {
		p.stats.SessionLosses++
		p.safeLogWarning("cron session lost (%s), dropping %d shards and reopening", reason, len(p.shards))
	}
	p.dropAllShards()
	p.closeOldSession()
	p.newSessionIdentity()
	p.resetOnceRound()
	p.scheduleTouch(p.options.ReconcileInterval)
}

// closeOldSession asks storage to drop the abandoned session after local shards are gone. A session
// that expired only locally may still be live in storage and would otherwise keep this node's shards
// unclaimable until its TTL ends. Best effort: on failure the shards free up when the session expires.
func (p *Process) closeOldSession() {
	if p.owner == "" || p.leaseWorkerPID == (gen.PID{}) {
		return
	}
	_ = p.Send(p.leaseWorkerPID, msgLeaseCloseReq{owner: p.owner, timeout: p.options.OperationTimeout})
}

func (p *Process) dropAllShards() {
	p.cancelOnceRound()
	p.drainBlocked = false
	if p.dispatchQueue != nil {
		p.dispatchQueue.Clear()
	}
	for _, task := range p.activeScans {
		if task.cancel != nil {
			task.cancel()
		}
	}
	clear(p.activeScans)
	for pid := range p.scanWorkers {
		p.scanWorkers[pid] = 0
	}
	for pid := range p.syncWorkers {
		p.syncWorkers[pid] = nil
	}
	clear(p.shards)
	clear(p.desired)
	clear(p.pendingReleases)
	p.releaseInFlight = false
	clear(p.catchUpInFlight)
	clear(p.pollFollowUp)
	clear(p.compactChangeBusy)
	clear(p.undelivered)
	p.pollInFlight = false
	p.pollPending = false
	p.pollQueue = nil
	p.compactOncePending = false
	p.compactOnceBusy = false
	p.compactChangeQueue = nil
}

func (p *Process) startTouchSession() {
	if p.touchInFlight {
		return
	}
	if p.sessionActive && !p.isSessionValidLocally(p.now()) {
		p.handleSessionLost("local deadline reached")
		return
	}
	if p.leaseWorkerPID == (gen.PID{}) && !p.spawnLeaseWorker() {
		p.scheduleTouch(p.options.ReconcileInterval)
		return
	}
	p.touchInFlight = true
	create := !p.sessionActive
	if err := p.Send(p.leaseWorkerPID, msgLeaseTouchReq{
		parentCtx: p.sessionCtx,
		owner:     p.owner,
		ttl:       p.options.SessionTTL,
		create:    create,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.touchInFlight = false
		p.scheduleTouch(p.options.ReconcileInterval)
	}
}

func (p *Process) handleTouchResp(msg msgLeaseTouchResp) {
	if msg.owner != p.owner {
		return
	}
	p.touchInFlight = false

	if msg.err != nil {
		p.stats.SessionRenewFailures++
		if errors.Is(msg.err, ErrSessionLost) {
			p.handleSessionLost("storage returned ErrSessionLost")
			return
		}
		if p.sessionActive && !p.isSessionValidLocally(p.now()) {
			p.handleSessionLost("session deadline elapsed during renew errors")
			return
		}
		p.scheduleTouch(minDuration(p.options.ReconcileInterval, p.options.SessionRenewInterval))
		return
	}

	validFor := msg.result.ValidFor
	if validFor <= p.options.LeaseSafetyMargin {
		p.handleSessionLost("touch response confirmed insufficient remaining validity")
		return
	}
	newDeadline := msg.reqStart.Add(validFor - p.options.LeaseSafetyMargin)
	now := p.now()
	if !msg.create && (!p.sessionActive || !now.Before(p.sessionDeadline)) {
		// Late response after local deadline already expired cannot revive the session.
		p.handleSessionLost("late renew response after local deadline")
		return
	}
	if !now.Before(newDeadline) {
		p.handleSessionLost("touch response already expired locally")
		return
	}

	p.sessionActive = true
	p.sessionDeadline = newDeadline

	remaining := newDeadline.Sub(now)
	delay := jitterDuration(p.options.SessionRenewInterval, 10)
	safeCap := remaining - p.options.OperationTimeout
	if safeCap <= 0 {
		safeCap = remaining / 2
	}
	if delay > safeCap {
		delay = safeCap
	}
	if delay < 0 {
		delay = 0
	}
	p.scheduleTouch(delay)

	p.ring.update(msg.result.ActiveOwners)
	p.reconcileShards()
}

func (p *Process) reconcileShards() {
	if p.draining {
		return
	}
	if !p.isSessionValidLocally(p.now()) {
		if p.sessionActive {
			p.handleSessionLost("local deadline expired before reconcile")
		}
		return
	}

	desired := p.ring.desiredShards(p.Node().Name(), p.options.ShardCount)
	p.desired = desired

	// Queue shards no longer desired for release with their exact watermark until storage confirms.
	for id, sh := range p.shards {
		if _, ok := desired[id]; ok {
			continue
		}
		slot := int64(-1)
		if sh.state == shardActive && sh.lastSlot >= 0 {
			slot = p.persistableSlot(id, sh)
		}
		delete(p.shards, id)
		delete(p.catchUpInFlight, id)
		delete(p.pollFollowUp, id)
		delete(p.compactChangeBusy, id)
		p.recordPendingRelease(id, slot)
	}
	p.pumpReleases()

	// Collect desired shards not yet owned and not currently awaiting release confirmation.
	missing := make([]uint32, 0)
	for id := range desired {
		if _, ok := p.shards[id]; ok {
			continue
		}
		if _, releasing := p.pendingReleases[id]; releasing {
			continue
		}
		missing = append(missing, id)
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })
	if len(missing) > 0 {
		p.enqueueAcquireBatches(missing)
	}

	p.pumpScans()
	p.pumpCatchUp()
	p.maybeScheduleReconcile()
}

func (p *Process) recordPendingRelease(shard uint32, slot int64) {
	if prev, exists := p.pendingReleases[shard]; exists && prev > slot {
		return
	}
	p.pendingReleases[shard] = slot
}

func (p *Process) pumpReleases() {
	if p.releaseInFlight || len(p.pendingReleases) == 0 || !p.isSessionValidLocally(p.now()) {
		return
	}
	if p.leaseWorkerPID == (gen.PID{}) && !p.spawnLeaseWorker() {
		p.maybeScheduleReconcile()
		return
	}

	grouped := make(map[int64][]uint32)
	var targetSlot int64
	first := true
	for id, slot := range p.pendingReleases {
		grouped[slot] = append(grouped[slot], id)
		if first || slot < targetSlot {
			targetSlot = slot
			first = false
		}
	}
	ids := grouped[targetSlot]
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if len(ids) > p.options.ShardOpBatchSize {
		ids = ids[:p.options.ShardOpBatchSize]
	}
	batch := append([]uint32(nil), ids...)
	p.releaseInFlight = true
	if err := p.Send(p.leaseWorkerPID, msgLeaseReleaseReq{
		parentCtx: p.sessionCtx,
		owner:     p.owner,
		shards:    batch,
		slot:      targetSlot,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.releaseInFlight = false
		p.maybeScheduleReconcile()
	}
}

func (p *Process) enqueueAcquireBatches(missing []uint32) {
	// Replace any pending queue with the freshest missing set.
	p.acquireQueue = p.acquireQueue[:0]
	for start := 0; start < len(missing); start += p.options.ShardOpBatchSize {
		batch := append([]uint32(nil), missing[start:min(start+p.options.ShardOpBatchSize, len(missing))]...)
		p.acquireQueue = append(p.acquireQueue, batch)
	}
	p.pumpAcquire()
}

func (p *Process) pumpAcquire() {
	if p.draining || p.acquireInFlight || len(p.acquireQueue) == 0 || !p.isSessionValidLocally(p.now()) {
		return
	}
	if p.leaseWorkerPID == (gen.PID{}) && !p.spawnLeaseWorker() {
		p.maybeScheduleReconcile()
		return
	}
	batch := p.acquireQueue[0]
	p.acquireQueue = p.acquireQueue[1:]
	p.acquireInFlight = true
	if err := p.Send(p.leaseWorkerPID, msgLeaseAcquireReq{
		parentCtx: p.sessionCtx,
		owner:     p.owner,
		shards:    batch,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.acquireInFlight = false
		p.maybeScheduleReconcile()
	}
}

func (p *Process) handleAcquireResp(msg msgLeaseAcquireResp) {
	if msg.owner != p.owner {
		return
	}
	p.acquireInFlight = false

	if msg.err != nil {
		if errors.Is(msg.err, ErrSessionLost) {
			p.handleSessionLost("acquire shards returned ErrSessionLost")
			return
		}
		p.safeLogError("cron acquire shards failed: %v", msg.err)
		p.maybeScheduleReconcile()
		return
	}
	if !p.isSessionValidLocally(p.now()) {
		p.handleSessionLost("session expired before acquire response applied")
		return
	}

	unwanted := false
	for _, acq := range msg.acquired {
		if _, ok := p.desired[acq.Shard]; !ok {
			p.recordPendingRelease(acq.Shard, -1)
			unwanted = true
			continue
		}
		if _, releasing := p.pendingReleases[acq.Shard]; releasing {
			continue
		}
		if _, exists := p.shards[acq.Shard]; !exists {
			p.shards[acq.Shard] = newShardRuntime(acq.Shard, acq.LastSlot)
		}
	}
	if unwanted {
		p.pumpReleases()
	}

	p.pumpAcquire()
	p.pumpScans()
	p.maybeScheduleReconcile()
}

func (p *Process) handleAdvanceResp(msg msgLeaseAdvanceResp) {
	if msg.owner != p.owner {
		return
	}
	p.advanceInFlight = false
	if msg.err != nil {
		if errors.Is(msg.err, ErrSessionLost) {
			p.handleSessionLost("advance slots returned ErrSessionLost")
			return
		}
		p.safeLogError("cron advance slots failed: %v", msg.err)
		return
	}
	for _, id := range msg.shards {
		if sh, ok := p.shards[id]; ok && sh.flushedSlot < msg.slot {
			sh.flushedSlot = msg.slot
		}
	}
	p.flushDirtySlots()
}

func (p *Process) handleReleaseResp(msg msgLeaseReleaseResp) {
	if msg.owner != p.owner {
		return
	}
	p.releaseInFlight = false
	if msg.err != nil {
		if errors.Is(msg.err, ErrSessionLost) {
			p.handleSessionLost("release shards returned ErrSessionLost")
			return
		}
		p.safeLogError("cron release shards failed: %v", msg.err)
		p.maybeScheduleReconcile()
		return
	}
	for _, id := range msg.shards {
		if slot, ok := p.pendingReleases[id]; ok && slot == msg.slot {
			delete(p.pendingReleases, id)
		}
	}
	p.pumpReleases()
	p.maybeScheduleReconcile()
}

func (p *Process) maybeScheduleReconcile() {
	if !p.sessionActive {
		return
	}
	needRetry := len(p.acquireQueue) > 0 || len(p.pendingReleases) > 0
	if !needRetry {
		for id := range p.desired {
			sh, ok := p.shards[id]
			if !ok || sh.state == shardPendingLoad {
				needRetry = true
				break
			}
		}
	}
	if needRetry && p.cancelReconcile == nil {
		delay := jitterDuration(p.options.ReconcileInterval, 10)
		cancel, err := p.SendAfter(p.PID(), msgReconcile{}, delay)
		if err == nil {
			p.cancelReconcile = cancel
		}
	}
}

// --- Scanning & Catch-Up State Machine ---

func (p *Process) idleScanWorker() (gen.PID, bool) {
	for pid, taskID := range p.scanWorkers {
		if taskID == 0 {
			return pid, true
		}
	}
	return gen.PID{}, false
}

func (p *Process) pumpScans() {
	if p.draining || !p.isSessionValidLocally(p.now()) {
		return
	}
	for {
		worker, ok := p.idleScanWorker()
		if !ok {
			return
		}
		pending := make([]uint32, 0, p.options.ScanShardBatchSize)
		for id, sh := range p.shards {
			if sh.state == shardPendingLoad {
				pending = append(pending, id)
			}
		}
		if len(pending) == 0 {
			return
		}
		sort.Slice(pending, func(i, j int) bool { return pending[i] < pending[j] })
		if len(pending) > p.options.ScanShardBatchSize {
			pending = pending[:p.options.ScanShardBatchSize]
		}

		p.nextScanID++
		taskID := p.nextScanID
		ctx, cancel := context.WithCancel(p.sessionCtx)
		loadIDs := make(map[uint32]uint64, len(pending))
		for _, id := range pending {
			p.nextLoadID++
			loadIDs[id] = p.nextLoadID
			p.shards[id].beginScan(p.nextLoadID)
		}
		task := &scanTask{
			id:         taskID,
			shards:     pending,
			loadIDs:    loadIDs,
			needAnchor: true,
			ctx:        ctx,
			cancel:     cancel,
		}
		p.activeScans[taskID] = task
		p.scanWorkers[worker] = taskID

		if err := p.Send(worker, msgScanPageReq{
			taskID:     taskID,
			owner:      p.owner,
			taskCtx:    ctx,
			shards:     append([]uint32(nil), pending...),
			cursor:     nil,
			limit:      p.options.ScanPageSize,
			needAnchor: true,
			timeout:    p.options.OperationTimeout,
		}); err != nil {
			p.failScanTask(taskID, worker)
			return
		}
	}
}

func (p *Process) handleScanPageResp(msg msgScanPageResp) {
	if assignedTaskID, exists := p.scanWorkers[msg.worker]; exists && assignedTaskID == msg.taskID {
		p.scanWorkers[msg.worker] = 0
	}
	if msg.owner != p.owner {
		return
	}
	task, ok := p.activeScans[msg.taskID]
	if !ok {
		p.pumpScans()
		return
	}
	if msg.err != nil {
		p.safeLogError("cron scan recurring page failed: %v", msg.err)
		p.failScanTask(msg.taskID, msg.worker)
		return
	}
	p.recordInvalidRecurring(msg.invalidCount, msg.invalidErr)

	if msg.anchors != nil {
		task.anchors = msg.anchors
		for _, id := range task.shards {
			if sh, ok := p.shards[id]; ok && sh.state == shardScanning && sh.loadID == task.loadIDs[id] {
				sh.anchorCursor = msg.anchors[id]
			}
		}
	}

	for _, cj := range msg.jobs {
		sh, ok := p.shards[cj.job.Shard]
		if !ok || sh.state != shardScanning || sh.loadID != task.loadIDs[cj.job.Shard] {
			continue
		}
		sh.addStaging(cj)
	}

	// Move shards crossed by NextCursor (or all shards when NextCursor == nil) into CatchingUp.
	remaining := make([]uint32, 0, len(task.shards))
	for _, id := range task.shards {
		sh, ok := p.shards[id]
		if !ok || sh.state != shardScanning || sh.loadID != task.loadIDs[id] {
			continue
		}
		if msg.nextCursor == nil || msg.nextCursor.Shard > id {
			sh.syncCursor = sh.anchorCursor
			sh.state = shardCatchingUp
			continue
		}
		remaining = append(remaining, id)
	}

	if msg.nextCursor == nil || len(remaining) == 0 {
		task.cancel()
		delete(p.activeScans, task.id)
		p.pumpCatchUp()
		p.pumpScans()
		return
	}

	// Continue Pull-Paged scanning on the now-idle worker.
	task.shards = remaining
	task.cursor = msg.nextCursor
	task.needAnchor = false

	worker := msg.worker
	if assignedTaskID, ok := p.scanWorkers[worker]; !ok || assignedTaskID != 0 {
		worker, ok = p.idleScanWorker()
		if !ok {
			p.failScanTask(task.id, gen.PID{})
			return
		}
	}
	p.scanWorkers[worker] = task.id
	if err := p.Send(worker, msgScanPageReq{
		taskID:     task.id,
		owner:      p.owner,
		taskCtx:    task.ctx,
		shards:     append([]uint32(nil), remaining...),
		cursor:     task.cursor,
		limit:      p.options.ScanPageSize,
		needAnchor: false,
		timeout:    p.options.OperationTimeout,
	}); err != nil {
		p.failScanTask(task.id, worker)
		return
	}
	p.pumpCatchUp()
}

func (p *Process) failScanTask(taskID uint64, worker gen.PID) {
	if worker != (gen.PID{}) {
		if assignedTaskID, ok := p.scanWorkers[worker]; ok && assignedTaskID == taskID {
			p.scanWorkers[worker] = 0
		}
	}
	task, ok := p.activeScans[taskID]
	if !ok {
		return
	}
	task.cancel()
	delete(p.activeScans, taskID)
	for _, id := range task.shards {
		if sh, ok := p.shards[id]; ok && sh.state == shardScanning && sh.loadID == task.loadIDs[id] {
			sh.resetPendingLoad()
		}
	}
	p.maybeScheduleReconcile()
}

func (p *Process) idleSyncWorker() (gen.PID, bool) {
	for pid, assigned := range p.syncWorkers {
		if assigned == nil {
			return pid, true
		}
	}
	return gen.PID{}, false
}

func (p *Process) pumpCatchUp() {
	if p.draining || !p.isSessionValidLocally(p.now()) {
		return
	}
	for {
		worker, ok := p.idleSyncWorker()
		if !ok {
			return
		}
		var cursors []ShardSyncCursor
		loadIDs := make(map[uint32]uint64)
		for id, sh := range p.shards {
			if sh.state != shardCatchingUp {
				continue
			}
			if _, busy := p.catchUpInFlight[id]; busy {
				continue
			}
			cursors = append(cursors, ShardSyncCursor{Shard: id, Cursor: sh.syncCursor})
			loadIDs[id] = sh.loadID
			if len(cursors) >= p.options.ShardOpBatchSize {
				break
			}
		}
		if len(cursors) == 0 {
			return
		}
		sort.Slice(cursors, func(i, j int) bool { return cursors[i].Shard < cursors[j].Shard })
		shardIDs := make([]uint32, len(cursors))
		for i, c := range cursors {
			shardIDs[i] = c.Shard
			p.catchUpInFlight[c.Shard] = struct{}{}
		}
		p.nextSyncReqID++
		reqID := p.nextSyncReqID
		p.syncWorkers[worker] = &syncAssignment{reqID: reqID, kind: syncKindCatchUp, shards: shardIDs}
		if err := p.Send(worker, msgSyncPollReq{
			reqID:     reqID,
			kind:      syncKindCatchUp,
			owner:     p.owner,
			parentCtx: p.sessionCtx,
			shards:    cursors,
			loadIDs:   loadIDs,
			limit:     p.options.ScanPageSize,
			timeout:   p.options.OperationTimeout,
		}); err != nil {
			p.syncWorkers[worker] = nil
			for _, id := range shardIDs {
				delete(p.catchUpInFlight, id)
				if sh, ok := p.shards[id]; ok && sh.state == shardCatchingUp && sh.loadID == loadIDs[id] {
					sh.resetPendingLoad()
				}
			}
			p.maybeScheduleReconcile()
			return
		}
	}
}

func (p *Process) pumpActivePoll() {
	if p.pollInFlight || !p.isSessionValidLocally(p.now()) {
		return
	}
	worker, ok := p.idleSyncWorker()
	if !ok {
		return
	}

	batchLimit := p.options.ShardOpBatchSize
	if batchLimit <= 0 {
		batchLimit = 200
	}

	if len(p.pollQueue) == 0 && p.pollPending {
		p.pollPending = false
		for id, sh := range p.shards {
			if sh.state == shardActive {
				p.pollQueue = append(p.pollQueue, id)
			}
		}
		sort.Slice(p.pollQueue, func(i, j int) bool { return p.pollQueue[i] < p.pollQueue[j] })
	}

	cursors := make([]ShardSyncCursor, 0, batchLimit)
	loadIDs := make(map[uint32]uint64, batchLimit)
	seen := make(map[uint32]struct{}, batchLimit)

	addShard := func(id uint32) bool {
		if _, dup := seen[id]; dup {
			return false
		}
		sh, ok := p.shards[id]
		if !ok || sh.state != shardActive {
			return false
		}
		seen[id] = struct{}{}
		cursors = append(cursors, ShardSyncCursor{Shard: id, Cursor: sh.syncCursor})
		loadIDs[id] = sh.loadID
		return true
	}

	takeFollowUp := func(capCount int) {
		if capCount <= 0 || len(p.pollFollowUp) == 0 {
			return
		}
		ids := make([]uint32, 0, len(p.pollFollowUp))
		for id := range p.pollFollowUp {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		taken := 0
		for _, id := range ids {
			if taken >= capCount {
				break
			}
			delete(p.pollFollowUp, id)
			if addShard(id) {
				taken++
			}
		}
	}

	takeQueue := func(capCount int) {
		taken := 0
		for len(p.pollQueue) > 0 && taken < capCount {
			id := p.pollQueue[0]
			p.pollQueue = p.pollQueue[1:]
			if addShard(id) {
				taken++
			}
		}
	}

	// Interleave follow-up pages with normal pollQueue so a hot shard cannot starve other shards.
	hasFollowUp := len(p.pollFollowUp) > 0
	hasQueue := len(p.pollQueue) > 0
	switch {
	case hasFollowUp && hasQueue:
		if batchLimit == 1 {
			p.pollPreferFollowUp = !p.pollPreferFollowUp
			if p.pollPreferFollowUp {
				takeFollowUp(1)
				if len(cursors) == 0 {
					takeQueue(1)
				}
			} else {
				takeQueue(1)
				if len(cursors) == 0 {
					takeFollowUp(1)
				}
			}
		} else {
			followCap := batchLimit / 2
			takeFollowUp(followCap)
			takeQueue(batchLimit - len(cursors))
			if len(cursors) < batchLimit {
				takeFollowUp(batchLimit - len(cursors))
			}
		}
	case hasFollowUp:
		takeFollowUp(batchLimit)
	default:
		takeQueue(batchLimit)
	}

	if len(cursors) == 0 {
		return
	}
	shardIDs := make([]uint32, len(cursors))
	for i, c := range cursors {
		shardIDs[i] = c.Shard
	}
	p.pollInFlight = true
	p.nextSyncReqID++
	reqID := p.nextSyncReqID
	p.syncWorkers[worker] = &syncAssignment{reqID: reqID, kind: syncKindPoll, shards: shardIDs}
	if err := p.Send(worker, msgSyncPollReq{
		reqID:     reqID,
		kind:      syncKindPoll,
		owner:     p.owner,
		parentCtx: p.sessionCtx,
		shards:    cursors,
		loadIDs:   loadIDs,
		limit:     p.options.ScanPageSize,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.pollInFlight = false
		p.syncWorkers[worker] = nil
	}
}

func (p *Process) handleSyncPollResp(msg msgSyncPollResp) {
	if assigned, ok := p.syncWorkers[msg.worker]; ok && assigned != nil && assigned.reqID == msg.reqID {
		p.syncWorkers[msg.worker] = nil
	}
	defer p.pumpSyncWorkers()
	if msg.owner != p.owner {
		return
	}
	if msg.kind == syncKindCatchUp {
		for _, id := range msg.requested {
			delete(p.catchUpInFlight, id)
		}
	} else if msg.kind == syncKindPoll {
		p.pollInFlight = false
	}

	if msg.err != nil {
		p.safeLogError("cron poll recurring changes failed: %v", msg.err)
		if msg.kind == syncKindCatchUp {
			for _, id := range msg.requested {
				if sh, ok := p.shards[id]; ok && sh.state == shardCatchingUp && sh.loadID == msg.loadIDs[id] {
					sh.resetPendingLoad()
				}
			}
			p.maybeScheduleReconcile()
		}
		return
	}
	p.recordInvalidRecurring(msg.invalidCount, msg.invalidErr)

	byShard := make(map[uint32]ShardChanges, len(msg.result.Shards))
	for _, sc := range msg.result.Shards {
		byShard[sc.Shard] = sc
	}

	now := p.now()
	currentSlot := SlotOf(now)
	if currentSlot > p.activeSlot {
		p.onMinuteTick(now)
	}

	if msg.kind == syncKindCatchUp {
		if p.draining {
			return // a draining scheduler does not activate more shards
		}
		var newlyActivatedForOnce []uint32
		needDrain := false
		for _, id := range msg.requested {
			sh, ok := p.shards[id]
			if !ok || sh.state != shardCatchingUp || sh.loadID != msg.loadIDs[id] {
				continue
			}
			sc, hasResp := byShard[id]
			if hasResp && sc.ResyncRequired {
				p.stats.ResyncCount++
				sh.resetPendingLoad()
				continue
			}
			if hasResp {
				for _, ch := range msg.compiled[id] {
					switch ch.typ {
					case JobChangeDelete:
						sh.deleteStaging(ch.jobID)
					case JobChangeUpsert:
						sh.addStaging(ch.job)
					}
				}
				sh.syncCursor = sc.NextCursor
				if sc.HasMore {
					continue
				}
			}
			sh.activate(p.activeSlot)
			if sh.lastSlot < p.activeSlot {
				if sh.hasDueAt(p.activeSlot) {
					needDrain = true
				}
				if sh.onceRequestedSlot < p.activeSlot {
					sh.onceRequestedSlot = p.activeSlot
					newlyActivatedForOnce = append(newlyActivatedForOnce, id)
				}
			}
		}
		if needDrain {
			p.scheduleDrain()
		}
		if len(newlyActivatedForOnce) > 0 {
			sort.Slice(newlyActivatedForOnce, func(i, j int) bool { return newlyActivatedForOnce[i] < newlyActivatedForOnce[j] })
			p.startOnceScanForShards(p.activeSlot, newlyActivatedForOnce)
		}
		p.pumpScans()
		return
	}

	// Active periodic poll
	for _, sc := range msg.result.Shards {
		sh, ok := p.shards[sc.Shard]
		if !ok || sh.state != shardActive || sh.loadID != msg.loadIDs[sc.Shard] {
			continue
		}
		if sc.ResyncRequired {
			p.stats.ResyncCount++
			sh.resetPendingLoad()
			continue
		}
		for _, ch := range msg.compiled[sc.Shard] {
			switch ch.typ {
			case JobChangeDelete:
				sh.deleteActive(ch.jobID)
			case JobChangeUpsert:
				sh.upsertActive(ch.job, now)
			}
		}
		sh.syncCursor = sc.NextCursor
		if sc.HasMore {
			p.pollFollowUp[sc.Shard] = struct{}{}
		}
	}
	p.pumpScans()
}

// --- Minute Tick, Skip Rollover, One-Shot Pull, and Micro-Batch Draining ---

func (p *Process) cancelOnceRound() {
	if p.onceCancel != nil {
		p.onceCancel()
		p.onceCancel = nil
	}
	p.onceCtx = nil
	p.onceRoundID++
	clear(p.onceTasks)
	p.onceWaiting = nil
	p.onceReserved = 0
}

func (p *Process) resetOnceRound() {
	p.cancelOnceRound()
	parent := p.sessionCtx
	if parent == nil {
		parent = context.Background()
	}
	p.onceCtx, p.onceCancel = context.WithCancel(parent)
}

func (p *Process) onMinuteTick(now time.Time) {
	if !p.isSessionValidLocally(now) {
		if p.sessionActive {
			p.handleSessionLost("local deadline expired at minute tick")
		}
		return
	}

	newSlot := SlotOf(now)
	if newSlot > p.activeSlot && p.draining {
		// A draining scheduler finishes at most the minute it was in and never starts the next one.
		p.drainStopped = true
		p.cancelOnceRound()
		p.checkDrained()
		return
	}
	if newSlot > p.activeSlot {
		// Close expired previous minute under Skip policy.
		p.resetOnceRound()
		p.activeSlot = newSlot
		for _, sh := range p.shards {
			if sh.state != shardActive {
				continue
			}
			sh.skipBefore(newSlot)
		}
	}

	// Kick off current-minute one-shot scans for all active shards not yet completed/requested for activeSlot.
	var onceShards []uint32
	hasRecurringDue := false
	for id, sh := range p.shards {
		if sh.state != shardActive || sh.lastSlot >= p.activeSlot {
			continue
		}
		if sh.hasDueAt(p.activeSlot) {
			hasRecurringDue = true
		}
		if sh.onceRequestedSlot < p.activeSlot {
			sh.onceRequestedSlot = p.activeSlot
			onceShards = append(onceShards, id)
		}
	}
	if len(onceShards) > 0 {
		sort.Slice(onceShards, func(i, j int) bool { return onceShards[i] < onceShards[j] })
		p.startOnceScanForShards(p.activeSlot, onceShards)
	}
	if hasRecurringDue {
		p.drainDue()
	}
}

func (p *Process) startOnceScanForShards(slot int64, shards []uint32) {
	if len(shards) == 0 || p.drainStopped || !p.isSessionValidLocally(p.now()) {
		return
	}
	// Chunk shards to <= ShardOpBatchSize (default 200) so IN lists remain bounded.
	for start := 0; start < len(shards); start += p.options.ShardOpBatchSize {
		chunk := append([]uint32(nil), shards[start:min(start+p.options.ShardOpBatchSize, len(shards))]...)
		loadIDs := make(map[uint32]uint64, len(chunk))
		for _, id := range chunk {
			if sh, ok := p.shards[id]; ok && sh.state == shardActive {
				loadIDs[id] = sh.loadID
			}
		}
		p.nextOnceID++
		task := &onceTask{
			id:      p.nextOnceID,
			roundID: p.onceRoundID,
			slot:    slot,
			shards:  chunk,
			loadIDs: loadIDs,
		}
		p.onceTasks[task.id] = task
		p.dispatchOnceTask(task)
	}
}

func (p *Process) dispatchOnceTask(task *onceTask) {
	if task.roundID != p.onceRoundID || task.slot != p.activeSlot {
		delete(p.onceTasks, task.id)
		return
	}
	worker, ok := p.idleSyncWorker()
	limit := min(p.options.ScanPageSize, p.dispatchFree())
	if !ok || limit <= 0 {
		if !task.queued {
			task.queued = true
			p.onceWaiting = append(p.onceWaiting, task.id)
		}
		return
	}
	// Size the page to the dispatch capacity it may fill, so due jobs wait in storage instead of being dropped.
	task.reserved = limit
	p.onceReserved += limit
	p.nextSyncReqID++
	reqID := p.nextSyncReqID
	p.syncWorkers[worker] = &syncAssignment{reqID: reqID, kind: syncKindOnce, scanOnceID: task.id, shards: task.shards}
	if err := p.Send(worker, msgScanOnceReq{
		reqID:     reqID,
		taskID:    task.id,
		roundID:   task.roundID,
		owner:     p.owner,
		slot:      task.slot,
		parentCtx: p.onceCtx,
		shards:    append([]uint32(nil), task.shards...),
		cursor:    task.cursor,
		limit:     limit,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.syncWorkers[worker] = nil
		p.releaseOnceReservation(task)
		_, _ = p.SendAfter(p.PID(), msgRetryOnce{roundID: task.roundID, taskID: task.id}, time.Second)
	}
}

func (p *Process) releaseOnceReservation(task *onceTask) {
	p.onceReserved -= task.reserved
	task.reserved = 0
}

// dispatchFree reports queue capacity not yet used by queued, in-flight, or reserved one-shot items.
func (p *Process) dispatchFree() int {
	used := p.inFlightItems + p.onceReserved
	if p.dispatchQueue != nil {
		used += p.dispatchQueue.Len()
	}
	return p.options.MaxPendingDispatches - used
}

// onDispatchCapacity resumes producers that paused because the dispatch queue was full.
func (p *Process) onDispatchCapacity() {
	if p.drainBlocked {
		p.drainBlocked = false
		p.scheduleDrain()
	}
	p.pumpWaitingOnce()
	p.checkDrained()
}

// checkDrained answers drain requests once the current minute's triggers have been produced and every
// routed trigger has left the dispatch pipeline. After that the scheduler produces nothing new.
func (p *Process) checkDrained() {
	if !p.draining || len(p.drainWaiters) == 0 {
		return
	}
	if !p.drainStopped && p.isSessionValidLocally(p.now()) {
		for _, sh := range p.shards {
			if sh.state == shardActive && sh.lastSlot < p.activeSlot {
				return
			}
		}
	}
	if len(p.busyDispatch) > 0 || (p.dispatchQueue != nil && p.dispatchQueue.Len() > 0) {
		return
	}
	p.drainStopped = true
	for _, done := range p.drainWaiters {
		close(done)
	}
	p.drainWaiters = nil
}

func (p *Process) retryOnceTask(msg msgRetryOnce) {
	if msg.roundID != p.onceRoundID {
		return
	}
	task, ok := p.onceTasks[msg.taskID]
	if !ok || task.slot != p.activeSlot {
		delete(p.onceTasks, msg.taskID)
		return
	}
	p.dispatchOnceTask(task)
}

// pumpSyncWorkers hands idle sync workers out by priority: one-shot scans for the current minute,
// active change polling, catch-up, then compaction. Call it whenever a sync worker becomes idle.
func (p *Process) pumpSyncWorkers() {
	p.pumpWaitingOnce()
	p.pumpActivePoll()
	p.pumpCatchUp()
	p.pumpCompaction()
}

func (p *Process) pumpWaitingOnce() {
	for len(p.onceWaiting) > 0 {
		if _, ok := p.idleSyncWorker(); !ok || p.dispatchFree() <= 0 {
			return
		}
		id := p.onceWaiting[0]
		p.onceWaiting = p.onceWaiting[1:]
		task, ok := p.onceTasks[id]
		if !ok {
			continue
		}
		task.queued = false
		p.dispatchOnceTask(task)
	}
}

func (p *Process) handleScanOnceResp(msg msgScanOnceResp) {
	if assigned, ok := p.syncWorkers[msg.worker]; ok && assigned != nil && assigned.reqID == msg.reqID {
		p.syncWorkers[msg.worker] = nil
	}
	defer func() {
		p.onDispatchCapacity()
		p.pumpSyncWorkers()
	}()

	if msg.owner != p.owner || msg.roundID != p.onceRoundID || msg.slot != p.activeSlot {
		return
	}
	task, ok := p.onceTasks[msg.taskID]
	if !ok {
		return
	}
	p.releaseOnceReservation(task)
	now := p.now()
	if !p.isSessionValidLocally(now) {
		p.handleSessionLost("session expired before applying ScanDueOnce response")
		return
	}
	if SlotOf(now) > p.activeSlot {
		// Rolled into next minute while page was in flight: drop page cleanly under Skip.
		p.onMinuteTick(now)
		return
	}

	if msg.err != nil {
		p.safeLogError("cron scan due once (slot %d) failed: %v", msg.slot, msg.err)
		_, _ = p.SendAfter(p.PID(), msgRetryOnce{roundID: task.roundID, taskID: task.id}, time.Second)
		return
	}

	// Filter jobs to shards still active at the same loadID and emit triggers.
	slotTime := SlotTime(msg.slot)
	items := make([]DispatchItem, 0, len(msg.jobs))
	for _, job := range msg.jobs {
		sh, ok := p.shards[job.Shard]
		if !ok || sh.state != shardActive || sh.loadID != task.loadIDs[job.Shard] {
			continue
		}
		items = append(items, DispatchItem{
			JobID:       job.ID,
			Shard:       job.Shard,
			TargetKind:  job.TargetKind,
			Target:      job.Target,
			ScheduledAt: slotTime,
			Once:        true,
			Payload:     job.Payload,
		})
	}
	if len(items) > 0 {
		p.emitItems(items)
	}

	// Advance onceDoneSlot for shards crossed by NextCursor (or all shards if NextCursor == nil).
	remaining := make([]uint32, 0, len(task.shards))
	for _, id := range task.shards {
		sh, ok := p.shards[id]
		if !ok || sh.state != shardActive || sh.loadID != task.loadIDs[id] {
			continue
		}
		if msg.nextCursor == nil || msg.nextCursor.Shard > id {
			if sh.onceDoneSlot < msg.slot {
				sh.onceDoneSlot = msg.slot
			}
			sh.tryCompleteSlot(msg.slot)
			continue
		}
		remaining = append(remaining, id)
	}

	if msg.nextCursor == nil || len(remaining) == 0 {
		delete(p.onceTasks, task.id)
		return
	}
	task.shards = remaining
	task.cursor = msg.nextCursor
	p.dispatchOnceTask(task)
}

func (p *Process) scheduleDrain() {
	if p.drainQueued {
		return
	}
	p.drainQueued = true
	if err := p.Send(p.PID(), msgDrain{}); err != nil {
		p.drainQueued = false
	}
}

func (p *Process) drainDue() {
	if p.drainStopped {
		return
	}
	now := p.now()
	if !p.isSessionValidLocally(now) {
		if p.sessionActive {
			p.handleSessionLost("session expired before draining due jobs")
		}
		return
	}
	if SlotOf(now) > p.activeSlot {
		p.onMinuteTick(now)
		return
	}

	budget := p.options.MaxDispatchPerStep
	if budget <= 0 {
		budget = 2000
	}
	// Pop no more than the dispatch queue can take; the rest stays due in the heap.
	capped := false
	if free := p.dispatchFree(); free < budget {
		budget, capped = max(free, 0), true
	}
	batch := make([]DispatchItem, 0, min(budget, 256))
	moreDue := false

	// Deterministic shard iteration order.
	shardIDs := make([]uint32, 0, len(p.shards))
	for id, sh := range p.shards {
		if sh.state == shardActive {
			shardIDs = append(shardIDs, id)
		}
	}
	sort.Slice(shardIDs, func(i, j int) bool { return shardIDs[i] < shardIDs[j] })

	for _, id := range shardIDs {
		sh := p.shards[id]
		if sh.state != shardActive || sh.lastSlot >= p.activeSlot {
			continue
		}
		if budget > 0 && sh.hasDueAt(p.activeSlot) {
			before := len(batch)
			batch = sh.popDueBatch(p.activeSlot, budget, batch)
			budget -= len(batch) - before
		}
		if sh.hasDueAt(p.activeSlot) {
			moreDue = true
		} else {
			sh.tryCompleteSlot(p.activeSlot)
		}
	}

	if len(batch) > 0 {
		p.emitItems(batch)
	}
	if moreDue {
		if capped {
			p.drainBlocked = true
		} else {
			p.scheduleDrain()
		}
	}
	p.checkDrained()
}

func (p *Process) emitItems(items []DispatchItem) {
	var localRecurring []DispatchItem
	var localOnce []DispatchItem
	for _, item := range items {
		if !p.useCustom && item.TargetKind == TargetLocalProcess {
			if item.Once {
				localOnce = append(localOnce, item)
			} else {
				localRecurring = append(localRecurring, item)
			}
			continue
		}
		if p.dispatchQueue == nil {
			p.dispatchQueue = newBoundedDispatchQueue(p.options.MaxPendingDispatches)
		}
		if !p.dispatchQueue.Push(item, p.inFlightItems) {
			p.stats.DroppedDispatches++
			if n := p.dropLogCount.Add(1); n == 1 || n%1000 == 0 {
				p.safeLogWarning("cron dispatch queue full (%d), dropped %d items total", p.options.MaxPendingDispatches, n)
			}
			continue
		}
		p.trackUndelivered(item)
	}

	fireLocal := func(batch []DispatchItem, isOnce bool) {
		if len(batch) == 0 {
			return
		}
		sent, failed, err := p.trigger.Fire(context.Background(), p, p.locator, batch)
		p.stats.DispatchedTotal += uint64(sent)
		if isOnce && sent > 0 {
			p.stats.OnceDispatchedTotal += uint64(sent)
		}
		if failed > 0 {
			p.stats.LocalSendFailures += uint64(failed)
			if n := p.localErrLogCount.Add(1); n == 1 || n%1000 == 0 {
				p.safeLogWarning("cron local send failed (%d failures, sample err: %v)", failed, err)
			}
		}
	}
	fireLocal(localRecurring, false)
	fireLocal(localOnce, true)

	p.pumpDispatch()
}

func (p *Process) pumpDispatch() {
	if !p.isSessionValidLocally(p.now()) || p.dispatchQueue == nil {
		return
	}
	const workerBatchLimit = 64
	for len(p.idleDispatch) > 0 && p.dispatchQueue.Len() > 0 {
		batch := p.dispatchQueue.PopBatch(workerBatchLimit)
		if len(batch) == 0 {
			return
		}
		last := len(p.idleDispatch) - 1
		worker := p.idleDispatch[last]
		p.idleDispatch = p.idleDispatch[:last]

		deadline := p.now().Add(p.options.DispatchTimeout)
		if !p.sessionDeadline.IsZero() && p.sessionDeadline.Before(deadline) {
			deadline = p.sessionDeadline
		}

		p.busyDispatch[worker] = inFlightBatch{owner: p.owner, items: batch}
		p.inFlightItems += len(batch)
		if err := p.Send(worker, msgDispatchBatchReq{
			owner:     p.owner,
			parentCtx: p.sessionCtx,
			items:     batch,
			deadline:  deadline,
		}); err != nil {
			p.finishDispatchBatch(worker)
			p.stats.RemoteDispatchErrors += uint64(len(batch))
			if !errors.Is(err, gen.ErrProcessUnknown) && !errors.Is(err, gen.ErrProcessTerminated) {
				if _, known := p.dispatchWorkers[worker]; known {
					p.idleDispatch = append(p.idleDispatch, worker)
				}
				return
			}
		}
	}
}

func (p *Process) handleDispatchResp(msg msgDispatchBatchResp) {
	_, ok := p.finishDispatchBatch(msg.worker)
	p.stats.DispatchedTotal += uint64(msg.sent)
	if msg.onceSent > 0 {
		p.stats.OnceDispatchedTotal += uint64(msg.onceSent)
	}
	if msg.failed > 0 {
		p.stats.RemoteDispatchErrors += uint64(msg.failed)
	}
	if ok {
		if _, known := p.dispatchWorkers[msg.worker]; known {
			p.idleDispatch = append(p.idleDispatch, msg.worker)
		}
	}
	p.pumpDispatch()
	p.onDispatchCapacity()
}

// finishDispatchBatch releases a worker's in-flight batch, whether it was delivered or failed.
func (p *Process) finishDispatchBatch(worker gen.PID) (int, bool) {
	batch, ok := p.busyDispatch[worker]
	if !ok {
		return 0, false
	}
	delete(p.busyDispatch, worker)
	p.inFlightItems = max(p.inFlightItems-len(batch.items), 0)
	if batch.owner == p.owner {
		p.untrackUndelivered(batch.items)
	}
	return len(batch.items), true
}

func (p *Process) trackUndelivered(item DispatchItem) {
	slots := p.undelivered[item.Shard]
	if slots == nil {
		slots = make(map[int64]int)
		p.undelivered[item.Shard] = slots
	}
	slots[SlotOf(item.ScheduledAt)]++
}

func (p *Process) untrackUndelivered(items []DispatchItem) {
	for _, item := range items {
		slots := p.undelivered[item.Shard]
		slot := SlotOf(item.ScheduledAt)
		if slots[slot] > 1 {
			slots[slot]--
			continue
		}
		delete(slots, slot)
		if len(slots) == 0 {
			delete(p.undelivered, item.Shard)
		}
	}
}

// persistableSlot is the highest slot of the shard whose triggers have all been handed off.
func (p *Process) persistableSlot(id uint32, sh *shardRuntime) int64 {
	slot := sh.lastSlot
	for pending := range p.undelivered[id] {
		slot = min(slot, pending-1)
	}
	return slot
}

// --- Slot Flushing & Optional Compaction ---

func (p *Process) flushDirtySlots() {
	if p.advanceInFlight || !p.isSessionValidLocally(p.now()) || p.leaseWorkerPID == (gen.PID{}) {
		return
	}
	grouped := make(map[int64][]uint32)
	for id, sh := range p.shards {
		if slot := p.persistableSlot(id, sh); slot >= 0 && slot > sh.flushedSlot {
			grouped[slot] = append(grouped[slot], id)
		}
	}
	if len(grouped) == 0 {
		return
	}
	// Pick the smallest slot first so older completions flush promptly.
	var targetSlot int64 = -1
	for slot := range grouped {
		if targetSlot < 0 || slot < targetSlot {
			targetSlot = slot
		}
	}
	ids := grouped[targetSlot]
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if len(ids) > p.options.ShardOpBatchSize {
		ids = ids[:p.options.ShardOpBatchSize]
	}
	p.advanceInFlight = true
	if err := p.Send(p.leaseWorkerPID, msgLeaseAdvanceReq{
		parentCtx: p.sessionCtx,
		owner:     p.owner,
		shards:    ids,
		slot:      targetSlot,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.advanceInFlight = false
	}
}

func (p *Process) startCompactionRound() {
	if p.compactable == nil || !p.isSessionValidLocally(p.now()) {
		return
	}
	if p.options.OnceRetention > 0 && !p.compactOnceBusy {
		if sh0, ok := p.shards[0]; ok && sh0.state == shardActive {
			p.compactOncePending = true
		}
	}
	if len(p.compactChangeQueue) == 0 {
		for id, sh := range p.shards {
			if sh.state == shardActive && sh.syncCursor != "" && sh.syncCursor != "0" {
				p.compactChangeQueue = append(p.compactChangeQueue, id)
			}
		}
		sort.Slice(p.compactChangeQueue, func(i, j int) bool { return p.compactChangeQueue[i] < p.compactChangeQueue[j] })
	}
	p.pumpCompaction()
}

func (p *Process) pumpCompaction() {
	if p.compactable == nil || !p.isSessionValidLocally(p.now()) {
		return
	}

	dispatchOnce := func(worker gen.PID) bool {
		if !p.compactOncePending || p.compactOnceBusy || p.options.OnceRetention <= 0 {
			p.compactOncePending = false
			return false
		}
		sh0, ok := p.shards[0]
		if !ok || sh0.state != shardActive {
			p.compactOncePending = false
			return false
		}
		beforeSlot := SlotOf(p.now().Add(-p.options.OnceRetention))
		p.compactOncePending = false
		p.compactOnceBusy = true
		p.nextSyncReqID++
		reqID := p.nextSyncReqID
		p.syncWorkers[worker] = &syncAssignment{reqID: reqID, kind: syncKindCompactOnce}
		if err := p.Send(worker, msgCompactReq{
			reqID:      reqID,
			kind:       syncKindCompactOnce,
			owner:      p.owner,
			parentCtx:  p.sessionCtx,
			beforeSlot: beforeSlot,
			timeout:    p.options.OperationTimeout,
		}); err != nil {
			p.compactOnceBusy = false
			p.compactOncePending = true
			p.syncWorkers[worker] = nil
			return false
		}
		return true
	}

	dispatchNextChange := func(worker gen.PID) bool {
		for len(p.compactChangeQueue) > 0 {
			id := p.compactChangeQueue[0]
			p.compactChangeQueue = p.compactChangeQueue[1:]
			sh, ok := p.shards[id]
			if !ok || sh.state != shardActive || sh.syncCursor == "" || sh.syncCursor == "0" {
				continue
			}
			if _, busy := p.compactChangeBusy[id]; busy {
				continue
			}
			p.compactChangeBusy[id] = struct{}{}
			p.nextSyncReqID++
			reqID := p.nextSyncReqID
			p.syncWorkers[worker] = &syncAssignment{reqID: reqID, kind: syncKindCompactChanges, shards: []uint32{id}}
			if err := p.Send(worker, msgCompactReq{
				reqID:         reqID,
				kind:          syncKindCompactChanges,
				owner:         p.owner,
				parentCtx:     p.sessionCtx,
				shard:         id,
				appliedCursor: sh.syncCursor,
				timeout:       p.options.OperationTimeout,
			}); err != nil {
				delete(p.compactChangeBusy, id)
				p.syncWorkers[worker] = nil
				return false
			}
			return true
		}
		return false
	}

	for p.compactOncePending || len(p.compactChangeQueue) > 0 {
		worker, ok := p.idleSyncWorker()
		if !ok {
			return
		}
		p.compactPreferChanges = !p.compactPreferChanges
		var dispatched bool
		if p.compactPreferChanges {
			dispatched = dispatchNextChange(worker)
			if !dispatched {
				dispatched = dispatchOnce(worker)
			}
		} else {
			dispatched = dispatchOnce(worker)
			if !dispatched {
				dispatched = dispatchNextChange(worker)
			}
		}
		if !dispatched {
			return
		}
	}
}

func (p *Process) handleCompactResp(msg msgCompactResp) {
	if assigned, ok := p.syncWorkers[msg.worker]; ok && assigned != nil && assigned.reqID == msg.reqID {
		p.syncWorkers[msg.worker] = nil
	}
	if msg.owner != p.owner {
		return
	}
	if msg.kind == syncKindCompactOnce {
		p.compactOnceBusy = false
	} else if msg.kind == syncKindCompactChanges {
		delete(p.compactChangeBusy, msg.shard)
	}
	if msg.err != nil {
		p.safeLogWarning("cron compaction failed: %v", msg.err)
	}
	p.pumpSyncWorkers()
}

// --- Worker Crash Recovery ---

func (p *Process) handleWorkerDown(msg gen.MessageDownPID) {
	pid := msg.PID
	if pid == p.leaseWorkerPID {
		p.leaseWorkerPID = gen.PID{}
		p.touchInFlight = false
		p.acquireInFlight = false
		p.advanceInFlight = false
		p.releaseInFlight = false
		if msg.Reason != gen.TerminateReasonShutdown && msg.Reason != gen.TerminateReasonNormal {
			p.spawnLeaseWorker()
			p.scheduleTouch(minDuration(time.Second, p.options.ReconcileInterval))
			p.maybeScheduleReconcile()
		}
		return
	}
	if taskID, ok := p.scanWorkers[pid]; ok {
		delete(p.scanWorkers, pid)
		if taskID != 0 {
			p.failScanTask(taskID, gen.PID{})
		}
		if msg.Reason != gen.TerminateReasonShutdown && msg.Reason != gen.TerminateReasonNormal {
			p.spawnScanWorker()
			p.pumpScans()
		}
		return
	}
	if assigned, ok := p.syncWorkers[pid]; ok {
		delete(p.syncWorkers, pid)
		if assigned != nil {
			switch assigned.kind {
			case syncKindCatchUp:
				for _, id := range assigned.shards {
					delete(p.catchUpInFlight, id)
					if sh, ok := p.shards[id]; ok && sh.state == shardCatchingUp {
						sh.resetPendingLoad()
					}
				}
				p.maybeScheduleReconcile()
			case syncKindPoll:
				p.pollInFlight = false
			case syncKindOnce:
				if task, ok := p.onceTasks[assigned.scanOnceID]; ok && task.roundID == p.onceRoundID {
					p.releaseOnceReservation(task)
					_, _ = p.SendAfter(p.PID(), msgRetryOnce{roundID: task.roundID, taskID: task.id}, time.Second)
				}
			case syncKindCompactOnce:
				p.compactOnceBusy = false
			case syncKindCompactChanges:
				for _, id := range assigned.shards {
					delete(p.compactChangeBusy, id)
				}
			}
		}
		if msg.Reason != gen.TerminateReasonShutdown && msg.Reason != gen.TerminateReasonNormal {
			p.spawnSyncWorker()
			p.pumpSyncWorkers()
		}
		return
	}
	if _, known := p.dispatchWorkers[pid]; known {
		delete(p.dispatchWorkers, pid)
		if count, ok := p.finishDispatchBatch(pid); ok {
			p.stats.RemoteDispatchErrors += uint64(count)
		}
		for i, w := range p.idleDispatch {
			if w == pid {
				p.idleDispatch = append(p.idleDispatch[:i], p.idleDispatch[i+1:]...)
				break
			}
		}
		if msg.Reason != gen.TerminateReasonShutdown && msg.Reason != gen.TerminateReasonNormal {
			p.spawnDispatchWorker()
		}
		p.onDispatchCapacity()
		return
	}
}

// --- Timer Helpers ---

func (p *Process) scheduleTouch(delay time.Duration) {
	if p.cancelTouch != nil {
		p.cancelTouch()
		p.cancelTouch = nil
	}
	if delay < 0 {
		delay = 0
	}
	cancel, err := p.SendAfter(p.PID(), msgTouchSession{}, delay)
	if err == nil {
		p.cancelTouch = cancel
	}
}

func (p *Process) scheduleNextMinuteTick() {
	if p.cancelTick != nil {
		p.cancelTick()
		p.cancelTick = nil
	}
	now := p.now()
	next := SlotTime(SlotOf(now) + 1)
	delay := next.Sub(now)
	if delay <= 0 {
		delay = time.Millisecond
	}
	cancel, err := p.SendAfter(p.PID(), msgMinuteTick{}, delay)
	if err == nil {
		p.cancelTick = cancel
	}
}

func (p *Process) scheduleSyncTick() {
	if p.cancelSync != nil {
		p.cancelSync()
		p.cancelSync = nil
	}
	cancel, err := p.SendAfter(p.PID(), msgSyncTick{}, p.options.SyncInterval)
	if err == nil {
		p.cancelSync = cancel
	}
}

func (p *Process) scheduleSlotFlush() {
	if p.cancelSlotFlush != nil {
		p.cancelSlotFlush()
		p.cancelSlotFlush = nil
	}
	cancel, err := p.SendAfter(p.PID(), msgFlushSlots{}, p.options.SlotFlushInterval)
	if err == nil {
		p.cancelSlotFlush = cancel
	}
}

func (p *Process) scheduleCleanupTick() {
	if p.compactable == nil || p.options.CleanupInterval <= 0 {
		return
	}
	if p.cancelCleanup != nil {
		p.cancelCleanup()
		p.cancelCleanup = nil
	}
	cancel, err := p.SendAfter(p.PID(), msgCleanupTick{}, p.options.CleanupInterval)
	if err == nil {
		p.cancelCleanup = cancel
	}
}

func (p *Process) cancelAllTimers() {
	for _, fn := range []*gen.CancelFunc{
		&p.cancelTouch, &p.cancelReconcile, &p.cancelSync,
		&p.cancelTick, &p.cancelSlotFlush, &p.cancelCleanup,
	} {
		if *fn != nil {
			(*fn)()
			*fn = nil
		}
	}
}

// --- Diagnostics & Helpers ---

func (p *Process) snapshotStats() Stats {
	st := p.stats
	st.Owner = p.owner
	st.SessionActive = p.sessionActive
	st.DesiredShards = len(p.desired)
	st.OwnedShards = len(p.shards)
	if p.dispatchQueue != nil {
		st.PendingDispatches = p.dispatchQueue.Len()
	}
	st.InFlightDispatches = p.inFlightItems
	for _, sh := range p.shards {
		if sh.state == shardActive {
			st.ActiveShards++
		} else {
			st.LoadingShards++
		}
		st.LoadedRecurringJobs += sh.jobCount()
	}
	return st
}

func (p *Process) inspect() map[string]string {
	st := p.snapshotStats()
	marshal := func(v any) string {
		b, _ := json.Marshal(v)
		return string(b)
	}
	return map[string]string{
		"owner":                  st.Owner,
		"session_active":         strconv.FormatBool(st.SessionActive),
		"desired_shards":         marshal(st.DesiredShards),
		"owned_shards":           marshal(st.OwnedShards),
		"active_shards":          marshal(st.ActiveShards),
		"loading_shards":         marshal(st.LoadingShards),
		"loaded_jobs":            marshal(st.LoadedRecurringJobs),
		"pending_dispatches":     marshal(st.PendingDispatches),
		"inflight_dispatches":    marshal(st.InFlightDispatches),
		"dispatched_total":       marshal(st.DispatchedTotal),
		"once_dispatched_total":  marshal(st.OnceDispatchedTotal),
		"dropped_dispatches":     marshal(st.DroppedDispatches),
		"local_send_failures":    marshal(st.LocalSendFailures),
		"remote_dispatch_errors": marshal(st.RemoteDispatchErrors),
		"session_renew_failures": marshal(st.SessionRenewFailures),
		"session_losses":         marshal(st.SessionLosses),
		"resync_count":           marshal(st.ResyncCount),
		"invalid_recurring_jobs": marshal(st.InvalidRecurringJobs),
	}
}

func (p *Process) recordInvalidRecurring(count int, sample error) {
	if count <= 0 {
		return
	}
	p.stats.InvalidRecurringJobs += uint64(count)
	p.safeLogWarning("cron ignored %d invalid recurring jobs (sample err: %v)", count, sample)
}

func (p *Process) safeLogError(format string, args ...any) {
	defer func() { _ = recover() }()
	if log := p.Log(); log != nil {
		log.Error(format, args...)
	}
}

func (p *Process) safeLogWarning(format string, args ...any) {
	defer func() { _ = recover() }()
	if log := p.Log(); log != nil {
		log.Warning(format, args...)
	}
}

func generateOwnerID(node gen.Atom) string {
	var buf [8]byte
	_, _ = cryptorand.Read(buf[:])
	return fmt.Sprintf("%s#%s", string(node), hex.EncodeToString(buf[:]))
}

func jitterDuration(base time.Duration, pct int) time.Duration {
	if base <= 0 || pct <= 0 {
		return base
	}
	spread := base * time.Duration(pct) / 100
	if spread <= 0 {
		return base
	}
	delta := time.Duration(mathrand.Int64N(int64(2*spread)+1)) - spread
	return base + delta
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}
