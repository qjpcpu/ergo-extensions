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
}

type syncAssignment struct {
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
	advanceShards   []uint32
	advanceSlot     int64
	acquireQueue    [][]uint32

	// Topology & shard ownership
	ring       *consistentRing
	desired    map[uint32]struct{}
	shards     map[uint32]*shardRuntime
	nextLoadID uint64

	// Active minute scheduling & one-shot streaming
	activeSlot  int64
	onceRoundID uint64
	onceCtx     context.Context
	onceCancel  context.CancelFunc
	onceTasks   map[uint64]*onceTask
	nextOnceID  uint64
	drainQueued bool

	// Loading / scanning / syncing state
	activeScans       map[uint64]*scanTask
	nextScanID        uint64
	catchUpInFlight   map[uint32]struct{}
	pollInFlight      bool
	pollQueue         []uint32
	pollFollowUp      map[uint32]struct{}
	compactOnceBusy   bool
	compactChangeBusy map[uint32]struct{}

	// Monitored local worker actors
	leaseWorkerPID gen.PID
	scanWorkers    map[gen.PID]uint64 // pid -> taskID (0 if idle)
	syncWorkers    map[gen.PID]*syncAssignment
	idleDispatch   []gen.PID
	busyDispatch   map[gen.PID]int // pid -> in-flight item count
	dispatchQueue  *boundedDispatchQueue
	inFlightItems  int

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
			onceTasks:         make(map[uint64]*onceTask),
			activeScans:       make(map[uint64]*scanTask),
			catchUpInFlight:   make(map[uint32]struct{}),
			pollFollowUp:      make(map[uint32]struct{}),
			compactChangeBusy: make(map[uint32]struct{}),
			scanWorkers:       make(map[gen.PID]uint64),
			syncWorkers:       make(map[gen.PID]*syncAssignment),
			busyDispatch:      make(map[gen.PID]int),
			dispatchQueue:     newBoundedDispatchQueue(opts.MaxPendingDispatches),
		}
	}
}

func (p *Process) now() time.Time {
	return p.clock().UTC()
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
		p.bootstrap()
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
		p.pumpCompaction()
	case msgRetryOnce:
		p.retryOnceTask(msg)
	case msgDispatchWorkerReady:
		p.idleDispatch = append(p.idleDispatch, msg.worker)
		p.pumpDispatch()
	case msgDispatchBatchResp:
		p.handleDispatchResp(msg)
	case gen.MessageDownPID:
		p.handleWorkerDown(msg)
	}
	return nil
}

func (p *Process) Terminate(reason error) {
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

	// Flush dirty last_slot watermarks grouped by slot before closing session.
	grouped := make(map[int64][]uint32)
	for id, sh := range p.shards {
		if sh.dirtySlot && sh.lastSlot >= 0 {
			grouped[sh.lastSlot] = append(grouped[sh.lastSlot], id)
		}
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
	p.activeSlot = SlotOf(p.now())
	p.resetOnceRound()
	p.ensureWorkers()
	p.newSessionIdentity()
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
	totalDispatch := len(p.idleDispatch) + len(p.busyDispatch)
	for totalDispatch < p.options.DispatchWorkers {
		if !p.spawnDispatchWorker() {
			break
		}
		totalDispatch++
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
	p.advanceShards = nil
	p.advanceSlot = -1
	p.acquireQueue = nil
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
	p.newSessionIdentity()
	p.scheduleTouch(p.options.ReconcileInterval)
}

func (p *Process) dropAllShards() {
	p.resetOnceRound()
	for _, task := range p.activeScans {
		if task.cancel != nil {
			task.cancel()
		}
	}
	clear(p.activeScans)
	for pid := range p.scanWorkers {
		p.scanWorkers[pid] = 0
	}
	clear(p.shards)
	clear(p.desired)
	clear(p.catchUpInFlight)
	clear(p.pollFollowUp)
	clear(p.compactChangeBusy)
	p.pollInFlight = false
	p.pollQueue = nil
	p.compactOnceBusy = false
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
	if validFor <= 0 {
		validFor = p.options.SessionTTL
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
	p.scheduleTouch(jitterDuration(p.options.SessionRenewInterval, 10))

	p.ring.update(msg.result.ActiveOwners)
	p.reconcileShards()
}

func (p *Process) reconcileShards() {
	if !p.isSessionValidLocally(p.now()) {
		if p.sessionActive {
			p.handleSessionLost("local deadline expired before reconcile")
		}
		return
	}

	desired := p.ring.desiredShards(p.Node().Name(), p.options.ShardCount)
	p.desired = desired

	// Release shards no longer desired, grouped by exact lastSlot.
	releaseGroups := make(map[int64][]uint32)
	for id, sh := range p.shards {
		if _, ok := desired[id]; ok {
			continue
		}
		slot := int64(-1)
		if sh.state == shardActive && sh.lastSlot >= 0 {
			slot = sh.lastSlot
		}
		delete(p.shards, id)
		delete(p.catchUpInFlight, id)
		delete(p.pollFollowUp, id)
		delete(p.compactChangeBusy, id)
		releaseGroups[slot] = append(releaseGroups[slot], id)
	}
	for slot, ids := range releaseGroups {
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		p.sendReleaseBatches(ids, slot)
	}

	// Collect desired shards not yet owned.
	missing := make([]uint32, 0)
	for id := range desired {
		if _, ok := p.shards[id]; !ok {
			missing = append(missing, id)
		}
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })
	if len(missing) > 0 {
		p.enqueueAcquireBatches(missing)
	}

	p.pumpScans()
	p.pumpCatchUp()
	p.maybeScheduleReconcile()
}

func (p *Process) sendReleaseBatches(ids []uint32, slot int64) {
	if len(ids) == 0 || p.leaseWorkerPID == (gen.PID{}) {
		return
	}
	for start := 0; start < len(ids); start += p.options.ShardOpBatchSize {
		batch := append([]uint32(nil), ids[start:min(start+p.options.ShardOpBatchSize, len(ids))]...)
		_ = p.Send(p.leaseWorkerPID, msgLeaseReleaseReq{
			parentCtx: p.sessionCtx,
			owner:     p.owner,
			shards:    batch,
			slot:      slot,
			timeout:   p.options.OperationTimeout,
		})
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
	if p.acquireInFlight || len(p.acquireQueue) == 0 || !p.isSessionValidLocally(p.now()) {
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

	var unwanted []uint32
	for _, acq := range msg.acquired {
		if _, ok := p.desired[acq.Shard]; !ok {
			unwanted = append(unwanted, acq.Shard)
			continue
		}
		if _, exists := p.shards[acq.Shard]; !exists {
			p.shards[acq.Shard] = newShardRuntime(acq.Shard, acq.LastSlot)
		}
	}
	if len(unwanted) > 0 {
		sort.Slice(unwanted, func(i, j int) bool { return unwanted[i] < unwanted[j] })
		p.sendReleaseBatches(unwanted, -1)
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
	p.advanceShards = nil
	p.advanceSlot = -1
	if msg.err != nil {
		// Re-mark shards dirty so next flush retries.
		for _, id := range msg.shards {
			if sh, ok := p.shards[id]; ok && sh.lastSlot >= msg.slot {
				sh.dirtySlot = true
			}
		}
		p.safeLogError("cron advance slots failed: %v", msg.err)
		return
	}
	p.flushDirtySlots()
}

func (p *Process) handleReleaseResp(msg msgLeaseReleaseResp) {
	if msg.owner != p.owner {
		return
	}
	if msg.err != nil {
		p.safeLogError("cron release shards failed: %v", msg.err)
	}
}

func (p *Process) maybeScheduleReconcile() {
	if !p.sessionActive {
		return
	}
	needRetry := len(p.acquireQueue) > 0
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
	if !p.isSessionValidLocally(p.now()) {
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
	if _, exists := p.scanWorkers[msg.worker]; exists {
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
	if _, ok := p.scanWorkers[worker]; !ok {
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
		if _, ok := p.scanWorkers[worker]; ok {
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
	if !p.isSessionValidLocally(p.now()) {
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
		p.syncWorkers[worker] = &syncAssignment{kind: syncKindCatchUp, shards: shardIDs}
		if err := p.Send(worker, msgSyncPollReq{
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

	var cursors []ShardSyncCursor
	loadIDs := make(map[uint32]uint64)
	// Prioritize shards that returned HasMore on previous poll.
	if len(p.pollFollowUp) > 0 {
		ids := make([]uint32, 0, len(p.pollFollowUp))
		for id := range p.pollFollowUp {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for _, id := range ids {
			delete(p.pollFollowUp, id)
			sh, ok := p.shards[id]
			if !ok || sh.state != shardActive {
				continue
			}
			cursors = append(cursors, ShardSyncCursor{Shard: id, Cursor: sh.syncCursor})
			loadIDs[id] = sh.loadID
			if len(cursors) >= p.options.ShardOpBatchSize {
				break
			}
		}
	} else {
		if len(p.pollQueue) == 0 {
			for id, sh := range p.shards {
				if sh.state == shardActive {
					p.pollQueue = append(p.pollQueue, id)
				}
			}
			sort.Slice(p.pollQueue, func(i, j int) bool { return p.pollQueue[i] < p.pollQueue[j] })
		}
		for len(p.pollQueue) > 0 && len(cursors) < p.options.ShardOpBatchSize {
			id := p.pollQueue[0]
			p.pollQueue = p.pollQueue[1:]
			sh, ok := p.shards[id]
			if !ok || sh.state != shardActive {
				continue
			}
			cursors = append(cursors, ShardSyncCursor{Shard: id, Cursor: sh.syncCursor})
			loadIDs[id] = sh.loadID
		}
	}
	if len(cursors) == 0 {
		return
	}
	shardIDs := make([]uint32, len(cursors))
	for i, c := range cursors {
		shardIDs[i] = c.Shard
	}
	p.pollInFlight = true
	p.syncWorkers[worker] = &syncAssignment{kind: syncKindPoll, shards: shardIDs}
	if err := p.Send(worker, msgSyncPollReq{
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
	if _, ok := p.syncWorkers[msg.worker]; ok {
		p.syncWorkers[msg.worker] = nil
	}
	if msg.kind == syncKindCatchUp {
		for _, id := range msg.requested {
			delete(p.catchUpInFlight, id)
		}
	} else if msg.kind == syncKindPoll {
		p.pollInFlight = false
	}

	if msg.owner != p.owner {
		return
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
		p.pumpCatchUp()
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
	if len(p.pollFollowUp) > 0 || len(p.pollQueue) > 0 {
		p.pumpActivePoll()
	}
	p.pumpScans()
}

// --- Minute Tick, Skip Rollover, One-Shot Pull, and Micro-Batch Draining ---

func (p *Process) resetOnceRound() {
	if p.onceCancel != nil {
		p.onceCancel()
	}
	p.onceRoundID++
	parent := p.sessionCtx
	if parent == nil {
		parent = context.Background()
	}
	p.onceCtx, p.onceCancel = context.WithCancel(parent)
	clear(p.onceTasks)
}

func (p *Process) onMinuteTick(now time.Time) {
	if !p.isSessionValidLocally(now) {
		if p.sessionActive {
			p.handleSessionLost("local deadline expired at minute tick")
		}
		return
	}

	newSlot := SlotOf(now)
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
	if len(shards) == 0 || !p.isSessionValidLocally(p.now()) {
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
	if !ok {
		_, _ = p.SendAfter(p.PID(), msgRetryOnce{roundID: task.roundID, taskID: task.id}, 50*time.Millisecond)
		return
	}
	p.syncWorkers[worker] = &syncAssignment{kind: syncKindOnce, scanOnceID: task.id, shards: task.shards}
	if err := p.Send(worker, msgScanOnceReq{
		taskID:    task.id,
		roundID:   task.roundID,
		owner:     p.owner,
		slot:      task.slot,
		parentCtx: p.onceCtx,
		shards:    append([]uint32(nil), task.shards...),
		cursor:    task.cursor,
		limit:     p.options.ScanPageSize,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.syncWorkers[worker] = nil
		_, _ = p.SendAfter(p.PID(), msgRetryOnce{roundID: task.roundID, taskID: task.id}, time.Second)
	}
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

func (p *Process) handleScanOnceResp(msg msgScanOnceResp) {
	if _, ok := p.syncWorkers[msg.worker]; ok {
		p.syncWorkers[msg.worker] = nil
	}
	defer func() {
		p.pumpCatchUp()
	}()

	if msg.owner != p.owner || msg.roundID != p.onceRoundID || msg.slot != p.activeSlot {
		return
	}
	task, ok := p.onceTasks[msg.taskID]
	if !ok {
		return
	}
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
		if sh.state != shardActive {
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
		p.scheduleDrain()
	}
}

func (p *Process) emitItems(items []DispatchItem) {
	var localItems []DispatchItem
	for _, item := range items {
		if !p.useCustom && item.TargetKind == TargetLocalProcess {
			localItems = append(localItems, item)
			continue
		}
		if !p.dispatchQueue.Push(item, p.inFlightItems) {
			p.stats.DroppedDispatches++
			if n := p.dropLogCount.Add(1); n == 1 || n%1000 == 0 {
				p.safeLogWarning("cron dispatch queue full (%d), dropped %d items total", p.options.MaxPendingDispatches, n)
			}
			continue
		}
	}

	if len(localItems) > 0 {
		sent, failed, err := p.trigger.Fire(context.Background(), p, p.locator, localItems)
		p.stats.DispatchedTotal += uint64(sent)
		if sent > 0 {
			onceTotal := 0
			for _, it := range localItems {
				if it.Once {
					onceTotal++
				}
			}
			if onceTotal > sent {
				onceTotal = sent
			}
			p.stats.OnceDispatchedTotal += uint64(onceTotal)
		}
		if failed > 0 {
			p.stats.LocalSendFailures += uint64(failed)
			if n := p.localErrLogCount.Add(1); n == 1 || n%100 == 0 {
				p.safeLogWarning("cron local send failed (%d failures, sample err: %v)", failed, err)
			}
		}
	}

	p.pumpDispatch()
}

func (p *Process) pumpDispatch() {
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
		if p.sessionActive && !p.sessionDeadline.IsZero() && p.sessionDeadline.Before(deadline) {
			deadline = p.sessionDeadline
		}

		p.busyDispatch[worker] = len(batch)
		p.inFlightItems += len(batch)
		if err := p.Send(worker, msgDispatchBatchReq{
			items:    batch,
			deadline: deadline,
		}); err != nil {
			delete(p.busyDispatch, worker)
			p.inFlightItems -= len(batch)
			p.stats.RemoteDispatchErrors += uint64(len(batch))
		}
	}
}

func (p *Process) handleDispatchResp(msg msgDispatchBatchResp) {
	count, ok := p.busyDispatch[msg.worker]
	if ok {
		delete(p.busyDispatch, msg.worker)
		p.inFlightItems -= count
		if p.inFlightItems < 0 {
			p.inFlightItems = 0
		}
	}
	p.stats.DispatchedTotal += uint64(msg.sent)
	if msg.once > 0 && msg.sent > 0 {
		onceSent := msg.once
		if onceSent > msg.sent {
			onceSent = msg.sent
		}
		p.stats.OnceDispatchedTotal += uint64(onceSent)
	}
	if msg.failed > 0 {
		p.stats.RemoteDispatchErrors += uint64(msg.failed)
	}
	if ok {
		p.idleDispatch = append(p.idleDispatch, msg.worker)
	}
	p.pumpDispatch()
}

// --- Slot Flushing & Optional Compaction ---

func (p *Process) flushDirtySlots() {
	if p.advanceInFlight || !p.isSessionValidLocally(p.now()) || p.leaseWorkerPID == (gen.PID{}) {
		return
	}
	grouped := make(map[int64][]uint32)
	for id, sh := range p.shards {
		if sh.dirtySlot && sh.lastSlot >= 0 {
			grouped[sh.lastSlot] = append(grouped[sh.lastSlot], id)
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
	for _, id := range ids {
		p.shards[id].dirtySlot = false
	}
	p.advanceInFlight = true
	p.advanceShards = ids
	p.advanceSlot = targetSlot
	if err := p.Send(p.leaseWorkerPID, msgLeaseAdvanceReq{
		parentCtx: p.sessionCtx,
		owner:     p.owner,
		shards:    ids,
		slot:      targetSlot,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.advanceInFlight = false
		p.advanceShards = nil
		p.advanceSlot = -1
		for _, id := range ids {
			if sh, ok := p.shards[id]; ok {
				sh.dirtySlot = true
			}
		}
	}
}

func (p *Process) pumpCompaction() {
	if p.compactable == nil || !p.isSessionValidLocally(p.now()) {
		return
	}
	// 1. CompactOnce: only executed by the node holding active Shard 0.
	if p.options.OnceRetention > 0 && !p.compactOnceBusy {
		if sh0, ok := p.shards[0]; ok && sh0.state == shardActive {
			if worker, ok := p.idleSyncWorker(); ok {
				beforeSlot := SlotOf(p.now().Add(-p.options.OnceRetention))
				p.compactOnceBusy = true
				p.syncWorkers[worker] = &syncAssignment{kind: syncKindCompactOnce}
				if err := p.Send(worker, msgCompactReq{
					kind:       syncKindCompactOnce,
					owner:      p.owner,
					parentCtx:  p.sessionCtx,
					beforeSlot: beforeSlot,
					timeout:    p.options.OperationTimeout,
				}); err != nil {
					p.compactOnceBusy = false
					p.syncWorkers[worker] = nil
				}
			}
		}
	}

	// 2. CompactChanges: per active shard whose syncCursor advanced since last compaction.
	for id, sh := range p.shards {
		if sh.state != shardActive || sh.syncCursor == "" || sh.syncCursor == "0" || sh.syncCursor == sh.lastCompactSeq {
			continue
		}
		if _, busy := p.compactChangeBusy[id]; busy {
			continue
		}
		worker, ok := p.idleSyncWorker()
		if !ok {
			return
		}
		p.compactChangeBusy[id] = struct{}{}
		p.syncWorkers[worker] = &syncAssignment{kind: syncKindCompactChanges, shards: []uint32{id}}
		if err := p.Send(worker, msgCompactReq{
			kind:          syncKindCompactChanges,
			owner:         p.owner,
			parentCtx:     p.sessionCtx,
			shard:         id,
			appliedCursor: sh.syncCursor,
			timeout:       p.options.OperationTimeout,
		}); err != nil {
			delete(p.compactChangeBusy, id)
			p.syncWorkers[worker] = nil
			return
		}
	}
}

func (p *Process) handleCompactResp(msg msgCompactResp) {
	if _, ok := p.syncWorkers[msg.worker]; ok {
		p.syncWorkers[msg.worker] = nil
	}
	if msg.kind == syncKindCompactOnce {
		p.compactOnceBusy = false
	} else if msg.kind == syncKindCompactChanges {
		delete(p.compactChangeBusy, msg.shard)
	}
	if msg.owner != p.owner {
		return
	}
	if msg.err != nil {
		p.safeLogWarning("cron compaction failed: %v", msg.err)
		return
	}
	if msg.kind == syncKindCompactChanges {
		if sh, ok := p.shards[msg.shard]; ok && sh.state == shardActive {
			sh.lastCompactSeq = msg.appliedCursor
		}
	}
}

// --- Worker Crash Recovery ---

func (p *Process) handleWorkerDown(msg gen.MessageDownPID) {
	pid := msg.PID
	if pid == p.leaseWorkerPID {
		p.leaseWorkerPID = gen.PID{}
		p.touchInFlight = false
		p.acquireInFlight = false
		if p.advanceInFlight {
			for _, id := range p.advanceShards {
				if sh, ok := p.shards[id]; ok && sh.lastSlot >= p.advanceSlot {
					sh.dirtySlot = true
				}
			}
			p.advanceInFlight = false
			p.advanceShards = nil
			p.advanceSlot = -1
		}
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
			p.pumpCatchUp()
		}
		return
	}
	if count, ok := p.busyDispatch[pid]; ok {
		delete(p.busyDispatch, pid)
		p.inFlightItems -= count
		if p.inFlightItems < 0 {
			p.inFlightItems = 0
		}
		p.stats.RemoteDispatchErrors += uint64(count)
		if msg.Reason != gen.TerminateReasonShutdown && msg.Reason != gen.TerminateReasonNormal {
			p.spawnDispatchWorker()
		}
		return
	}
	for i, w := range p.idleDispatch {
		if w == pid {
			p.idleDispatch = append(p.idleDispatch[:i], p.idleDispatch[i+1:]...)
			if msg.Reason != gen.TerminateReasonShutdown && msg.Reason != gen.TerminateReasonNormal {
				p.spawnDispatchWorker()
			}
			return
		}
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
	st.PendingDispatches = p.dispatchQueue.Len()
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
	}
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
