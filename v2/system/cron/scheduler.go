package cron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"

	"github.com/qjpcpu/ergo-extensions/v2/system/internal/core"
)

type msgInit struct{}
type msgRetryLoad struct{}
type msgSyncTick struct{}
type msgMinuteTick struct{}
type msgDrain struct{}
type msgFlushSlots struct{}
type msgCleanupTick struct{}
type msgRetryOnce struct {
	taskID uint64
}

// drainRequest is a local-only bridge message; the reply includes the final save result.
type drainRequest struct {
	done chan error
}

// Drain asks the local scheduler to stop loading shards, finish producing the current minute's
// triggers, hand routed triggers to their targets, and persist planned handoff checkpoints.
// The scheduler stays drained afterwards; call it right before stopping the node. Triggers still
// undelivered when the node stops are left for the next shard owner to fire again.
func Drain(ctx context.Context, node gen.Node) error {
	done := make(chan error, 1)
	if err := node.Send(ProcessName, drainRequest{done: done}); err != nil {
		if errors.Is(err, gen.ErrProcessUnknown) {
			return nil
		}
		return err
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type scanTask struct {
	retryAt    time.Time
	id         uint64
	shards     []uint32
	loadIDs    map[uint32]uint64
	cursor     *JobCursor
	needAnchor bool
	ctx        context.Context
	cancel     context.CancelFunc
}

type onceTask struct {
	replay  bool
	id      uint64
	slot    int64
	shards  []uint32
	loadIDs map[uint32]uint64
	cursor  *JobCursor
	queued  bool // waiting in onceWaiting for an idle sync worker
	// reserved is the dispatch capacity held for this task's in-flight page request.
	reserved int
}

type syncAssignment struct {
	loadIDs    map[uint32]uint64
	reqID      uint64
	kind       syncKind
	scanOnceID uint64
	shards     []uint32
}

// Process is the single state-owning cron scheduler actor (registered as extensions_cron).
type Process struct {
	act.Actor

	store                       Store
	compactOnce, compactChanges bool
	locator                     Topology
	options                     SchedulerOptions
	trigger                     Trigger
	useCustom                   bool
	clock                       func() time.Time
	limiter                     *pageRateLimiter

	ctx    context.Context
	cancel context.CancelFunc
	saving bool

	// Topology & shard ownership
	topologyVersion int64
	shards          map[uint32]*shardRuntime
	nextLoadID      uint64

	// Active minute scheduling & one-shot streaming
	activeSlot   int64
	onceCtx      context.Context
	onceCancel   context.CancelFunc
	onceTasks    map[uint64]*onceTask
	onceWaiting  []uint64 // once task IDs waiting for an idle sync worker, resumed as capacity becomes available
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
	catchQueue           []uint32
	preferCatchUp        bool
	compactOncePending   bool
	compactOnceBusy      bool
	compactChangeQueue   []uint32
	compactChangeBusy    map[uint32]struct{}
	compactPreferChanges bool

	// Monitored local worker actors
	watermarkWorkerPID gen.PID
	scanWorkers        map[gen.PID]uint64 // pid -> taskID (0 if idle)
	syncWorkers        map[gen.PID]*syncAssignment
	dispatchWorkers    map[gen.PID]struct{}
	idleDispatch       []gen.PID
	busyDispatch       map[gen.PID][]DispatchItem
	dispatchQueue      *boundedDispatchQueue
	inFlightItems      int
	// undelivered counts routed items queued or in flight per shard and minute slot. Persisted
	// watermarks stay below these slots so a stopping node never records undelivered work as done.
	undelivered map[uint32]map[int64]int

	// Graceful drain
	draining     bool // no new shards are loaded
	drainStopped bool // no new triggers are produced
	handoffSaved bool
	drainWaiters []chan error

	// Timers
	cancelRetry     gen.CancelFunc
	cancelSync      gen.CancelFunc
	cancelTick      gen.CancelFunc
	cancelSlotFlush gen.CancelFunc
	cancelCleanup   gen.CancelFunc

	// Rate-limited warning trackers & metrics
	localErrLogCount atomic.Uint64
	dropLogCount     atomic.Uint64
	stats            Stats
}

// Factory constructs a cron scheduler actor factory wired with store and shared topology.
func Factory(store Store, locator Topology, options SchedulerOptions) gen.ProcessFactory {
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
		var compactOnce, compactChanges bool
		if store != nil {
			_, compactOnce = store.(OnceCompactor)
			_, compactChanges = store.(ChangeCompactor)
		}
		return &Process{
			store:             store,
			compactOnce:       compactOnce,
			compactChanges:    compactChanges,
			locator:           locator,
			options:           opts,
			trigger:           trig,
			useCustom:         useCustom,
			clock:             clk,
			limiter:           newPageRateLimiter(opts.ScanMaxPagesPerSec, clk),
			shards:            make(map[uint32]*shardRuntime),
			onceTasks:         make(map[uint64]*onceTask),
			activeScans:       make(map[uint64]*scanTask),
			catchUpInFlight:   make(map[uint32]struct{}),
			compactChangeBusy: make(map[uint32]struct{}),
			scanWorkers:       make(map[gen.PID]uint64),
			syncWorkers:       make(map[gen.PID]*syncAssignment),
			dispatchWorkers:   make(map[gen.PID]struct{}),
			busyDispatch:      make(map[gen.PID][]DispatchItem),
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
	if p.locator == nil {
		return errors.New("cron requires topology")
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
	case msgSaveResp:
		p.handleSaveResp(msg)
	case core.MessageTopologyUpdated:
		p.reconcileShards()
	case msgRetryLoad:
		p.cancelRetry = nil
		for id, sh := range p.shards {
			if sh.state == shardCatchingUp && !sh.retryAt.IsZero() {
				if time.Now().Before(sh.retryAt) {
					p.scheduleRetry()
					continue
				}
				sh.retryAt = time.Time{}
				p.catchQueue = append(p.catchQueue, id)
			}
		}
		p.pumpScans()
		p.pumpChanges()
		for _, task := range p.activeScans {
			if !task.retryAt.IsZero() {
				p.scheduleRetry()
				break
			}
		}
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
		p.reconcileShards()
		p.pollPending = true
		p.pumpChanges()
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
	p.cancelAllTimers()
	if p.cancel != nil {
		p.cancel()
	}
	p.finishDrain(p.saveFinal(p.draining || errors.Is(reason, gen.TerminateReasonShutdown)))
}

// Drain writes before the registrar withdraws this node. If it times out or
// storage fails, Terminate gets one more chance with a fresh timeout.
func (p *Process) saveFinal(planned bool) error {
	if p.store == nil || p.handoffSaved {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), p.options.ShutdownTimeout)
	defer cancel()
	err := saveBatches(ctx, p.store, p.dirtySlots(planned), p.options.ShardOpBatchSize, p.options.OperationTimeout)
	if err != nil {
		p.safeLogError("cron shutdown save: %v", err)
	} else if planned {
		p.handoffSaved = true
	}
	return err
}

func (p *Process) bootstrap() {
	if p.store == nil {
		return
	}
	if p.dispatchQueue == nil {
		p.dispatchQueue = newBoundedDispatchQueue(p.options.MaxPendingDispatches)
	}
	p.activeSlot = SlotOf(p.now())
	p.ctx, p.cancel = context.WithCancel(context.Background())
	p.resetOnceRound()
	p.ensureWorkers()
	p.reconcileShards()
	p.scheduleNextMinuteTick()
	p.scheduleSyncTick()
	p.scheduleSlotFlush()
	p.scheduleCleanupTick()
}

func (p *Process) ensureWorkers() {
	if p.watermarkWorkerPID == (gen.PID{}) {
		p.spawnWatermarkWorker()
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

func (p *Process) spawnWatermarkWorker() bool {
	parent, store := p.PID(), p.store
	pid, err := p.Spawn(func() gen.ProcessBehavior {
		return &watermarkWorker{parent: parent, store: store}
	}, gen.ProcessOptions{LinkParent: true})
	if err != nil {
		p.safeLogError("spawn cron watermark worker failed: %v", err)
		return false
	}
	if err := p.MonitorPID(pid); err != nil {
		p.Node().Kill(pid)
		return false
	}
	p.watermarkWorkerPID = pid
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
	parent, store := p.PID(), p.store
	pid, err := p.Spawn(func() gen.ProcessBehavior {
		return &syncWorker{parent: parent, store: store}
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

func (p *Process) reconcileShards() {
	if p.draining || p.ctx == nil {
		return
	}
	version := p.locator.NodesVersion()
	if version == p.topologyVersion {
		return
	}
	local := p.Node().Name()
	assigned := make([]bool, p.options.ShardCount)
	prefix := p.options.OwnerRingSalt + ":cron-shard:"
	for i := range assigned {
		assigned[i] = p.locator.PickNode(gen.Atom(prefix+strconv.Itoa(i))) == local
	}
	if version != p.locator.NodesVersion() {
		return
	}
	p.topologyVersion = version
	firstSlot := SlotOf(p.now())
	for i, here := range assigned {
		id := uint32(i)
		if !here {
			delete(p.shards, id)
			delete(p.catchUpInFlight, id)
			continue
		}
		if p.shards[id] == nil {
			sh := newShardRuntime(id, -1)
			sh.firstSlot = firstSlot
			p.shards[id] = sh
		}
	}
	// A pending retry may outlive the topology that created its batch.
	for id, task := range p.activeScans {
		task.shards = p.retainedShards(task.shards, task.loadIDs)
		if len(task.shards) == 0 {
			task.cancel()
			delete(p.activeScans, id)
		}
	}
	for id, task := range p.onceTasks {
		task.shards = p.retainedShards(task.shards, task.loadIDs)
		if len(task.shards) == 0 {
			p.releaseOnceReservation(task)
			delete(p.onceTasks, id)
		}
	}
	p.pumpScans()
}

func (p *Process) retainedShards(ids []uint32, loads map[uint32]uint64) []uint32 {
	// A worker can still be reading the original slice.
	kept := make([]uint32, 0, len(ids))
	for _, id := range ids {
		if sh := p.shards[id]; sh != nil && sh.loadID == loads[id] {
			kept = append(kept, id)
		}
	}
	return kept
}

func (p *Process) scheduleRetry() {
	if !p.draining && p.cancelRetry == nil {
		p.cancelRetry, _ = p.SendAfter(p.PID(), msgRetryLoad{}, p.options.RetryInterval)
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
	if p.draining {
		return
	}
	for {
		worker, ok := p.idleScanWorker()
		if !ok {
			return
		}
		var retry *scanTask
		for _, task := range p.activeScans {
			if !task.retryAt.IsZero() && !time.Now().Before(task.retryAt) && (retry == nil || task.retryAt.Before(retry.retryAt)) {
				retry = task
			}
		}
		pending := make([]uint32, 0, p.options.ScanShardBatchSize)
		for id, sh := range p.shards {
			if sh.state == shardPendingLoad {
				pending = append(pending, id)
			}
		}
		if len(pending) == 0 {
			if retry == nil {
				return
			}
			p.sendScan(worker, retry)
			continue
		}
		sort.Slice(pending, func(i, j int) bool { return pending[i] < pending[j] })
		if len(pending) > p.options.ScanShardBatchSize {
			pending = pending[:p.options.ScanShardBatchSize]
		}

		p.nextScanID++
		taskID := p.nextScanID
		ctx, cancel := context.WithCancel(p.ctx)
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
		p.sendScan(worker, task)
	}
}

func (p *Process) sendScan(worker gen.PID, task *scanTask) {
	task.retryAt = time.Time{}
	p.scanWorkers[worker] = task.id
	if err := p.Send(worker, msgScanPageReq{
		taskID: task.id, taskCtx: task.ctx, shards: task.shards,
		cursor: task.cursor, limit: p.options.ScanPageSize, needAnchor: task.needAnchor, timeout: p.options.OperationTimeout,
	}); err != nil {
		p.scanWorkers[worker] = 0
		p.retryScan(task)
	}
}

func (p *Process) retryScan(task *scanTask) {
	task.retryAt = time.Now().Add(p.options.RetryInterval)
	p.scheduleRetry()
}

func (p *Process) handleScanPageResp(msg msgScanPageResp) {
	if p.scanWorkers[msg.worker] != msg.taskID {
		return
	}
	p.scanWorkers[msg.worker] = 0
	task, ok := p.activeScans[msg.taskID]
	if !ok {
		p.pumpScans()
		return
	}
	if msg.anchors != nil {
		task.needAnchor = false
		for _, id := range task.shards {
			if sh, ok := p.shards[id]; ok && sh.state == shardScanning && sh.loadID == task.loadIDs[id] {
				sh.anchorCursor = msg.anchors[id]
				if w, ok := msg.marks[id]; ok {
					sh.restore(w)
				}
			}
		}
	}

	if msg.err != nil {
		p.safeLogError("cron scan recurring page failed: %v", msg.err)
		p.retryScan(task)
		p.pumpScans()
		return
	}
	p.recordInvalidRecurring(msg.invalidCount, msg.invalidErr)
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
			p.catchQueue = append(p.catchQueue, id)
			continue
		}
		remaining = append(remaining, id)
	}

	if msg.nextCursor == nil || len(remaining) == 0 {
		task.cancel()
		delete(p.activeScans, task.id)
		p.pumpChanges()
		p.pumpScans()
		return
	}

	task.shards = remaining
	task.cursor = msg.nextCursor
	p.sendScan(msg.worker, task)
	p.pumpChanges()
}

func (p *Process) idleSyncWorker() (gen.PID, bool) {
	for pid, assigned := range p.syncWorkers {
		if assigned == nil {
			return pid, true
		}
	}
	return gen.PID{}, false
}

// Queue full polls independently of continuation pages. A hot shard may
// never catch up; every tick must still reach the other active shards.
func (p *Process) queuePoll() {
	queued := make(map[uint32]bool, len(p.pollQueue))
	for _, id := range p.pollQueue {
		queued[id] = true
	}
	start := len(p.pollQueue)
	for id, sh := range p.shards {
		if sh.state == shardActive && !sh.handoff && !queued[id] {
			p.pollQueue = append(p.pollQueue, id)
		}
	}
	added := p.pollQueue[start:]
	sort.Slice(added, func(i, j int) bool { return added[i] < added[j] })
}

func (p *Process) pumpChanges() {
	if p.draining {
		return
	}
	for {
		worker, ok := p.idleSyncWorker()
		if !ok {
			return
		}
		if !p.pollInFlight && p.pollPending {
			p.pollPending = false
			p.queuePoll()
		}
		poll := !p.pollInFlight && len(p.pollQueue) > 0
		if !poll && len(p.catchQueue) == 0 {
			return
		}
		kind, queue, state := syncKindPoll, &p.pollQueue, shardActive
		if len(p.catchQueue) > 0 && (!poll || p.preferCatchUp) {
			kind, queue, state = syncKindCatchUp, &p.catchQueue, shardCatchingUp
		}
		// Stop at the wrap point: sorting the whole queue would put the hot
		// low-numbered shard back in front on every page.
		var ids []uint32
		var cursors []ShardSyncCursor
		loads := make(map[uint32]uint64)
		for len(*queue) > 0 && len(ids) < p.options.ShardOpBatchSize {
			id := (*queue)[0]
			if len(ids) > 0 && id <= ids[len(ids)-1] {
				break
			}
			*queue = (*queue)[1:]
			sh := p.shards[id]
			if sh == nil || sh.state != state {
				continue
			}
			if kind == syncKindCatchUp {
				if _, busy := p.catchUpInFlight[id]; busy || !sh.retryAt.IsZero() {
					continue
				}
				p.catchUpInFlight[id] = struct{}{}
			} else if sh.handoff {
				continue
			}
			ids = append(ids, id)
			loads[id] = sh.loadID
			cursors = append(cursors, ShardSyncCursor{Shard: id, Cursor: sh.syncCursor})
		}
		if len(ids) == 0 {
			continue
		}
		p.preferCatchUp = kind == syncKindPoll
		if kind == syncKindPoll {
			p.pollInFlight = true
		}
		p.nextSyncReqID++
		reqID := p.nextSyncReqID
		p.syncWorkers[worker] = &syncAssignment{reqID: reqID, kind: kind, shards: ids, loadIDs: loads}
		if err := p.Send(worker, msgSyncPollReq{reqID: reqID, kind: kind, parentCtx: p.ctx, shards: cursors, loadIDs: loads, limit: p.options.ScanPageSize, timeout: p.options.OperationTimeout}); err != nil {
			p.syncWorkers[worker] = nil
			if kind == syncKindPoll {
				p.pollInFlight = false
			} else {
				p.retryCatchUp(ids, loads)
			}
			return
		}
	}
}

func (p *Process) retryCatchUp(ids []uint32, loads map[uint32]uint64) {
	for _, id := range ids {
		if sh := p.shards[id]; sh != nil && sh.state == shardCatchingUp && sh.loadID == loads[id] {
			delete(p.catchUpInFlight, id)
			sh.retryAt = time.Now().Add(p.options.RetryInterval)
		}
	}
	p.scheduleRetry()
}

func (p *Process) handleSyncPollResp(msg msgSyncPollResp) {
	if assigned := p.syncWorkers[msg.worker]; assigned == nil || assigned.reqID != msg.reqID {
		return
	}
	p.syncWorkers[msg.worker] = nil
	defer p.pumpSyncWorkers()

	if msg.kind == syncKindCatchUp {
		for _, id := range msg.requested {
			if sh := p.shards[id]; sh != nil && sh.loadID == msg.loadIDs[id] {
				delete(p.catchUpInFlight, id)
			}
		}
	} else if msg.kind == syncKindPoll {
		p.pollInFlight = false
	}

	if msg.err != nil {
		p.safeLogError("cron poll recurring changes failed: %v", msg.err)
		if msg.kind == syncKindCatchUp {
			p.retryCatchUp(msg.requested, msg.loadIDs)
		}
		return
	}
	p.recordInvalidRecurring(msg.invalidCount, msg.invalidErr)

	now := p.now()
	if SlotOf(now) > p.activeSlot {
		p.onMinuteTick(now)
	}
	if p.draining {
		return
	}
	catch := msg.kind == syncKindCatchUp
	expected, queue := shardActive, &p.pollQueue
	if catch {
		expected, queue = shardCatchingUp, &p.catchQueue
	}
	var deferred []uint32
	var activated []uint32
	for _, id := range msg.requested {
		page := shardChanges{Shard: id}
		if len(msg.result) > 0 && msg.result[0].Shard == id {
			page = msg.result[0]
			msg.result = msg.result[1:]
		}
		sh := p.shards[id]
		if sh == nil || sh.state != expected || sh.loadID != msg.loadIDs[id] {
			continue
		}
		if page.ResyncRequired {
			p.stats.ResyncCount++
			if !sh.handoff {
				sh.firstSlot = p.activeSlot
			}
			sh.resetPendingLoad()
			continue
		}
		for _, ch := range msg.compiled[id] {
			if ch.typ == JobChangeDelete {
				if catch {
					sh.deleteStaging(ch.jobID)
				} else {
					sh.deleteActive(ch.jobID)
				}
			} else if catch {
				sh.addStaging(ch.job)
			} else {
				sh.upsertActive(ch.job, now)
			}
		}
		if page.NextCursor != "" {
			sh.syncCursor = page.NextCursor
		}
		if page.HasMore {
			if len(page.Changes) == 0 {
				deferred = append(deferred, id)
			} else {
				*queue = append(*queue, id)
			}
			continue
		}
		if catch {
			sh.activate(p.activeSlot)
			activated = append(activated, id)
		}
	}
	if len(deferred) > 0 {
		*queue = append(deferred, *queue...)
	}
	if len(activated) > 0 {
		p.startSlots(activated)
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
	clear(p.onceTasks)
	p.onceWaiting = nil
	p.onceReserved = 0
}

func (p *Process) resetOnceRound() {
	// IDs are unique across rounds. Keep historical pages and reservations
	// alive while expiring ordinary work at the minute boundary.
	if p.onceCancel != nil {
		p.onceCancel()
	}
	for id, task := range p.onceTasks {
		if !task.replay {
			p.releaseOnceReservation(task)
			delete(p.onceTasks, id)
		}
	}
	parent := p.ctx
	if parent == nil {
		parent = context.Background()
	}
	p.onceCtx, p.onceCancel = context.WithCancel(parent)
}

func (p *Process) onMinuteTick(now time.Time) {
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
			if sh.state != shardActive || sh.handoff {
				continue
			}
			sh.skipBefore(newSlot)
		}
	}

	ids := make([]uint32, 0, len(p.shards))
	for id, sh := range p.shards {
		if sh.state == shardActive && sh.lastSlot < p.activeSlot {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	p.startSlots(ids)
}

// startSlots coalesces one-shot reads by original minute. Replays use the
// same heap, queue reservations and delivery accounting as ordinary ticks.
func (p *Process) startSlots(ids []uint32) {
	type group struct {
		slot   int64
		replay bool
	}
	var batches map[group][]uint32
	for _, id := range ids {
		sh := p.shards[id]
		if sh.lastSlot >= p.activeSlot {
			continue
		}
		slot := sh.workSlot(p.activeSlot)
		if sh.hasDueAt(slot) {
			p.scheduleDrain()
		}
		if sh.onceRequestedSlot < slot {
			sh.onceRequestedSlot = slot
			if batches == nil {
				batches = make(map[group][]uint32)
			}
			k := group{slot, sh.handoff}
			batches[k] = append(batches[k], id)
		}
	}
	for k, shards := range batches {
		p.startOnceScanForShards(k.slot, shards, k.replay)
	}
}

func (p *Process) startOnceScanForShards(slot int64, shards []uint32, replay bool) {
	if len(shards) == 0 || p.drainStopped {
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
		task := &onceTask{replay: replay,
			id:      p.nextOnceID,
			slot:    slot,
			shards:  chunk,
			loadIDs: loadIDs,
		}
		p.onceTasks[task.id] = task
		p.dispatchOnceTask(task)
	}
}

func (p *Process) dispatchOnceTask(task *onceTask) {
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
	ctx := p.onceCtx
	if task.replay {
		ctx = p.ctx
	}
	if err := p.Send(worker, msgScanOnceReq{
		reqID:     reqID,
		taskID:    task.id,
		slot:      task.slot,
		parentCtx: ctx,
		shards:    append([]uint32(nil), task.shards...),
		cursor:    task.cursor,
		limit:     limit,
		timeout:   p.options.OperationTimeout,
	}); err != nil {
		p.syncWorkers[worker] = nil
		p.releaseOnceReservation(task)
		_, _ = p.SendAfter(p.PID(), msgRetryOnce{taskID: task.id}, time.Second)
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
	if !p.drainStopped {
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
	p.finishDrain(p.saveFinal(true))
}

func (p *Process) finishDrain(err error) {
	for _, done := range p.drainWaiters {
		done <- err
	}
	p.drainWaiters = nil
}

func (p *Process) retryOnceTask(msg msgRetryOnce) {
	task := p.onceTasks[msg.taskID]
	if task == nil {
		return
	}
	p.dispatchOnceTask(task)
}

// pumpSyncWorkers hands idle sync workers out by priority: one-shot scans for the current minute,
// active change polling, catch-up, then compaction. Call it whenever a sync worker becomes idle.
func (p *Process) pumpSyncWorkers() {
	p.pumpWaitingOnce()
	p.pumpChanges()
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
	if assigned := p.syncWorkers[msg.worker]; assigned == nil || assigned.reqID != msg.reqID {
		return
	}
	p.syncWorkers[msg.worker] = nil
	defer func() {
		p.onDispatchCapacity()
		p.pumpSyncWorkers()
	}()

	task, ok := p.onceTasks[msg.taskID]
	if !ok {
		return
	}
	p.releaseOnceReservation(task)
	now := p.now()
	if !task.replay && SlotOf(now) > p.activeSlot {
		// Rolled into next minute while page was in flight: drop page cleanly under Skip.
		p.onMinuteTick(now)
		return
	}

	if msg.err != nil {
		p.safeLogError("cron scan due once (slot %d) failed: %v", msg.slot, msg.err)
		_, _ = p.SendAfter(p.PID(), msgRetryOnce{taskID: task.id}, time.Second)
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
			if sh.tryCompleteSlot(msg.slot) && sh.handoff {
				if sh.lastSlot >= p.activeSlot {
					sh.handoff = false
				} else {
					p.scheduleDrain()
				}
			}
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
	p.pumpChanges()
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

	var resume []uint32
	for _, id := range shardIDs {
		sh := p.shards[id]
		if sh.state != shardActive || sh.lastSlot >= p.activeSlot {
			continue
		}
		slot := sh.workSlot(p.activeSlot)
		if sh.onceRequestedSlot < slot && sh.handoff {
			resume = append(resume, id)
		}
		if budget > 0 && sh.hasDueAt(slot) {
			before := len(batch)
			batch = sh.popDueBatch(slot, budget, batch)
			budget -= len(batch) - before
		}
		if sh.hasDueAt(slot) {
			moreDue = true
		} else if sh.tryCompleteSlot(slot) && sh.handoff {
			if sh.lastSlot >= p.activeSlot {
				sh.handoff = false
			} else {
				resume = append(resume, id)
			}
		}
	}

	if len(batch) > 0 {
		p.emitItems(batch)
	}
	if len(resume) > 0 {
		p.startSlots(resume)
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
	if p.dispatchQueue == nil {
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
		p.busyDispatch[worker] = batch
		p.inFlightItems += len(batch)
		if err := p.Send(worker, msgDispatchBatchReq{
			parentCtx: p.ctx,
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
	p.inFlightItems = max(p.inFlightItems-len(batch), 0)
	p.untrackUndelivered(batch)
	return len(batch), true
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
func (p *Process) persistableSlot(id uint32, slot int64) int64 {
	for pending := range p.undelivered[id] {
		slot = min(slot, pending-1)
	}
	return slot
}

// --- Slot Flushing & Optional Compaction ---

func (p *Process) flushDirtySlots() {
	if p.saving || p.drainStopped {
		return
	}
	marks := p.dirtySlots(false)
	if len(marks) == 0 {
		return
	}
	if p.watermarkWorkerPID == (gen.PID{}) && !p.spawnWatermarkWorker() {
		return
	}
	p.saving = p.Send(p.watermarkWorkerPID, msgSaveReq{parentCtx: p.ctx, marks: marks, batchSize: p.options.ShardOpBatchSize, timeout: p.options.OperationTimeout}) == nil
}

func (p *Process) handleSaveResp(msg msgSaveResp) {
	p.saving = false
	if msg.err != nil {
		p.safeLogError("cron save watermarks: %v", msg.err)
		return
	}
	for id, w := range msg.marks {
		if sh := p.shards[id]; sh != nil {
			sh.flushedSlot = max(sh.flushedSlot, w.slot())
		}
	}
}

func (p *Process) dirtySlots(planned bool) map[uint32]Watermark {
	marks := make(map[uint32]Watermark)
	for id, sh := range p.shards {
		slot := sh.lastSlot
		if planned {
			// Before the first read we may still have an older handoff to replay.
			if sh.anchorCursor == "" && sh.lastSlot < 0 {
				continue
			}
			// A first load cannot owe minutes preceding its assignment.
			slot = max(sh.firstSlot-1, slot)
		}
		slot = p.persistableSlot(id, slot)
		if planned || slot > sh.flushedSlot {
			marks[id] = checkpoint(slot, planned || sh.handoff)
		}
	}
	return marks
}

// Use a stable key order for overlapping writers. Each batch is independently retryable.
func saveBatches(ctx context.Context, store Store, marks map[uint32]Watermark, size int, timeout time.Duration) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("cron save watermarks panic: %v", r)
		}
	}()
	ids := make([]uint32, 0, len(marks))
	for id := range marks {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for len(ids) > 0 {
		n := min(len(ids), size)
		batch := make(map[uint32]Watermark, n)
		for _, id := range ids[:n] {
			batch[id] = marks[id]
		}
		ids = ids[n:]
		op, cancel := context.WithTimeout(ctx, timeout)
		e := store.SaveWatermarks(op, batch)
		cancel()
		if e != nil {
			err = e
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return err
}

func (p *Process) startCompactionRound() {
	if p.draining || (!p.compactChanges && !p.compactOnce) {
		return
	}
	if p.compactOnce && p.options.OnceRetention > 0 && !p.compactOnceBusy {
		if sh0, ok := p.shards[0]; ok && sh0.state == shardActive {
			p.compactOncePending = true
		}
	}
	if p.compactChanges && len(p.compactChangeQueue) == 0 {
		for id, sh := range p.shards {
			if sh.state == shardActive && sh.syncCursor != "" {
				p.compactChangeQueue = append(p.compactChangeQueue, id)
			}
		}
		sort.Slice(p.compactChangeQueue, func(i, j int) bool { return p.compactChangeQueue[i] < p.compactChangeQueue[j] })
	}
	p.pumpCompaction()
}

func (p *Process) pumpCompaction() {
	if p.draining || (!p.compactChanges && !p.compactOnce) {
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
			parentCtx:  p.ctx,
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
		var cursors []ShardSyncCursor
		var ids []uint32
		for len(p.compactChangeQueue) > 0 && len(ids) < p.options.ShardOpBatchSize {
			id := p.compactChangeQueue[0]
			p.compactChangeQueue = p.compactChangeQueue[1:]
			sh := p.shards[id]
			if sh == nil || sh.state != shardActive || sh.syncCursor == "" {
				continue
			}
			if _, busy := p.compactChangeBusy[id]; busy {
				continue
			}
			ids = append(ids, id)
			cursors = append(cursors, ShardSyncCursor{Shard: id, Cursor: sh.syncCursor})
		}
		if len(ids) == 0 {
			return false
		}
		p.nextSyncReqID++
		reqID := p.nextSyncReqID
		if p.Send(worker, msgCompactReq{reqID: reqID, kind: syncKindCompactChanges, parentCtx: p.ctx, through: cursors, timeout: p.options.OperationTimeout}) != nil {
			return false
		}
		for _, id := range ids {
			p.compactChangeBusy[id] = struct{}{}
		}
		p.syncWorkers[worker] = &syncAssignment{reqID: reqID, kind: syncKindCompactChanges, shards: ids}
		return true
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
	assigned := p.syncWorkers[msg.worker]
	if assigned == nil || assigned.reqID != msg.reqID {
		return
	}
	p.syncWorkers[msg.worker] = nil

	if msg.kind == syncKindCompactOnce {
		p.compactOnceBusy = false
	}
	for _, id := range assigned.shards {
		delete(p.compactChangeBusy, id)
	}
	if msg.err != nil {
		p.safeLogWarning("cron compaction failed: %v", msg.err)
	}
	p.pumpSyncWorkers()
}

// --- Worker Crash Recovery ---

func (p *Process) handleWorkerDown(msg gen.MessageDownPID) {
	pid := msg.PID
	if pid == p.watermarkWorkerPID {
		p.watermarkWorkerPID = gen.PID{}
		p.saving = false
		return
	}
	if taskID, ok := p.scanWorkers[pid]; ok {
		delete(p.scanWorkers, pid)
		if taskID != 0 {
			if task := p.activeScans[taskID]; task != nil {
				p.retryScan(task)
			}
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
				p.retryCatchUp(assigned.shards, assigned.loadIDs)
			case syncKindPoll:
				p.pollInFlight = false
			case syncKindOnce:
				if task, ok := p.onceTasks[assigned.scanOnceID]; ok {
					p.releaseOnceReservation(task)
					_, _ = p.SendAfter(p.PID(), msgRetryOnce{taskID: task.id}, time.Second)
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
	if (!p.compactChanges && !p.compactOnce) || p.options.CleanupInterval <= 0 {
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
		&p.cancelRetry, &p.cancelSync,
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
