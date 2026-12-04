package cron

import (
	"context"
	"fmt"
	"sync"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// pageRateLimiter bounds concurrent ScanRecurring page queries per node without background goroutines.
type pageRateLimiter struct {
	mu          sync.Mutex
	interval    time.Duration
	nextAllowed time.Time
	clock       func() time.Time
}

func newPageRateLimiter(pagesPerSec int, clock func() time.Time) *pageRateLimiter {
	if pagesPerSec <= 0 {
		return nil
	}
	if clock == nil {
		clock = time.Now
	}
	return &pageRateLimiter{
		interval: time.Second / time.Duration(pagesPerSec),
		clock:    clock,
	}
}

func (l *pageRateLimiter) Wait(ctx context.Context) error {
	if l == nil {
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	now := l.clock()
	var wait time.Duration
	if l.nextAllowed.IsZero() || !l.nextAllowed.After(now) {
		l.nextAllowed = now.Add(l.interval)
	} else {
		wait = l.nextAllowed.Sub(now)
		l.nextAllowed = l.nextAllowed.Add(l.interval)
	}
	l.mu.Unlock()

	if wait <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// --- LeaseWorker messages & actor ---

type msgLeaseTouchReq struct {
	parentCtx context.Context
	owner     string
	ttl       time.Duration
	create    bool
	timeout   time.Duration
}

type msgLeaseTouchResp struct {
	owner    string
	create   bool
	reqStart time.Time
	result   TouchSessionResult
	err      error
}

type msgLeaseAcquireReq struct {
	parentCtx context.Context
	owner     string
	shards    []uint32
	timeout   time.Duration
}

type msgLeaseAcquireResp struct {
	owner     string
	requested []uint32
	acquired  []AcquiredShard
	err       error
}

type msgLeaseAdvanceReq struct {
	parentCtx context.Context
	owner     string
	shards    []uint32
	slot      int64
	timeout   time.Duration
}

type msgLeaseAdvanceResp struct {
	owner  string
	shards []uint32
	slot   int64
	err    error
}

type msgLeaseReleaseReq struct {
	parentCtx context.Context
	owner     string
	shards    []uint32
	slot      int64
	timeout   time.Duration
}

type msgLeaseReleaseResp struct {
	owner  string
	shards []uint32
	slot   int64
	err    error
}

type msgLeaseCloseReq struct {
	owner   string
	timeout time.Duration
}

type leaseWorker struct {
	act.Actor
	parent gen.PID
	store  LeaseStore
	clock  func() time.Time
}

func (w *leaseWorker) Init(...any) error { return nil }

func (w *leaseWorker) HandleMessage(_ gen.PID, message any) error {
	switch req := message.(type) {
	case msgLeaseTouchReq:
		w.handleTouch(req)
	case msgLeaseAcquireReq:
		w.handleAcquire(req)
	case msgLeaseAdvanceReq:
		w.handleAdvance(req)
	case msgLeaseReleaseReq:
		w.handleRelease(req)
	case msgLeaseCloseReq:
		w.handleClose(req)
	}
	return nil
}

// handleClose closes an abandoned session without a reply; the parent's session context is already canceled.
func (w *leaseWorker) handleClose(req msgLeaseCloseReq) {
	defer func() { _ = recover() }()
	ctx, cancel := context.WithTimeout(context.Background(), req.timeout)
	defer cancel()
	if err := w.store.CloseSession(ctx, req.owner); err != nil {
		w.Log().Warning("cron close abandoned session %s failed: %v", req.owner, err)
	}
}

func (w *leaseWorker) handleTouch(req msgLeaseTouchReq) {
	resp := msgLeaseTouchResp{
		owner:    req.owner,
		create:   req.create,
		reqStart: w.clock(),
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron touch session panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()
	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	resp.result, resp.err = w.store.TouchSession(ctx, req.owner, req.ttl, req.create)
}

func (w *leaseWorker) handleAcquire(req msgLeaseAcquireReq) {
	resp := msgLeaseAcquireResp{
		owner:     req.owner,
		requested: req.shards,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron acquire shards panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()
	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	resp.acquired, resp.err = w.store.AcquireShards(ctx, req.owner, req.shards)
}

func (w *leaseWorker) handleAdvance(req msgLeaseAdvanceReq) {
	resp := msgLeaseAdvanceResp{
		owner:  req.owner,
		shards: req.shards,
		slot:   req.slot,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron advance slots panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()
	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	resp.err = w.store.AdvanceSlots(ctx, req.owner, req.shards, req.slot)
}

func (w *leaseWorker) handleRelease(req msgLeaseReleaseReq) {
	resp := msgLeaseReleaseResp{
		owner:  req.owner,
		shards: req.shards,
		slot:   req.slot,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron release shards panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()
	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	resp.err = w.store.ReleaseShards(ctx, req.owner, req.shards, req.slot)
}

// --- ScanWorker messages & actor ---

type msgScanPageReq struct {
	taskID     uint64
	owner      string
	taskCtx    context.Context
	shards     []uint32
	cursor     *JobCursor
	limit      int
	needAnchor bool
	timeout    time.Duration
}

type msgScanPageResp struct {
	worker       gen.PID
	taskID       uint64
	owner        string
	anchors      map[uint32]string
	jobs         []compiledRecurring
	invalidCount int
	invalidErr   error
	nextCursor   *JobCursor
	err          error
}

type scanWorker struct {
	act.Actor
	parent  gen.PID
	store   RecurringStore
	limiter *pageRateLimiter
}

func (w *scanWorker) Init(...any) error { return nil }

func (w *scanWorker) HandleMessage(_ gen.PID, message any) error {
	req, ok := message.(msgScanPageReq)
	if !ok {
		return nil
	}
	resp := msgScanPageResp{
		worker: w.PID(),
		taskID: req.taskID,
		owner:  req.owner,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron scan worker panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()

	parentCtx := nonNilCtx(req.taskCtx)
	if err := w.limiter.Wait(parentCtx); err != nil {
		resp.err = err
		return nil
	}

	if req.needAnchor {
		anchorCtx, cancel := context.WithTimeout(parentCtx, req.timeout)
		anchors, err := w.store.AnchorShards(anchorCtx, req.shards)
		cancel()
		if err != nil {
			resp.err = err
			return nil
		}
		resp.anchors = anchors
	}

	scanCtx, cancel := context.WithTimeout(parentCtx, req.timeout)
	res, err := w.store.ScanRecurring(scanCtx, ScanRecurringRequest{
		Shards: req.shards,
		Cursor: req.cursor,
		Limit:  req.limit,
	})
	cancel()
	if err != nil {
		resp.err = err
		return nil
	}

	compiled := make([]compiledRecurring, 0, len(res.Jobs))
	for _, job := range res.Jobs {
		cj, err := compileRecurring(job)
		if err != nil {
			resp.invalidCount++
			resp.invalidErr = err
			continue
		}
		compiled = append(compiled, cj)
	}
	resp.jobs = compiled
	resp.nextCursor = res.NextCursor
	return nil
}

// --- SyncAndOnceWorker messages & actor ---

type syncKind uint8

const (
	syncKindCatchUp syncKind = iota + 1
	syncKindPoll
	syncKindOnce
	syncKindCompactOnce
	syncKindCompactChanges
)

type msgSyncPollReq struct {
	reqID     uint64
	kind      syncKind
	owner     string
	parentCtx context.Context
	shards    []ShardSyncCursor
	loadIDs   map[uint32]uint64
	limit     int
	timeout   time.Duration
}

type msgSyncPollResp struct {
	worker       gen.PID
	reqID        uint64
	kind         syncKind
	owner        string
	requested    []uint32
	loadIDs      map[uint32]uint64
	result       PollChangesResult
	compiled     map[uint32][]compiledJobChange
	invalidCount int
	invalidErr   error
	err          error
}

type compiledJobChange struct {
	typ   JobChangeType
	job   compiledRecurring
	jobID string
}

type msgScanOnceReq struct {
	reqID     uint64
	taskID    uint64
	roundID   uint64
	owner     string
	slot      int64
	parentCtx context.Context
	shards    []uint32
	cursor    *JobCursor
	limit     int
	timeout   time.Duration
}

type msgScanOnceResp struct {
	worker     gen.PID
	reqID      uint64
	taskID     uint64
	roundID    uint64
	owner      string
	slot       int64
	jobs       []OnceJob
	nextCursor *JobCursor
	err        error
}

type msgCompactReq struct {
	reqID         uint64
	kind          syncKind
	owner         string
	parentCtx     context.Context
	beforeSlot    int64
	shard         uint32
	appliedCursor string
	timeout       time.Duration
}

type msgCompactResp struct {
	worker        gen.PID
	reqID         uint64
	kind          syncKind
	owner         string
	shard         uint32
	appliedCursor string
	err           error
}

type syncWorker struct {
	act.Actor
	parent      gen.PID
	store       Store
	compactable CompactableStore
}

func (w *syncWorker) Init(...any) error { return nil }

func (w *syncWorker) HandleMessage(_ gen.PID, message any) error {
	switch req := message.(type) {
	case msgSyncPollReq:
		w.handlePoll(req)
	case msgScanOnceReq:
		w.handleOnce(req)
	case msgCompactReq:
		w.handleCompact(req)
	}
	return nil
}

func (w *syncWorker) handlePoll(req msgSyncPollReq) {
	requested := make([]uint32, len(req.shards))
	for i, sc := range req.shards {
		requested[i] = sc.Shard
	}
	resp := msgSyncPollResp{
		worker:    w.PID(),
		reqID:     req.reqID,
		kind:      req.kind,
		owner:     req.owner,
		requested: requested,
		loadIDs:   req.loadIDs,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron sync worker panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()

	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	res, err := w.store.PollRecurringChanges(ctx, PollChangesRequest{
		Shards: req.shards,
		Limit:  req.limit,
	})
	if err != nil {
		resp.err = err
		return
	}
	resp.result = res
	if len(res.Shards) > 0 {
		resp.compiled = make(map[uint32][]compiledJobChange, len(res.Shards))
		for _, sc := range res.Shards {
			if sc.ResyncRequired || len(sc.Changes) == 0 {
				continue
			}
			compiled := make([]compiledJobChange, 0, len(sc.Changes))
			for _, ch := range sc.Changes {
				switch ch.Type {
				case JobChangeDelete:
					compiled = append(compiled, compiledJobChange{
						typ:   JobChangeDelete,
						jobID: ch.JobID,
					})
				case JobChangeUpsert:
					cj, cerr := compileRecurring(ch.Job)
					if cerr != nil {
						// An invalid latest version replaces the previously loaded one, so it unloads the job.
						resp.invalidCount++
						resp.invalidErr = cerr
						compiled = append(compiled, compiledJobChange{
							typ:   JobChangeDelete,
							jobID: ch.Job.ID,
						})
						continue
					}
					compiled = append(compiled, compiledJobChange{
						typ: JobChangeUpsert,
						job: cj,
					})
				}
			}
			resp.compiled[sc.Shard] = compiled
		}
	}
}

func (w *syncWorker) handleOnce(req msgScanOnceReq) {
	resp := msgScanOnceResp{
		worker:  w.PID(),
		reqID:   req.reqID,
		taskID:  req.taskID,
		roundID: req.roundID,
		owner:   req.owner,
		slot:    req.slot,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron once worker panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()

	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	res, err := w.store.ScanDueOnce(ctx, ScanDueOnceRequest{
		Slot:   req.slot,
		Shards: req.shards,
		Cursor: req.cursor,
		Limit:  req.limit,
	})
	if err != nil {
		resp.err = err
		return
	}
	resp.jobs = res.Jobs
	resp.nextCursor = res.NextCursor
}

func (w *syncWorker) handleCompact(req msgCompactReq) {
	resp := msgCompactResp{
		worker:        w.PID(),
		reqID:         req.reqID,
		kind:          req.kind,
		owner:         req.owner,
		shard:         req.shard,
		appliedCursor: req.appliedCursor,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron compact worker panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()
	if w.compactable == nil {
		return
	}
	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	switch req.kind {
	case syncKindCompactOnce:
		resp.err = w.compactable.CompactOnce(ctx, req.beforeSlot)
	case syncKindCompactChanges:
		resp.err = w.compactable.CompactChanges(ctx, req.shard, req.appliedCursor)
	}
}

// --- DispatchWorker messages & actor (Pull mode) ---

type msgDispatchWorkerReady struct {
	worker gen.PID
}

type msgDispatchBatchReq struct {
	owner     string
	parentCtx context.Context
	items     []DispatchItem
	deadline  time.Time
}

type msgDispatchBatchResp struct {
	worker   gen.PID
	owner    string
	count    int
	sent     int
	failed   int
	onceSent int
	err      error
}

type dispatchWorker struct {
	act.Actor
	parent  gen.PID
	trigger Trigger
	locator RouteLocator
	clock   func() time.Time
}

func (w *dispatchWorker) Init(...any) error {
	return w.Send(w.parent, msgDispatchWorkerReady{worker: w.PID()})
}

func (w *dispatchWorker) HandleMessage(_ gen.PID, message any) error {
	req, ok := message.(msgDispatchBatchReq)
	if !ok {
		return nil
	}
	allOnce := len(req.items) > 0 && req.items[0].Once
	resp := msgDispatchBatchResp{
		worker: w.PID(),
		owner:  req.owner,
		count:  len(req.items),
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron dispatch worker panic: %v", r)
			resp.failed = reqCountRemaining(resp.count, resp.sent)
		}
		if allOnce {
			resp.onceSent = resp.sent
		}
		_ = w.Send(w.parent, resp)
	}()

	parentCtx := nonNilCtx(req.parentCtx)
	now := w.clock()
	remaining := req.deadline.Sub(now)
	var ctx context.Context
	var cancel context.CancelFunc
	if remaining <= 0 {
		ctx, cancel = context.WithCancel(parentCtx)
		cancel()
	} else {
		ctx, cancel = context.WithTimeout(parentCtx, remaining)
		defer cancel()
	}
	resp.sent, resp.failed, resp.err = w.trigger.Fire(ctx, w, w.locator, req.items)
	return nil
}

func reqCountRemaining(total, sent int) int {
	if sent >= total {
		return 0
	}
	return total - sent
}

func nonNilCtx(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}
