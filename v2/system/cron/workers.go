package cron

import (
	"context"
	"fmt"
	"sync"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
)

// pageRateLimiter bounds concurrent recurring page queries per node without background goroutines.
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

type msgSaveReq struct {
	parentCtx context.Context
	marks     map[uint32]Watermark
	timeout   time.Duration
	batchSize int
}

type msgSaveResp struct {
	marks map[uint32]Watermark
	err   error
}

type watermarkWorker struct {
	act.Actor
	parent gen.PID
	store  Store
}

func (w *watermarkWorker) Init(...any) error { return nil }

func (w *watermarkWorker) HandleMessage(_ gen.PID, message any) error {
	req, ok := message.(msgSaveReq)
	if !ok {
		return nil
	}
	resp := msgSaveResp{marks: req.marks}
	defer func() { _ = w.Send(w.parent, resp) }()
	resp.err = saveBatches(req.parentCtx, w.store, req.marks, req.batchSize, req.timeout)
	return nil
}

// --- ScanWorker messages & actor ---

type msgScanPageReq struct {
	taskID     uint64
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
	marks        map[uint32]Watermark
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
	store   Store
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
		ctx, cancel := context.WithTimeout(parentCtx, req.timeout)
		marks, err := w.store.LoadWatermarks(ctx, req.shards)
		cancel()
		if err != nil {
			resp.err = err
			return nil
		}
		resp.marks = marks
		anchorCtx, cancel := context.WithTimeout(parentCtx, req.timeout)
		anchors, err := anchors(anchorCtx, w.store, req.shards)
		cancel()
		if err != nil {
			resp.err = err
			return nil
		}
		resp.anchors = anchors
	}

	scanCtx, cancel := context.WithTimeout(parentCtx, req.timeout)
	rows, next, err := recurringPage(scanCtx, w.store, req.shards, req.cursor, req.limit)
	cancel()
	if err != nil {
		resp.err = err
		return nil
	}

	compiled := make([]compiledRecurring, 0, len(rows))
	for _, job := range rows {
		cj, err := compileRecurring(job)
		if err != nil {
			resp.invalidCount++
			resp.invalidErr = err
			continue
		}
		compiled = append(compiled, cj)
	}
	resp.jobs = compiled
	resp.nextCursor = next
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
	requested    []uint32
	loadIDs      map[uint32]uint64
	result       []shardChanges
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
	slot       int64
	jobs       []OnceJob
	nextCursor *JobCursor
	err        error
}

type msgCompactReq struct {
	reqID      uint64
	kind       syncKind
	parentCtx  context.Context
	beforeSlot int64
	through    []ShardSyncCursor
	timeout    time.Duration
}

type msgCompactResp struct {
	worker gen.PID
	reqID  uint64
	kind   syncKind
	err    error
}

type syncWorker struct {
	act.Actor
	parent gen.PID
	store  Jobs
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
	res, err := changePage(ctx, w.store, req.shards, req.limit)
	if err != nil {
		resp.err = err
		return
	}
	resp.result = res
	if len(res) > 0 {
		resp.compiled = make(map[uint32][]compiledJobChange, len(res))
		for _, sc := range res {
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
		worker: w.PID(),
		reqID:  req.reqID,
		taskID: req.taskID,
		slot:   req.slot,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron once worker panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()

	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	rows, next, err := oncePage(ctx, w.store, req.slot, req.shards, req.cursor, req.limit)
	if err != nil {
		resp.err = err
		return
	}
	resp.jobs = rows
	resp.nextCursor = next
}

func (w *syncWorker) handleCompact(req msgCompactReq) {
	resp := msgCompactResp{
		worker: w.PID(),
		reqID:  req.reqID,
		kind:   req.kind,
	}
	defer func() {
		if r := recover(); r != nil {
			resp.err = fmt.Errorf("cron compact worker panic: %v", r)
		}
		_ = w.Send(w.parent, resp)
	}()
	ctx, cancel := context.WithTimeout(nonNilCtx(req.parentCtx), req.timeout)
	defer cancel()
	switch req.kind {
	case syncKindCompactOnce:
		resp.err = w.store.(OnceCompactor).CompactOnce(ctx, req.beforeSlot)
	case syncKindCompactChanges:
		resp.err = w.store.(ChangeCompactor).CompactChanges(ctx, req.through)
	}
}

// --- DispatchWorker messages & actor (Pull mode) ---

type msgDispatchWorkerReady struct {
	worker gen.PID
}

type msgDispatchBatchReq struct {
	parentCtx context.Context
	items     []DispatchItem
	deadline  time.Time
}

type msgDispatchBatchResp struct {
	worker   gen.PID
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
