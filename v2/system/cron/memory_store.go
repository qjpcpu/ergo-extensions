package cron

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type memSession struct {
	expiresAt time.Time
	renewSeq  uint64
}

type memShardLease struct {
	owner    string
	lastSlot int64
}

type memShardSeq struct {
	lastSeq uint64
	minSeq  uint64
	changes map[string]uint64 // jobID -> latest seq (coalesces multiple edits of same jobID)
}

// MemoryStoreMetrics counts storage calls for testing and performance verification.
type MemoryStoreMetrics struct {
	TouchSessionCalls   atomic.Int64
	CloseSessionCalls   atomic.Int64
	AcquireShardsCalls  atomic.Int64
	AdvanceSlotsCalls   atomic.Int64
	ReleaseShardsCalls  atomic.Int64
	AnchorShardsCalls   atomic.Int64
	ScanRecurringCalls  atomic.Int64
	PollChangesCalls    atomic.Int64
	ScanDueOnceCalls    atomic.Int64
	CompactOnceCalls    atomic.Int64
	CompactChangesCalls atomic.Int64
}

// MemoryStore is a concurrent-safe in-memory implementation of Store and CompactableStore.
// It mirrors the exact concurrency, cursor, and session semantics of the reference SQL contract.
type MemoryStore struct {
	mu               sync.RWMutex
	clock            func() time.Time
	compactBatchSize int

	sessions  map[string]memSession
	leases    map[uint32]memShardLease
	recurring map[uint32]map[string]RecurringJob
	seq       map[uint32]*memShardSeq
	once      map[int64]map[uint32]map[string]OnceJob

	Metrics MemoryStoreMetrics
}

// NewMemoryStore creates an in-memory cron Store backed by time.Now.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		clock:            func() time.Time { return time.Now().UTC() },
		compactBatchSize: 2000,
		sessions:         make(map[string]memSession),
		leases:           make(map[uint32]memShardLease),
		recurring:        make(map[uint32]map[string]RecurringJob),
		seq:              make(map[uint32]*memShardSeq),
		once:             make(map[int64]map[uint32]map[string]OnceJob),
	}
}

// WithClock overrides the store's server clock (for deterministic testing).
func (s *MemoryStore) WithClock(fn func() time.Time) *MemoryStore {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fn != nil {
		s.clock = fn
	}
	return s
}

// WithCompactBatchSize configures the per-call compaction limit used by CompactOnce/CompactChanges.
func (s *MemoryStore) WithCompactBatchSize(limit int) *MemoryStore {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit > 0 {
		s.compactBatchSize = limit
	}
	return s
}

func (s *MemoryStore) now() time.Time {
	if s.clock == nil {
		return time.Now().UTC()
	}
	return s.clock().UTC()
}

func (s *MemoryStore) getOrCreateSeqLocked(shard uint32) *memShardSeq {
	st := s.seq[shard]
	if st == nil {
		st = &memShardSeq{changes: make(map[string]uint64)}
		s.seq[shard] = st
	}
	return st
}

// UpsertRecurring inserts or updates a recurring job and advances the shard change sequence.
func (s *MemoryStore) UpsertRecurring(job RecurringJob) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.upsertRecurringLocked(job)
}

func (s *MemoryStore) upsertRecurringLocked(job RecurringJob) uint64 {
	if len(job.Payload) > 0 {
		job.Payload = bytes.Clone(job.Payload)
	} else {
		job.Payload = nil
	}
	shardJobs := s.recurring[job.Shard]
	if shardJobs == nil {
		shardJobs = make(map[string]RecurringJob)
		s.recurring[job.Shard] = shardJobs
	}
	shardJobs[job.ID] = job
	st := s.getOrCreateSeqLocked(job.Shard)
	st.lastSeq++
	st.changes[job.ID] = st.lastSeq
	return st.lastSeq
}

// SeedRecurring inserts recurring jobs directly without touching change sequences,
// simulating pre-imported database rows before scheduler startup.
func (s *MemoryStore) SeedRecurring(jobs ...RecurringJob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, job := range jobs {
		if len(job.Payload) > 0 {
			job.Payload = bytes.Clone(job.Payload)
		} else {
			job.Payload = nil
		}
		shardJobs := s.recurring[job.Shard]
		if shardJobs == nil {
			shardJobs = make(map[string]RecurringJob)
			s.recurring[job.Shard] = shardJobs
		}
		shardJobs[job.ID] = job
	}
}

// DeleteRecurring physically deletes a recurring job and records a delete change sequence.
func (s *MemoryStore) DeleteRecurring(shard uint32, jobID string) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if shardJobs := s.recurring[shard]; shardJobs != nil {
		delete(shardJobs, jobID)
		if len(shardJobs) == 0 {
			delete(s.recurring, shard)
		}
	}
	st := s.getOrCreateSeqLocked(shard)
	st.lastSeq++
	st.changes[jobID] = st.lastSeq
	return st.lastSeq
}

// PutOnce inserts or overwrites a one-shot job in its (Slot, Shard, ID) bucket.
func (s *MemoryStore) PutOnce(job OnceJob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(job.Payload) > 0 {
		job.Payload = bytes.Clone(job.Payload)
	} else {
		job.Payload = nil
	}
	slotMap := s.once[job.Slot]
	if slotMap == nil {
		slotMap = make(map[uint32]map[string]OnceJob)
		s.once[job.Slot] = slotMap
	}
	shardMap := slotMap[job.Shard]
	if shardMap == nil {
		shardMap = make(map[string]OnceJob)
		slotMap[job.Shard] = shardMap
	}
	shardMap[job.ID] = job
}

// DeleteOnce removes a one-shot job by its primary key (Slot, Shard, ID).
func (s *MemoryStore) DeleteOnce(slot int64, shard uint32, jobID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slotMap := s.once[slot]
	if slotMap == nil {
		return
	}
	shardMap := slotMap[shard]
	if shardMap == nil {
		return
	}
	delete(shardMap, jobID)
	if len(shardMap) == 0 {
		delete(slotMap, shard)
	}
	if len(slotMap) == 0 {
		delete(s.once, slot)
	}
}

// OnceCount returns total stored one-shot jobs across all slots.
func (s *MemoryStore) OnceCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	total := 0
	for _, slotMap := range s.once {
		for _, shardMap := range slotMap {
			total += len(shardMap)
		}
	}
	return total
}

// ChangeLogCount returns total entries in the change log for shard.
func (s *MemoryStore) ChangeLogCount(shard uint32) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.seq[shard]
	if st == nil {
		return 0
	}
	return len(st.changes)
}

// ShardStateSnapshot returns the persisted owner and last_slot for shard (for test assertions).
func (s *MemoryStore) ShardStateSnapshot(shard uint32) (owner string, lastSlot int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	lease, ok := s.leases[shard]
	if !ok {
		return "", -1
	}
	return lease.owner, lease.lastSlot
}

// TouchSession implements LeaseStore.
func (s *MemoryStore) TouchSession(ctx context.Context, owner string, ttl time.Duration, create bool) (TouchSessionResult, error) {
	s.Metrics.TouchSessionCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return TouchSessionResult{}, err
	}
	if owner == "" || ttl <= 0 {
		return TouchSessionResult{}, fmt.Errorf("invalid session parameters")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	if create {
		s.sessions[owner] = memSession{
			expiresAt: now.Add(ttl),
			renewSeq:  1,
		}
		// Cleanup sessions expired more than 24h ago.
		cutoff := now.Add(-24 * time.Hour)
		cleaned := 0
		for k, sess := range s.sessions {
			if k != owner && sess.expiresAt.Before(cutoff) {
				delete(s.sessions, k)
				cleaned++
				if cleaned >= 100 {
					break
				}
			}
		}
	} else {
		sess, ok := s.sessions[owner]
		if !ok || !sess.expiresAt.After(now) {
			return TouchSessionResult{}, ErrSessionLost
		}
		sess.expiresAt = now.Add(ttl)
		sess.renewSeq++
		s.sessions[owner] = sess
	}

	active := make([]string, 0, len(s.sessions))
	for k, sess := range s.sessions {
		if sess.expiresAt.After(now) {
			active = append(active, k)
		}
	}
	sort.Strings(active)
	return TouchSessionResult{
		ValidFor:     ttl,
		ActiveOwners: active,
	}, nil
}

// CloseSession implements LeaseStore.
func (s *MemoryStore) CloseSession(ctx context.Context, owner string) error {
	s.Metrics.CloseSessionCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, owner)
	return nil
}

// AcquireShards implements LeaseStore.
func (s *MemoryStore) AcquireShards(ctx context.Context, owner string, shards []uint32) ([]AcquiredShard, error) {
	s.Metrics.AcquireShardsCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(shards) == 0 {
		return nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	sess, ok := s.sessions[owner]
	if !ok || !sess.expiresAt.After(now) {
		return nil, ErrSessionLost
	}

	acquired := make([]AcquiredShard, 0, len(shards))
	for _, shard := range shards {
		lease, exists := s.leases[shard]
		if !exists {
			lease = memShardLease{owner: "", lastSlot: -1}
		}
		if lease.owner == owner {
			acquired = append(acquired, AcquiredShard{Shard: shard, LastSlot: lease.lastSlot})
			continue
		}
		claimable := lease.owner == ""
		if !claimable {
			other, alive := s.sessions[lease.owner]
			if !alive || !other.expiresAt.After(now) {
				claimable = true
			}
		}
		if claimable {
			lease.owner = owner
			s.leases[shard] = lease
			acquired = append(acquired, AcquiredShard{Shard: shard, LastSlot: lease.lastSlot})
		}
	}
	return acquired, nil
}

// AdvanceSlots implements LeaseStore.
func (s *MemoryStore) AdvanceSlots(ctx context.Context, owner string, shards []uint32, slot int64) error {
	s.Metrics.AdvanceSlotsCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(shards) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, shard := range shards {
		lease, ok := s.leases[shard]
		if !ok || lease.owner != owner {
			continue
		}
		if slot > lease.lastSlot {
			lease.lastSlot = slot
			s.leases[shard] = lease
		}
	}
	return nil
}

// ReleaseShards implements LeaseStore.
func (s *MemoryStore) ReleaseShards(ctx context.Context, owner string, shards []uint32, slot int64) error {
	s.Metrics.ReleaseShardsCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(shards) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, shard := range shards {
		lease, ok := s.leases[shard]
		if !ok || lease.owner != owner {
			continue
		}
		lease.owner = ""
		if slot > lease.lastSlot {
			lease.lastSlot = slot
		}
		s.leases[shard] = lease
	}
	return nil
}

// AnchorShards implements RecurringStore.
func (s *MemoryStore) AnchorShards(ctx context.Context, shards []uint32) (map[uint32]string, error) {
	s.Metrics.AnchorShardsCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	anchors := make(map[uint32]string, len(shards))
	for _, shard := range shards {
		if st := s.seq[shard]; st != nil {
			anchors[shard] = strconv.FormatUint(st.lastSeq, 10)
		} else {
			anchors[shard] = "0"
		}
	}
	return anchors, nil
}

// ScanRecurring implements RecurringStore.
func (s *MemoryStore) ScanRecurring(ctx context.Context, req ScanRecurringRequest) (ScanRecurringResult, error) {
	s.Metrics.ScanRecurringCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return ScanRecurringResult{}, err
	}
	if len(req.Shards) == 0 {
		return ScanRecurringResult{}, nil
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 2000
	}

	shards := append([]uint32(nil), req.Shards...)
	sort.Slice(shards, func(i, j int) bool { return shards[i] < shards[j] })

	s.mu.RLock()
	defer s.mu.RUnlock()

	jobs := make([]RecurringJob, 0, min(limit, 256))
	var nextCursor *JobCursor

	for _, shard := range shards {
		if req.Cursor != nil && shard < req.Cursor.Shard {
			continue
		}
		shardMap := s.recurring[shard]
		if len(shardMap) == 0 {
			continue
		}
		ids := make([]string, 0, len(shardMap))
		for id := range shardMap {
			if req.Cursor != nil && shard == req.Cursor.Shard && id <= req.Cursor.JobID {
				continue
			}
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			if len(jobs) == limit {
				last := jobs[len(jobs)-1]
				nextCursor = &JobCursor{Shard: last.Shard, JobID: last.ID}
				return ScanRecurringResult{Jobs: jobs, NextCursor: nextCursor}, nil
			}
			job := shardMap[id]
			if len(job.Payload) > 0 {
				job.Payload = bytes.Clone(job.Payload)
			}
			jobs = append(jobs, job)
		}
	}
	return ScanRecurringResult{Jobs: jobs, NextCursor: nil}, nil
}

// PollRecurringChanges implements RecurringStore.
func (s *MemoryStore) PollRecurringChanges(ctx context.Context, req PollChangesRequest) (PollChangesResult, error) {
	s.Metrics.PollChangesCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return PollChangesResult{}, err
	}
	if len(req.Shards) == 0 {
		return PollChangesResult{}, nil
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 2000
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	type seqEntry struct {
		seq   uint64
		jobID string
	}

	var out []ShardChanges
	for _, sc := range req.Shards {
		curSeq, err := parseSeqCursor(sc.Cursor)
		if err != nil {
			out = append(out, ShardChanges{Shard: sc.Shard, ResyncRequired: true})
			continue
		}
		st := s.seq[sc.Shard]
		if st == nil {
			if curSeq > 0 {
				out = append(out, ShardChanges{Shard: sc.Shard, ResyncRequired: true})
			}
			continue
		}
		if curSeq < st.minSeq || curSeq > st.lastSeq {
			out = append(out, ShardChanges{Shard: sc.Shard, ResyncRequired: true})
			continue
		}
		if curSeq == st.lastSeq {
			continue
		}

		entries := make([]seqEntry, 0)
		for jobID, seq := range st.changes {
			if seq > curSeq {
				entries = append(entries, seqEntry{seq: seq, jobID: jobID})
			}
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].seq < entries[j].seq })

		hasMore := false
		if len(entries) > limit {
			entries = entries[:limit]
			hasMore = true
		}

		changes := make([]JobChange, 0, len(entries))
		shardJobs := s.recurring[sc.Shard]
		for _, e := range entries {
			if job, exists := shardJobs[e.jobID]; exists {
				if len(job.Payload) > 0 {
					job.Payload = bytes.Clone(job.Payload)
				}
				changes = append(changes, JobChange{Type: JobChangeUpsert, Job: job})
			} else {
				changes = append(changes, JobChange{Type: JobChangeDelete, JobID: e.jobID})
			}
		}

		// When a page is not full, advance cursor to snapshot's lastSeq to skip seq gaps cleanly.
		nextSeq := st.lastSeq
		if hasMore {
			nextSeq = entries[len(entries)-1].seq
		}
		out = append(out, ShardChanges{
			Shard:      sc.Shard,
			Changes:    changes,
			NextCursor: strconv.FormatUint(nextSeq, 10),
			HasMore:    hasMore,
		})
	}
	return PollChangesResult{Shards: out}, nil
}

// ScanDueOnce implements OnceStore.
func (s *MemoryStore) ScanDueOnce(ctx context.Context, req ScanDueOnceRequest) (ScanDueOnceResult, error) {
	s.Metrics.ScanDueOnceCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return ScanDueOnceResult{}, err
	}
	if len(req.Shards) == 0 {
		return ScanDueOnceResult{}, nil
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 2000
	}

	shards := append([]uint32(nil), req.Shards...)
	sort.Slice(shards, func(i, j int) bool { return shards[i] < shards[j] })

	s.mu.RLock()
	defer s.mu.RUnlock()

	slotMap := s.once[req.Slot]
	if len(slotMap) == 0 {
		return ScanDueOnceResult{}, nil
	}

	jobs := make([]OnceJob, 0, min(limit, 256))
	for _, shard := range shards {
		if req.Cursor != nil && shard < req.Cursor.Shard {
			continue
		}
		shardMap := slotMap[shard]
		if len(shardMap) == 0 {
			continue
		}
		ids := make([]string, 0, len(shardMap))
		for id := range shardMap {
			if req.Cursor != nil && shard == req.Cursor.Shard && id <= req.Cursor.JobID {
				continue
			}
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			if len(jobs) == limit {
				last := jobs[len(jobs)-1]
				return ScanDueOnceResult{
					Jobs:       jobs,
					NextCursor: &JobCursor{Shard: last.Shard, JobID: last.ID},
				}, nil
			}
			job := shardMap[id]
			if len(job.Payload) > 0 {
				job.Payload = bytes.Clone(job.Payload)
			}
			jobs = append(jobs, job)
		}
	}
	return ScanDueOnceResult{Jobs: jobs, NextCursor: nil}, nil
}

// CompactOnce implements CompactableStore.
func (s *MemoryStore) CompactOnce(ctx context.Context, beforeSlot int64) error {
	s.Metrics.CompactOnceCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	slots := make([]int64, 0)
	for slot := range s.once {
		if slot < beforeSlot {
			slots = append(slots, slot)
		}
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })

	remaining := s.compactBatchSize
	for _, slot := range slots {
		if remaining <= 0 {
			break
		}
		slotMap := s.once[slot]
		for shard, shardMap := range slotMap {
			for id := range shardMap {
				delete(shardMap, id)
				remaining--
				if remaining <= 0 {
					break
				}
			}
			if len(shardMap) == 0 {
				delete(slotMap, shard)
			}
			if remaining <= 0 {
				break
			}
		}
		if len(slotMap) == 0 {
			delete(s.once, slot)
		}
	}
	return nil
}

// CompactChanges implements CompactableStore.
func (s *MemoryStore) CompactChanges(ctx context.Context, shard uint32, appliedCursor string) error {
	s.Metrics.CompactChangesCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}
	upToSeq, err := parseSeqCursor(appliedCursor)
	if err != nil || upToSeq == 0 {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.seq[shard]
	if st == nil || len(st.changes) == 0 {
		return nil
	}

	type seqEntry struct {
		seq   uint64
		jobID string
	}
	candidates := make([]seqEntry, 0)
	for jobID, seq := range st.changes {
		if seq <= upToSeq {
			candidates = append(candidates, seqEntry{seq: seq, jobID: jobID})
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].seq < candidates[j].seq })
	if len(candidates) > s.compactBatchSize {
		candidates = candidates[:s.compactBatchSize]
	}
	actualMaxSeq := candidates[len(candidates)-1].seq
	for _, c := range candidates {
		delete(st.changes, c.jobID)
	}
	if actualMaxSeq > st.minSeq {
		st.minSeq = actualMaxSeq
	}
	return nil
}

func parseSeqCursor(cursor string) (uint64, error) {
	if cursor == "" {
		return 0, nil
	}
	return strconv.ParseUint(cursor, 10, 64)
}
