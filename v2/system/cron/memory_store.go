package cron

import (
	"bytes"
	"context"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
)

type memShardSeq struct {
	lastSeq uint64
	minSeq  uint64
	changes map[string]uint64 // jobID -> latest seq (coalesces multiple edits of same jobID)
}

// MemoryStoreMetrics counts storage calls for testing and performance verification.
type MemoryStoreMetrics struct {
	LoadWatermarksCalls, SaveWatermarksCalls atomic.Int64
	RecurringCalls, OnceCalls, ChangesCalls  atomic.Int64
	CompactOnceCalls                         atomic.Int64
	CompactChangesCalls                      atomic.Int64
}

// MemoryStore implements Store for single-process use.
type MemoryStore struct {
	mu               sync.RWMutex
	compactBatchSize int

	marks     map[uint32]Watermark
	recurring map[uint32]map[string]RecurringJob
	seq       map[uint32]*memShardSeq
	once      map[int64]map[uint32]map[string]OnceJob

	Metrics MemoryStoreMetrics
}

// NewMemoryStore creates an in-memory cron Store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		compactBatchSize: 2000,
		marks:            make(map[uint32]Watermark),
		recurring:        make(map[uint32]map[string]RecurringJob),
		seq:              make(map[uint32]*memShardSeq),
		once:             make(map[int64]map[uint32]map[string]OnceJob),
	}
}

// WithCompactBatchSize configures the per-call limit used by CompactChanges.
func (s *MemoryStore) WithCompactBatchSize(limit int) *MemoryStore {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit > 0 {
		s.compactBatchSize = limit
	}
	return s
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

func (s *MemoryStore) LoadWatermarks(ctx context.Context, shards []uint32) (map[uint32]Watermark, error) {
	s.Metrics.LoadWatermarksCalls.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()
	marks := make(map[uint32]Watermark, len(shards))
	for _, id := range shards {
		if w, ok := s.marks[id]; ok {
			marks[id] = w
		}
	}
	return marks, ctx.Err()
}

func (s *MemoryStore) SaveWatermarks(ctx context.Context, marks map[uint32]Watermark) error {
	s.Metrics.SaveWatermarksCalls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	for id, w := range marks {
		if old, ok := s.marks[id]; !ok || old < w {
			s.marks[id] = w
		}
	}
	return nil
}

func (s *MemoryStore) Recurring(ctx context.Context, shards []uint32, after *JobCursor, n int) ([]RecurringJob, error) {
	s.Metrics.RecurringCalls.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return memoryPage(ctx, s.recurring, shards, after, n, func(j RecurringJob) RecurringJob { j.Payload = bytes.Clone(j.Payload); return j })
}

func (s *MemoryStore) Once(ctx context.Context, slot int64, shards []uint32, after *JobCursor, n int) ([]OnceJob, error) {
	s.Metrics.OnceCalls.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return memoryPage(ctx, s.once[slot], shards, after, n, func(j OnceJob) OnceJob { j.Payload = bytes.Clone(j.Payload); return j })
}

func memoryPage[T any](ctx context.Context, data map[uint32]map[string]T, shards []uint32, after *JobCursor, n int, clone func(T) T) ([]T, error) {
	var jobs []T
	for _, shard := range shards {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if after != nil && shard < after.Shard {
			continue
		}
		bucket := data[shard]
		ids := make([]string, 0, len(bucket))
		for id := range bucket {
			if after == nil || shard != after.Shard || id > after.JobID {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		for _, id := range ids {
			jobs = append(jobs, clone(bucket[id]))
			if len(jobs) == n {
				return jobs, nil
			}
		}
	}
	return jobs, nil
}

type seqEntry struct {
	seq   uint64
	jobID string
}

func (s *MemoryStore) Changes(ctx context.Context, cursors []ShardSyncCursor, n int) ([]Bound, []ChangeRow, error) {
	s.Metrics.ChangesCalls.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()
	bounds := make([]Bound, 0, len(cursors))
	var rows []ChangeRow
	for _, sc := range cursors {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		st := s.seq[sc.Shard]
		if st == nil {
			st = &memShardSeq{}
		}
		cur, err := parseSeqCursor(sc.Cursor)
		expired := sc.Cursor != "" && (err != nil || cur < st.minSeq || cur > st.lastSeq)
		bounds = append(bounds, Bound{Shard: sc.Shard, Head: strconv.FormatUint(st.lastSeq, 10), Expired: expired})
		if expired || sc.Cursor == "" || cur == st.lastSeq || len(rows) >= n {
			continue
		}
		var entries []seqEntry
		for id, seq := range st.changes {
			if seq > cur {
				entries = append(entries, seqEntry{seq, id})
			}
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].seq < entries[j].seq })
		for _, e := range entries[:min(n-len(rows), len(entries))] {
			change := JobChange{Type: JobChangeDelete, JobID: e.jobID}
			if j, ok := s.recurring[sc.Shard][e.jobID]; ok {
				j.Payload = bytes.Clone(j.Payload)
				change = JobChange{Type: JobChangeUpsert, Job: j}
			}
			rows = append(rows, ChangeRow{Shard: sc.Shard, Cursor: strconv.FormatUint(e.seq, 10), Change: change})
		}
	}
	return bounds, rows, nil
}

// CompactOnce implements OnceCompactor by deleting every one-shot job older than beforeSlot.
func (s *MemoryStore) CompactOnce(ctx context.Context, beforeSlot int64) error {
	s.Metrics.CompactOnceCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for slot := range s.once {
		if slot < beforeSlot {
			delete(s.once, slot)
		}
	}
	return nil
}

// CompactChanges reclaims a bounded prefix across the batch.
func (s *MemoryStore) CompactChanges(ctx context.Context, through []ShardSyncCursor) error {
	s.Metrics.CompactChangesCalls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	remaining := s.compactBatchSize
	for _, sc := range through {
		if err := ctx.Err(); err != nil {
			return err
		}
		upTo, err := parseSeqCursor(sc.Cursor)
		if err != nil {
			return err
		}
		st := s.seq[sc.Shard]
		if st == nil || upTo <= st.minSeq {
			continue
		}
		var entries []seqEntry
		for id, seq := range st.changes {
			if seq <= upTo {
				entries = append(entries, seqEntry{seq, id})
			}
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].seq < entries[j].seq })
		for _, e := range entries {
			delete(st.changes, e.jobID)
			st.minSeq = e.seq
			remaining--
			if remaining == 0 {
				return nil
			}
		}
	}
	return nil
}

func parseSeqCursor(cursor string) (uint64, error) {
	if cursor == "" {
		return 0, nil
	}
	return strconv.ParseUint(cursor, 10, 64)
}
