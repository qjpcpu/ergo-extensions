package cron

import (
	"bytes"
	"time"

	"ergo.services/ergo/gen"
)

type shardState uint8

const (
	shardPendingLoad shardState = iota + 1
	shardScanning
	shardCatchingUp
	shardActive
)

// recurringEntry is a compact in-memory recurring job record stored in a dense slice.
type recurringEntry struct {
	id         string
	target     gen.Atom
	payload    []byte
	schedule   compiledSchedule
	nextSlot   int64
	heapIdx    int32 // -1 when not scheduled in heap
	targetKind TargetKind
}

// shardRuntime owns all scheduling state for a single logical shard on this node.
type shardRuntime struct {
	id                uint32
	state             shardState
	loadID            uint64
	lastSlot          int64 // Highest minute slot completely evaluated for this shard (-1 if none).
	flushedSlot       int64 // Highest minute slot acknowledged by storage for this shard (-1 if none).
	onceDoneSlot      int64 // Latest minute with a completed one-shot scan.
	onceRequestedSlot int64 // Latest minute requested for a one-shot scan.

	firstSlot    int64 // lower bound for a planned handoff before initial load completes
	handoff      bool
	retryAt      time.Time
	anchorCursor string
	syncCursor   string
	staging      map[string]compiledRecurring
	entries      []recurringEntry
	idToIdx      map[string]uint32
	heap         []uint32 // Binary min-heap of indices into entries, ordered by entries[idx].nextSlot.
}

func newShardRuntime(id uint32, lastSlot int64) *shardRuntime {
	return &shardRuntime{
		id:                id,
		state:             shardPendingLoad,
		lastSlot:          lastSlot,
		flushedSlot:       lastSlot,
		onceDoneSlot:      -1,
		onceRequestedSlot: -1,
	}
}

func (r *shardRuntime) beginScan(loadID uint64) {
	r.retryAt = time.Time{}
	r.state = shardScanning
	r.loadID = loadID
	r.anchorCursor = ""
	r.syncCursor = ""
	r.staging = make(map[string]compiledRecurring)
	r.entries = nil
	r.idToIdx = nil
	r.heap = nil
	r.onceDoneSlot = -1
	r.onceRequestedSlot = -1
}

func (r *shardRuntime) resetPendingLoad() {
	r.state = shardPendingLoad
	r.anchorCursor = ""
	r.syncCursor = ""
	r.staging = nil
	r.entries = nil
	r.idToIdx = nil
	r.heap = nil
	r.onceDoneSlot = -1
	r.onceRequestedSlot = -1
}

func (r *shardRuntime) addStaging(job compiledRecurring) {
	if r.staging == nil {
		r.staging = make(map[string]compiledRecurring)
	}
	r.staging[job.job.ID] = job
}

func (r *shardRuntime) deleteStaging(jobID string) {
	delete(r.staging, jobID)
}

func (r *shardRuntime) restore(w Watermark) {
	r.flushedSlot = max(r.flushedSlot, w.slot())
	if w.slot() < r.lastSlot {
		return
	}
	r.lastSlot = w.slot()
	r.handoff = w.handoff()
	if r.handoff {
		r.firstSlot = r.lastSlot + 1
	}
}

func (r *shardRuntime) workSlot(current int64) int64 {
	if r.handoff {
		return r.lastSlot + 1
	}
	return current
}

// activate builds the compact slice + min-heap from staging and transitions to shardActive.
// Only a planned transfer resumes the previous owner's incomplete minutes.
// Ordinary startup skips time spent offline.
func (r *shardRuntime) activate(currentSlot int64) {
	if r.lastSlot >= currentSlot {
		r.handoff = false
	} else if !r.handoff && r.firstSlot > 0 && r.firstSlot < currentSlot {
		// Loading can span a minute boundary. Cover the time assigned to us.
		r.lastSlot = max(r.lastSlot, r.firstSlot-1)
		r.handoff = true
	}
	startSlot := max(r.workSlot(currentSlot), r.lastSlot+1)
	afterSlot := startSlot - 1

	n := len(r.staging)
	r.entries = make([]recurringEntry, 0, n)
	r.idToIdx = make(map[string]uint32, n)
	r.heap = make([]uint32, 0, n)

	for _, cj := range r.staging {
		idx := uint32(len(r.entries))
		nextSlot, ok := cj.schedule.NextSlot(afterSlot)
		entry := recurringEntry{
			id:         cj.job.ID,
			target:     cj.job.Target,
			targetKind: cj.job.TargetKind,
			payload:    cj.job.Payload,
			schedule:   cj.schedule,
			nextSlot:   nextSlot,
			heapIdx:    -1,
		}
		r.entries = append(r.entries, entry)
		r.idToIdx[cj.job.ID] = idx
		if ok {
			pos := int32(len(r.heap))
			r.entries[idx].heapIdx = pos
			r.heap = append(r.heap, idx)
		}
	}
	// Release staging map immediately.
	r.staging = nil

	// Floyd's O(N) heapify.
	for i := len(r.heap)/2 - 1; i >= 0; i-- {
		r.siftDown(i)
	}
	r.state = shardActive
	if r.lastSlot >= currentSlot {
		r.onceDoneSlot = r.lastSlot
		r.onceRequestedSlot = r.lastSlot
	}
}

func (r *shardRuntime) jobCount() int {
	if r.state == shardActive {
		return len(r.entries)
	}
	return len(r.staging)
}

// upsertActive inserts or updates a recurring job in an active shard.
// Per design contract, mid-minute upserts take effect starting strictly after max(SlotOf(now), lastSlot).
func (r *shardRuntime) upsertActive(cj compiledRecurring, now time.Time) {
	afterSlot := SlotOf(now)
	if r.lastSlot > afterSlot {
		afterSlot = r.lastSlot
	}
	nextSlot, ok := cj.schedule.NextSlot(afterSlot)
	if idx, exists := r.idToIdx[cj.job.ID]; exists {
		e := &r.entries[idx]
		e.target = cj.job.Target
		e.targetKind = cj.job.TargetKind
		e.payload = cj.job.Payload
		e.schedule = cj.schedule
		if ok {
			e.nextSlot = nextSlot
			if e.heapIdx >= 0 {
				r.fixHeap(int(e.heapIdx))
			} else {
				r.heapPush(idx)
			}
		} else if e.heapIdx >= 0 {
			r.heapRemove(int(e.heapIdx))
		}
		return
	}

	idx := uint32(len(r.entries))
	r.entries = append(r.entries, recurringEntry{
		id:         cj.job.ID,
		target:     cj.job.Target,
		targetKind: cj.job.TargetKind,
		payload:    cj.job.Payload,
		schedule:   cj.schedule,
		nextSlot:   nextSlot,
		heapIdx:    -1,
	})
	if r.idToIdx == nil {
		r.idToIdx = make(map[string]uint32)
	}
	r.idToIdx[cj.job.ID] = idx
	if ok {
		r.heapPush(idx)
	}
}

func (r *shardRuntime) deleteActive(jobID string) {
	idx, exists := r.idToIdx[jobID]
	if !exists {
		return
	}
	delete(r.idToIdx, jobID)
	if hi := r.entries[idx].heapIdx; hi >= 0 {
		r.heapRemove(int(hi))
	}
	last := uint32(len(r.entries) - 1)
	if idx != last {
		moved := r.entries[last]
		r.entries[idx] = moved
		r.idToIdx[moved.id] = idx
		if moved.heapIdx >= 0 {
			r.heap[moved.heapIdx] = idx
		}
	}
	r.entries[last] = recurringEntry{} // Clear references for GC.
	r.entries = r.entries[:last]
}

// skipBefore fast-forwards all heap entries with nextSlot < targetSlot without firing them (Skip policy).
func (r *shardRuntime) skipBefore(targetSlot int64) int {
	skipped := 0
	afterSlot := targetSlot - 1
	for len(r.heap) > 0 {
		idx := r.heap[0]
		e := &r.entries[idx]
		if e.nextSlot >= targetSlot {
			break
		}
		skipped++
		if next, ok := e.schedule.NextSlot(afterSlot); ok {
			e.nextSlot = next
			r.siftDown(0)
		} else {
			r.heapRemove(0)
		}
	}
	return skipped
}

// hasDueAt reports whether the heap still contains any entry with nextSlot <= slot.
func (r *shardRuntime) hasDueAt(slot int64) bool {
	return len(r.heap) > 0 && r.entries[r.heap[0]].nextSlot <= slot
}

// popDueBatch pops up to limit entries due at slot (skipping any < slot under Skip policy),
// reschedules each recurring entry in place with zero heap allocations, and appends due items to dst.
func (r *shardRuntime) popDueBatch(slot int64, limit int, dst []DispatchItem) []DispatchItem {
	slotTime := SlotTime(slot)
	popped := 0
	for len(r.heap) > 0 && popped < limit {
		idx := r.heap[0]
		e := &r.entries[idx]
		if e.nextSlot > slot {
			break
		}
		if e.nextSlot < slot {
			// Skip missed past slots without firing.
			if next, ok := e.schedule.NextSlot(slot - 1); ok {
				e.nextSlot = next
				r.siftDown(0)
			} else {
				r.heapRemove(0)
			}
			continue
		}
		var payload []byte
		if len(e.payload) > 0 {
			payload = bytes.Clone(e.payload)
		}
		dst = append(dst, DispatchItem{
			JobID:       e.id,
			Shard:       r.id,
			TargetKind:  e.targetKind,
			Target:      e.target,
			ScheduledAt: slotTime,
			Once:        false,
			Payload:     payload,
		})
		popped++
		if next, ok := e.schedule.NextSlot(slot); ok {
			e.nextSlot = next
			r.siftDown(0)
		} else {
			r.heapRemove(0)
		}
	}
	return dst
}

// tryCompleteSlot advances lastSlot to slot if and only if all recurring AND one-shot work for slot is done.
func (r *shardRuntime) tryCompleteSlot(slot int64) bool {
	if r.state != shardActive || r.lastSlot >= slot {
		return false
	}
	if r.hasDueAt(slot) {
		return false
	}
	if r.onceDoneSlot < slot {
		return false
	}
	r.lastSlot = slot
	return true
}

func (r *shardRuntime) heapPush(idx uint32) {
	pos := len(r.heap)
	r.heap = append(r.heap, idx)
	r.entries[idx].heapIdx = int32(pos)
	r.siftUp(pos)
}

func (r *shardRuntime) heapRemove(pos int) {
	last := len(r.heap) - 1
	removedIdx := r.heap[pos]
	r.entries[removedIdx].heapIdx = -1
	if pos != last {
		movedIdx := r.heap[last]
		r.heap[pos] = movedIdx
		r.entries[movedIdx].heapIdx = int32(pos)
		r.heap = r.heap[:last]
		r.fixHeap(pos)
		return
	}
	r.heap = r.heap[:last]
}

func (r *shardRuntime) fixHeap(pos int) {
	if !r.siftDown(pos) {
		r.siftUp(pos)
	}
}

func (r *shardRuntime) siftUp(pos int) {
	for pos > 0 {
		parent := (pos - 1) / 2
		if r.entries[r.heap[pos]].nextSlot >= r.entries[r.heap[parent]].nextSlot {
			break
		}
		r.swapHeap(pos, parent)
		pos = parent
	}
}

func (r *shardRuntime) siftDown(pos int) bool {
	start := pos
	n := len(r.heap)
	for {
		left := 2*pos + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && r.entries[r.heap[right]].nextSlot < r.entries[r.heap[left]].nextSlot {
			smallest = right
		}
		if r.entries[r.heap[smallest]].nextSlot >= r.entries[r.heap[pos]].nextSlot {
			break
		}
		r.swapHeap(pos, smallest)
		pos = smallest
	}
	return pos > start
}

func (r *shardRuntime) swapHeap(i, j int) {
	r.heap[i], r.heap[j] = r.heap[j], r.heap[i]
	r.entries[r.heap[i]].heapIdx = int32(i)
	r.entries[r.heap[j]].heapIdx = int32(j)
}
