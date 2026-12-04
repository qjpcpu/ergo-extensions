package cron

import (
	"context"
	"errors"

	"ergo.services/ergo/gen"
)

// DefaultTrigger delivers local process targets via process.Send and global actor route targets
// via RouteLocator.Locate (deduplicating lookups per unique target within a batch) + process.Send.
type DefaultTrigger struct {
	Batch bool
}

func (t DefaultTrigger) Fire(ctx context.Context, process gen.Process, locator RouteLocator, items []DispatchItem) (int, int, error) {
	if len(items) == 0 {
		return 0, 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, len(items), err
	}

	// Group by (TargetKind, Target) so each unique route key is looked up at most once per batch.
	type targetKey struct {
		kind   TargetKind
		target gen.Atom
	}
	order := make([]targetKey, 0, len(items))
	grouped := make(map[targetKey][]MessageTrigger)
	for _, item := range items {
		k := targetKey{kind: item.TargetKind, target: item.Target}
		if _, exists := grouped[k]; !exists {
			order = append(order, k)
		}
		grouped[k] = append(grouped[k], MessageTrigger{
			JobID:       item.JobID,
			Shard:       item.Shard,
			ScheduledAt: item.ScheduledAt,
			Once:        item.Once,
			Payload:     item.Payload,
		})
	}

	sent := 0
	failed := 0
	var lastErr error

	for _, k := range order {
		triggers := grouped[k]
		if err := ctx.Err(); err != nil {
			failed += len(triggers)
			lastErr = err
			continue
		}

		if k.kind == TargetLocalProcess {
			s, f, err := sendLocalTriggers(process, k.target, triggers, t.Batch)
			sent += s
			failed += f
			if err != nil {
				lastErr = err
			}
			continue
		}

		if locator == nil {
			failed += len(triggers)
			lastErr = errors.New("cron route locator is nil")
			continue
		}
		pid, found, err := locator.Locate(ctx, k.target)
		if err != nil {
			failed += len(triggers)
			lastErr = err
			continue
		}
		if !found {
			failed += len(triggers)
			lastErr = gen.ErrProcessUnknown
			continue
		}
		if err := ctx.Err(); err != nil {
			failed += len(triggers)
			lastErr = err
			continue
		}
		s, f, err := sendPIDTriggers(process, pid, triggers, t.Batch)
		sent += s
		failed += f
		if err != nil {
			lastErr = err
		}
	}

	return sent, failed, lastErr
}

func sendLocalTriggers(process gen.Process, target gen.Atom, triggers []MessageTrigger, batch bool) (int, int, error) {
	if batch {
		if err := process.Send(target, MessageTriggerBatch{Jobs: triggers}); err != nil {
			return 0, len(triggers), err
		}
		return len(triggers), 0, nil
	}
	sent := 0
	failed := 0
	var lastErr error
	for _, msg := range triggers {
		if err := process.Send(target, msg); err != nil {
			failed++
			lastErr = err
		} else {
			sent++
		}
	}
	return sent, failed, lastErr
}

func sendPIDTriggers(process gen.Process, pid gen.PID, triggers []MessageTrigger, batch bool) (int, int, error) {
	if batch {
		if err := process.Send(pid, MessageTriggerBatch{Jobs: triggers}); err != nil {
			return 0, len(triggers), err
		}
		return len(triggers), 0, nil
	}
	sent := 0
	failed := 0
	var lastErr error
	for _, msg := range triggers {
		if err := process.Send(pid, msg); err != nil {
			failed++
			lastErr = err
		} else {
			sent++
		}
	}
	return sent, failed, lastErr
}

// boundedDispatchQueue is a fixed-capacity ring buffer of DispatchItem owned exclusively by Scheduler.
type boundedDispatchQueue struct {
	buf   []DispatchItem
	head  int
	count int
	cap   int
}

func newBoundedDispatchQueue(capacity int) *boundedDispatchQueue {
	if capacity <= 0 {
		capacity = 1
	}
	return &boundedDispatchQueue{
		buf: make([]DispatchItem, capacity),
		cap: capacity,
	}
}

func (q *boundedDispatchQueue) Len() int {
	return q.count
}

// Push appends item if (q.count + inFlight) < q.cap. Returns false when at capacity.
func (q *boundedDispatchQueue) Push(item DispatchItem, inFlight int) bool {
	if q.count+inFlight >= q.cap {
		return false
	}
	tail := (q.head + q.count) % q.cap
	q.buf[tail] = item
	q.count++
	return true
}

// Clear discards all queued items and clears references for GC.
func (q *boundedDispatchQueue) Clear() {
	for i := 0; i < q.count; i++ {
		idx := (q.head + i) % q.cap
		q.buf[idx] = DispatchItem{}
	}
	q.head = 0
	q.count = 0
}

// PopBatch pops up to maxItems consecutive items with the same Once flag from the head of the queue,
// keeping FIFO order while allowing exact per-kind success accounting.
func (q *boundedDispatchQueue) PopBatch(maxItems int) []DispatchItem {
	if q.count == 0 || maxItems <= 0 {
		return nil
	}
	limit := q.count
	if limit > maxItems {
		limit = maxItems
	}
	kindOnce := q.buf[q.head].Once
	n := 0
	for n < limit {
		idx := (q.head + n) % q.cap
		if q.buf[idx].Once != kindOnce {
			break
		}
		n++
	}
	out := make([]DispatchItem, n)
	for i := 0; i < n; i++ {
		idx := (q.head + i) % q.cap
		out[i] = q.buf[idx]
		q.buf[idx] = DispatchItem{} // Clear references for GC.
	}
	q.head = (q.head + n) % q.cap
	q.count -= n
	return out
}
