package cron

import (
	"fmt"
	"testing"
	"time"
)

func TestShardRuntimeHalfBatchAndSlotCompletion(t *testing.T) {
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	slot := SlotOf(now)

	rt := newShardRuntime(7, slot-1)
	rt.beginScan(1)
	for i := 0; i < 3000; i++ {
		cj, err := compileRecurring(RecurringJob{
			ID:       fmt.Sprintf("job-%04d", i),
			Shard:    7,
			Schedule: "* * * * *",
			Target:   "worker",
			Payload:  []byte("immutable"),
		})
		if err != nil {
			t.Fatal(err)
		}
		rt.addStaging(cj)
	}
	rt.activate(slot)

	// Mark once scan done for slot to isolate recurring half-batch check.
	rt.onceDoneSlot = slot

	// Drain first 2000 out of 3000 due items.
	batch1 := rt.popDueBatch(slot, 2000, nil)
	if len(batch1) != 2000 {
		t.Fatalf("batch1 len=%d want 2000", len(batch1))
	}
	// Mutating received payload must not corrupt internal job payload.
	batch1[0].Payload[0] = 'X'

	if !rt.hasDueAt(slot) {
		t.Fatal("expected 1000 items still due at slot")
	}
	if rt.tryCompleteSlot(slot) {
		t.Fatal("lastSlot must NOT advance while items remain due at slot")
	}
	if rt.lastSlot != slot-1 {
		t.Fatalf("lastSlot=%d want %d", rt.lastSlot, slot-1)
	}

	// Drain remaining 1000.
	batch2 := rt.popDueBatch(slot, 2000, nil)
	if len(batch2) != 1000 {
		t.Fatalf("batch2 len=%d want 1000", len(batch2))
	}
	if rt.hasDueAt(slot) {
		t.Fatal("expected no more items due at slot")
	}
	if !rt.tryCompleteSlot(slot) || rt.lastSlot != slot || rt.lastSlot <= rt.flushedSlot {
		t.Fatalf("expected slot %d to complete unflushed, got lastSlot=%d flushedSlot=%d", slot, rt.lastSlot, rt.flushedSlot)
	}

	// Next minute: verify mutated payload from batch1 did not corrupt recurring entry.
	nextBatch := rt.popDueBatch(slot+1, 10, nil)
	if len(nextBatch) != 10 {
		t.Fatalf("nextBatch len=%d want 10", len(nextBatch))
	}
	for _, item := range nextBatch {
		if string(item.Payload) != "immutable" {
			t.Fatalf("payload mutated across ticks: got %q", string(item.Payload))
		}
	}
}

func TestShardRuntimeSkipRolloverAndMidMinuteUpsert(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	slot0 := SlotOf(t0)

	rt := newShardRuntime(1, slot0-1)
	rt.beginScan(1)
	cj, _ := compileRecurring(RecurringJob{
		ID:       "every-min",
		Shard:    1,
		Schedule: "* * * * *",
		Target:   "worker",
	})
	rt.addStaging(cj)
	rt.activate(slot0)

	// Fast-forward 5 minutes under Skip without firing slot0..slot0+4.
	skipped := rt.skipBefore(slot0 + 5)
	if skipped != 1 {
		t.Fatalf("skipped=%d want 1", skipped)
	}
	if rt.entries[0].nextSlot != slot0+5 {
		t.Fatalf("nextSlot=%d want %d", rt.entries[0].nextSlot, slot0+5)
	}

	// Complete slot0+5.
	rt.onceDoneSlot = slot0 + 5
	items := rt.popDueBatch(slot0+5, 10, nil)
	if len(items) != 1 || !items[0].ScheduledAt.Equal(SlotTime(slot0+5)) {
		t.Fatalf("unexpected popped items: %+v", items)
	}
	if !rt.tryCompleteSlot(slot0 + 5) {
		t.Fatal("expected slot0+5 to complete")
	}

	// Mid-minute upsert at 10:05:20 must schedule strictly at 10:06 (>= currentSlot + 1), never 10:05.
	midMinute := SlotTime(slot0 + 5).Add(20 * time.Second)
	cjNew, _ := compileRecurring(RecurringJob{
		ID:       "new-job",
		Shard:    1,
		Schedule: "* * * * *",
		Target:   "worker",
	})
	rt.upsertActive(cjNew, midMinute)
	if rt.hasDueAt(slot0 + 5) {
		t.Fatal("mid-minute upsert must not schedule retroactively into completed currentSlot")
	}
	idx := rt.idToIdx["new-job"]
	if rt.entries[idx].nextSlot != slot0+6 {
		t.Fatalf("mid-minute upsert nextSlot=%d want %d", rt.entries[idx].nextSlot, slot0+6)
	}

	// Delete removes cleanly and preserves heap invariants.
	rt.deleteActive("every-min")
	if rt.jobCount() != 1 || len(rt.heap) != 1 {
		t.Fatalf("unexpected count after delete: jobs=%d heap=%d", rt.jobCount(), len(rt.heap))
	}
}
