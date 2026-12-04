package cron

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestMemoryStoreSessionAndCASAcquireContract(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	store := NewMemoryStore().WithClock(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	})

	// 1. TouchSession(create=true) registers owner; same-millisecond create=false still succeeds.
	res, err := store.TouchSession(ctx, "node-a#1", 60*time.Second, true)
	if err != nil || len(res.ActiveOwners) != 1 || res.ActiveOwners[0] != "node-a#1" {
		t.Fatalf("create session: res=%+v err=%v", res, err)
	}
	if _, err := store.TouchSession(ctx, "node-a#1", 60*time.Second, false); err != nil {
		t.Fatalf("same-ms renew failed: %v", err)
	}

	// 2. Acquire shards 0..3 for node-a#1.
	acq, err := store.AcquireShards(ctx, "node-a#1", []uint32{0, 1, 2, 3})
	if err != nil || len(acq) != 4 {
		t.Fatalf("acquire: %+v err=%v", acq, err)
	}

	// 3. node-b#1 joins; cannot steal live shards owned by node-a#1.
	if _, err := store.TouchSession(ctx, "node-b#1", 60*time.Second, true); err != nil {
		t.Fatal(err)
	}
	stolen, err := store.AcquireShards(ctx, "node-b#1", []uint32{0, 1, 2, 3})
	if err != nil || len(stolen) != 0 {
		t.Fatalf("node-b should not steal live shards: %+v err=%v", stolen, err)
	}

	// 4. AdvanceSlots monotonically updates lastSlot and ignores stale owner.
	if err := store.AdvanceSlots(ctx, "node-a#1", []uint32{0, 1}, 600); err != nil {
		t.Fatal(err)
	}
	if err := store.AdvanceSlots(ctx, "node-a#1", []uint32{0}, 599); err != nil {
		t.Fatal(err)
	}
	if err := store.AdvanceSlots(ctx, "node-b#1", []uint32{0}, 700); err != nil {
		t.Fatal(err)
	}
	if owner, slot := store.ShardStateSnapshot(0); owner != "node-a#1" || slot != 600 {
		t.Fatalf("unexpected shard 0 state: owner=%s slot=%d", owner, slot)
	}

	// 5. ReleaseShards releases shard 2 with slot=-1 (preserving prior -1) and shard 1 with slot=601.
	if err := store.ReleaseShards(ctx, "node-a#1", []uint32{1}, 601); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseShards(ctx, "node-a#1", []uint32{2}, -1); err != nil {
		t.Fatal(err)
	}
	acqB, err := store.AcquireShards(ctx, "node-b#1", []uint32{0, 1, 2})
	if err != nil || len(acqB) != 2 {
		t.Fatalf("node-b acquire released shards: %+v err=%v", acqB, err)
	}
	if acqB[0].Shard != 1 || acqB[0].LastSlot != 601 || acqB[1].Shard != 2 || acqB[1].LastSlot != -1 {
		t.Fatalf("unexpected acquired watermarks: %+v", acqB)
	}

	// 6. Expire node-a#1 session: TouchSession(create=false) must return ErrSessionLost and NOT revive it.
	mu.Lock()
	now = now.Add(61 * time.Second)
	mu.Unlock()
	if _, err := store.TouchSession(ctx, "node-b#2", 60*time.Second, true); err != nil {
		t.Fatal(err)
	}
	if _, err := store.TouchSession(ctx, "node-a#1", 60*time.Second, false); !errors.Is(err, ErrSessionLost) {
		t.Fatalf("expected ErrSessionLost for expired session, got %v", err)
	}
	if _, err := store.AcquireShards(ctx, "node-a#1", []uint32{0}); !errors.Is(err, ErrSessionLost) {
		t.Fatalf("expected ErrSessionLost on dead AcquireShards, got %v", err)
	}
	// Live node-b#2 immediately claims shard 0 from expired node-a#1 with persisted slot=600.
	acqB2, err := store.AcquireShards(ctx, "node-b#2", []uint32{0})
	if err != nil || len(acqB2) != 1 || acqB2[0].LastSlot != 600 {
		t.Fatalf("takeover from expired session failed: %+v err=%v", acqB2, err)
	}
}

func TestMemoryStoreFirstWriteSeqGapsAndCompactionContract(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore().WithCompactBatchSize(2)

	// Scenario 1: Empty shard_seq -> first write produces seq=1 visible from cursor "0".
	anchors, err := store.AnchorShards(ctx, []uint32{0, 7})
	if err != nil || anchors[0] != "0" || anchors[7] != "0" {
		t.Fatalf("unexpected empty anchors: %+v err=%v", anchors, err)
	}
	seq1 := store.UpsertRecurring(RecurringJob{ID: "j1", Shard: 7, Schedule: "* * * * *", Target: "w"})
	if seq1 != 1 {
		t.Fatalf("first seq=%d want 1", seq1)
	}
	poll, err := store.PollRecurringChanges(ctx, PollChangesRequest{
		Shards: []ShardSyncCursor{{Shard: 7, Cursor: "0"}},
		Limit:  10,
	})
	if err != nil || len(poll.Shards) != 1 || len(poll.Shards[0].Changes) != 1 || poll.Shards[0].NextCursor != "1" {
		t.Fatalf("first write not visible from cursor 0: %+v err=%v", poll, err)
	}

	// Scenario 9: Repeated updates to the same job create seq gaps; non-full page advances cursor to snapshot lastSeq.
	store.UpsertRecurring(RecurringJob{ID: "j2", Shard: 7, Schedule: "* * * * *", Target: "w"})     // seq=2
	store.UpsertRecurring(RecurringJob{ID: "j3", Shard: 7, Schedule: "* * * * *", Target: "w"})     // seq=3
	store.UpsertRecurring(RecurringJob{ID: "j1", Shard: 7, Schedule: "*/2 * * * *", Target: "w"})   // seq=4 (gap at 1)
	store.DeleteRecurring(7, "j2")                                                                  // seq=5 (gap at 2)
	store.UpsertRecurring(RecurringJob{ID: "j1", Shard: 7, Schedule: "*/5 * * * *", Target: "w"})   // seq=6 (gap at 4)

	// Only 3 distinct change rows remain: (j3=3, j2=5, j1=6), with lastSeq=6.
	// Poll with Limit=10 (< full) must advance cursor directly to "6".
	poll2, err := store.PollRecurringChanges(ctx, PollChangesRequest{
		Shards: []ShardSyncCursor{{Shard: 7, Cursor: "1"}},
		Limit:  10,
	})
	if err != nil || len(poll2.Shards) != 1 || poll2.Shards[0].NextCursor != "6" || poll2.Shards[0].HasMore {
		t.Fatalf("expected cursor to advance to lastSeq=6 across gaps: %+v err=%v", poll2, err)
	}
	// Subsequent poll with cursor "6" returns 0 shards (fast-skip).
	pollIdle, err := store.PollRecurringChanges(ctx, PollChangesRequest{
		Shards: []ShardSyncCursor{{Shard: 7, Cursor: "6"}},
		Limit:  10,
	})
	if err != nil || len(pollIdle.Shards) != 0 {
		t.Fatalf("expected idle poll to return 0 shards, got %+v err=%v", pollIdle, err)
	}

	// Scenario 3: Partial CompactChanges (batchSize=2) deletes only 2 oldest rows (seq 3, 5) and advances minSeq=5, NOT 6!
	if err := store.CompactChanges(ctx, 7, "6"); err != nil {
		t.Fatal(err)
	}
	if store.ChangeLogCount(7) != 1 {
		t.Fatalf("expected 1 remaining change row (seq=6), got %d", store.ChangeLogCount(7))
	}
	// Cursor "4" < minSeq(5) must trigger ResyncRequired!
	stale, err := store.PollRecurringChanges(ctx, PollChangesRequest{
		Shards: []ShardSyncCursor{{Shard: 7, Cursor: "4"}},
		Limit:  10,
	})
	if err != nil || len(stale.Shards) != 1 || !stale.Shards[0].ResyncRequired {
		t.Fatalf("expected ResyncRequired for cursor < minSeq: %+v err=%v", stale, err)
	}
	// Cursor "5" == minSeq(5) is still valid and reads seq=6!
	valid, err := store.PollRecurringChanges(ctx, PollChangesRequest{
		Shards: []ShardSyncCursor{{Shard: 7, Cursor: "5"}},
		Limit:  10,
	})
	if err != nil || len(valid.Shards) != 1 || valid.Shards[0].ResyncRequired || len(valid.Shards[0].Changes) != 1 {
		t.Fatalf("expected cursor == minSeq to remain valid and read seq=6: %+v err=%v", valid, err)
	}
}

func TestMemoryStoreKeysetPaginationWithShardZeroAndSeededRows(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore().WithCompactBatchSize(3)

	// Pre-seeded recurring jobs without cron_shard_seq rows must still be scanned.
	for _, shard := range []uint32{0, 2} {
		for i := 0; i < 5; i++ {
			store.SeedRecurring(RecurringJob{
				ID:       fmt.Sprintf("r-%d-%02d", shard, i),
				Shard:    shard,
				Schedule: "* * * * *",
				Target:   "w",
			})
			store.PutOnce(OnceJob{
				ID:     fmt.Sprintf("o-%d-%02d", shard, i),
				Shard:  shard,
				Slot:   100,
				Target: "w",
			})
		}
	}
	// Also add older once jobs at slot 90 for CompactOnce.
	for i := 0; i < 5; i++ {
		store.PutOnce(OnceJob{ID: fmt.Sprintf("old-%d", i), Shard: 0, Slot: 90, Target: "w"})
	}

	// Paginate ScanRecurring across shard 0 and shard 2 with page size 3.
	var gotRec []string
	var cur *JobCursor
	for {
		res, err := store.ScanRecurring(ctx, ScanRecurringRequest{
			Shards: []uint32{0, 2},
			Cursor: cur,
			Limit:  3,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range res.Jobs {
			gotRec = append(gotRec, j.ID)
		}
		if res.NextCursor == nil {
			break
		}
		cur = res.NextCursor
	}
	if len(gotRec) != 10 {
		t.Fatalf("ScanRecurring returned %d jobs, want 10", len(gotRec))
	}

	// Paginate ScanDueOnce across shard 0 and shard 2 with page size 3.
	var gotOnce []string
	cur = nil
	for {
		res, err := store.ScanDueOnce(ctx, ScanDueOnceRequest{
			Slot:   100,
			Shards: []uint32{0, 2},
			Cursor: cur,
			Limit:  3,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range res.Jobs {
			gotOnce = append(gotOnce, j.ID)
		}
		if res.NextCursor == nil {
			break
		}
		cur = res.NextCursor
	}
	if len(gotOnce) != 10 {
		t.Fatalf("ScanDueOnce returned %d jobs, want 10", len(gotOnce))
	}

	// CompactOnce(beforeSlot=100) reclaims every older row in one call, leaving the 10 slot-100 rows.
	if err := store.CompactOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if store.OnceCount() != 10 {
		t.Fatalf("OnceCount after compact=%d want 10", store.OnceCount())
	}
}

func TestMemoryStorePollLimitIsTotalAcrossShards(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	for i := 0; i < 3; i++ {
		for _, shard := range []uint32{1, 2} {
			store.UpsertRecurring(RecurringJob{ID: fmt.Sprintf("j-%d", i), Shard: shard, Schedule: "* * * * *", Target: "w"})
		}
	}
	res, err := store.PollRecurringChanges(ctx, PollChangesRequest{
		Shards: []ShardSyncCursor{{Shard: 1, Cursor: "0"}, {Shard: 2, Cursor: "0"}},
		Limit:  4,
	})
	if err != nil || len(res.Shards) != 2 {
		t.Fatalf("poll: %+v err=%v", res, err)
	}
	s1, s2 := res.Shards[0], res.Shards[1]
	if len(s1.Changes) != 3 || s1.HasMore || s1.NextCursor != "3" {
		t.Fatalf("shard 1 should be fully read: %+v", s1)
	}
	if len(s2.Changes) != 1 || !s2.HasMore || s2.NextCursor != "1" {
		t.Fatalf("shard 2 should get the remaining budget: %+v", s2)
	}
	res, _ = store.PollRecurringChanges(ctx, PollChangesRequest{
		Shards: []ShardSyncCursor{{Shard: 1, Cursor: "0"}, {Shard: 2, Cursor: "0"}},
		Limit:  3,
	})
	if s2 := res.Shards[1]; len(s2.Changes) != 0 || !s2.HasMore || s2.NextCursor != "0" {
		t.Fatalf("shard without budget must report HasMore with its cursor: %+v", s2)
	}
}
