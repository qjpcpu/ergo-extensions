package cron

import (
	"context"
	"fmt"
	"testing"
)

func TestWatermarksKeepLatestProgressAcrossLateWrites(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	for _, marks := range []map[uint32]Watermark{
		{0: checkpoint(9, true), 1: checkpoint(9, false)},
		{0: checkpoint(9, false), 1: checkpoint(8, true)},
		{2: checkpoint(10, false)},
		{2: checkpoint(9, true)},
	} {
		if err := s.SaveWatermarks(ctx, marks); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.LoadWatermarks(ctx, []uint32{0, 1, 2, 3})
	if err != nil || len(got) != 3 || got[0] != checkpoint(9, true) || got[1] != checkpoint(9, false) || got[2] != checkpoint(10, false) {
		t.Fatalf("watermarks=%v, err=%v", got, err)
	}
}

func TestMemoryStoreFirstWriteSeqGapsAndCompactionContract(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore().WithCompactBatchSize(2)

	// Scenario 1: Empty shard_seq -> first write produces seq=1 visible from cursor "0".
	anchors, err := anchors(ctx, store, []uint32{0, 7})
	if err != nil || anchors[0] != "0" || anchors[7] != "0" {
		t.Fatalf("unexpected empty anchors: %+v err=%v", anchors, err)
	}
	seq1 := store.UpsertRecurring(RecurringJob{ID: "j1", Shard: 7, Schedule: "* * * * *", Target: "w"})
	if seq1 != 1 {
		t.Fatalf("first seq=%d want 1", seq1)
	}
	poll, err := changePage(ctx, store, []ShardSyncCursor{{Shard: 7, Cursor: "0"}}, 10)
	if err != nil || len(poll) != 1 || len(poll[0].Changes) != 1 || poll[0].NextCursor != "1" {
		t.Fatalf("first write not visible from cursor 0: %+v err=%v", poll, err)
	}

	// Scenario 9: Repeated updates to the same job create seq gaps; non-full page advances cursor to snapshot lastSeq.
	store.UpsertRecurring(RecurringJob{ID: "j2", Shard: 7, Schedule: "* * * * *", Target: "w"})   // seq=2
	store.UpsertRecurring(RecurringJob{ID: "j3", Shard: 7, Schedule: "* * * * *", Target: "w"})   // seq=3
	store.UpsertRecurring(RecurringJob{ID: "j1", Shard: 7, Schedule: "*/2 * * * *", Target: "w"}) // seq=4 (gap at 1)
	store.DeleteRecurring(7, "j2")                                                                // seq=5 (gap at 2)
	store.UpsertRecurring(RecurringJob{ID: "j1", Shard: 7, Schedule: "*/5 * * * *", Target: "w"}) // seq=6 (gap at 4)

	// Only 3 distinct change rows remain: (j3=3, j2=5, j1=6), with lastSeq=6.
	// Poll with Limit=10 (< full) must advance cursor directly to "6".
	poll2, err := changePage(ctx, store, []ShardSyncCursor{{Shard: 7, Cursor: "1"}}, 10)
	if err != nil || len(poll2) != 1 || poll2[0].NextCursor != "6" || poll2[0].HasMore {
		t.Fatalf("expected cursor to advance to lastSeq=6 across gaps: %+v err=%v", poll2, err)
	}
	// Subsequent poll with cursor "6" returns 0 shards (fast-skip).
	pollIdle, err := changePage(ctx, store, []ShardSyncCursor{{Shard: 7, Cursor: "6"}}, 10)
	if err != nil || len(pollIdle) != 0 {
		t.Fatalf("expected idle poll to return 0 shards, got %+v err=%v", pollIdle, err)
	}

	// Scenario 3: Partial CompactChanges (batchSize=2) deletes only 2 oldest rows (seq 3, 5) and advances minSeq=5, NOT 6!
	if err := store.CompactChanges(ctx, []ShardSyncCursor{{7, "6"}}); err != nil {
		t.Fatal(err)
	}
	if store.ChangeLogCount(7) != 1 {
		t.Fatalf("expected 1 remaining change row (seq=6), got %d", store.ChangeLogCount(7))
	}
	// Cursor "4" < minSeq(5) must trigger ResyncRequired!
	stale, err := changePage(ctx, store, []ShardSyncCursor{{Shard: 7, Cursor: "4"}}, 10)
	if err != nil || len(stale) != 1 || !stale[0].ResyncRequired {
		t.Fatalf("expected ResyncRequired for cursor < minSeq: %+v err=%v", stale, err)
	}
	// Cursor "5" == minSeq(5) is still valid and reads seq=6!
	valid, err := changePage(ctx, store, []ShardSyncCursor{{Shard: 7, Cursor: "5"}}, 10)
	if err != nil || len(valid) != 1 || valid[0].ResyncRequired || len(valid[0].Changes) != 1 {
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

	// Paginate Recurring across shard 0 and shard 2 with page size 3.
	var gotRec []string
	var cur *JobCursor
	for {
		jobs, next, err := recurringPage(ctx, store, []uint32{0, 2}, cur, 3)
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range jobs {
			gotRec = append(gotRec, j.ID)
		}
		if next == nil {
			break
		}
		cur = next
	}
	if len(gotRec) != 10 {
		t.Fatalf("Recurring returned %d jobs, want 10", len(gotRec))
	}

	// Paginate Once across shard 0 and shard 2 with page size 3.
	var gotOnce []string
	cur = nil
	for {
		jobs, next, err := oncePage(ctx, store, 100, []uint32{0, 2}, cur, 3)
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range jobs {
			gotOnce = append(gotOnce, j.ID)
		}
		if next == nil {
			break
		}
		cur = next
	}
	if len(gotOnce) != 10 {
		t.Fatalf("Once returned %d jobs, want 10", len(gotOnce))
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
	res, err := changePage(ctx, store, []ShardSyncCursor{{Shard: 1, Cursor: "0"}, {Shard: 2, Cursor: "0"}}, 4)
	if err != nil || len(res) != 2 {
		t.Fatalf("poll: %+v err=%v", res, err)
	}
	s1, s2 := res[0], res[1]
	if len(s1.Changes) != 3 || s1.HasMore || s1.NextCursor != "3" {
		t.Fatalf("shard 1 should be fully read: %+v", s1)
	}
	if len(s2.Changes) != 1 || !s2.HasMore || s2.NextCursor != "1" {
		t.Fatalf("shard 2 should get the remaining budget: %+v", s2)
	}
	res, _ = changePage(ctx, store, []ShardSyncCursor{{Shard: 1, Cursor: "0"}, {Shard: 2, Cursor: "0"}}, 3)
	if s2 := res[1]; len(s2.Changes) != 0 || !s2.HasMore || s2.NextCursor != "0" {
		t.Fatalf("shard without budget must report HasMore with its cursor: %+v", s2)
	}
}
