package cron

import (
	"context"
	"fmt"
)

// Page limits apply to the entire ordered result, not to each shard.
func recurringPage(ctx context.Context, jobs Jobs, ids []uint32, after *JobCursor, limit int) ([]RecurringJob, *JobCursor, error) {
	rows, err := jobs.Recurring(ctx, ids, after, limit+1)
	if err != nil {
		return nil, nil, err
	}
	if len(rows) <= limit {
		return rows, nil, nil
	}
	last := rows[limit-1]
	return rows[:limit], &JobCursor{Shard: last.Shard, JobID: last.ID}, nil
}

func oncePage(ctx context.Context, jobs Jobs, slot int64, ids []uint32, after *JobCursor, limit int) ([]OnceJob, *JobCursor, error) {
	rows, err := jobs.Once(ctx, slot, ids, after, limit+1)
	if err != nil {
		return nil, nil, err
	}
	if len(rows) <= limit {
		return rows, nil, nil
	}
	last := rows[limit-1]
	return rows[:limit], &JobCursor{Shard: last.Shard, JobID: last.ID}, nil
}

type shardChanges struct {
	Shard          uint32
	Changes        []JobChange
	NextCursor     string
	HasMore        bool
	ResyncRequired bool
}

func anchors(ctx context.Context, jobs Jobs, ids []uint32) (map[uint32]string, error) {
	cursors := make([]ShardSyncCursor, len(ids))
	for i, id := range ids {
		cursors[i].Shard = id
	}
	bounds, _, err := jobs.Changes(ctx, cursors, 0)
	if err != nil {
		return nil, err
	}
	out := make(map[uint32]string, len(ids))
	for _, b := range bounds {
		if !b.Expired {
			out[b.Shard] = b.Head
		}
	}
	for _, id := range ids {
		if out[id] == "" {
			return nil, fmt.Errorf("cron: missing anchor for shard %d", id)
		}
	}
	return out, nil
}

// The probe row marks the first unfinished shard. A shard entirely before
// it has reached Head, even when several edits to one ID have coalesced.
func changePage(ctx context.Context, jobs Jobs, cursors []ShardSyncCursor, limit int) ([]shardChanges, error) {
	bounds, rows, err := jobs.Changes(ctx, cursors, limit+1)
	if err != nil {
		return nil, err
	}
	byID := make(map[uint32]Bound, len(bounds))
	for _, b := range bounds {
		byID[b.Shard] = b
	}
	var probe *ChangeRow
	if len(rows) > limit {
		probe = &rows[limit]
		rows = rows[:limit]
	}
	var out []shardChanges
	for _, sc := range cursors {
		b := byID[sc.Shard]
		if b.Expired {
			out = append(out, shardChanges{Shard: sc.Shard, ResyncRequired: true})
			continue
		}
		if b.Head == "" {
			return nil, fmt.Errorf("cron: missing bound for shard %d", sc.Shard)
		}
		if b.Head == sc.Cursor {
			continue
		}
		page := shardChanges{Shard: sc.Shard, NextCursor: sc.Cursor}
		for len(rows) > 0 && rows[0].Shard == sc.Shard {
			row := rows[0]
			rows = rows[1:]
			row.Change.Job.Shard = sc.Shard
			page.Changes = append(page.Changes, row.Change)
			page.NextCursor = row.Cursor
		}
		page.HasMore = probe != nil && sc.Shard >= probe.Shard
		if !page.HasMore {
			page.NextCursor = b.Head
		}
		out = append(out, page)
	}
	return out, nil
}
