# MySQL reference store for v2 cron

Copy the InnoDB schema and Go implementation into the application. Register a MySQL driver. Use the primary for reads and writes. The scheduler and all writers share the shard count and byte ordering of job IDs.

## Usage

```go
import (
	"database/sql"
 "sort"
	_ "github.com/go-sql-driver/mysql"

	"github.com/qjpcpu/ergo-extensions/v2/app"
	"github.com/qjpcpu/ergo-extensions/v2/system/cron"

	"your/module/cronmysql"
)

db, err := sql.Open("mysql", dsn)
// handle err
store := cronmysql.New(db)

opts := app.SimpleNodeOptions{
	CronStore:            store,
	CronSchedulerOptions: cron.SchedulerOptions{ShardCount: 4096},
	// ...
}

// Writes from business code:
id := "invoice-reminder:42"
err = store.UpsertRecurring(ctx, cron.RecurringJob{
	ID:         id,
	Shard:      cron.ShardFor(id, 4096), // must use the scheduler's ShardCount
	Schedule:   "0 9 * * *",
	Location:   "Asia/Shanghai",
	TargetKind: cron.TargetActorRoute,
	Target:     "invoice/42",
	Payload:    payload,
})
err = store.PutOnce(ctx, cron.OnceJob{
	ID:     "trial-expire:42",
	Shard:  cron.ShardFor("trial-expire:42", 4096),
	Slot:   cron.OnceSlot(runAt),
	Target: "trial_worker",
})
```

`UpsertRecurringTx` and `DeleteRecurringTx` take a `*sql.Tx`, so a job change can commit atomically with business data.

## How the contract maps to MySQL

| Operation | Access path |
| --- | --- |
| LoadWatermarks | Read the requested shard keys when a shard starts loading. An absent key means no saved progress. |
| SaveWatermarks | Upsert opaque signed integers with GREATEST. Concurrent batches may overlap. An older write cannot undo a later minute or erase a planned handoff at the same minute. |
| Recurring | Read only the selected shards after the last (shard, id) tuple. The framework requests one extra row to detect continuation. |
| Once | Use the same pagination within a requested minute. Planned handoff can request past minutes. Keep the retention period longer than the expected transfer time. |
| Changes | Read the version boundaries and any changed intervals in the same short snapshot. An empty cursor requests an anchor. Other cursors are decimal sequences in this backend. The scheduler owns the page budget and cursor progression. |
| Change writes | Increment the shard sequence before editing the job in the same transaction. Holding the counter lock until commit makes the visible order recoverable. Deletion keeps a tombstone until compaction. |
| Optional compaction | Check applied shard intervals in one batch. Delete only obsolete tombstones and advance the corresponding floors atomically. Repeated calls with the same cursor may reclaim another batch. |

Check EXPLAIN with production data and batch sizes. In particular, an empty minute must use (slot, shard) ranges even with 200 shards in the IN list. A LIMIT alone cannot bound reads when no rows match. Measure storage contention and connection pool waits under concurrent job writes and watermark saves.

## Schema

```sql
CREATE TABLE cron_watermarks (
  shard INT UNSIGNED NOT NULL PRIMARY KEY,
  mark  BIGINT NOT NULL
) ENGINE=InnoDB;

CREATE TABLE cron_shard_seq (
  shard    INT UNSIGNED    NOT NULL,
  last_seq BIGINT UNSIGNED NOT NULL,
  min_seq  BIGINT UNSIGNED NOT NULL DEFAULT 0,
  PRIMARY KEY (shard)
) ENGINE=InnoDB;

CREATE TABLE cron_recurring_jobs (
  shard       INT UNSIGNED     NOT NULL,
  id          VARBINARY(255)   NOT NULL,
  schedule    VARCHAR(128)     NOT NULL,
  location    VARCHAR(64)      NOT NULL DEFAULT '',
  target_kind TINYINT UNSIGNED NOT NULL,
  target      VARCHAR(255)     NOT NULL,
  payload     MEDIUMBLOB       NULL,
  deleted     TINYINT(1)       NOT NULL DEFAULT 0,
  change_seq  BIGINT UNSIGNED  NOT NULL DEFAULT 0,
  PRIMARY KEY (shard, id),
  KEY idx_shard_change (shard, change_seq),
  KEY idx_shard_tombstone (shard, deleted, change_seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE cron_once_jobs (
  slot        BIGINT           NOT NULL,
  shard       INT UNSIGNED     NOT NULL,
  id          VARBINARY(255)   NOT NULL,
  target_kind TINYINT UNSIGNED NOT NULL,
  target      VARCHAR(255)     NOT NULL,
  payload     MEDIUMBLOB       NULL,
  PRIMARY KEY (slot, shard, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
```

## Go implementation

```go
// Package cronmysql implements cron.Store for MySQL 8.0.19 and later.
package cronmysql

import (
	"context"
	"database/sql"
	"sort"
	"strconv"
	"strings"
	"time"

	"ergo.services/ergo/gen"
	"github.com/qjpcpu/ergo-extensions/v2/system/cron"
)

// Store implements the scheduler and compaction interfaces.
type Store struct {
	db           *sql.DB
	compactLimit int
}

var _ cron.Store = (*Store)(nil)

// New returns a Store that deletes compaction rows in batches of 2000.
func New(db *sql.DB) *Store {
	return &Store{db: db, compactLimit: 2000}
}

func (s *Store) LoadWatermarks(ctx context.Context, shards []uint32) (map[uint32]cron.Watermark, error) {
	if len(shards) == 0 {
		return nil, nil
	}
	in, args := inList(shards)
	rows, err := s.db.QueryContext(ctx, "SELECT shard,mark FROM cron_watermarks WHERE shard IN ("+in+")", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	marks := make(map[uint32]cron.Watermark, len(shards))
	for rows.Next() {
		var id uint32
		var w cron.Watermark
		if err := rows.Scan(&id, &w); err != nil {
			return nil, err
		}
		marks[id] = w
	}
	return marks, rows.Err()
}

func (s *Store) SaveWatermarks(ctx context.Context, marks map[uint32]cron.Watermark) error {
	if len(marks) == 0 {
		return nil
	}
	ids := make([]uint32, 0, len(marks))
	for id := range marks {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	args := make([]any, 0, len(ids)*2)
	for _, id := range ids {
		args = append(args, id, marks[id])
	}
	values := strings.TrimSuffix(strings.Repeat("(?,?),", len(ids)), ",")
	_, err := s.db.ExecContext(ctx, "INSERT INTO cron_watermarks (shard,mark) VALUES "+values+
		" AS incoming ON DUPLICATE KEY UPDATE mark=GREATEST(cron_watermarks.mark,incoming.mark)", args...)
	return err
}

func (s *Store) Recurring(ctx context.Context, shards []uint32, after *cron.JobCursor, n int) ([]cron.RecurringJob, error) {
	if len(shards) == 0 {
		return nil, nil
	}

	in, args := inList(shards)
	query := `SELECT shard, id, schedule, location, target_kind, target, payload
		FROM cron_recurring_jobs FORCE INDEX (PRIMARY) WHERE shard IN (` + in + `) AND deleted = 0`
	if after != nil {
		query += ` AND (shard > ? OR (shard = ? AND id > ?))`
		args = append(args, after.Shard, after.Shard, []byte(after.JobID))
	}
	query += ` ORDER BY shard, id LIMIT ?`
	args = append(args, n)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []cron.RecurringJob
	for rows.Next() {
		var j cron.RecurringJob
		var id []byte
		var target string
		if err := rows.Scan(&j.Shard, &id, &j.Schedule, &j.Location, &j.TargetKind, &target, &j.Payload); err != nil {
			return nil, err
		}
		j.ID, j.Target = string(id), gen.Atom(target)
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return jobs, nil
}

func (s *Store) Once(ctx context.Context, slot int64, shards []uint32, after *cron.JobCursor, n int) ([]cron.OnceJob, error) {
	if len(shards) == 0 {
		return nil, nil
	}

	in, shardArgs := inList(shards)
	args := append([]any{slot}, shardArgs...)
	query := `SELECT shard, id, target_kind, target, payload
		FROM cron_once_jobs FORCE INDEX (PRIMARY) WHERE slot = ? AND shard IN (` + in + `)`
	if after != nil {
		query += ` AND (shard > ? OR (shard = ? AND id > ?))`
		args = append(args, after.Shard, after.Shard, []byte(after.JobID))
	}
	query += ` ORDER BY shard, id LIMIT ?`
	args = append(args, n)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []cron.OnceJob
	for rows.Next() {
		j := cron.OnceJob{Slot: slot}
		var id []byte
		var target string
		if err := rows.Scan(&j.Shard, &id, &j.TargetKind, &target, &j.Payload); err != nil {
			return nil, err
		}
		j.ID, j.Target = string(id), gen.Atom(target)
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return jobs, nil
}

func (s *Store) Changes(ctx context.Context, cursors []cron.ShardSyncCursor, n int) ([]cron.Bound, []cron.ChangeRow, error) {
	if len(cursors) == 0 {
		return nil, nil, nil
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	ids := make([]uint32, len(cursors))
	for i, c := range cursors {
		ids[i] = c.Shard
	}
	in, args := inList(ids)
	rows, err := tx.QueryContext(ctx, "SELECT shard,last_seq,min_seq FROM cron_shard_seq WHERE shard IN ("+in+")", args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	type progress struct{ head, floor uint64 }
	state := make(map[uint32]progress, len(ids))
	for rows.Next() {
		var id uint32
		var p progress
		if err := rows.Scan(&id, &p.head, &p.floor); err != nil {
			return nil, nil, err
		}
		state[id] = p
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	var intervals []string
	args = nil
	bounds := make([]cron.Bound, 0, len(ids))
	for _, c := range cursors {
		p := state[c.Shard]
		pos, err := parseSeq(c.Cursor)
		expired := c.Cursor != "" && (err != nil || pos < p.floor || pos > p.head)
		bounds = append(bounds, cron.Bound{Shard: c.Shard, Head: strconv.FormatUint(p.head, 10), Expired: expired})
		if !expired && c.Cursor != "" && pos < p.head {
			intervals = append(intervals, "(shard=? AND change_seq>? AND change_seq<=?)")
			args = append(args, c.Shard, pos, p.head)
		}
	}
	if len(intervals) == 0 {
		return bounds, nil, nil
	}
	query := "SELECT shard,id,schedule,location,target_kind,target,payload,deleted,change_seq FROM cron_recurring_jobs FORCE INDEX (idx_shard_change) WHERE " + strings.Join(intervals, " OR ") + " ORDER BY shard,change_seq LIMIT ?"
	changes, err := tx.QueryContext(ctx, query, append(args, n)...)
	if err != nil {
		return nil, nil, err
	}
	defer changes.Close()
	var result []cron.ChangeRow
	for changes.Next() {
		var job cron.RecurringJob
		var target string
		var seq uint64
		var deleted bool
		if err := changes.Scan(&job.Shard, &job.ID, &job.Schedule, &job.Location, &job.TargetKind, &target, &job.Payload, &deleted, &seq); err != nil {
			return nil, nil, err
		}
		job.Target = gen.Atom(target)
		change := cron.JobChange{Type: cron.JobChangeUpsert, Job: job}
		if deleted {
			change = cron.JobChange{Type: cron.JobChangeDelete, JobID: job.ID}
		}
		result = append(result, cron.ChangeRow{Shard: job.Shard, Cursor: strconv.FormatUint(seq, 10), Change: change})
	}
	return bounds, result, changes.Err()
}

// CompactOnce deletes one-shot jobs older than beforeSlot in batches of compactLimit rows
// until none remain or the call deadline is about to expire.
func (s *Store) CompactOnce(ctx context.Context, beforeSlot int64) error {
	for {
		res, err := s.db.ExecContext(ctx,
			`DELETE FROM cron_once_jobs WHERE slot < ? ORDER BY slot LIMIT ?`, beforeSlot, s.compactLimit)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n < int64(s.compactLimit) {
			return err
		}
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < time.Second {
			return nil
		}
	}
}

func tombstones(cursors []cron.ShardSyncCursor) (string, []any, error) {
	var terms []string
	var args []any
	for _, c := range cursors {
		seq, err := parseSeq(c.Cursor)
		if err != nil {
			return "", nil, err
		}
		if seq == 0 {
			continue
		}
		terms = append(terms, "(shard=? AND deleted=1 AND change_seq<=?)")
		args = append(args, c.Shard, seq)
	}
	return strings.Join(terms, " OR "), args, nil
}

func (s *Store) CompactChanges(ctx context.Context, cursors []cron.ShardSyncCursor) error {
	where, args, err := tombstones(cursors)
	if err != nil || where == "" {
		return err
	}
	return s.inTx(ctx, func(tx *sql.Tx) error {
		query := "SELECT shard,change_seq FROM cron_recurring_jobs FORCE INDEX (idx_shard_tombstone) WHERE " + where + " ORDER BY shard,deleted,change_seq LIMIT ?"
		rows, err := tx.QueryContext(ctx, query, append(args, s.compactLimit)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		var floors []cron.ShardSyncCursor
		for rows.Next() {
			var id uint32
			var seq uint64
			if err := rows.Scan(&id, &seq); err != nil {
				return err
			}
			if len(floors) == 0 || floors[len(floors)-1].Shard != id {
				floors = append(floors, cron.ShardSyncCursor{Shard: id})
			}
			floors[len(floors)-1].Cursor = strconv.FormatUint(seq, 10)
		}
		if err := rows.Err(); err != nil || len(floors) == 0 {
			return err
		}
		for _, c := range floors {
			if _, err := tx.ExecContext(ctx, "UPDATE cron_shard_seq SET min_seq=GREATEST(min_seq,CAST(? AS UNSIGNED)) WHERE shard=?", c.Cursor, c.Shard); err != nil {
				return err
			}
		}
		filter, params, err := tombstones(floors)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "DELETE FROM cron_recurring_jobs WHERE "+filter, params...)
		return err
	})
}

// --- Job writes ---

// UpsertRecurringTx writes a recurring job inside the caller's transaction. Set job.Shard to
// cron.ShardFor(job.ID, shardCount). The shard sequence row stays locked until the transaction ends,
// so change sequences of one shard become visible in commit order.
func UpsertRecurringTx(ctx context.Context, tx *sql.Tx, job cron.RecurringJob) error {
	seq, err := nextSeq(ctx, tx, job.Shard)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO cron_recurring_jobs
		   (shard, id, schedule, location, target_kind, target, payload, deleted, change_seq)
		 VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)
		 ON DUPLICATE KEY UPDATE schedule = ?, location = ?, target_kind = ?, target = ?,
		   payload = ?, deleted = 0, change_seq = ?`,
		job.Shard, []byte(job.ID), job.Schedule, job.Location, job.TargetKind, string(job.Target), job.Payload, seq,
		job.Schedule, job.Location, job.TargetKind, string(job.Target), job.Payload, seq)
	return err
}

// DeleteRecurringTx marks a recurring job deleted inside the caller's transaction.
func DeleteRecurringTx(ctx context.Context, tx *sql.Tx, shard uint32, id string) error {
	seq, err := nextSeq(ctx, tx, shard)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx,
		`UPDATE cron_recurring_jobs SET deleted = 1, payload = NULL, change_seq = ?
		 WHERE shard = ? AND id = ? AND deleted = 0`,
		seq, shard, []byte(id))
	return err
}

// UpsertRecurring writes a recurring job in its own transaction.
func (s *Store) UpsertRecurring(ctx context.Context, job cron.RecurringJob) error {
	return s.inTx(ctx, func(tx *sql.Tx) error { return UpsertRecurringTx(ctx, tx, job) })
}

// DeleteRecurring marks a recurring job deleted in its own transaction.
func (s *Store) DeleteRecurring(ctx context.Context, shard uint32, id string) error {
	return s.inTx(ctx, func(tx *sql.Tx) error { return DeleteRecurringTx(ctx, tx, shard, id) })
}

// PutOnce inserts or replaces a one-shot job. Set job.Slot to cron.OnceSlot(runAt).
func (s *Store) PutOnce(ctx context.Context, job cron.OnceJob) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO cron_once_jobs (slot, shard, id, target_kind, target, payload)
		 VALUES (?, ?, ?, ?, ?, ?)
		 ON DUPLICATE KEY UPDATE target_kind = ?, target = ?, payload = ?`,
		job.Slot, job.Shard, []byte(job.ID), job.TargetKind, string(job.Target), job.Payload,
		job.TargetKind, string(job.Target), job.Payload)
	return err
}

// DeleteOnce removes a one-shot job.
func (s *Store) DeleteOnce(ctx context.Context, slot int64, shard uint32, id string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM cron_once_jobs WHERE slot = ? AND shard = ? AND id = ?`, slot, shard, []byte(id))
	return err
}

func (s *Store) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// nextSeq increments the shard sequence and returns the new value through LAST_INSERT_ID.
func nextSeq(ctx context.Context, tx *sql.Tx, shard uint32) (uint64, error) {
	res, err := tx.ExecContext(ctx,
		`INSERT INTO cron_shard_seq (shard, last_seq) VALUES (?, LAST_INSERT_ID(1))
		 ON DUPLICATE KEY UPDATE last_seq = LAST_INSERT_ID(last_seq + 1)`, shard)
	if err != nil {
		return 0, err
	}
	seq, err := res.LastInsertId()
	return uint64(seq), err
}

func inList(shards []uint32) (string, []any) {
	args := make([]any, len(shards))
	for i, shard := range shards {
		args[i] = shard
	}
	return strings.TrimSuffix(strings.Repeat("?,", len(shards)), ","), args
}

func parseSeq(cursor string) (uint64, error) {
	if cursor == "" {
		return 0, nil
	}
	return strconv.ParseUint(cursor, 10, 64)
}
```
