# MySQL reference store for v2 cron

This document provides a MySQL 8.0 (InnoDB) implementation of `cron.Store` and `cron.CompactableStore`. The library does not ship it: copy the schema and the Go file into your application and register a MySQL driver there, for example `github.com/go-sql-driver/mysql`. Besides the standard library (`database/sql` and friends), the code imports only `ergo.services/ergo/gen` and `v2/system/cron`.

The code was exercised against MySQL 8.0.44 with store contract tests, concurrent writers racing an incremental poller, and two scheduler nodes sharing one database through ownership split, minute firing, one-shot scans, and graceful takeover.

## Usage

```go
import (
	"database/sql"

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

| Contract | Implementation |
| --- | --- |
| Sessions | `cron_sessions` rows. Expiry uses the database clock (`NOW(6)`), and renewal only succeeds while the row is unexpired, so an expired owner can never revive its session. `ValidFor` returns the requested TTL, which is a lower bound because the row is written after the scheduler starts timing the request. |
| Shard ownership | `cron_shards.owner` plus `last_slot`. `AcquireShards` claims rows in one `UPDATE ... LEFT JOIN cron_sessions`; the join is a locking read, so a shard whose owner is live at update time is never taken. Missing shard rows are created on demand. |
| Recurring change sequence | `cron_shard_seq.last_seq` is incremented inside each job write and stays row-locked until that transaction ends. Writes to one shard therefore commit in sequence order, and a poller that advances its cursor never skips a later-committing write. Keep transactions that write jobs short, because they serialize writes to the same shard. |
| Incremental changes | Each job row stores its latest `change_seq`; deletes are tombstones (`deleted = 1`). `PollRecurringChanges` reads `last_seq` and the changed rows in one read-only snapshot and returns the latest state of each changed job. `Limit` is a total budget for the whole request, so a bulk update cannot produce an unbounded response; shards left without budget report `HasMore` with their unchanged cursor and are polled again. |
| Change compaction | `CompactChanges` purges tombstones up to the owner's applied cursor through `idx_shard_tombstone` and raises `min_seq` past them. A cursor older than `min_seq` receives `ResyncRequired` and the scheduler rescans that shard. Upserts are never purged. |
| One-shot jobs | `cron_once_jobs` keyed by `(slot, shard, id)`. `ScanDueOnce` pages by `(shard, id)`; `CompactOnce` deletes expired slots in batches until none remain or the call deadline is about to expire, so cleanup keeps up with high one-shot volume. |
| Pagination | All scans fetch `limit + 1` rows and return `NextCursor` only when another page exists. Job IDs are `VARBINARY`, so they are case-sensitive and ordered bytewise. |

Rows inserted directly with `change_seq = 0` (for example a bulk import) are loaded by full scans only. Import them before schedulers start, or write through `UpsertRecurringTx` while schedulers run.

`ShardCount` is part of the stored data: changing it requires recomputing `shard` for every job.

## Schema

```sql
CREATE TABLE cron_sessions (
  owner      VARCHAR(255) NOT NULL,
  expires_at DATETIME(6)  NOT NULL,
  PRIMARY KEY (owner)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE cron_shards (
  shard     INT UNSIGNED NOT NULL,
  owner     VARCHAR(255) NOT NULL DEFAULT '',
  last_slot BIGINT       NOT NULL DEFAULT -1,
  PRIMARY KEY (shard)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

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
// Package cronmysql is a MySQL 8.0 reference implementation of cron.Store and cron.CompactableStore.
// It depends only on database/sql; the application registers the MySQL driver.
package cronmysql

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"time"

	"ergo.services/ergo/gen"
	"github.com/qjpcpu/ergo-extensions/v2/system/cron"
)

// Store implements cron.Store and cron.CompactableStore on the tables in schema.sql.
type Store struct {
	db           *sql.DB
	compactLimit int
}

var (
	_ cron.Store            = (*Store)(nil)
	_ cron.CompactableStore = (*Store)(nil)
)

// New returns a Store that deletes compaction rows in batches of 2000.
func New(db *sql.DB) *Store {
	return &Store{db: db, compactLimit: 2000}
}

// --- LeaseStore ---

// TouchSession creates or renews a session. Expiry is computed with the database clock.
func (s *Store) TouchSession(ctx context.Context, owner string, ttl time.Duration, create bool) (cron.TouchSessionResult, error) {
	if owner == "" || ttl <= 0 {
		return cron.TouchSessionResult{}, errors.New("cronmysql: invalid session parameters")
	}
	if create {
		if _, err := s.db.ExecContext(ctx,
			`DELETE FROM cron_sessions WHERE expires_at <= NOW(6) LIMIT 100`); err != nil {
			return cron.TouchSessionResult{}, err
		}
		if _, err := s.db.ExecContext(ctx,
			`INSERT INTO cron_sessions (owner, expires_at) VALUES (?, NOW(6) + INTERVAL ? MICROSECOND)`,
			owner, ttl.Microseconds()); err != nil {
			return cron.TouchSessionResult{}, err
		}
	} else {
		res, err := s.db.ExecContext(ctx,
			`UPDATE cron_sessions SET expires_at = NOW(6) + INTERVAL ? MICROSECOND
			 WHERE owner = ? AND expires_at > NOW(6)`,
			ttl.Microseconds(), owner)
		if err != nil {
			return cron.TouchSessionResult{}, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return cron.TouchSessionResult{}, err
		} else if n == 0 {
			return cron.TouchSessionResult{}, cron.ErrSessionLost
		}
	}

	rows, err := s.db.QueryContext(ctx,
		`SELECT owner FROM cron_sessions WHERE expires_at > NOW(6) ORDER BY owner`)
	if err != nil {
		return cron.TouchSessionResult{}, err
	}
	defer rows.Close()
	var owners []string
	for rows.Next() {
		var o string
		if err := rows.Scan(&o); err != nil {
			return cron.TouchSessionResult{}, err
		}
		owners = append(owners, o)
	}
	if err := rows.Err(); err != nil {
		return cron.TouchSessionResult{}, err
	}
	// The session was written no earlier than the caller's request start, so ttl is a safe lower bound.
	return cron.TouchSessionResult{ValidFor: ttl, ActiveOwners: owners}, nil
}

// CloseSession deletes the session; shards owned by a missing session are claimable.
func (s *Store) CloseSession(ctx context.Context, owner string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM cron_sessions WHERE owner = ?`, owner)
	return err
}

// AcquireShards claims unowned or dead-session shards and returns the requested shards owned by owner.
func (s *Store) AcquireShards(ctx context.Context, owner string, shards []uint32) ([]cron.AcquiredShard, error) {
	if len(shards) == 0 {
		return nil, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var one int
	err = tx.QueryRowContext(ctx,
		`SELECT 1 FROM cron_sessions WHERE owner = ? AND expires_at > NOW(6) FOR SHARE`, owner).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, cron.ErrSessionLost
	}
	if err != nil {
		return nil, err
	}

	in, shardArgs := inList(shards)
	values := strings.TrimSuffix(strings.Repeat("(?),", len(shards)), ",")
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO cron_shards (shard) VALUES `+values+` ON DUPLICATE KEY UPDATE shard = shard`,
		shardArgs...); err != nil {
		return nil, err
	}
	// The join reads sessions with a locking read, so a session that is live at update time keeps its shards.
	args := append([]any{owner}, shardArgs...)
	args = append(args, owner)
	if _, err := tx.ExecContext(ctx,
		`UPDATE cron_shards AS s
		 LEFT JOIN cron_sessions AS o ON o.owner = s.owner AND o.expires_at > NOW(6)
		 SET s.owner = ?
		 WHERE s.shard IN (`+in+`) AND s.owner <> ? AND o.owner IS NULL`,
		args...); err != nil {
		return nil, err
	}

	rows, err := tx.QueryContext(ctx,
		`SELECT shard, last_slot FROM cron_shards WHERE owner = ? AND shard IN (`+in+`) ORDER BY shard`,
		append([]any{owner}, shardArgs...)...)
	if err != nil {
		return nil, err
	}
	var acquired []cron.AcquiredShard
	for rows.Next() {
		var a cron.AcquiredShard
		if err := rows.Scan(&a.Shard, &a.LastSlot); err != nil {
			rows.Close()
			return nil, err
		}
		acquired = append(acquired, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return acquired, nil
}

// AdvanceSlots monotonically advances last_slot for shards still owned by owner.
func (s *Store) AdvanceSlots(ctx context.Context, owner string, shards []uint32, slot int64) error {
	if len(shards) == 0 {
		return nil
	}
	in, shardArgs := inList(shards)
	_, err := s.db.ExecContext(ctx,
		`UPDATE cron_shards SET last_slot = GREATEST(last_slot, ?) WHERE owner = ? AND shard IN (`+in+`)`,
		append([]any{slot, owner}, shardArgs...)...)
	return err
}

// ReleaseShards clears ownership of shards still owned by owner and records slot monotonically.
func (s *Store) ReleaseShards(ctx context.Context, owner string, shards []uint32, slot int64) error {
	if len(shards) == 0 {
		return nil
	}
	in, shardArgs := inList(shards)
	_, err := s.db.ExecContext(ctx,
		`UPDATE cron_shards SET owner = '', last_slot = GREATEST(last_slot, ?)
		 WHERE owner = ? AND shard IN (`+in+`)`,
		append([]any{slot, owner}, shardArgs...)...)
	return err
}

// --- RecurringStore ---

// AnchorShards returns each shard's current change sequence.
func (s *Store) AnchorShards(ctx context.Context, shards []uint32) (map[uint32]string, error) {
	anchors := make(map[uint32]string, len(shards))
	for _, shard := range shards {
		anchors[shard] = "0"
	}
	if len(shards) == 0 {
		return anchors, nil
	}
	in, shardArgs := inList(shards)
	rows, err := s.db.QueryContext(ctx,
		`SELECT shard, last_seq FROM cron_shard_seq WHERE shard IN (`+in+`)`, shardArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var shard uint32
		var seq uint64
		if err := rows.Scan(&shard, &seq); err != nil {
			return nil, err
		}
		anchors[shard] = strconv.FormatUint(seq, 10)
	}
	return anchors, rows.Err()
}

// ScanRecurring pages active jobs in (shard, id) order.
func (s *Store) ScanRecurring(ctx context.Context, req cron.ScanRecurringRequest) (cron.ScanRecurringResult, error) {
	if len(req.Shards) == 0 {
		return cron.ScanRecurringResult{}, nil
	}
	limit := pageLimit(req.Limit)
	in, args := inList(req.Shards)
	query := `SELECT shard, id, schedule, location, target_kind, target, payload
		FROM cron_recurring_jobs WHERE shard IN (` + in + `) AND deleted = 0`
	if req.Cursor != nil {
		query += ` AND (shard > ? OR (shard = ? AND id > ?))`
		args = append(args, req.Cursor.Shard, req.Cursor.Shard, []byte(req.Cursor.JobID))
	}
	query += ` ORDER BY shard, id LIMIT ?`
	args = append(args, limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return cron.ScanRecurringResult{}, err
	}
	defer rows.Close()
	var jobs []cron.RecurringJob
	for rows.Next() {
		var j cron.RecurringJob
		var id []byte
		var target string
		if err := rows.Scan(&j.Shard, &id, &j.Schedule, &j.Location, &j.TargetKind, &target, &j.Payload); err != nil {
			return cron.ScanRecurringResult{}, err
		}
		j.ID, j.Target = string(id), gen.Atom(target)
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return cron.ScanRecurringResult{}, err
	}
	var next *cron.JobCursor
	if len(jobs) > limit {
		jobs = jobs[:limit]
		last := jobs[limit-1]
		next = &cron.JobCursor{Shard: last.Shard, JobID: last.ID}
	}
	return cron.ScanRecurringResult{Jobs: jobs, NextCursor: next}, nil
}

// PollRecurringChanges returns the latest state of jobs changed after each shard's cursor. Shards left
// without budget report HasMore with their unchanged cursor, so the scheduler polls them again.
func (s *Store) PollRecurringChanges(ctx context.Context, req cron.PollChangesRequest) (cron.PollChangesResult, error) {
	if len(req.Shards) == 0 {
		return cron.PollChangesResult{}, nil
	}
	limit := pageLimit(req.Limit)
	// One snapshot keeps last_seq consistent with the change rows read below.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return cron.PollChangesResult{}, err
	}
	defer tx.Rollback()

	type seqState struct{ last, min uint64 }
	ids := make([]uint32, len(req.Shards))
	for i, sc := range req.Shards {
		ids[i] = sc.Shard
	}
	in, shardArgs := inList(ids)
	states := make(map[uint32]seqState, len(ids))
	rows, err := tx.QueryContext(ctx,
		`SELECT shard, last_seq, min_seq FROM cron_shard_seq WHERE shard IN (`+in+`)`, shardArgs...)
	if err != nil {
		return cron.PollChangesResult{}, err
	}
	for rows.Next() {
		var shard uint32
		var st seqState
		if err := rows.Scan(&shard, &st.last, &st.min); err != nil {
			rows.Close()
			return cron.PollChangesResult{}, err
		}
		states[shard] = st
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return cron.PollChangesResult{}, err
	}

	var out []cron.ShardChanges
	budget := limit // Limit bounds the total changes returned across all requested shards.
	for _, sc := range req.Shards {
		cur, err := parseSeq(sc.Cursor)
		st, ok := states[sc.Shard]
		switch {
		case err != nil, !ok && cur > 0, ok && (cur < st.min || cur > st.last):
			out = append(out, cron.ShardChanges{Shard: sc.Shard, ResyncRequired: true})
			continue
		case !ok, cur == st.last:
			continue
		case budget == 0:
			out = append(out, cron.ShardChanges{Shard: sc.Shard, NextCursor: sc.Cursor, HasMore: true})
			continue
		}
		changes, seqs, err := pollShard(ctx, tx, sc.Shard, cur, budget+1)
		if err != nil {
			return cron.PollChangesResult{}, err
		}
		next, hasMore := st.last, false
		if len(changes) > budget {
			changes, hasMore = changes[:budget], true
			next = seqs[budget-1]
		}
		budget -= len(changes)
		out = append(out, cron.ShardChanges{
			Shard:      sc.Shard,
			Changes:    changes,
			NextCursor: strconv.FormatUint(next, 10),
			HasMore:    hasMore,
		})
	}
	return cron.PollChangesResult{Shards: out}, nil
}

func pollShard(ctx context.Context, tx *sql.Tx, shard uint32, after uint64, limit int) ([]cron.JobChange, []uint64, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT id, schedule, location, target_kind, target, payload, deleted, change_seq
		 FROM cron_recurring_jobs WHERE shard = ? AND change_seq > ? ORDER BY change_seq LIMIT ?`,
		shard, after, limit)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var changes []cron.JobChange
	var seqs []uint64
	for rows.Next() {
		j := cron.RecurringJob{Shard: shard}
		var id []byte
		var target string
		var deleted bool
		var seq uint64
		if err := rows.Scan(&id, &j.Schedule, &j.Location, &j.TargetKind, &target, &j.Payload, &deleted, &seq); err != nil {
			return nil, nil, err
		}
		j.ID, j.Target = string(id), gen.Atom(target)
		if deleted {
			changes = append(changes, cron.JobChange{Type: cron.JobChangeDelete, JobID: j.ID})
		} else {
			changes = append(changes, cron.JobChange{Type: cron.JobChangeUpsert, Job: j})
		}
		seqs = append(seqs, seq)
	}
	return changes, seqs, rows.Err()
}

// --- OnceStore ---

// ScanDueOnce pages one-shot jobs of slot in (shard, id) order.
func (s *Store) ScanDueOnce(ctx context.Context, req cron.ScanDueOnceRequest) (cron.ScanDueOnceResult, error) {
	if len(req.Shards) == 0 {
		return cron.ScanDueOnceResult{}, nil
	}
	limit := pageLimit(req.Limit)
	in, shardArgs := inList(req.Shards)
	args := append([]any{req.Slot}, shardArgs...)
	query := `SELECT shard, id, target_kind, target, payload
		FROM cron_once_jobs WHERE slot = ? AND shard IN (` + in + `)`
	if req.Cursor != nil {
		query += ` AND (shard > ? OR (shard = ? AND id > ?))`
		args = append(args, req.Cursor.Shard, req.Cursor.Shard, []byte(req.Cursor.JobID))
	}
	query += ` ORDER BY shard, id LIMIT ?`
	args = append(args, limit+1)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return cron.ScanDueOnceResult{}, err
	}
	defer rows.Close()
	var jobs []cron.OnceJob
	for rows.Next() {
		j := cron.OnceJob{Slot: req.Slot}
		var id []byte
		var target string
		if err := rows.Scan(&j.Shard, &id, &j.TargetKind, &target, &j.Payload); err != nil {
			return cron.ScanDueOnceResult{}, err
		}
		j.ID, j.Target = string(id), gen.Atom(target)
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return cron.ScanDueOnceResult{}, err
	}
	var next *cron.JobCursor
	if len(jobs) > limit {
		jobs = jobs[:limit]
		last := jobs[limit-1]
		next = &cron.JobCursor{Shard: last.Shard, JobID: last.ID}
	}
	return cron.ScanDueOnceResult{Jobs: jobs, NextCursor: next}, nil
}

// --- CompactableStore ---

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

// CompactChanges purges delete tombstones applied by the shard owner and raises min_seq past them,
// so pollers whose cursor predates a purged tombstone receive ResyncRequired.
func (s *Store) CompactChanges(ctx context.Context, shard uint32, appliedCursor string) error {
	upTo, err := parseSeq(appliedCursor)
	if err != nil || upTo == 0 {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var maxSeq sql.NullInt64
	if err := tx.QueryRowContext(ctx,
		`SELECT MAX(change_seq) FROM (
		   SELECT change_seq FROM cron_recurring_jobs
		   WHERE shard = ? AND deleted = 1 AND change_seq <= ?
		   ORDER BY change_seq LIMIT ?
		 ) AS t`,
		shard, upTo, s.compactLimit).Scan(&maxSeq); err != nil {
		return err
	}
	if !maxSeq.Valid {
		return nil
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM cron_recurring_jobs WHERE shard = ? AND deleted = 1 AND change_seq <= ?`,
		shard, maxSeq.Int64); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE cron_shard_seq SET min_seq = GREATEST(min_seq, ?) WHERE shard = ?`,
		maxSeq.Int64, shard); err != nil {
		return err
	}
	return tx.Commit()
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

func pageLimit(limit int) int {
	if limit <= 0 {
		return 2000
	}
	return limit
}

func parseSeq(cursor string) (uint64, error) {
	if cursor == "" {
		return 0, nil
	}
	return strconv.ParseUint(cursor, 10, 64)
}
```
