package cron

import (
	"context"
	"errors"
	"time"

	"ergo.services/ergo/gen"
)

const (
	ProcessName       = gen.Atom("extensions_cron")
	LocationUTC       = "UTC"
	DefaultShardCount = uint32(4096)
)

// ErrSessionLost indicates that the caller's session no longer exists or has expired.
var ErrSessionLost = errors.New("cron session lost")

// TargetKind specifies how a triggered job is addressed.
type TargetKind uint8

const (
	// TargetLocalProcess sends to a locally registered process (gen.Atom) on the firing node.
	TargetLocalProcess TargetKind = iota
	// TargetActorRoute resolves the target PID through RouteLocator (v2 ActorRoutes) and sends globally.
	TargetActorRoute
)

// RecurringJob defines a minute-resolution 5-field cron job.
type RecurringJob struct {
	ID         string
	Shard      uint32
	Schedule   string
	Location   string
	TargetKind TargetKind
	Target     gen.Atom
	Payload    []byte
}

// OnceJob defines a one-shot job scheduled for a specific minute slot (UnixSec / 60).
type OnceJob struct {
	ID         string
	Shard      uint32
	Slot       int64
	TargetKind TargetKind
	Target     gen.Atom
	Payload    []byte
}

// JobCursor is a composite (Shard, JobID) keyset pagination cursor.
// A nil pointer represents the first page, avoiding ambiguity with Shard == 0.
type JobCursor struct {
	Shard uint32
	JobID string
}

// TouchSessionResult reports the confirmed remaining session validity and live session owners.
type TouchSessionResult struct {
	ValidFor     time.Duration
	ActiveOwners []string
}

// AcquiredShard describes a shard currently owned by the caller along with its persisted watermark.
type AcquiredShard struct {
	Shard    uint32
	LastSlot int64 // -1 when no slot has ever been completed.
}

// ScanRecurringRequest paginates active recurring jobs across a sorted, deduplicated shard list.
type ScanRecurringRequest struct {
	Shards []uint32
	Cursor *JobCursor
	Limit  int
}

// ScanRecurringResult returns jobs ordered strictly by (Shard ASC, ID ASC).
// A nil NextCursor indicates all requested shards have been completely scanned.
type ScanRecurringResult struct {
	Jobs       []RecurringJob
	NextCursor *JobCursor
}

// ShardSyncCursor pairs a shard with its last applied opaque change cursor.
type ShardSyncCursor struct {
	Shard  uint32
	Cursor string
}

// JobChangeType distinguishes recurring job upserts from deletions.
type JobChangeType uint8

const (
	JobChangeUpsert JobChangeType = iota + 1
	JobChangeDelete
)

// JobChange represents one committed recurring job state change.
type JobChange struct {
	Type  JobChangeType
	Job   RecurringJob
	JobID string
}

// ShardChanges carries incremental recurring job changes for one shard.
type ShardChanges struct {
	Shard          uint32
	Changes        []JobChange
	NextCursor     string
	HasMore        bool
	ResyncRequired bool
}

// PollChangesRequest polls incremental recurring job changes for owned shards.
// Limit bounds the total number of changes returned across all shards; a shard with changes left
// out by the limit must be reported with HasMore and its unchanged cursor rather than omitted.
type PollChangesRequest struct {
	Shards []ShardSyncCursor
	Limit  int
}

// PollChangesResult reports shards that have changes, more pages, or require resync.
type PollChangesResult struct {
	Shards []ShardChanges
}

// ScanDueOnceRequest paginates one-shot jobs due at Slot across a sorted, deduplicated shard list.
type ScanDueOnceRequest struct {
	Slot   int64
	Shards []uint32
	Cursor *JobCursor
	Limit  int
}

// ScanDueOnceResult returns due one-shot jobs ordered strictly by (Shard ASC, ID ASC).
// A nil NextCursor indicates all requested shards for Slot have been scanned.
type ScanDueOnceResult struct {
	Jobs       []OnceJob
	NextCursor *JobCursor
}

// LeaseStore manages node-level sessions and shard ownership/watermarks.
type LeaseStore interface {
	// TouchSession registers a new session (create=true) or extends a live session (create=false).
	// When create=false and the session is missing or expired, it must return ErrSessionLost.
	TouchSession(ctx context.Context, owner string, ttl time.Duration, create bool) (TouchSessionResult, error)
	// CloseSession terminates the owner's session, making all its shards immediately claimable.
	CloseSession(ctx context.Context, owner string) error
	// AcquireShards claims unowned or dead-session shards for a live owner and returns all shards owned by owner.
	AcquireShards(ctx context.Context, owner string, shards []uint32) ([]AcquiredShard, error)
	// AdvanceSlots monotonically advances last_slot for shards still owned by owner.
	AdvanceSlots(ctx context.Context, owner string, shards []uint32, slot int64) error
	// ReleaseShards releases ownership of shards still owned by owner while recording slot (if slot >= 0).
	ReleaseShards(ctx context.Context, owner string, shards []uint32, slot int64) error
}

// RecurringStore provides anchor, keyset scan, and eventual final-state incremental sync for recurring jobs.
type RecurringStore interface {
	// AnchorShards captures each shard's current change cursor before starting ScanRecurring.
	AnchorShards(ctx context.Context, shards []uint32) (map[uint32]string, error)
	// ScanRecurring paginates active recurring jobs ordered by (Shard ASC, ID ASC).
	ScanRecurring(ctx context.Context, req ScanRecurringRequest) (ScanRecurringResult, error)
	// PollRecurringChanges returns committed recurring job changes since each shard's cursor.
	PollRecurringChanges(ctx context.Context, req PollChangesRequest) (PollChangesResult, error)
}

// OnceStore provides minute-slot keyset scans for one-shot scheduled jobs.
type OnceStore interface {
	ScanDueOnce(ctx context.Context, req ScanDueOnceRequest) (ScanDueOnceResult, error)
}

// Store is the unified storage contract for the distributed cron scheduler.
type Store interface {
	LeaseStore
	RecurringStore
	OnceStore
}

// CompactableStore is an optional extension for backends that want the scheduler to drive periodic compaction.
type CompactableStore interface {
	// CompactOnce lets the backend reclaim one-shot jobs older than beforeSlot.
	// Invoked periodically by the active owner of shard 0; it should reclaim the whole backlog within ctx.
	CompactOnce(ctx context.Context, beforeSlot int64) error
	// CompactChanges notifies the backend that shard's active owner has applied changes through appliedCursor.
	CompactChanges(ctx context.Context, shard uint32, appliedCursor string) error
}

// RouteLocator resolves global actor route keys to full PIDs (satisfied by v2 AddressBook / ActorRoutes).
type RouteLocator interface {
	Locate(ctx context.Context, key gen.Atom) (gen.PID, bool, error)
}

// MessageTrigger is delivered to target processes when a job fires.
type MessageTrigger struct {
	JobID       string
	Shard       uint32
	ScheduledAt time.Time
	Once        bool
	Payload     []byte
}

// MessageTriggerBatch groups multiple triggers targeting the same process when EnableBatchTrigger is enabled.
type MessageTriggerBatch struct {
	Jobs []MessageTrigger
}

// DispatchItem represents a single job occurrence handed to a Trigger.
type DispatchItem struct {
	JobID       string
	Shard       uint32
	TargetKind  TargetKind
	Target      gen.Atom
	ScheduledAt time.Time
	Once        bool
	Payload     []byte
}

// Trigger delivers a batch of triggered jobs.
type Trigger interface {
	Fire(ctx context.Context, process gen.Process, locator RouteLocator, items []DispatchItem) (sent int, failed int, err error)
}

// InspectRequest requests human-readable scheduler diagnostics via HandleCall.
type InspectRequest struct{}

// StatsRequest requests typed scheduler statistics via HandleCall.
type StatsRequest struct{}

// Stats reports scheduler runtime metrics.
type Stats struct {
	Owner                string
	SessionActive        bool
	DesiredShards        int
	OwnedShards          int
	ActiveShards         int
	LoadingShards        int
	LoadedRecurringJobs  int
	PendingDispatches    int
	InFlightDispatches   int
	DispatchedTotal      uint64
	OnceDispatchedTotal  uint64
	DroppedDispatches    uint64
	LocalSendFailures    uint64
	RemoteDispatchErrors uint64
	SessionRenewFailures uint64
	SessionLosses        uint64
	ResyncCount          uint64
	InvalidRecurringJobs uint64
}

// SchedulerOptions configures distributed cron scheduling behavior.
type SchedulerOptions struct {
	ShardCount           uint32
	OwnerRingSalt        string
	SessionTTL           time.Duration
	SessionRenewInterval time.Duration
	LeaseSafetyMargin    time.Duration
	ReconcileInterval    time.Duration
	SyncInterval         time.Duration
	SlotFlushInterval    time.Duration
	OperationTimeout     time.Duration
	ShutdownTimeout      time.Duration
	InitDelay            time.Duration
	ScanPageSize         int
	ScanShardBatchSize   int
	ShardOpBatchSize     int
	ScanWorkers          int
	ScanMaxPagesPerSec   int
	SyncWorkers          int
	DispatchWorkers      int
	DispatchTimeout      time.Duration
	MaxPendingDispatches int
	MaxDispatchPerStep   int
	EnableBatchTrigger   bool
	OnceRetention        time.Duration
	CleanupInterval      time.Duration
	Trigger              Trigger

	// Clock overrides time.Now when non-nil (intended for deterministic tests).
	Clock func() time.Time
}

// WithDefaults fills zero-valued options with balanced production defaults.
func (o SchedulerOptions) WithDefaults() SchedulerOptions {
	if o.ShardCount == 0 {
		o.ShardCount = DefaultShardCount
	}
	if o.OwnerRingSalt == "" {
		o.OwnerRingSalt = "extensions_cron_owner"
	}
	if o.SessionTTL <= 0 {
		o.SessionTTL = 60 * time.Second
	}
	if o.SessionRenewInterval <= 0 {
		// Peers learn membership changes on renewal, so this bounds the handoff gap after a node leaves.
		o.SessionRenewInterval = 5 * time.Second
	}
	if o.LeaseSafetyMargin <= 0 {
		o.LeaseSafetyMargin = 5 * time.Second
	}
	if o.LeaseSafetyMargin >= o.SessionTTL {
		o.LeaseSafetyMargin = o.SessionTTL / 4
	}
	if o.SessionRenewInterval >= o.SessionTTL-o.LeaseSafetyMargin {
		o.SessionRenewInterval = (o.SessionTTL - o.LeaseSafetyMargin) / 2
		if o.SessionRenewInterval <= 0 {
			o.SessionRenewInterval = time.Second
		}
	}
	if o.ReconcileInterval <= 0 {
		o.ReconcileInterval = 3 * time.Second
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = 5 * time.Second
	}
	if o.SlotFlushInterval <= 0 {
		o.SlotFlushInterval = 2 * time.Second
	}
	if o.OperationTimeout <= 0 {
		o.OperationTimeout = 5 * time.Second
	}
	if o.ShutdownTimeout <= 0 {
		o.ShutdownTimeout = 2 * time.Second
	}
	if o.InitDelay <= 0 {
		o.InitDelay = 100 * time.Millisecond
	}
	if o.ScanPageSize <= 0 {
		o.ScanPageSize = 2000
	}
	if o.ScanShardBatchSize <= 0 {
		o.ScanShardBatchSize = 64
	}
	if o.ShardOpBatchSize <= 0 {
		o.ShardOpBatchSize = 200
	}
	if o.ScanWorkers <= 0 {
		o.ScanWorkers = 2
	}
	if o.ScanMaxPagesPerSec <= 0 {
		o.ScanMaxPagesPerSec = 20
	}
	if o.SyncWorkers <= 0 {
		o.SyncWorkers = 2
	}
	if o.DispatchWorkers <= 0 {
		o.DispatchWorkers = 16
	}
	if o.DispatchTimeout <= 0 {
		o.DispatchTimeout = 3 * time.Second
	}
	if o.MaxPendingDispatches <= 0 {
		o.MaxPendingDispatches = 65536
	}
	if o.MaxDispatchPerStep <= 0 {
		o.MaxDispatchPerStep = 2000
	}
	if o.OnceRetention == 0 {
		o.OnceRetention = 24 * time.Hour
	}
	if o.CleanupInterval == 0 {
		o.CleanupInterval = 5 * time.Minute
	}
	return o
}
