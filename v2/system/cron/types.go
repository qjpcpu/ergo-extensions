package cron

import (
	"context"
	"time"

	"ergo.services/ergo/gen"
)

const (
	ProcessName       = gen.Atom("extensions_cron")
	LocationUTC       = "UTC"
	DefaultShardCount = uint32(4096)
)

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

// Watermark is an ordered, opaque shard checkpoint. Backends store it as a
// signed integer. A planned handoff sorts after the same completed minute
// and before any progress in the following minute.
type Watermark int64

func checkpoint(slot int64, handoff bool) Watermark {
	w := Watermark(slot << 1)
	if handoff {
		w++
	}
	return w
}

func (w Watermark) slot() int64   { return int64(w) >> 1 }
func (w Watermark) handoff() bool { return w&1 != 0 }

// Store persists jobs and progress. LoadWatermarks omits missing shards.
// SaveWatermarks keeps the maximum per shard, including across concurrent
// calls. The scheduler can retry a partially successful batch.
type Store interface {
	Jobs
	LoadWatermarks(ctx context.Context, shards []uint32) (map[uint32]Watermark, error)
	SaveWatermarks(ctx context.Context, marks map[uint32]Watermark) error
}

// Jobs reads sorted shard IDs. Fill each page to n rows across all shards
// unless the result is exhausted. Returned data must outlive the call.
// Recurring and Once use (shard, ID) order strictly after the cursor. A nil
// cursor starts the first page.
// Changes returns one bound per shard and up to n change rows from the same
// snapshot, ordered by shard then commit. Include rows after the supplied
// cursor through Head. An empty cursor requests only the bound. Omit rows
// for expired cursors so the scheduler can reload those shards.
type Jobs interface {
	Recurring(ctx context.Context, shards []uint32, after *JobCursor, n int) ([]RecurringJob, error)
	Once(ctx context.Context, slot int64, shards []uint32, after *JobCursor, n int) ([]OnceJob, error)
	Changes(ctx context.Context, cursors []ShardSyncCursor, n int) ([]Bound, []ChangeRow, error)
}

// Bound identifies the non-empty latest committed cursor or requests a reload.
type Bound struct {
	Shard   uint32
	Head    string
	Expired bool
}

// ChangeRow carries the position immediately after one job change.
type ChangeRow struct {
	Shard  uint32
	Cursor string
	Change JobChange
}

// ChangeCompactor optionally reclaims history through each applied cursor.
type ChangeCompactor interface {
	CompactChanges(ctx context.Context, through []ShardSyncCursor) error
}

// OnceCompactor optionally reclaims one-shot jobs older than beforeSlot.
type OnceCompactor interface {
	CompactOnce(ctx context.Context, beforeSlot int64) error
}

// Topology supplies the same membership view used by the other system actors.
type Topology interface {
	RouteLocator
	NodesVersion() int64
	PickNode(gen.Atom) gen.Atom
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
	ResyncCount          uint64
	InvalidRecurringJobs uint64
}

// SchedulerOptions configures distributed cron scheduling behavior.
type SchedulerOptions struct {
	ShardCount           uint32
	OwnerRingSalt        string
	RetryInterval        time.Duration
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
	if o.RetryInterval <= 0 {
		o.RetryInterval = 3 * time.Second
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
