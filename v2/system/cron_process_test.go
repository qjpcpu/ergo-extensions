package system_test

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/qjpcpu/ergo-extensions/v2/app"
	"github.com/qjpcpu/ergo-extensions/v2/registrar/mem"
	"github.com/qjpcpu/ergo-extensions/v2/system"
	cronpkg "github.com/qjpcpu/ergo-extensions/v2/system/cron"
)

type cronRouteReceiver struct {
	act.Actor
	mu   *sync.Mutex
	msgs *[]cronpkg.MessageTrigger
}

func (r *cronRouteReceiver) HandleMessage(from gen.PID, message any) error {
	switch msg := message.(type) {
	case cronpkg.MessageTrigger:
		r.mu.Lock()
		*r.msgs = append(*r.msgs, msg)
		r.mu.Unlock()
	case cronpkg.MessageTriggerBatch:
		r.mu.Lock()
		*r.msgs = append(*r.msgs, msg.Jobs...)
		r.mu.Unlock()
	}
	return nil
}

func TestCronShardsAssignedToSingleNodeAndRebalance(t *testing.T) {
	cluster := mem.NewCluster()
	const shardCount = 32

	store := cronpkg.NewMemoryStore()
	store.UpsertRecurring(cronpkg.RecurringJob{
		ID:         "job-a",
		Shard:      cronpkg.ShardFor("job-a", shardCount),
		Schedule:   "* * * * *",
		Location:   cronpkg.LocationUTC,
		TargetKind: cronpkg.TargetLocalProcess,
		Target:     gen.Atom("trigger_proc"),
	})
	store.UpsertRecurring(cronpkg.RecurringJob{
		ID:         "job-b",
		Shard:      cronpkg.ShardFor("job-b", shardCount),
		Schedule:   "* * * * *",
		Location:   cronpkg.LocationUTC,
		TargetKind: cronpkg.TargetLocalProcess,
		Target:     gen.Atom("trigger_proc"),
	})

	startCronNode := func(name string) app.Node {
		name = uniqueNodeName(name)
		n, err := app.StartSimpleNode(app.SimpleNodeOptions{
			ActorRoutePersistence: sharedIntegrationRoutes,
			NodeName:              name,
			Cookie:                "cron-test-cookie",
			Registrar:             mem.CreateWithCluster(cluster),
			CronStore:             store,
			CronSchedulerOptions: cronpkg.SchedulerOptions{
				ShardCount:           shardCount,
				SessionTTL:           5 * time.Second,
				SessionRenewInterval: 200 * time.Millisecond,
				LeaseSafetyMargin:    500 * time.Millisecond,
				ReconcileInterval:    100 * time.Millisecond,
				SyncInterval:         200 * time.Millisecond,
				InitDelay:            50 * time.Millisecond,
			},
		})
		if err != nil {
			t.Fatalf("start node %s: %v", name, err)
		}
		t.Cleanup(func() { n.Stop() })
		return n
	}

	n1 := startCronNode("node-a@127.0.0.1")
	n2 := startCronNode("node-b@127.0.0.1")

	waitUntil(t, 8*time.Second, func() bool {
		return loadedJobs(t, n1)+loadedJobs(t, n2) == 2 &&
			activeShards(t, n1)+activeShards(t, n2) == shardCount
	})

	// Scale out to 3 nodes: total owned active shards remains exact shardCount, jobs remain 2.
	n3 := startCronNode("node-c@127.0.0.1")
	waitUntil(t, 8*time.Second, func() bool {
		totalJobs := loadedJobs(t, n1) + loadedJobs(t, n2) + loadedJobs(t, n3)
		totalShards := activeShards(t, n1) + activeShards(t, n2) + activeShards(t, n3)
		return totalJobs == 2 && totalShards == shardCount && activeShards(t, n3) > 0
	})

	// Graceful stop of n2 releases its session immediately so n1 + n3 take over all shards promptly.
	n2.Stop()
	waitUntil(t, 8*time.Second, func() bool {
		totalJobs := loadedJobs(t, n1) + loadedJobs(t, n3)
		totalShards := activeShards(t, n1) + activeShards(t, n3)
		return totalJobs == 2 && totalShards == shardCount
	})
}

func TestCronTriggersGlobalRoutedActorAcrossNodes(t *testing.T) {
	cluster := mem.NewCluster()
	const shardCount = 8
	fixedNow := time.Date(2026, 12, 3, 10, 0, 15, 0, time.UTC)
	fixedClock := func() time.Time { return fixedNow }
	nowSlot := cronpkg.SlotOf(fixedNow)

	store := cronpkg.NewMemoryStore().WithClock(fixedClock)
	routeKey := gen.Atom("cron/test/global-receiver")
	store.PutOnce(cronpkg.OnceJob{
		ID:         "once-global-1",
		Shard:      cronpkg.ShardFor("once-global-1", shardCount),
		Slot:       nowSlot,
		TargetKind: cronpkg.TargetActorRoute,
		Target:     routeKey,
		Payload:    []byte("hello-global"),
	})

	var mu sync.Mutex
	var received []cronpkg.MessageTrigger

	startNode := func(name string, withReceiver bool, withCron bool) app.Node {
		name = uniqueNodeName(name)
		opts := app.SimpleNodeOptions{
			ActorRoutePersistence: sharedIntegrationRoutes,
			NodeName:              name,
			Cookie:                "cron-route-cookie",
			Registrar:             mem.CreateWithCluster(cluster),
		}
		if withCron {
			opts.CronStore = store
			opts.CronSchedulerOptions = cronpkg.SchedulerOptions{
				ShardCount:           shardCount,
				SessionTTL:           5 * time.Second,
				SessionRenewInterval: 200 * time.Millisecond,
				LeaseSafetyMargin:    500 * time.Millisecond,
				ReconcileInterval:    100 * time.Millisecond,
				SyncInterval:         200 * time.Millisecond,
				InitDelay:            50 * time.Millisecond,
				Clock:                fixedClock,
			}
		}
		n, err := app.StartSimpleNode(opts)
		if err != nil {
			t.Fatalf("start node %s: %v", name, err)
		}
		t.Cleanup(func() { n.Stop() })
		if withReceiver {
			routes := n.ActorRoutes()
			if _, err := n.Spawn(func() gen.ProcessBehavior {
				return routes.WithActorRoute(routeKey, &cronRouteReceiver{mu: &mu, msgs: &received})
			}, gen.ProcessOptions{}); err != nil {
				t.Fatalf("spawn global receiver: %v", err)
			}
		}
		return n
	}

	// Receiver node runs with CronStore=nil so the scheduler on n2 MUST cross the node boundary to deliver.
	n1 := startNode("cron-r1@127.0.0.1", true, false)
	n2 := startNode("cron-r2@127.0.0.1", false, true)

	waitUntil(t, 8*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) >= 1
	})

	mu.Lock()
	defer mu.Unlock()
	if received[0].JobID != "once-global-1" || !received[0].Once || string(received[0].Payload) != "hello-global" {
		t.Fatalf("unexpected routed trigger message: %+v", received[0])
	}
	if activeShards(t, n1) != 0 {
		t.Fatalf("expected disabled cron node n1 to own 0 shards, got %d", activeShards(t, n1))
	}
	if cronInspectInt(t, n1, "pending_dispatches") != 0 {
		t.Fatalf("expected disabled cron node n1 to report 0 pending dispatches")
	}
	if activeShards(t, n2) != shardCount {
		t.Fatalf("expected scheduler node n2 to own all %d shards, got %d", shardCount, activeShards(t, n2))
	}
}

func loadedJobs(t *testing.T, n app.Node) int {
	t.Helper()
	return cronInspectInt(t, n, "loaded_jobs")
}

func activeShards(t *testing.T, n app.Node) int {
	t.Helper()
	return cronInspectInt(t, n, "active_shards")
}

func cronInspectInt(t *testing.T, n app.Node, key string) int {
	t.Helper()
	res, err := n.ForwardCall(string(system.CronJobProcess), "inspect", app.ForwardNode(n.Name()))
	if err != nil {
		t.Fatalf("inspect cron process on node %s: %v", n.Name(), err)
	}
	stats, ok := res.(map[string]string)
	if !ok {
		t.Fatalf("unexpected inspect payload: %T", res)
	}
	value, err := strconv.Atoi(trimJSON(stats[key]))
	if err != nil {
		t.Fatalf("parse %s (%q): %v", key, stats[key], err)
	}
	return value
}

func trimJSON(v string) string {
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		return v[1 : len(v)-1]
	}
	return v
}
