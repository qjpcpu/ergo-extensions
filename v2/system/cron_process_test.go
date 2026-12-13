package system_test

import (
	"strconv"
	"sync"
	"sync/atomic"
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
	from *gen.Atom
}

func (r *cronRouteReceiver) HandleMessage(from gen.PID, message any) error {
	switch msg := message.(type) {
	case cronpkg.MessageTrigger:
		r.mu.Lock()
		*r.from = from.Node
		*r.msgs = append(*r.msgs, msg)
		r.mu.Unlock()
	case cronpkg.MessageTriggerBatch:
		r.mu.Lock()
		*r.from = from.Node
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
				ShardCount:    shardCount,
				RetryInterval: 100 * time.Millisecond,
				SyncInterval:  200 * time.Millisecond,
				InitDelay:     50 * time.Millisecond,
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

	// Graceful stop of n2 updates the membership view so n1 + n3 take over all shards promptly.
	n2.Stop()
	waitUntil(t, 8*time.Second, func() bool {
		totalJobs := loadedJobs(t, n1) + loadedJobs(t, n3)
		totalShards := activeShards(t, n1) + activeShards(t, n3)
		return totalJobs == 2 && totalShards == shardCount
	})
}

func TestCronTriggersGlobalRoutedActorAcrossNodes(t *testing.T) {
	cluster := mem.NewCluster()
	const shardCount = 32
	fixedNow := time.Date(2026, 12, 3, 10, 0, 59, 900000000, time.UTC)
	var tick, takeOver atomic.Bool
	fixedClock := func() time.Time {
		if tick.Load() {
			return fixedNow.Add(time.Second)
		}
		return fixedNow
	}
	nowSlot := cronpkg.SlotOf(fixedNow)

	store := cronpkg.NewMemoryStore()
	routeKey := gen.Atom("cron/test/global-receiver")
	var sentBy gen.Atom
	var mu sync.Mutex
	var received []cronpkg.MessageTrigger

	startNode := func(name string, withReceiver bool) app.Node {
		name = uniqueNodeName(name)
		opts := app.SimpleNodeOptions{
			ActorRoutePersistence: sharedIntegrationRoutes,
			NodeName:              name,
			Cookie:                "cron-route-cookie",
			Registrar:             mem.CreateWithCluster(cluster),
			CronStore:             store,
			CronSchedulerOptions: cronpkg.SchedulerOptions{
				ShardCount:   shardCount,
				SyncInterval: 200 * time.Millisecond,
				InitDelay:    50 * time.Millisecond,
				Clock: func() time.Time {
					if withReceiver && takeOver.Load() {
						return fixedNow.Add(121 * time.Second)
					}
					return fixedClock()
				},
			},
		}
		n, err := app.StartSimpleNode(opts)
		if err != nil {
			t.Fatalf("start node %s: %v", name, err)
		}
		t.Cleanup(func() { n.Stop() })
		if withReceiver {
			routes := n.ActorRoutes()
			if _, err := n.Spawn(func() gen.ProcessBehavior {
				return routes.WithActorRoute(routeKey, &cronRouteReceiver{mu: &mu, msgs: &received, from: &sentBy})
			}, gen.ProcessOptions{}); err != nil {
				t.Fatalf("spawn global receiver: %v", err)
			}
		}
		return n
	}

	n1 := startNode("cron-r1@127.0.0.1", true)
	n2 := startNode("cron-r2@127.0.0.1", false)
	var id string
	var shard uint32
	waitUntil(t, 8*time.Second, func() bool {
		if n1.Topology().GetAvailableNodes().Len() != 2 || n2.Topology().GetAvailableNodes().Len() != 2 {
			return false
		}
		a, b := activeShards(t, n1), activeShards(t, n2)
		if a == 0 || b == 0 || a+b != shardCount {
			return false
		}
		for i := 0; i < 200; i++ {
			id = "once-global-" + strconv.Itoa(i)
			shard = cronpkg.ShardFor(id, shardCount)
			tok := gen.Atom("extensions_cron_owner:cron-shard:" + strconv.Itoa(int(shard)))
			if n1.Topology().PickNode(tok) == n2.Name() && n2.Topology().PickNode(tok) == n2.Name() {
				return true
			}
		}
		return false
	})
	store.PutOnce(cronpkg.OnceJob{ID: id, Shard: shard, Slot: nowSlot + 1, TargetKind: cronpkg.TargetActorRoute, Target: routeKey, Payload: []byte("hello-global")})
	tick.Store(true)
	waitUntil(t, 8*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) >= 1
	})

	mu.Lock()
	first, sender := received[0], sentBy
	mu.Unlock()
	if first.JobID != id || !first.Once || string(first.Payload) != "hello-global" || sender != n2.Name() {
		t.Fatalf("unexpected routed trigger %+v from %s", first, sender)
	}

	// Node 2 drains at 10:01. By the time node 1 observes the removal it
	// is 10:03, so the missed 10:02 occurrence requires planned replay.
	missed := nowSlot + 2
	store.PutOnce(cronpkg.OnceJob{ID: id, Shard: shard, Slot: missed, TargetKind: cronpkg.TargetActorRoute, Target: routeKey})
	takeOver.Store(true)
	n2.Stop()
	waitUntil(t, 8*time.Second, func() bool {
		if activeShards(t, n1) != shardCount {
			return false
		}
		mu.Lock()
		defer mu.Unlock()
		for _, job := range received {
			if job.JobID == id && job.ScheduledAt.Equal(cronpkg.SlotTime(missed)) {
				return true
			}
		}
		return false
	})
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
