package cron

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"ergo.services/ergo/gen"
	"github.com/qjpcpu/ergo-extensions/v2/system/internal/core"
)

func TestPlannedHandoffResumesMissingMinutes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stuck  bool
		delay  time.Duration
		expect string
	}{
		{"ready_same", false, 0, ""},
		{"ready_next", false, 2 * time.Second, "once@10:01,r@10:01"},
		{"same_name_after_entire_minute", false, 61 * time.Second, "once@10:01,r@10:01,r@10:02"},
		{"stuck_same", true, 0, "once@10:00,r@10:00"},
		{"stuck_next", true, 2 * time.Second, "once@10:00,r@10:00,r@10:01"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := newTestClock(time.Date(2026, 12, 13, 10, 0, 59, 0, time.UTC))
			slot := SlotOf(clk.Now())
			store := NewMemoryStore()
			store.UpsertRecurring(RecurringJob{ID: "r", Shard: 0, Schedule: "* * * * *", TargetKind: TargetActorRoute, Target: "sink"})
			one := slot + 1
			if tc.stuck {
				one = slot
			}
			store.PutOnce(OnceJob{ID: "once", Shard: 0, Slot: one, TargetKind: TargetActorRoute, Target: "sink"})
			a := startTestNode(t, "aa@localhost")
			book := testBook(a.Name())
			var mu sync.Mutex
			var before, after []string
			record := func(dst *[]string) TriggerFunc {
				return func(_ context.Context, _ gen.Process, _ RouteLocator, items []DispatchItem) (int, int, error) {
					mu.Lock()
					defer mu.Unlock()
					for _, x := range items {
						*dst = append(*dst, x.JobID+"@"+x.ScheduledAt.UTC().Format("15:04"))
					}
					return len(items), 0, nil
				}
			}
			opts := drainTestOptions(clk, record(&before))
			if tc.stuck {
				opts.Trigger = TriggerFunc(func(c context.Context, _ gen.Process, _ RouteLocator, items []DispatchItem) (int, int, error) {
					<-c.Done()
					return 0, len(items), c.Err()
				})
			}
			opts.DispatchTimeout = time.Minute
			p, e := a.SpawnRegister(ProcessName, Factory(store, book, opts), gen.ProcessOptions{})
			if e != nil {
				t.Fatal(e)
			}
			waitCond(t, 2*time.Second, func() bool {
				if tc.stuck {
					return getStats(t, a, p).InFlightDispatches == 2
				}
				last := persistedSlot(store, 0)
				return last == slot
			}, "ready before stop")
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			err := Drain(ctx, a)
			if tc.stuck && !errors.Is(err, context.DeadlineExceeded) || !tc.stuck && err != nil {
				t.Fatal("Drain", err)
			}
			if !tc.stuck {
				marks, e := store.LoadWatermarks(ctx, []uint32{0})
				if e != nil || marks[0] != checkpoint(slot, true) {
					t.Fatalf("Drain returned before handoff was saved: %v %v", marks, e)
				}
			}
			a.Stop()
			name := "bb@localhost"
			if tc.name == "same_name_after_entire_minute" {
				name = "aa@localhost"
			}
			b := startTestNode(t, name)
			last := persistedSlot(store, 0)
			clk.Advance(tc.delay)
			book.SetAvailableNodes(core.NewNodeList(b.Name()))
			opts.Trigger = record(&after)
			bp, e := b.SpawnRegister(ProcessName, Factory(store, book, opts), gen.ProcessOptions{})
			if e != nil {
				t.Fatal(e)
			}
			waitCond(t, 2*time.Second, func() bool {
				s := persistedSlot(store, 0)
				return getStats(t, b, bp).ActiveShards == 1 && s == SlotOf(clk.Now())
			}, "B done")
			mu.Lock()
			defer mu.Unlock()
			sort.Strings(after)
			t.Logf("Drain=%v, A=%v, watermark=%d, B=%v, at %s", err, before, last, after, clk.Now().Format("15:04:05"))
			if strings.Join(after, ",") != tc.expect {
				t.Fatalf("expected %s", tc.expect)
			}
		})
	}
}

func TestDrainMinuteWithReadInProgress(t *testing.T) {
	clk := newTestClock(time.Date(2026, 12, 13, 10, 0, 59, 0, time.UTC))
	slot := SlotOf(clk.Now())
	base := NewMemoryStore()
	base.PutOnce(OnceJob{ID: "pending", Shard: 0, Slot: slot, TargetKind: TargetActorRoute, Target: "sink"})
	base.PutOnce(OnceJob{ID: "next", Shard: 0, Slot: slot + 1, TargetKind: TargetActorRoute, Target: "sink"})
	started := make(chan struct{})
	store := &hookStore{MemoryStore: base, onScanOnce: func(ctx context.Context, _ int64, _ []uint32, _ *JobCursor, _ int) ([]OnceJob, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	var mu sync.Mutex
	var seen []string
	opts := drainTestOptions(clk, TriggerFunc(func(_ context.Context, _ gen.Process, _ RouteLocator, items []DispatchItem) (int, int, error) {
		mu.Lock()
		defer mu.Unlock()
		for _, x := range items {
			seen = append(seen, x.JobID)
		}
		return len(items), 0, nil
	}))
	a := startTestNode(t, "aa@localhost")
	b := startTestNode(t, "bb@localhost")
	book := testBook(a.Name())
	pid, err := a.SpawnRegister(ProcessName, Factory(store, book, opts), gen.ProcessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("no once page request")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() {
		time.Sleep(80 * time.Millisecond)
		clk.Advance(time.Second)
		a.Send(pid, msgMinuteTick{})
	}()
	if err := Drain(ctx, a); err != nil {
		t.Fatal("drain failed", err)
	}
	a.Stop()
	last := persistedSlot(base, 0)
	clk.Advance(time.Second)
	book.SetAvailableNodes(core.NewNodeList(b.Name()))
	if _, err := b.SpawnRegister(ProcessName, Factory(base, book, opts), gen.ProcessOptions{}); err != nil {
		t.Fatal(err)
	}
	waitCond(t, 2*time.Second, func() bool { s := persistedSlot(base, 0); return s == slot+1 }, "B done")
	mu.Lock()
	defer mu.Unlock()
	t.Logf("drain success, previous watermark=%d, slot=%d, seen=%v", last, slot, seen)
	sort.Strings(seen)
	if strings.Join(seen, ",") != "next,pending" {
		t.Fatal(seen)
	}
}
