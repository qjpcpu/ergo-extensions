package cron

import (
	"testing"
	"time"
	"unsafe"
)

func TestCompiledScheduleSizeAndLocationCache(t *testing.T) {
	if sz := unsafe.Sizeof(compiledSchedule{}); sz > 32 {
		t.Fatalf("compiledSchedule too large: got %d bytes, want <= 32", sz)
	}
	s1, err := compileSchedule("*/5 * * * *", "Asia/Shanghai")
	if err != nil {
		t.Fatalf("compile 1: %v", err)
	}
	s2, err := compileSchedule("0 8 * * *", "Asia/Shanghai")
	if err != nil {
		t.Fatalf("compile 2: %v", err)
	}
	if s1.loc != s2.loc {
		t.Fatal("expected cached *time.Location pointer to be reused across jobs")
	}
}

func TestCompileScheduleValidAndInvalid(t *testing.T) {
	valid := []struct {
		spec string
		loc  string
		base time.Time
		want time.Time
	}{
		{
			spec: "* * * * *",
			loc:  "UTC",
			base: time.Date(2026, 3, 27, 10, 0, 15, 0, time.UTC),
			want: time.Date(2026, 3, 27, 10, 1, 0, 0, time.UTC),
		},
		{
			spec: "*/15 8-10 * * *",
			loc:  "UTC",
			base: time.Date(2026, 3, 27, 7, 50, 0, 0, time.UTC),
			want: time.Date(2026, 3, 27, 8, 0, 0, 0, time.UTC),
		},
		{
			spec: "0 0 29 2 *", // leap year
			loc:  "UTC",
			base: time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC),
			want: time.Date(2028, 2, 29, 0, 0, 0, 0, time.UTC),
		},
		{
			spec: "30 9 * * 7", // Sunday alias 7 -> 0
			loc:  "UTC",
			base: time.Date(2026, 3, 28, 12, 0, 0, 0, time.UTC), // Saturday
			want: time.Date(2026, 3, 29, 9, 30, 0, 0, time.UTC), // Sunday
		},
		{
			spec: "0 0 15 * 1", // DOM OR DOW (both non-wildcard)
			loc:  "UTC",
			base: time.Date(2026, 3, 14, 0, 0, 0, 0, time.UTC), // Saturday Mar 14
			want: time.Date(2026, 3, 15, 0, 0, 0, 0, time.UTC), // Sunday Mar 15 matches DOM
		},
		{
			spec: "0 9 * * *",
			loc:  "Asia/Shanghai",
			base: time.Date(2026, 3, 27, 0, 30, 0, 0, time.UTC), // 08:30 CST
			want: time.Date(2026, 3, 27, 1, 0, 0, 0, time.UTC),  // 09:00 CST
		},
	}

	for _, tc := range valid {
		sched, err := compileSchedule(tc.spec, tc.loc)
		if err != nil {
			t.Fatalf("compile(%q, %q): %v", tc.spec, tc.loc, err)
		}
		got, ok := sched.Next(tc.base)
		if !ok || !got.Equal(tc.want) {
			t.Fatalf("Next(%q, %q, %s) = (%s, %v), want %s", tc.spec, tc.loc, tc.base, got, ok, tc.want)
		}
		if !sched.IsDueAt(got) {
			t.Fatalf("IsDueAt(%s) expected true for %q", got, tc.spec)
		}
	}

	invalid := []struct {
		spec string
		loc  string
	}{
		{"* * * *", "UTC"},
		{"* * * * * *", "UTC"},
		{"60 * * * *", "UTC"},
		{"* 24 * * *", "UTC"},
		{"* * 0 * *", "UTC"},
		{"* * * 13 *", "UTC"},
		{"* * * * 8", "UTC"},
		{"*/0 * * * *", "UTC"},
		{"5-2 * * * *", "UTC"},
		{"* * * * *", "Invalid/Timezone"},
	}
	for _, tc := range invalid {
		if _, err := compileSchedule(tc.spec, tc.loc); err == nil {
			t.Fatalf("expected error for invalid spec(%q, %q)", tc.spec, tc.loc)
		}
	}
}

func TestScheduleDSTTransitions(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("America/New_York zoneinfo unavailable: %v", err)
	}

	// Spring forward: 2026-03-08 02:00 jumps to 03:00 EDT (02:30 does not exist).
	sched, err := compileSchedule("30 2 * * *", "America/New_York")
	if err != nil {
		t.Fatalf("compile spring-forward: %v", err)
	}
	beforeSpring := time.Date(2026, 3, 8, 1, 0, 0, 0, ny)
	got, ok := sched.Next(beforeSpring)
	wantNextDay := time.Date(2026, 3, 9, 2, 30, 0, 0, ny).UTC()
	if !ok || !got.Equal(wantNextDay) {
		t.Fatalf("spring forward Next = %s (NY: %s), want %s", got, got.In(ny), wantNextDay)
	}

	// Fall back: 2026-11-01 01:00..01:59 occurs twice (EDT then EST).
	schedFall, err := compileSchedule("30 1 * * *", "America/New_York")
	if err != nil {
		t.Fatalf("compile fall-back: %v", err)
	}
	beforeFall := time.Date(2026, 11, 1, 0, 0, 0, 0, ny)
	first, ok := schedFall.Next(beforeFall)
	if !ok {
		t.Fatal("expected first 01:30 EDT")
	}
	second, ok := schedFall.Next(first)
	if !ok {
		t.Fatal("expected second 01:30 EST")
	}
	if second.Sub(first) != time.Hour {
		t.Fatalf("expected repeated DST hour 1h apart, got first=%s second=%s diff=%s", first, second, second.Sub(first))
	}
}

func TestSlotHelpersAndShardFor(t *testing.T) {
	exact := time.Date(2026, 12, 3, 10, 5, 0, 0, time.UTC)
	mid := time.Date(2026, 12, 3, 10, 5, 1, 0, time.UTC)
	if OnceSlot(exact) != SlotOf(exact) {
		t.Fatalf("exact minute boundary should map to same slot")
	}
	if OnceSlot(mid) != SlotOf(exact)+1 {
		t.Fatalf("mid-minute runAt should round up to next slot")
	}
	if !SlotTime(SlotOf(exact)).Equal(exact) {
		t.Fatalf("SlotTime round-trip failed")
	}
	if ShardFor("k", 0) != 0 {
		t.Fatalf("ShardFor with 0 count should return 0")
	}
	if ShardFor("order-1", DefaultShardCount) != ShardFor("order-1", DefaultShardCount) {
		t.Fatalf("ShardFor must be deterministic")
	}
}
