package cron

import (
	"bytes"
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	flagDayWildcard uint8 = 1 << iota
	flagDOWWildcard
)

var locationCache sync.Map // map[string]*time.Location

// compiledSchedule is a compact, map-free 5-field cron schedule (32 bytes on 64-bit).
type compiledSchedule struct {
	loc    *time.Location
	minute uint64 // bits 0..59
	hour   uint32 // bits 0..23
	day    uint32 // bits 1..31
	month  uint16 // bits 1..12
	dow    uint8  // bits 0..6 (Sunday=0)
	flags  uint8
}

type compiledRecurring struct {
	job      RecurringJob
	schedule compiledSchedule
}

// SlotOf returns the minute slot (Unix seconds / 60) containing t.
func SlotOf(t time.Time) int64 {
	sec := t.UTC().Unix()
	if sec >= 0 {
		return sec / 60
	}
	return (sec - 59) / 60
}

// SlotTime returns the UTC start time (HH:MM:00) of minute slot.
func SlotTime(slot int64) time.Time {
	return time.Unix(slot*60, 0).UTC()
}

// OnceSlot maps a target execution time to its minute slot by rounding up to the minute boundary.
func OnceSlot(runAt time.Time) int64 {
	utc := runAt.UTC()
	trunc := utc.Truncate(time.Minute)
	if utc.Equal(trunc) {
		return SlotOf(trunc)
	}
	return SlotOf(trunc) + 1
}

func loadLocationCached(name string) (*time.Location, error) {
	if name == "" || name == LocationUTC {
		return time.UTC, nil
	}
	if cached, ok := locationCache.Load(name); ok {
		return cached.(*time.Location), nil
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("load cron location %q: %w", name, err)
	}
	actual, _ := locationCache.LoadOrStore(name, loc)
	return actual.(*time.Location), nil
}

func compileRecurring(job RecurringJob) (compiledRecurring, error) {
	if job.ID == "" {
		return compiledRecurring{}, fmt.Errorf("cron job missing id")
	}
	if job.Target == "" {
		return compiledRecurring{}, fmt.Errorf("cron job %s missing target", job.ID)
	}
	sched, err := compileSchedule(job.Schedule, job.Location)
	if err != nil {
		return compiledRecurring{}, err
	}
	// Clone payload on ingress to isolate internal state from caller mutations.
	if len(job.Payload) > 0 {
		job.Payload = bytes.Clone(job.Payload)
	} else {
		job.Payload = nil
	}
	return compiledRecurring{job: job, schedule: sched}, nil
}

func compileSchedule(spec string, location string) (compiledSchedule, error) {
	fields := strings.Fields(spec)
	if len(fields) != 5 {
		return compiledSchedule{}, fmt.Errorf("invalid cron spec %q", spec)
	}
	loc, err := loadLocationCached(location)
	if err != nil {
		return compiledSchedule{}, err
	}
	minuteMask, _, err := parseFieldMask(fields[0], 0, 59)
	if err != nil {
		return compiledSchedule{}, err
	}
	hourMask, _, err := parseFieldMask(fields[1], 0, 23)
	if err != nil {
		return compiledSchedule{}, err
	}
	dayMask, dayWild, err := parseFieldMask(fields[2], 1, 31)
	if err != nil {
		return compiledSchedule{}, err
	}
	monthMask, _, err := parseFieldMask(fields[3], 1, 12)
	if err != nil {
		return compiledSchedule{}, err
	}
	dowMask, dowWild, err := parseFieldMask(fields[4], 0, 7)
	if err != nil {
		return compiledSchedule{}, err
	}
	// Cron allows Sunday as both 0 and 7.
	if dowMask&(1<<7) != 0 {
		dowMask &^= 1 << 7
		dowMask |= 1 << 0
	}
	var flags uint8
	if dayWild {
		flags |= flagDayWildcard
	}
	if dowWild {
		flags |= flagDOWWildcard
	}
	return compiledSchedule{
		loc:    loc,
		minute: minuteMask,
		hour:   uint32(hourMask),
		day:    uint32(dayMask),
		month:  uint16(monthMask),
		dow:    uint8(dowMask),
		flags:  flags,
	}, nil
}

func (c compiledSchedule) NextSlot(afterSlot int64) (int64, bool) {
	next, ok := c.Next(SlotTime(afterSlot))
	if !ok {
		return 0, false
	}
	return SlotOf(next), true
}

func (c compiledSchedule) Next(after time.Time) (time.Time, bool) {
	if c.minute == 0 || c.hour == 0 || c.day == 0 || c.month == 0 || c.dow == 0 {
		return time.Time{}, false
	}
	loc := c.loc
	if loc == nil {
		loc = time.UTC
	}
	start := after.In(loc).Truncate(time.Minute).Add(time.Minute)
	const maxMinutes = 366 * 24 * 60 * 5
	limit := start.Add(maxMinutes * time.Minute)
	for t := start; t.Before(limit); {
		var next time.Time
		switch {
		case !c.matchMonth(int(t.Month())):
			if nm, ok := nextSetBit(uint64(c.month), int(t.Month())+1, 12); ok {
				next = time.Date(t.Year(), time.Month(nm), 1, 0, 0, 0, 0, loc)
			} else {
				firstMonth := bits.TrailingZeros16(c.month)
				next = time.Date(t.Year()+1, time.Month(firstMonth), 1, 0, 0, 0, 0, loc)
			}
		case !c.matchesDay(t):
			next = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, loc)
		case !c.matchHour(t.Hour()):
			if nh, ok := nextSetBit(uint64(c.hour), t.Hour()+1, 23); ok {
				next = t.Add(time.Duration((nh-t.Hour())*60-t.Minute()) * time.Minute)
			} else {
				next = t.Add(time.Duration((24-t.Hour())*60-t.Minute()) * time.Minute)
			}
		case !c.matchMinute(t.Minute()):
			if nmin, ok := nextSetBit(c.minute, t.Minute()+1, 59); ok {
				next = t.Add(time.Duration(nmin-t.Minute()) * time.Minute)
			} else {
				next = t.Add(time.Duration(60-t.Minute()) * time.Minute)
			}
		default:
			return t.UTC(), true
		}
		// Recheck calendar fields at DST offset transitions, including repeated hours.
		_, end := t.ZoneBounds()
		if !end.IsZero() && end.Before(next) {
			next = end.Truncate(time.Minute)
			if next.Before(end) {
				next = next.Add(time.Minute)
			}
		}
		if !next.After(t) {
			next = t.Add(time.Minute)
		}
		t = next
	}
	return time.Time{}, false
}

func (c compiledSchedule) IsDueAt(t time.Time) bool {
	loc := c.loc
	if loc == nil {
		loc = time.UTC
	}
	return c.matches(t.In(loc))
}

func (c compiledSchedule) matches(t time.Time) bool {
	return c.matchMinute(t.Minute()) &&
		c.matchHour(t.Hour()) &&
		c.matchMonth(int(t.Month())) &&
		c.matchesDay(t)
}

func (c compiledSchedule) matchMinute(v int) bool {
	return v >= 0 && v <= 59 && (c.minute&(1<<uint(v))) != 0
}

func (c compiledSchedule) matchHour(v int) bool {
	return v >= 0 && v <= 23 && (c.hour&(1<<uint(v))) != 0
}

func (c compiledSchedule) matchMonth(v int) bool {
	return v >= 1 && v <= 12 && (c.month&(1<<uint(v))) != 0
}

func (c compiledSchedule) matchDay(v int) bool {
	return v >= 1 && v <= 31 && (c.day&(1<<uint(v))) != 0
}

func (c compiledSchedule) matchDOW(v int) bool {
	return v >= 0 && v <= 6 && (c.dow&(1<<uint(v))) != 0
}

func (c compiledSchedule) matchesDay(t time.Time) bool {
	dayWild := (c.flags & flagDayWildcard) != 0
	dowWild := (c.flags & flagDOWWildcard) != 0
	switch {
	case dayWild && dowWild:
		return true
	case dayWild:
		return c.matchDOW(int(t.Weekday()))
	case dowWild:
		return c.matchDay(t.Day())
	default:
		return c.matchDay(t.Day()) || c.matchDOW(int(t.Weekday()))
	}
}

func nextSetBit(mask uint64, from int, max int) (int, bool) {
	if from > max {
		return 0, false
	}
	shifted := mask >> uint(from)
	if shifted == 0 {
		return 0, false
	}
	pos := from + bits.TrailingZeros64(shifted)
	if pos > max {
		return 0, false
	}
	return pos, true
}

func parseFieldMask(expr string, min int, max int) (uint64, bool, error) {
	var mask uint64
	wildcard := expr == "*"
	for _, part := range strings.Split(expr, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return 0, false, fmt.Errorf("invalid cron field %q", expr)
		}
		if err := addFieldMask(&mask, part, min, max); err != nil {
			return 0, false, err
		}
	}
	if mask == 0 {
		return 0, false, fmt.Errorf("empty cron field %q", expr)
	}
	return mask, wildcard, nil
}

func addFieldMask(mask *uint64, expr string, min int, max int) error {
	step := 1
	rangeExpr := expr
	if strings.Contains(expr, "/") {
		parts := strings.Split(expr, "/")
		if len(parts) != 2 {
			return fmt.Errorf("invalid stepped cron field %q", expr)
		}
		rangeExpr = parts[0]
		parsedStep, err := strconv.Atoi(parts[1])
		if err != nil || parsedStep <= 0 {
			return fmt.Errorf("invalid step in cron field %q", expr)
		}
		step = parsedStep
	}

	start := min
	end := max
	switch {
	case rangeExpr == "*":
	case strings.Contains(rangeExpr, "-"):
		parts := strings.Split(rangeExpr, "-")
		if len(parts) != 2 {
			return fmt.Errorf("invalid range in cron field %q", expr)
		}
		var err error
		start, err = strconv.Atoi(parts[0])
		if err != nil {
			return fmt.Errorf("invalid range start in cron field %q", expr)
		}
		end, err = strconv.Atoi(parts[1])
		if err != nil {
			return fmt.Errorf("invalid range end in cron field %q", expr)
		}
	default:
		value, err := strconv.Atoi(rangeExpr)
		if err != nil {
			return fmt.Errorf("invalid cron field %q", expr)
		}
		start = value
		end = value
	}
	if start < min || end > max || start > end {
		return fmt.Errorf("cron field %q out of range", expr)
	}
	for value := start; value <= end; value += step {
		*mask |= 1 << uint(value)
	}
	return nil
}
