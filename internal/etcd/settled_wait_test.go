package etcd

import (
	"fmt"
	"testing"
	"time"
)

// The slot of each name in a period, worked out independently (FNV-1a 64)
// and kept as literals: a slot is the object's name modulo its settled
// period, and every name keeps its own.
const (
	slotEast       = 24756806230 // FNV-1a 64("ns/east") mod 30s
	slotEvents     = 16753855109 // FNV-1a 64("etcd-system/events") mod 30s
	slotEventsZero = 2049458008  // FNV-1a 64("etcd-system/events-0") mod 30s
	slotEastOneSec = 756806230   // FNV-1a 64("ns/east") mod 1s
)

// settledTestNow is midnight UTC on the day the reconciler tests hold still
// at: a whole number of both 30s and 1s periods, so a wait at it is the slot.
var settledTestNow = time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)

// settledWait places an object at the slot of its namespace/name in the
// period: the wait is the distance from now to that slot, in (0, period]. A
// wait of zero is the whole period, and a period below a second is a second.
func TestSettledWaitFollowsTheFormula(t *testing.T) {
	epoch := time.Unix(0, 0).UTC()
	for _, tc := range []struct {
		name   string
		object string
		period time.Duration
		now    time.Time
		want   time.Duration
	}{
		{"slot at the fixed clock", "ns/east", 30 * time.Second, settledTestNow, slotEast},
		{"a seven second period", "ns/east", 7 * time.Second, settledTestNow, 6756806230},
		{"another name keeps its own slot", "etcd-system/events", 30 * time.Second, settledTestNow, slotEvents},
		{"a member name keeps its own slot", "etcd-system/events-0", 30 * time.Second, settledTestNow, slotEventsZero},
		{"now exactly on the slot waits the whole period", "ns/east", 30 * time.Second, epoch.Add(slotEast), 30 * time.Second},
		{"now a period on the slot waits the whole period", "ns/east", 30 * time.Second, epoch.Add(slotEast + 5*30*time.Second), 30 * time.Second},
		{"a second after the slot", "ns/east", 30 * time.Second, epoch.Add(slotEast + time.Second), 29 * time.Second},
		{"a second before the slot", "ns/east", 30 * time.Second, epoch.Add(slotEast - time.Second), time.Second},
		{"a period earlier, a second before the slot", "ns/east", 30 * time.Second, epoch.Add(slotEast - time.Second - 30*time.Second), time.Second},
		{"a sub-second period clamps to a second", "ns/east", 200 * time.Millisecond, settledTestNow, slotEastOneSec},
		{"a zero period clamps to a second", "ns/east", 0, settledTestNow, slotEastOneSec},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := settledWait(tc.object, tc.period, tc.now); got != tc.want {
				t.Errorf("settledWait(%q, %v, %v): want %v, got %v", tc.object, tc.period, tc.now, tc.want, got)
			}
		})
	}
}

// The slots of a fleet spread over the period: 200 names in one namespace at
// one moment cover all of it, and each name comes back at the same wait every
// period.
func TestSettledWaitSpreadsNamesOverThePeriod(t *testing.T) {
	const (
		names   = 200
		period  = 30 * time.Second
		buckets = 6
	)
	now := settledTestNow
	waits := make(map[time.Duration]struct{}, names)
	spread := make([]int, buckets)
	for i := range names {
		name := fmt.Sprintf("fleet/c%d", i)
		wait := settledWait(name, period, now)
		if wait <= 0 || wait > period {
			t.Fatalf("wait of %s should be in (0, %v], got %v", name, period, wait)
		}
		if again := settledWait(name, period, now); again != wait {
			t.Errorf("%s should keep its slot: first wait %v, then %v", name, wait, again)
		}
		if later := settledWait(name, period, now.Add(period)); later != wait {
			t.Errorf("%s should come back at the same wait a period later: %v, then %v", name, wait, later)
		}
		waits[wait] = struct{}{}
		bucket := int(wait / (period / buckets))
		if bucket >= buckets {
			bucket = buckets - 1
		}
		spread[bucket]++
	}
	if len(waits) != names {
		t.Errorf("%d names should fill %d distinct slots, got %d", names, names, len(waits))
	}
	for i, count := range spread {
		if count == 0 {
			t.Errorf("the %v slot of the period is empty: spread %v", time.Duration(i)*period/buckets, spread)
		}
	}
}
