package etcd

import (
	"hash/fnv"
	"time"
)

// settledWait returns how long the settled object named namespace/name waits
// for its next pass: the distance from now to the object's slot in the
// settled period, in (0, period]. The slot is FNV-1a 64 of the name modulo
// the period, so an object keeps the same slot across passes and restarts
// while the objects of a fleet spread over the period. A wait of zero is the
// whole period, and a period below a second is a second.
func settledWait(name string, period time.Duration, now time.Time) time.Duration {
	if period < time.Second {
		period = time.Second
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(name)) // hash.Hash never fails to write
	slot := int64(h.Sum64() % uint64(period))
	elapsed := now.UnixNano() % int64(period)
	if elapsed < 0 {
		elapsed += int64(period)
	}
	wait := (slot - elapsed) % int64(period)
	if wait <= 0 {
		wait += int64(period)
	}
	return time.Duration(wait)
}

// clock is now as Options.Now reports it, UTC, or time.Now when nil.
func (o *Options) clock() time.Time {
	if o.Now != nil {
		return o.Now().UTC()
	}
	return time.Now().UTC()
}

// settledWaitFor is the wait of a settled pass over the object named
// namespace/name: its slot in the settled requeue at the current clock.
func (o *Options) settledWaitFor(namespace, name string) time.Duration {
	return settledWait(namespace+"/"+name, o.settledRequeue(), o.clock())
}
