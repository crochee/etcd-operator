package etcd

import (
	"sync"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// A pass of a controller starts when a worker takes an item off its
// workqueue. A burst of events — a fleet created at once, the Secrets
// cert-manager issues for it — fills the queue, and every worker takes an
// item at once: the passes start together, however many of them the API
// server can serve. A paced queue spaces the starts: a worker that took an
// item waits for its turn, one pass per interval, and starts it then. The
// item is off the queue while it waits, so no event of it is lost (the
// workqueue marks it dirty and hands it out again), and the wait never
// exceeds one interval, which is also how long a shutdown can be held up.
//
// The rate limiter of controller-runtime does not do this: it is asked only
// for an item that failed or asked to come back (AddRateLimited), while the
// events of an object are added to the queue at once.

// pacer spaces out the starts it is asked for: one interval apart, the first
// at once and so is one asked for after an idle interval. It is safe for
// concurrent use, and serves the callers in the order they take its lock.
type pacer struct {
	mu       sync.Mutex
	interval time.Duration
	next     time.Time
	// now is the clock the pacer counts on.
	now func() time.Time
}

// delay reserves the next start and returns how long to wait for it.
func (p *pacer) delay() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	start := now
	if p.next.After(start) {
		start = p.next
	}
	p.next = start.Add(p.interval)
	return start.Sub(now)
}

// pacedQueue is the workqueue of a controller whose passes start no faster
// than its pacer allows. Everything but the start of a pass is the workqueue
// it wraps.
type pacedQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	pacer *pacer
}

// newPacedQueue returns the queue of the controller named name, whose passes
// start at most perSecond a second. perSecond must be positive.
func newPacedQueue(name string, rateLimiter workqueue.TypedRateLimiter[reconcile.Request], perSecond int) *pacedQueue {
	return &pacedQueue{
		TypedRateLimitingInterface: workqueue.NewTypedRateLimitingQueueWithConfig(rateLimiter,
			workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{Name: name}),
		pacer: &pacer{interval: time.Second / time.Duration(perSecond), now: time.Now},
	}
}

// pacedNewQueue returns the constructor controller-runtime asks for the
// queue of a controller whose passes start at most perSecond a second.
func pacedNewQueue(perSecond int) func(string, workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
	return func(name string, rateLimiter workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
		return newPacedQueue(name, rateLimiter, perSecond)
	}
}

// Get takes the next item off the queue and waits for its turn to start it.
func (q *pacedQueue) Get() (reconcile.Request, bool) {
	item, shutdown := q.TypedRateLimitingInterface.Get()
	if shutdown {
		return item, true
	}
	if wait := q.pacer.delay(); wait > 0 {
		time.Sleep(wait)
	}
	return item, false
}
