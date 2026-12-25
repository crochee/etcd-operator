package etcd

import (
	"slices"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// TestThePacerSpacesStartsOneIntervalApart is the pacer on a clock of its
// own: the first start is at once, each start after it is an interval later
// than the one before, and a start asked for after an idle interval is at
// once again.
func TestThePacerSpacesStartsOneIntervalApart(t *testing.T) {
	now := time.Unix(0, 0)
	p := &pacer{interval: 20 * time.Millisecond, now: func() time.Time { return now }}
	for i, want := range []time.Duration{0, 20 * time.Millisecond, 40 * time.Millisecond} {
		if got := p.delay(); got != want {
			t.Errorf("start %d waits %v, want %v", i, got, want)
		}
	}
	now = now.Add(time.Second)
	for i, want := range []time.Duration{0, 20 * time.Millisecond} {
		if got := p.delay(); got != want {
			t.Errorf("start %d after an idle interval waits %v, want %v", i, got, want)
		}
	}
}

// TestThePacerGivesEveryCallerItsOwnStart: workers ask at the same moment,
// and none of them is given the start of another.
func TestThePacerGivesEveryCallerItsOwnStart(t *testing.T) {
	now := time.Unix(0, 0)
	p := &pacer{interval: time.Millisecond, now: func() time.Time { return now }}
	const callers = 100
	waits := make([]time.Duration, callers)
	var wg sync.WaitGroup
	for i := range waits {
		wg.Add(1)
		go func() {
			defer wg.Done()
			waits[i] = p.delay()
		}()
	}
	wg.Wait()
	slices.Sort(waits)
	for i, wait := range waits {
		if want := time.Duration(i) * time.Millisecond; wait != want {
			t.Fatalf("the waits sorted are %v, want one start per millisecond from 0 to %v",
				waits, time.Duration(callers-1)*time.Millisecond)
		}
	}
}

// TestThePacedQueueSpacesTheStartsOfPasses: three items are in the queue and
// three workers are free, and the passes still start one after the other, 50
// milliseconds apart at 20 a second, in the order the items were added.
func TestThePacedQueueSpacesTheStartsOfPasses(t *testing.T) {
	q := newPacedQueue("paced", testRateLimiter(), 20)
	defer q.ShutDown()
	names := []string{"one", "two", "three"}
	for _, name := range names {
		q.Add(testRequest(name))
	}
	previous := time.Now()
	for i, want := range names {
		item, shutdown := q.Get()
		started := time.Now()
		if shutdown {
			t.Fatalf("pass %d: the queue shut down", i)
		}
		if item.Name != want {
			t.Errorf("pass %d started %q, want %q", i, item.Name, want)
		}
		q.Done(item)
		if i > 0 {
			if since := started.Sub(previous); since < 45*time.Millisecond {
				t.Errorf("pass %d started %v after the one before, want at least 45ms", i, since)
			}
		}
		previous = started
	}
}

// TestThePacedQueueIsTheQueueItWraps: what is not the start of a pass is the
// workqueue it wraps — the backoff of an item that failed, its Forget, and
// the shutdown of an empty queue.
func TestThePacedQueueIsTheQueueItWraps(t *testing.T) {
	q := newPacedQueue("paced", testRateLimiter(), 20)
	item := testRequest("one")
	q.AddRateLimited(item)
	if got := q.NumRequeues(item); got != 1 {
		t.Errorf("an item that failed has been requeued %d times, want 1", got)
	}
	q.Forget(item)
	if got := q.NumRequeues(item); got != 0 {
		t.Errorf("an item that was forgotten has been requeued %d times, want 0", got)
	}
	q.ShutDown()
	if _, shutdown := q.Get(); !shutdown {
		t.Errorf("a queue that was shut down handed out an item")
	}
}

// TestControllerOptionsPaceTheQueueOnlyWhenAsked: the controllers keep the
// queue of controller-runtime unless a rate was asked for.
func TestControllerOptionsPaceTheQueueOnlyWhenAsked(t *testing.T) {
	if got := (&Options{}).controllerOptions().NewQueue; got != nil {
		t.Errorf("a controller without a rate of its own got a queue of its own")
	}
	if got := (&Options{MaxReconcilesPerSecond: 50}).controllerOptions().NewQueue; got == nil {
		t.Errorf("a controller with a rate of its own kept the queue of controller-runtime")
	}
}

func testRateLimiter() workqueue.TypedRateLimiter[reconcile.Request] {
	return workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](5*time.Millisecond, time.Second)
}

func testRequest(name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "namespace", Name: name}}
}
