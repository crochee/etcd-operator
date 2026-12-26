package etcd

import (
	"context"
	"fmt"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The steady-state budget of a fleet: what its passes ask the API server.

// inFlightSlack is how far the cross-check of a requestCounter may be off:
// the transport of the manager counts a request when it starts, client-go's
// rest_client_requests_total when its response came, so a request in flight
// at an edge of a window is in one count and not the other.
const inFlightSlack = 3

// nonWatchRequests sums rest_client_requests_total over every client of the
// process and every verb but WATCH, over every host and status code. It is
// the cross-check of a requestCounter: a request it did not see was made by
// a client of its own, outside the manager.
func nonWatchRequests(t *testing.T) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	var total float64
	for _, family := range families {
		if family.GetName() != "rest_client_requests_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			watch := false
			for _, label := range metric.GetLabel() {
				watch = watch || (label.GetName() == "method" && label.GetValue() == "WATCH")
			}
			if !watch {
				total += metric.GetCounter().GetValue()
			}
		}
	}
	return total
}

// reconcileCounts is how many passes each controller of the process ran,
// every manager of it together: they share the names of the controllers.
type reconcileCounts map[string]float64

// gatherReconcileCounts sums controller_runtime_reconcile_total per
// controller, reporting the gather error instead of failing a test: the
// sampler of the scale test reads it off the test goroutine.
func gatherReconcileCounts() (reconcileCounts, error) {
	families, err := metrics.Registry.Gather()
	if err != nil {
		return nil, err
	}
	counts := reconcileCounts{}
	for _, family := range families {
		if family.GetName() != "controller_runtime_reconcile_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "controller" {
					counts[label.GetValue()] += metric.GetCounter().GetValue()
				}
			}
		}
	}
	return counts, nil
}

// readReconcileCounts sums controller_runtime_reconcile_total per controller.
func readReconcileCounts(t *testing.T) reconcileCounts {
	t.Helper()
	counts, err := gatherReconcileCounts()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	return counts
}

// since returns the passes ran since before.
func (c reconcileCounts) since(before reconcileCounts) reconcileCounts {
	since := reconcileCounts{}
	for controller, count := range c {
		since[controller] = count - before[controller]
	}
	return since
}

// The proof of the ticket: a settled fleet costs the API server nothing. Five
// Ready clusters in one namespace, a settled requeue of a second, their
// passes reading the PKI from the cache of the manager and dialing through a
// protocol client pool: five settled periods go by with no GET and no write,
// at most one LIST of the Client CA Secrets per period and namespace (one
// namespace here), no pass of the member or the snapshot controller, and no
// miss of the pool, while every cluster kept its pass per period.
func TestASettledFleetAsksTheAPIServerForNothing(t *testing.T) {
	const clusters, periods = 5, 5
	const period = time.Second
	f := newFleet(t, clusters, 3)
	// The pool the operator's own dialer runs behind, around the dial of the
	// fleet, registered the way SetupWithManager registers it.
	pool := NewClientPool(f.dial, 0, 0)
	// What the manager asks the API server, seen at its transport.
	requests := &requestCounter{}
	// The passes are counted from before the manager starts: the controllers
	// may have made their first passes by the time the manager's informers
	// are synced.
	started := readReconcileCounts(t)
	startManagerWithCache(t, requests.wrap(controlPlane(t)), fleetCacheOptions(t, f.namespace), func(mgr ctrl.Manager) error {
		if err := mgr.Add(pool); err != nil {
			return fmt.Errorf("registering the protocol client pool: %w", err)
		}
		return SetupWithManager(mgr, Options{Client: mgr.GetClient(), Dial: pool.Dial, SettledRequeue: period})
	})

	// Settle: every cluster has had three passes and every member one, and
	// nothing has been written for two settled periods.
	var quietSince time.Time
	var lastWrites int64 = -1
	err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 3*barrierTimeout, true,
		func(ctx context.Context) (bool, error) {
			now := time.Now()
			passes := readReconcileCounts(t).since(started)
			if writes := requests.writes.Load(); writes != lastWrites {
				lastWrites, quietSince = writes, now
				return false, nil
			}
			return now.Sub(quietSince) >= 2*period && passes["etcdcluster"] >= 3*clusters && passes["etcdmember"] >= clusters*3, nil
		})
	if err != nil {
		t.Fatalf("the fleet never settled: %v", err)
	}

	// The window: periods settled periods, counted from a quiet fleet.
	before, passesBefore := requests.read(), readReconcileCounts(t)
	countedBefore := nonWatchRequests(t)
	missesBefore, hitsBefore := poolMissCount(t), counterValue(t, "etcd_operator_client_pool_hits_total")
	errorsBefore := counterValue(t, "controller_runtime_reconcile_errors_total")
	start := time.Now()
	err = wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, periods*period+barrierTimeout, true,
		func(ctx context.Context) (bool, error) {
			return time.Since(start) >= periods*period, nil
		})
	if err != nil {
		t.Fatalf("waiting %d settled periods: %v", periods, err)
	}
	asked, passes := requests.read().since(before), readReconcileCounts(t).since(passesBefore)
	t.Logf("%d clusters over %d settled periods of %v (%v): %d GETs, %d LISTs, %d writes; passes %v; %d pool hits, %d pool misses",
		clusters, periods, period, time.Since(start).Round(10*time.Millisecond),
		asked.gets, asked.lists, asked.writes, passes,
		int64(counterValue(t, "etcd_operator_client_pool_hits_total")-hitsBefore), int64(poolMissCount(t)-missesBefore))

	if asked.gets != 0 || asked.writes != 0 {
		t.Errorf("a settled fleet should ask the API server for nothing and write nothing, asked %d GETs and made %d writes",
			asked.gets, asked.writes)
	}
	if asked.lists > periods+1 {
		t.Errorf("the Client CA Secrets of the namespace should be listed at most once per period, %d periods: %d LISTs", periods, asked.lists)
	}
	if passes["etcdmember"] != 0 || passes["etcdsnapshot"] != 0 {
		t.Errorf("nothing should wake the member or the snapshot controller over a settled fleet, got %v", passes)
	}
	// At least all but the last two periods: a pass comes a period after the
	// one before it ended, and the window starts at any point of a period.
	if passes["etcdcluster"] < clusters*(periods-2) {
		t.Errorf("every cluster should have had a pass per settled period, got %v for %d clusters over %d periods",
			passes, clusters, periods)
	}
	// Nothing else asked the API server: what the clients of the process
	// count is what the transport of the manager saw, give or take the
	// requests in flight at the edges of the window.
	if counted, seen := int64(nonWatchRequests(t)-countedBefore), asked.gets+asked.lists+asked.writes; counted-seen > inFlightSlack || seen-counted > inFlightSlack {
		t.Errorf("every request should come from the manager: %d were made, the transport of the manager saw %d",
			counted, seen)
	}
	if errors := counterValue(t, "controller_runtime_reconcile_errors_total") - errorsBefore; errors != 0 {
		t.Errorf("no pass over a settled fleet should fail, %d did", int64(errors))
	}
	if misses, hits := poolMissCount(t)-missesBefore, counterValue(t, "etcd_operator_client_pool_hits_total")-hitsBefore; misses != 0 || hits == 0 {
		t.Errorf("the passes should dial through the clients the pool holds: %d hits, %d misses", int64(hits), int64(misses))
	}
}
