package etcd

import (
	"context"
	"errors"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// recordingAdder is the manager as far as the dialer is concerned: it notes
// the Runnables registered on it, or refuses them when err is set.
type recordingAdder struct {
	err   error
	added []manager.Runnable
}

// Add records the Runnable, or refuses it.
func (a *recordingAdder) Add(runnable manager.Runnable) error {
	if a.err != nil {
		return a.err
	}
	a.added = append(a.added, runnable)
	return nil
}

// poolMissCount reads the misses of the protocol client pools from the
// controller-runtime registry.
func poolMissCount(t *testing.T) float64 {
	t.Helper()
	return counterValue(t, "etcd_operator_client_pool_misses_total")
}

// counterValue sums a counter of the controller-runtime registry over its
// label sets; a counter nobody registered yet reads zero.
func counterValue(t *testing.T, name string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	var total float64
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			total += metric.GetCounter().GetValue()
		}
	}
	return total
}

// The reconcilers dial through a protocol client pool the manager starts and
// stops when the host injected no dialer; a dialer the host injected is
// used as it is, with nothing registered.
func TestDialerPoolsOnlyTheOperatorsDialer(t *testing.T) {
	ctx := context.Background()

	t.Run("injected dialer", func(t *testing.T) {
		errInjected := errors.New("the dialer the host injected")
		calls := 0
		injected := func(context.Context, []string, Identity) (Protocol, error) {
			calls++
			return nil, errInjected
		}
		var adder recordingAdder

		dial, err := dialer(injected, &adder, 0)
		if err != nil {
			t.Fatalf("dialer: %v", err)
		}
		if _, err := dial(ctx, nil, Identity{}); !errors.Is(err, errInjected) {
			t.Fatalf("dialing returned %v, want the error of the injected dialer", err)
		}
		if calls != 1 || len(adder.added) != 0 {
			t.Fatalf("the injected dialer was called %d times and %d runnables were registered, want once and none", calls, len(adder.added))
		}
	})

	t.Run("operator dialer", func(t *testing.T) {
		var adder recordingAdder

		dial, err := dialer(nil, &adder, 0)
		if err != nil {
			t.Fatalf("dialer: %v", err)
		}
		if len(adder.added) != 1 {
			t.Fatalf("%d runnables were registered, want the protocol client pool alone", len(adder.added))
		}
		pool, ok := adder.added[0].(manager.LeaderElectionRunnable)
		if !ok || !pool.NeedLeaderElection() {
			t.Fatal("the protocol client pool should run on the elected leader")
		}

		// An empty identity makes the operator's dialer fail, and every
		// attempt through the pool is a miss.
		missesBefore := poolMissCount(t)
		for range 2 {
			_, err := dial(ctx, []string{"https://c-0.cluster.ns.svc:2379"}, Identity{})
			if err == nil {
				t.Fatal("dialing with an empty identity should fail")
			}
		}
		if misses := poolMissCount(t) - missesBefore; misses != 2 {
			t.Fatalf("the reconcilers' dialer made %d pool misses, want 2: it should dial through the pool", int64(misses))
		}
	})

	t.Run("manager refuses the pool", func(t *testing.T) {
		errRefused := errors.New("the manager is stopping")
		adder := &recordingAdder{err: errRefused}

		if _, err := dialer(nil, adder, 0); !errors.Is(err, errRefused) {
			t.Fatalf("dialer returned %v, want the manager's error wrapped", err)
		}
	})
}

// The pool the dialer builds when nothing is injected holds the clients
// maxEtcdClients names, and 4096 when it is left at zero: a pool of two makes
// room for the client of a third key by closing the one released first, and
// the default cap sees no eviction that far. It is the pool SetupWithManager
// asks for with Options.MaxEtcdClients.
func TestDialerPoolsAtMostMaxEtcdClients(t *testing.T) {
	material := newTLSMaterial(t)
	identity := Identity{CA: material.caPEM, Certificate: material.certPEM, Key: material.keyPEM}
	for _, tc := range []struct {
		name      string
		max       int
		evictions float64
	}{
		{name: "two", max: 2, evictions: 1},
		{name: "the default", max: 0, evictions: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adder := &recordingAdder{}
			dial, err := dialer(nil, adder, tc.max)
			if err != nil {
				t.Fatalf("the dialer: %v", err)
			}
			evictionsBefore := readPoolMetrics(t).evictions
			for _, endpoint := range poolEndpoints("c-0", "c-1", "c-2") {
				protocol, err := dial(context.Background(), []string{endpoint}, identity)
				if err != nil {
					t.Fatalf("dialing %s: %v", endpoint, err)
				}
				releasePool(t, protocol)
			}
			if evictions := readPoolMetrics(t).evictions - evictionsBefore; evictions != tc.evictions {
				t.Errorf("a pool of %d clients evicted %d clients for three keys, want %v", tc.max, int64(evictions), tc.evictions)
			}
			// The manager is stopping: the pool closes what it holds.
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if err := adder.added[0].(*ClientPool).Start(ctx); err != nil {
				t.Errorf("stopping the pool: %v", err)
			}
		})
	}
}
