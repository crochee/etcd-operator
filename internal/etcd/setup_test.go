package etcd

import (
	"context"
	"errors"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// recordingAdder is the manager as far as the pooled dialer is concerned: it notes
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
func TestPooledDialerPoolsOnlyTheOperatorsDialer(t *testing.T) {
	ctx := context.Background()

	t.Run("injected dialer", func(t *testing.T) {
		errInjected := errors.New("the dialer the host injected")
		calls := 0
		injected := func(context.Context, []string, Identity) (Protocol, error) {
			calls++
			return nil, errInjected
		}
		var adder recordingAdder

		dial, err := pooledDialer(injected, &adder, 0, defaultSettledRequeue)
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

		dial, err := pooledDialer(nil, &adder, 0, defaultSettledRequeue)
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
		// The pool counts what the dialer asks of it once it started.
		startPool(t, adder.added[0].(*ClientPool))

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

		if _, err := pooledDialer(nil, adder, 0, defaultSettledRequeue); !errors.Is(err, errRefused) {
			t.Fatalf("dialer returned %v, want the manager's error wrapped", err)
		}
	})
}

// The pool the dialer builds when nothing is injected holds the clients
// maxEtcdClients names, and 4096 when it is left at zero: a pool of two makes
// room for the client of a third key by closing the one released first, and
// the default cap sees no eviction that far. It is the pool SetupWithManager
// asks for with Options.MaxEtcdClients.
func TestPooledDialerPoolsAtMostMaxEtcdClients(t *testing.T) {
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
			dial, err := pooledDialer(nil, adder, tc.max, defaultSettledRequeue)
			if err != nil {
				t.Fatalf("the dialer: %v", err)
			}
			// Started as the manager starts it, the pool counts its evictions.
			startPool(t, adder.added[0].(*ClientPool))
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
		})
	}
}

// A settled pass comes once per settled requeue, and a client the pool swept
// before it is dialed again: the pool keeps a client idle for twice the
// settled requeue when that is longer than its own default, so a fleet set
// to a long requeue keeps the connections of its passes.
func TestPooledDialerKeepsClientsOverTheSettledRequeue(t *testing.T) {
	for _, tc := range []struct {
		name    string
		settled time.Duration
		want    time.Duration
	}{
		{name: "the default", settled: 0, want: defaultPoolIdleTTL},
		{name: "thirty seconds", settled: 30 * time.Second, want: defaultPoolIdleTTL},
		{name: "five minutes", settled: 5 * time.Minute, want: 10 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var adder recordingAdder
			options := Options{SettledRequeue: tc.settled}
			settled := options.settledRequeue()
			if _, err := pooledDialer(nil, &adder, 0, settled); err != nil {
				t.Fatalf("the dialer: %v", err)
			}
			pool, ok := adder.added[0].(*ClientPool)
			if !ok {
				t.Fatalf("the dialer registered a %T, want the protocol client pool", adder.added[0])
			}
			if got := pool.idleTTL; got != tc.want {
				t.Errorf("with a settled requeue of %v the pool should idle a client after %v, after %v", settled, tc.want, got)
			}
		})
	}
}
