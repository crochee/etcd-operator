package sharding

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// TestTookOverCountsWhatTheTakeoversHandedOverAndSaysWhatIsOwned: the
// counter of a kind adds up what every shard takeover handed over, and the
// gauge of the kind says what the last one did, which is what the replica
// owns. The metrics register on a registry once; a second registration on
// the same registry is refused.
func TestTookOverCountsWhatTheTakeoversHandedOverAndSaysWhatIsOwned(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := registerMetricsOn(reg); err != nil {
		t.Fatalf("registering the metrics: %v", err)
	}
	if err := registerMetricsOn(reg); err == nil {
		t.Error("registering the metrics a second time on the same registry was accepted")
	}
	// The collectors are the process's, so the test reads by how much they
	// moved rather than what they say.
	read := func(name, kind string) float64 {
		t.Helper()
		families, err := reg.Gather()
		if err != nil {
			t.Fatalf("gathering the registry: %v", err)
		}
		for _, family := range families {
			if family.GetName() != name {
				continue
			}
			for _, metric := range family.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetValue() == kind {
						return metric.GetCounter().GetValue() + metric.GetGauge().GetValue()
					}
				}
			}
		}
		return 0
	}
	const handed, owned = "etcd_operator_shard_takeover_objects_total", "etcd_operator_shard_owned_objects"
	clustersBefore, membersBefore := read(handed, "EtcdCluster"), read(handed, "EtcdMember")

	shard("etcd-operator-a", "etcd-operator-a").TookOver("EtcdCluster", 3)
	shard("etcd-operator-a", "etcd-operator-a", "etcd-operator-b").TookOver("EtcdCluster", 2)
	shard("etcd-operator-a", "etcd-operator-a", "etcd-operator-b").TookOver("EtcdMember", 9)

	if got := read(handed, "EtcdCluster") - clustersBefore; got != 5 {
		t.Errorf("two takeovers handed over 3 and 2 EtcdClusters; the counter moved by %v", got)
	}
	if got := read(owned, "EtcdCluster"); got != 2 {
		t.Errorf("the last takeover handed over 2 EtcdClusters; the gauge of what the replica owns reads %v", got)
	}
	if got := read(handed, "EtcdMember") - membersBefore; got != 9 {
		t.Errorf("a takeover handed over 9 EtcdMembers; the counter moved by %v", got)
	}
	if got := read(owned, "EtcdMember"); got != 9 {
		t.Errorf("the last takeover handed over 9 EtcdMembers; the gauge of what the replica owns reads %v", got)
	}
}

// The sharding counts what the API server and the cache refuse: a beat and a
// release the API server turns down, and a recomputation that cannot list
// the Leases. A recomputation whose list fails leaves the ring as it was.
// The duration of a takeover is a histogram of the seconds it took.
func TestShardingCountsRefusedLeaseWorkAndTimesTakeovers(t *testing.T) {
	reg := prometheus.NewRegistry()
	if err := registerMetricsOn(reg); err != nil {
		t.Fatalf("registering the metrics: %v", err)
	}
	counter := func(name string) float64 {
		t.Helper()
		families, err := reg.Gather()
		if err != nil {
			t.Fatalf("gathering the registry: %v", err)
		}
		for _, family := range families {
			if family.GetName() != name {
				continue
			}
			total := 0.0
			for _, metric := range family.GetMetric() {
				total += metric.GetCounter().GetValue()
			}
			return total
		}
		return 0
	}
	const (
		heartbeat = "etcd_operator_shard_heartbeat_failures_total"
		recompute = "etcd_operator_shard_ring_recompute_failures_total"
		release   = "etcd_operator_shard_lease_release_failures_total"
		duration  = "etcd_operator_shard_takeover_duration_seconds"
	)

	refused := errors.New("the API server refused the Lease")
	real, err := client.NewWithWatch(controlPlane(t), client.Options{Scheme: scheme.Scheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	c := interceptor.NewClient(real, interceptor.Funcs{
		Apply: func(context.Context, client.WithWatch, runtime.ApplyConfiguration, ...client.ApplyOption) error {
			return refused
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
			return refused
		},
	})
	cfg, err := Config{PodName: "etcd-operator-a", LeaseNamespace: newNamespace(t)}.resolve()
	if err != nil {
		t.Fatalf("resolving the config: %v", err)
	}

	s := &Sharding{cfg: cfg, client: c}
	s.beat(t.Context())
	if got := counter(heartbeat); got != 1 {
		t.Errorf("a beat the API server refused should be counted once, read %v", got)
	}
	s.release(t.Context())
	if got := counter(release); got != 1 {
		t.Errorf("a release the API server refused should be counted once, read %v", got)
	}

	unlistable := &Sharding{cfg: cfg, leases: unlistableCache{}}
	unlistable.recompute(t.Context())
	if got := counter(recompute); got != 1 {
		t.Errorf("a recomputation that cannot list the Leases should be counted once, read %v", got)
	}
	if unlistable.ring.Load() != nil {
		t.Error("a recomputation that cannot list the Leases must leave the ring as it was")
	}

	observations := func() (uint64, float64) {
		t.Helper()
		families, err := reg.Gather()
		if err != nil {
			t.Fatalf("gathering the registry: %v", err)
		}
		for _, family := range families {
			if family.GetName() != duration {
				continue
			}
			var count uint64
			var sum float64
			for _, metric := range family.GetMetric() {
				count += metric.GetHistogram().GetSampleCount()
				sum += metric.GetHistogram().GetSampleSum()
			}
			return count, sum
		}
		return 0, 0
	}
	countBefore, sumBefore := observations()
	(&Sharding{}).RecordTakeoverDuration(250 * time.Millisecond)
	countAfter, sumAfter := observations()
	if countAfter-countBefore != 1 {
		t.Errorf("a takeover of 250ms should be one observation, got %d", countAfter-countBefore)
	}
	if got := sumAfter - sumBefore; got < 0.25 || got > 0.3 {
		t.Errorf("the histogram should hold the 0.25s the takeover took, got %v", got)
	}
}

// unlistableCache is the cache of a replica whose list of the Leases is
// refused.
type unlistableCache struct{ cache.Cache }

func (unlistableCache) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("the cache refused the list")
}
