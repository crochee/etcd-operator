package sharding

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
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
