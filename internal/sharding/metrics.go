package sharding

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The metrics of the sharding of a process, without object labels: one
// process is one replica, and which objects are its is no label of a metric.
// What a replica owns is counted per kind, at each shard takeover. Setup
// registers them on the manager's metrics registry, once per process; what
// that one registration returned is what the Setup of every manager of the
// process answers, so a metric of the same name registered by the host is an
// error the setup ends with, not a panic.
var (
	ringMembers = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "etcd_operator_shard_ring_members",
		Help: "Replicas of the shard ring, this one included.",
	})
	takeoverObjects = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "etcd_operator_shard_takeover_objects_total",
		Help: "Objects the shard takeovers of this replica handed to the controllers, by kind.",
	}, []string{"kind"})
	ownedObjects = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "etcd_operator_shard_owned_objects",
		Help: "Objects of the kind on the shards of this replica, as its last shard takeover found them.",
	}, []string{"kind"})
	registerMetrics = sync.OnceValue(func() error { return registerMetricsOn(metrics.Registry) })
)

// registerMetricsOn registers the metrics of the sharding on reg, and answers
// the first registration it refuses.
func registerMetricsOn(reg prometheus.Registerer) error {
	for _, metric := range []prometheus.Collector{ringMembers, takeoverObjects, ownedObjects} {
		if err := reg.Register(metric); err != nil {
			return err
		}
	}
	return nil
}
