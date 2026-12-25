package sharding

import (
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
)

// LeaseLabel marks the Lease of a replica of the operator: the Leases to
// watch in the lease namespace are the ones carrying it.
const LeaseLabel = "etcd.crochee.io/shard-member"

// leaseGrace is how much longer than its duration a Lease still counts: the
// clocks of the replicas and the lag of a watch do not take a live replica
// out of the ring.
const leaseGrace = 5 * time.Second

// aliveMembers returns the names of the replicas whose Leases are among
// leases, carry the prefix and have not run out at now, sorted. A replica
// whose Lease ran out is not in the ring.
func aliveMembers(leases []coordinationv1.Lease, prefix string, now time.Time) []string {
	var members []string
	for _, lease := range leases {
		name, ours := strings.CutPrefix(lease.Name, prefix)
		if !ours || lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
			continue
		}
		duration := time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second
		if now.Sub(lease.Spec.RenewTime.Time) < duration+leaseGrace {
			members = append(members, name)
		}
	}
	slices.Sort(members)
	return members
}
