package sharding

import (
	"slices"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestAMemberIsInTheRingWhileItsLeaseHasNotRunOut(t *testing.T) {
	now := time.Date(2026, time.December, 25, 12, 0, 0, 0, time.UTC)
	// A Lease of the ring, of 30 seconds, renewed renewedAgo before now.
	renewed := func(name string, renewedAgo time.Duration) coordinationv1.Lease {
		at := metav1.NewMicroTime(now.Add(-renewedAgo))
		return coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "operators"},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: &name, LeaseDurationSeconds: ptr.To[int32](30), RenewTime: &at},
		}
	}
	at := metav1.NewMicroTime(now)
	leases := []coordinationv1.Lease{
		renewed("etcd-operator-shard-a", 10*time.Second),
		renewed("etcd-operator-shard-b", 34*time.Second), // 30s of lease and 4s of the 5s of grace
		renewed("etcd-operator-shard-c", 35*time.Second), // the grace is over
		renewed("etcd-operator-shard-d", time.Hour),
		renewed("etcd-operator-shard-e", -5*time.Second), // renewed by a clock 5s ahead
		renewed("another-operator-shard-f", time.Second), // another ring, by its prefix
		{ObjectMeta: metav1.ObjectMeta{Name: "etcd-operator-shard-g"}, // never renewed
			Spec: coordinationv1.LeaseSpec{LeaseDurationSeconds: ptr.To[int32](30)}},
		{ObjectMeta: metav1.ObjectMeta{Name: "etcd-operator-shard-h"}, // says how long it counts for
			Spec: coordinationv1.LeaseSpec{RenewTime: &at}},
	}
	got := aliveMembers(leases, "etcd-operator-shard-", now)
	if want := []string{"a", "b", "e"}; !slices.Equal(got, want) {
		t.Errorf("the members of the ring are %v, want %v", got, want)
	}
}
