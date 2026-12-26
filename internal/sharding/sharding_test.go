package sharding

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// TestReplicasDiscoverEachOtherOverTheirLeases runs two managers that do
// nothing but sharding, each with its own pod name, against one API server:
// each keeps its own Lease, each sees both in its ring, they agree on who
// owns every key, and the ring of the one left shrinks to it when the other
// stops and deletes its Lease.
func TestReplicasDiscoverEachOtherOverTheirLeases(t *testing.T) {
	namespace := newNamespace(t)
	c := newClient(t)
	// Leases of the namespace that are no replica of this Deployment.
	for _, lease := range []*coordinationv1.Lease{
		{ObjectMeta: metav1.ObjectMeta{Name: defaultLeasePrefix + "stranger"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "another-operator-shard-x", Labels: map[string]string{LeaseLabel: "true"}}},
	} {
		lease.Namespace = namespace
		if err := c.Create(t.Context(), lease); err != nil {
			t.Fatalf("creating the Lease %s: %v", lease.Name, err)
		}
	}

	// A heartbeat of 100ms: the test watches a Lease being renewed.
	first := startReplica(t, Config{PodName: "etcd-operator-a", LeaseNamespace: namespace, HeartbeatInterval: 100 * time.Millisecond})
	awaitMembers(t, 30*time.Second, first.shard, "etcd-operator-a")
	// The gauge of the process says how many replicas the last ring computed
	// holds: one, alone.
	if got := ringMembersGauge(t); got != 1 {
		t.Errorf("alone in the ring, etcd_operator_shard_ring_members reads %v, want 1", got)
	}
	created := awaitLease(t, c, namespace, "etcd-operator-a")
	if label := created.Labels[LeaseLabel]; label != "true" {
		t.Errorf("the Lease of a replica carries %s=%q, want %q", LeaseLabel, label, "true")
	}
	if holder := created.Spec.HolderIdentity; holder == nil || *holder != "etcd-operator-a" {
		t.Errorf("the Lease of a replica is held by %v, want etcd-operator-a", holder)
	}
	if seconds := created.Spec.LeaseDurationSeconds; seconds == nil || *seconds != 30 {
		t.Errorf("the Lease of a replica lasts %v seconds, want 30", seconds)
	}
	drain(first.shard.Changed())

	second := startReplica(t, Config{PodName: "etcd-operator-b", LeaseNamespace: namespace, HeartbeatInterval: 100 * time.Millisecond})
	awaitMembers(t, 30*time.Second, first.shard, "etcd-operator-a", "etcd-operator-b")
	awaitMembers(t, 30*time.Second, second.shard, "etcd-operator-a", "etcd-operator-b")
	awaitLease(t, c, namespace, "etcd-operator-b")
	awaitChange(t, first.shard.Changed())
	if got := ringMembersGauge(t); got != 2 {
		t.Errorf("two replicas in the ring, etcd_operator_shard_ring_members reads %v, want 2", got)
	}
	awaitRenewed(t, c, namespace, "etcd-operator-a", created)
	for _, key := range shardKeys(64) {
		if first.shard.Owns(key) == second.shard.Owns(key) {
			t.Fatalf("key %s is owned by both replicas or by neither", key)
		}
	}

	drain(first.shard.Changed())
	second.stop()
	awaitGone(t, c, namespace, "etcd-operator-b")
	awaitMembers(t, 30*time.Second, first.shard, "etcd-operator-a")
	awaitChange(t, first.shard.Changed())
	if got := ringMembersGauge(t); got != 1 {
		t.Errorf("back to one replica in the ring, etcd_operator_shard_ring_members reads %v, want 1", got)
	}
	for _, key := range shardKeys(64) {
		if !first.shard.Owns(key) {
			t.Fatalf("key %s is owned by no replica once etcd-operator-b stopped", key)
		}
	}
}

// TestAReplicaWhoseLeaseRanOutLeavesTheRing is the replica that died
// without deleting its Lease: the ring keeps it until its Lease ran out, the
// grace included, and drops it then without any Lease changing.
func TestAReplicaWhoseLeaseRanOutLeavesTheRing(t *testing.T) {
	namespace := newNamespace(t)
	dead := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name: defaultLeasePrefix + "etcd-operator-dead", Namespace: namespace, Labels: map[string]string{LeaseLabel: "true"}},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity: ptr.To("etcd-operator-dead"), LeaseDurationSeconds: ptr.To[int32](2), RenewTime: ptr.To(metav1.NowMicro())},
	}
	if err := newClient(t).Create(t.Context(), dead); err != nil {
		t.Fatalf("creating the Lease of a replica that is about to die: %v", err)
	}

	// A heartbeat no event of its own comes between: the ring shrinks by the
	// clock, not by a Lease changing.
	alive := startReplica(t, Config{PodName: "etcd-operator-alive", LeaseNamespace: namespace, HeartbeatInterval: 20 * time.Second})
	awaitMembers(t, 30*time.Second, alive.shard, "etcd-operator-alive", "etcd-operator-dead")
	drain(alive.shard.Changed())
	// 2s of lease and the 5s of grace, a check later; the next beat is at 20s.
	awaitMembers(t, 12*time.Second, alive.shard, "etcd-operator-alive")
	awaitChange(t, alive.shard.Changed())
}

// replica is a manager that runs nothing but the sharding of one replica,
// until the test ends or stop is called.
type replica struct {
	shard *Sharding
	stop  func()
}

func startReplica(t *testing.T, cfg Config) *replica {
	t.Helper()
	mgr, err := ctrl.NewManager(controlPlane(t), ctrl.Options{Metrics: metricsserver.Options{BindAddress: "0"}})
	if err != nil {
		t.Fatalf("creating the manager of %s: %v", cfg.PodName, err)
	}
	shard, err := Setup(mgr, cfg)
	if err != nil {
		t.Fatalf("setting up the sharding of %s: %v", cfg.PodName, err)
	}
	if shard.Ready() {
		t.Fatal("a replica is Ready before its manager started")
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	var once sync.Once
	r := &replica{shard: shard}
	r.stop = func() {
		once.Do(func() {
			cancel()
			if err := <-stopped; err != nil {
				t.Errorf("stopping the manager of %s: %v", cfg.PodName, err)
			}
		})
	}
	t.Cleanup(r.stop)
	return r
}

// ringMembersGauge reads etcd_operator_shard_ring_members off the registry
// of the process; it reads 0 until a Setup registered it.
func ringMembersGauge(t *testing.T) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	var value float64
	for _, family := range families {
		if family.GetName() == "etcd_operator_shard_ring_members" {
			for _, metric := range family.GetMetric() {
				value += metric.GetGauge().GetValue()
			}
		}
	}
	return value
}

// awaitMembers waits up to within for the ring of shard to hold exactly the
// named replicas.
func awaitMembers(t *testing.T, within time.Duration, shard *Sharding, want ...string) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, within, true,
		func(context.Context) (bool, error) {
			return shard.Ready() && slices.Equal(shard.Members(), want), nil
		}); err != nil {
		t.Fatalf("the members of the ring are %v, want %v: %v", shard.Members(), want, err)
	}
}

// awaitLease returns the Lease of the replica called pod once it exists, as
// the API server stores it.
func awaitLease(t *testing.T, c client.Client, namespace, pod string) *coordinationv1.Lease {
	t.Helper()
	var lease coordinationv1.Lease
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			err := getLease(ctx, c, namespace, pod, &lease)
			return err == nil, client.IgnoreNotFound(err)
		}); err != nil {
		t.Fatalf("the Lease of %s was never created: %v", pod, err)
	}
	return &lease
}

// awaitRenewed waits until the Lease of the replica called pod was renewed
// after the moment the Lease before records.
func awaitRenewed(t *testing.T, c client.Client, namespace, pod string, before *coordinationv1.Lease) {
	t.Helper()
	if before.Spec.RenewTime == nil {
		t.Fatalf("the Lease of %s says no renewTime", pod)
	}
	if err := wait.PollUntilContextTimeout(t.Context(), 50*time.Millisecond, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			var lease coordinationv1.Lease
			err := getLease(ctx, c, namespace, pod, &lease)
			renewed := err == nil && lease.Spec.RenewTime != nil && before.Spec.RenewTime.Before(lease.Spec.RenewTime)
			return renewed, client.IgnoreNotFound(err)
		}); err != nil {
		t.Fatalf("the Lease of %s was not renewed: %v", pod, err)
	}
}

// awaitGone waits until the Lease of the replica called pod is deleted.
func awaitGone(t *testing.T, c client.Client, namespace, pod string) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			return apierrors.IsNotFound(getLease(ctx, c, namespace, pod, &coordinationv1.Lease{})), nil
		}); err != nil {
		t.Fatalf("the Lease of %s is still there: %v", pod, err)
	}
}

func getLease(ctx context.Context, c client.Client, namespace, pod string, out *coordinationv1.Lease) error {
	return c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: defaultLeasePrefix + pod}, out)
}

// awaitChange fails unless changed reports a change of the ring.
func awaitChange(t *testing.T, changed <-chan struct{}) {
	t.Helper()
	select {
	case <-changed:
	case <-time.After(30 * time.Second):
		t.Fatal("no change of the ring was reported")
	}
}

// drain empties the channel of a Sharding, so that what it reports next is a
// change to come.
func drain(changed <-chan struct{}) {
	for {
		select {
		case <-changed:
		default:
			return
		}
	}
}
