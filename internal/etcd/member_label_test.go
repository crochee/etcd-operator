package etcd

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

func memberPass(h *harness, member *etcdv1alpha1.EtcdMember) (ctrl.Result, error) {
	h.t.Helper()
	return h.memberReconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(member)})
}

// The label of an EtcdMember names the cluster it belongs to, the one a
// pass lists it under; the controller owner reference of a member the
// operator created is the stronger statement of the same. A label that is
// gone or names another cluster is put back, so that the cluster controller
// lists the member again instead of failing to create a second one of its
// ordinal.
func TestOwnedMemberIsTakenBackByItsLabel(t *testing.T) {
	for _, tc := range []struct {
		name  string
		label string // "" removes the label
	}{
		{name: "a removed label"},
		{name: "a label naming another cluster", label: "elsewhere"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			cluster, members := h.readyCluster("east", 1)
			member := members[0]
			stored := h.storedMember(&member)
			if tc.label == "" {
				stored.Labels = nil
			} else {
				stored.Labels[etcdv1alpha1.EtcdClusterLabel] = tc.label
			}
			if err := h.client.Update(context.Background(), stored); err != nil {
				t.Fatalf("changing the label of EtcdMember %s: %v", stored.Name, err)
			}

			if _, err := memberPass(h, stored); err != nil {
				t.Fatalf("reconciling EtcdMember %s: %v", stored.Name, err)
			}
			if got := h.storedMember(stored).Labels[etcdv1alpha1.EtcdClusterLabel]; got != cluster.Name {
				t.Fatalf("the member should carry the label of its owner again, got %q want %q", got, cluster.Name)
			}

			// The cluster controller lists it again: the pass is settled, it
			// neither fails on the ordinal nor writes.
			h.reconcile(cluster)
			h.counter.writes = 0
			h.reconcile(cluster)
			if h.counter.writes != 0 {
				t.Errorf("a cluster whose member got its label back should settle, made %d writes", h.counter.writes)
			}
		})
	}
}

// A member that lost its label is still its owner's when it is deleted: it
// is taken back first, then its Pod, claims and finalizer go, and its
// ordinal gets a new member.
func TestOwnedMemberThatLostItsLabelIsCleanedUpWhenDeleted(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	member := members[2]
	stored := h.storedMember(&member)
	stored.Labels = nil
	if err := h.client.Update(context.Background(), stored); err != nil {
		t.Fatalf("removing the label of EtcdMember %s: %v", stored.Name, err)
	}
	if err := h.client.Delete(context.Background(), stored); err != nil {
		t.Fatalf("deleting EtcdMember %s: %v", stored.Name, err)
	}

	if _, err := memberPass(h, stored); err != nil {
		t.Fatalf("reconciling the deleted EtcdMember %s: %v", stored.Name, err)
	}
	cluster, _ = h.settle(cluster)
	for _, member := range h.members(cluster) {
		if member.Name == stored.Name && member.UID == stored.UID {
			t.Errorf("the deleted member should be gone once it cleaned up, it still carries finalizers %v", member.Finalizers)
		}
	}
	pods := 0
	for _, pod := range h.podsIn(cluster.Namespace) {
		if pod.Name == stored.Name {
			pods++
		}
	}
	if pods != 1 {
		t.Errorf("the ordinal should run exactly one Pod again, got %d", pods)
	}
}

// A member a user created by hand belongs to a cluster by its label alone:
// without one it is nobody's, and the operator leaves it alone.
func TestManualMemberWithoutALabelIsLeftAlone(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	orphan := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "lonely", Namespace: cluster.Namespace}}
	if err := h.client.Create(context.Background(), orphan); err != nil {
		t.Fatalf("creating the EtcdMember without a label: %v", err)
	}

	h.counter.writes = 0
	result, err := memberPass(h, orphan)
	if err != nil || result != (ctrl.Result{}) {
		t.Fatalf("a member without a label is nobody's: want no requeue and no error, got %+v, %v", result, err)
	}
	if h.counter.writes != 0 {
		t.Errorf("the operator should not write to a member that belongs to no cluster, made %d writes", h.counter.writes)
	}
	if stored := h.storedMember(orphan); len(stored.Labels) != 0 {
		t.Errorf("the operator should not label a member a user created by hand, got %v", stored.Labels)
	}
}

// memberIsSeed is a pure judgment of the member name and the cluster status:
// only <cluster>-0 of a cluster that has not latched an ID and lists no
// member is the seed.
func TestMemberIsSeed(t *testing.T) {
	cluster := testCluster()
	seed := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 0), Namespace: cluster.Namespace}}
	if !memberIsSeed(cluster, seed) {
		t.Errorf("%s should be the seed of a forming cluster", seed.Name)
	}
	for _, tc := range []struct {
		name   string
		member *etcdv1alpha1.EtcdMember
		status func(*etcdv1alpha1.EtcdCluster)
	}{
		{name: "another ordinal is not the seed",
			member: &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: MemberName(cluster, 1)}}},
		{name: "a manual name ending in -0 is not the seed",
			member: &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "other-0"}}},
		{name: "a cluster that latched an ID has no seed",
			member: seed,
			status: func(cluster *etcdv1alpha1.EtcdCluster) { cluster.Status.ClusterID = "1" }},
		{name: "a cluster that lists a member has no seed",
			member: seed,
			status: func(cluster *etcdv1alpha1.EtcdCluster) {
				cluster.Status.Members = []etcdv1alpha1.EtcdClusterMember{{Name: MemberName(cluster, 0), MemberID: "101"}}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := testCluster()
			if tc.status != nil {
				tc.status(other)
			}
			if memberIsSeed(other, tc.member) {
				t.Errorf("%s should not be the seed", tc.member.Name)
			}
		})
	}
}

// The seed of a forming cluster is the member named <cluster>-0 and no one
// else: a member a user created by hand whose name merely ends in -0 waits
// until etcd lists it, like any other member. Started as a seed, it would
// form a second etcd cluster under the same EtcdCluster.
func TestAManualMemberWhoseNameEndsInZeroIsNotTheSeed(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster := h.createCluster(objectName(t), `{"version": "3.7.0", "replicas": 1}`)
	// One pass: the seed exists, and etcd lists nothing yet.
	h.reconcile(cluster)
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: cluster.Name + "-manual-0", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
	}
	if err := h.client.Create(ctx, manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	// The cluster hands the manual member the template the operator renders.
	if _, err := h.reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}); err != nil {
		t.Fatalf("reconciling EtcdCluster %s: %v", cluster.Name, err)
	}
	h.issueMemberCertificates(cluster, []etcdv1alpha1.EtcdMember{*manual})
	for range 3 {
		if _, err := memberPass(h, manual); err != nil {
			t.Fatalf("reconciling the manual EtcdMember: %v", err)
		}
	}
	if pod := h.pod(manual); pod != nil {
		t.Fatalf("a manual member etcd does not list yet must not start a Pod: with --initial-cluster-state=%s it would form a cluster of its own",
			podEnv(pod, "INITIAL_CLUSTER_STATE"))
	}
	// Once etcd lists it, it joins the cluster the seed formed.
	cluster, _ = h.settleMembers(cluster, 2)
	joined := h.pod(h.storedMember(manual))
	if joined == nil {
		t.Fatal("the manual member should start its Pod once the cluster is formed")
	}
	if state := podEnv(joined, "INITIAL_CLUSTER_STATE"); state != "existing" {
		t.Errorf("the manual member should join as existing, got %q", state)
	}
	if initial := podEnv(joined, "INITIAL_CLUSTER"); !strings.Contains(initial, PeerURL(cluster, MemberName(cluster, 0))) {
		t.Errorf("the manual member should be told the cluster it joins: want the peer URL of the seed in %q", initial)
	}
}
