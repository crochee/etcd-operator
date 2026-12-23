package etcd

import (
	"context"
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
