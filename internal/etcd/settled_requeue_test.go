package etcd

import (
	"context"
	"testing"
	"time"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The settled requeue, Options.SettledRequeue, is the period a pass that
// found nothing to do comes back in: a Ready cluster, one scaled to zero and
// one being deleted that another finalizer still holds come back at the slot
// of their name in it. Zero takes the default, 30 seconds, the pace the
// NOSPACE and CORRUPT alarms are probed at too.
func TestSettledRequeueFollowsTheOption(t *testing.T) {
	for _, tc := range []struct {
		name   string
		set    time.Duration
		period time.Duration
	}{
		{"configured", 7 * time.Second, 7 * time.Second},
		{"default", 0, defaultSettledRequeue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.reconciler.SettledRequeue = tc.set
			cluster, _ := h.readyCluster("east", 1)
			want := settledWait(cluster.Namespace+"/"+cluster.Name, tc.period, h.now)

			result := h.reconcile(cluster)
			if !h.allReady(h.storedCluster(cluster.Namespace, cluster.Name)) {
				t.Fatal("the cluster should stay Ready")
			}
			if result.RequeueAfter != want {
				t.Errorf("a Ready cluster should requeue at its slot %v, got %v", want, result.RequeueAfter)
			}

			cluster.Spec.Replicas = 0
			cluster = h.reupdate(cluster)
			cluster = h.scaleToZero(cluster)
			result = h.reconcile(cluster)
			condition := h.conditionOf(h.storedCluster(cluster.Namespace, cluster.Name), etcdv1alpha1.ConditionReady)
			if condition == nil || condition.Reason != etcdv1alpha1.ReasonEtcdScaledToZero {
				t.Fatalf("the cluster should report %s, got %+v", etcdv1alpha1.ReasonEtcdScaledToZero, condition)
			}
			if result.RequeueAfter != want {
				t.Errorf("a cluster scaled to zero should requeue at its slot %v, got %v", want, result.RequeueAfter)
			}

			// A consumer holds the cluster with its own finalizer.
			cluster.Finalizers = append(cluster.Finalizers, "kcm.io/etcd-in-use")
			cluster = h.reupdate(cluster)
			if err := h.client.Delete(context.Background(), cluster); err != nil {
				t.Fatalf("deleting the EtcdCluster: %v", err)
			}
			result = h.reconcile(h.storedCluster(cluster.Namespace, cluster.Name))
			stored := h.storedCluster(cluster.Namespace, cluster.Name)
			if stored.DeletionTimestamp.IsZero() || len(stored.Finalizers) != 2 {
				t.Fatalf("the cluster should be held by the other finalizer, got %+v", stored.ObjectMeta)
			}
			if result.RequeueAfter != want {
				t.Errorf("a cluster another finalizer holds should requeue at its slot %v, got %v", want, result.RequeueAfter)
			}
		})
	}
}
