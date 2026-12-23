package etcd

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// unreachableLadder is what the consecutive unreachable passes of a cluster
// wait: memberRequeue doubled with every pass, at most unreachableRequeueMax.
var unreachableLadder = []time.Duration{
	5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second,
	unreachableRequeueMax, unreachableRequeueMax, unreachableRequeueMax,
}

// The backoff counts the unreachable passes of every cluster on its own,
// starting from its zero value; a pass etcd answers starts the count over,
// and a cluster that is gone is forgotten.
func TestUnreachableBackoffCountsPerCluster(t *testing.T) {
	var backoff unreachableBackoff
	east := client.ObjectKey{Namespace: "ns", Name: "east"}
	west := client.ObjectKey{Namespace: "ns", Name: "west"}
	for pass, want := range unreachableLadder {
		if got := backoff.next(east); got != want {
			t.Errorf("unreachable pass %d should wait %v, got %v", pass+1, want, got)
		}
	}
	if got := backoff.next(west); got != memberRequeue {
		t.Errorf("the unreachable passes of another cluster count on their own: its first pass should wait %v, got %v",
			memberRequeue, got)
	}
	backoff.reset(east)
	for pass, want := range unreachableLadder[:2] {
		if got := backoff.next(east); got != want {
			t.Errorf("after a pass etcd answered, unreachable pass %d should wait %v, got %v", pass+1, want, got)
		}
	}
	backoff.forget(east)
	if got := backoff.next(east); got != memberRequeue {
		t.Errorf("a cluster that is gone should start over: its next unreachable pass should wait %v, got %v", memberRequeue, got)
	}
}

// Clusters reconcile in parallel: the wait of each cluster is exact while
// the others are counted, reset and forgotten beside it. Meant to run under
// -race.
func TestUnreachableBackoffIsSafeUnderConcurrentUse(t *testing.T) {
	var backoff unreachableBackoff
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := client.ObjectKey{Namespace: "ns", Name: fmt.Sprintf("cluster-%d", i)}
			for pass, want := range unreachableLadder {
				if got := backoff.next(key); got != want {
					t.Errorf("%s: unreachable pass %d should wait %v, got %v", key.Name, pass+1, want, got)
				}
			}
			backoff.forget(key)
			if got := backoff.next(key); got != memberRequeue {
				t.Errorf("%s: a forgotten cluster should start over, got %v", key.Name, got)
			}
			backoff.reset(key)
			if got := backoff.next(key); got != memberRequeue {
				t.Errorf("%s: a cluster that answered should start over, got %v", key.Name, got)
			}
		}()
	}
	wg.Wait()
}

// passResult is what one pass of the cluster reconciler over key returned,
// without the member passes the harness drives after it.
func passResult(t *testing.T, h *harness, key ctrl.Request) ctrl.Result {
	t.Helper()
	result, err := h.reconciler.Reconcile(context.Background(), key)
	if err != nil {
		t.Fatalf("reconciling EtcdCluster %s: %v", key.Name, err)
	}
	return result
}

// failEtcd makes the fake etcd fail the method, or answer again.
func (h *harness) failEtcd(method string, failed bool) {
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	if failed {
		h.protocol.failures[method] = errUnreachable
		return
	}
	delete(h.protocol.failures, method)
}

// collectClusterObjects takes what the garbage collector takes when an
// EtcdCluster goes, and envtest has none of: the objects the operator
// created for the cluster and owns through owner references.
func collectClusterObjects(t *testing.T, c client.Client, namespace string) {
	t.Helper()
	for _, object := range []client.Object{
		&policyv1.PodDisruptionBudget{}, &certmanagerv1.Certificate{}, &certmanagerv1.Issuer{},
		&corev1.ConfigMap{}, &corev1.Service{},
	} {
		if err := c.DeleteAllOf(context.Background(), object, client.InNamespace(namespace)); err != nil {
			t.Fatalf("collecting %T: %v", object, err)
		}
	}
}

// A cluster etcd does not answer comes back after a wait that doubles with
// every unreachable pass, at most unreachableRequeueMax; once etcd answers,
// the next unreachable pass starts over. Only a pass whose member list did
// not come back counts, paused or not.
func TestUnreachableClusterBacksOffItsRequeue(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure string
		paused  bool
	}{
		{name: "etcd cannot be dialed", failure: "Dial"},
		{name: "the member list does not answer", failure: "Members"},
		{name: "paused, etcd cannot be dialed", failure: "Dial", paused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			cluster, _ := h.readyCluster("east", 3)
			if tc.paused {
				cluster.Spec.Paused = true
				cluster = h.reupdate(cluster)
			}
			key := requestFor(cluster)
			h.failEtcd(tc.failure, true)
			for pass, want := range unreachableLadder {
				if got := passResult(t, h, key).RequeueAfter; got != want {
					t.Fatalf("unreachable pass %d should requeue after %v, got %v", pass+1, want, got)
				}
			}
			// etcd answers once, then is silent again.
			h.failEtcd(tc.failure, false)
			passResult(t, h, key)
			h.failEtcd(tc.failure, true)
			for pass, want := range unreachableLadder[:2] {
				if got := passResult(t, h, key).RequeueAfter; got != want {
					t.Errorf("after a pass etcd answered, unreachable pass %d should requeue after %v, got %v", pass+1, want, got)
				}
			}
		})
	}
}

// A cluster that lists its members while one of them does not answer keeps
// its 5s requeue — scale-up waits on it while a learner catches up — and its
// passes are no unreachable passes: when etcd goes silent after them, the
// backoff starts over.
func TestClusterWithAnUnreadyMemberKeepsItsRequeue(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	key := requestFor(cluster)
	h.setMemberReady(cluster, "east-2", false)
	for pass := range 3 {
		if got := passResult(t, h, key).RequeueAfter; got != memberRequeue {
			t.Fatalf("pass %d with an unready member should requeue after %v, got %v", pass+1, memberRequeue, got)
		}
	}
	h.failEtcd("Dial", true)
	for pass, want := range unreachableLadder[:2] {
		if got := passResult(t, h, key).RequeueAfter; got != want {
			t.Errorf("unreachable pass %d after the unready passes should requeue after %v, got %v", pass+1, want, got)
		}
	}
}

// A cluster that is gone is forgotten: the next cluster under its name
// starts its backoff over.
func TestGoneClusterIsForgottenByTheUnreachableBackoff(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, _ := h.readyCluster("east", 1)
	key := requestFor(cluster)
	h.failEtcd("Dial", true)
	for pass, want := range unreachableLadder[:3] {
		if got := passResult(t, h, key).RequeueAfter; got != want {
			t.Fatalf("unreachable pass %d should requeue after %v, got %v", pass+1, want, got)
		}
	}
	// The cluster goes. Its deletion makes no etcd calls, and the pass that
	// finds it gone forgets it.
	h.failEtcd("Dial", false)
	if err := h.client.Delete(ctx, cluster); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	gone := func() bool {
		return apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(cluster), &etcdv1alpha1.EtcdCluster{}))
	}
	for range 30 {
		h.reconcile(cluster)
		h.gc(cluster.Namespace)
		if gone() {
			break
		}
	}
	if !gone() {
		t.Fatal("the EtcdCluster should be gone once its member is")
	}
	passResult(t, h, key)
	// A new cluster under the same name, silent before any pass reaches etcd.
	collectClusterObjects(t, h.client, cluster.Namespace)
	if err := h.client.Create(ctx, newClusterUnstructured(t, cluster.Namespace, cluster.Name, `{"version": "3.7.0", "replicas": 1}`)); err != nil {
		t.Fatalf("creating the new EtcdCluster: %v", err)
	}
	h.issueCertificates(cluster)
	h.failEtcd("Dial", true)
	passResult(t, h, key) // starts the seed
	for pass, want := range unreachableLadder[:2] {
		if got := passResult(t, h, key).RequeueAfter; got != want {
			t.Errorf("unreachable pass %d of the new cluster should requeue after %v, got %v", pass+1, want, got)
		}
	}
}
