package etcd

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// A member belongs to the EtcdCluster its label names, so that is the
// cluster its events enqueue.
func TestClusterOfMember(t *testing.T) {
	for _, tc := range []struct {
		name   string
		member *etcdv1alpha1.EtcdMember
		want   []ctrl.Request
	}{
		{
			name: "carries the label of its cluster",
			member: &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
				Namespace: "etcd", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "east"}}},
			want: []ctrl.Request{{NamespacedName: client.ObjectKey{Namespace: "etcd", Name: "east"}}},
		},
		{
			name:   "carries no label",
			member: &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Namespace: "etcd"}},
			want:   nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if diff := cmp.Diff(tc.want, clusterOfMember(context.Background(), tc.member)); diff != "" {
				t.Errorf("the cluster of the member, diff (-want +got):\n%s", diff)
			}
		})
	}
}

// A member a user created by hand carries no controller owner, so no owner
// reference maps it to its EtcdCluster: the member itself has to enqueue the
// cluster. The member here names a cluster that does not exist, so nothing
// else can wake that cluster up either, no requeue of its own included: the
// finalizer of the orphaned member is released only when the member's own
// event enqueues the cluster.
func TestAMemberAUserCreatedEnqueuesItsCluster(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	mgr, err := ctrl.NewManager(controlPlane(t), ctrl.Options{
		Scheme:  etcdScheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		// The control plane is shared with every other test of the package:
		// this manager watches the namespace of this test alone.
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}},
	})
	if err != nil {
		t.Fatalf("creating the manager: %v", err)
	}
	reconciler := &EtcdClusterReconciler{Options: Options{
		Client: mgr.GetClient(), PKI: c, Scheme: etcdScheme, Recorder: events.NewFakeRecorder(16)}}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		t.Fatalf("registering the reconciler: %v", err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("stopping the manager: %v", err)
		}
	})
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		t.Fatal("the cache of the manager did not sync")
	}

	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "gone-0", Namespace: namespace,
			Labels:     map[string]string{etcdv1alpha1.EtcdClusterLabel: "gone"},
			Finalizers: []string{etcdv1alpha1.EtcdMemberFinalizer}},
	}
	if err := c.Create(ctx, member); err != nil {
		t.Fatalf("creating EtcdMember %s/%s: %v", namespace, member.Name, err)
	}
	if err := c.Delete(ctx, member); err != nil {
		t.Fatalf("deleting EtcdMember %s/%s: %v", namespace, member.Name, err)
	}
	key := client.ObjectKeyFromObject(member)
	err = wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 10*time.Second, true,
		func(ctx context.Context) (bool, error) {
			if err := c.Get(ctx, key, &etcdv1alpha1.EtcdMember{}); err != nil {
				return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
			}
			return false, nil
		})
	if err != nil {
		t.Fatalf("the finalizer of the orphaned EtcdMember %s/%s was not released: %v", namespace, member.Name, err)
	}
}
