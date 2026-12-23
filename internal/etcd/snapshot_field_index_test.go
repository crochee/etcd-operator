package etcd

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The EtcdSnapshots of one EtcdCluster are listed by spec.cluster through a
// manager too: the snapshot reconciler indexes the field on the cache of the
// manager when it registers, so the client of the manager and a client
// talking straight to the API server answer the same field selector with the
// same snapshots.
func TestTheClientOfAManagerListsSnapshotsByTheirClusterField(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	mgr, err := ctrl.NewManager(testCfg, ctrl.Options{
		Scheme:  etcdScheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		// The control plane is shared with every other test of the package:
		// this manager watches the namespace of this test alone.
		Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}},
		// Controller names are unique over the process, and another test of
		// the package registers the EtcdCluster reconciler on a manager of
		// its own; the names only tell the metrics apart, which are off.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		t.Fatalf("creating the manager: %v", err)
	}
	// What controller.SetupWithManager registers; the package cannot be
	// imported from here, it imports this one.
	options := Options{Client: mgr.GetClient(), PKI: c, Scheme: etcdScheme,
		Recorder: events.NewFakeRecorder(16), SnapshotAgentImage: testSnapshotAgentImage}
	for _, reconciler := range []interface{ SetupWithManager(ctrl.Manager) error }{
		&EtcdClusterReconciler{Options: options},
		&EtcdMemberReconciler{Options: options},
		&EtcdSnapshotReconciler{Options: options},
	} {
		if err := reconciler.SetupWithManager(mgr); err != nil {
			t.Fatalf("registering %T: %v", reconciler, err)
		}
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

	for _, tc := range []struct{ name, cluster string }{
		{"a-east", "east"}, {"b-east", "east"}, {"c-west", "west"},
	} {
		snapshot := &etcdv1alpha1.EtcdSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: tc.name, Namespace: namespace},
			Spec: etcdv1alpha1.EtcdSnapshotSpec{
				Cluster: tc.cluster,
				Member:  "east-0",
				Destination: etcdv1alpha1.EtcdSnapshotDestination{
					S3: &etcdv1alpha1.EtcdS3Snapshot{
						Bucket:            "backups",
						Key:               "etcd/" + tc.name + ".db",
						CredentialsSecret: corev1.LocalObjectReference{Name: "s3-creds"},
					},
				},
			},
		}
		if err := c.Create(ctx, snapshot); err != nil {
			t.Fatalf("creating EtcdSnapshot %s of %s: %v", tc.name, tc.cluster, err)
		}
	}
	// The cache learns of the snapshots through its watch.
	err = wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 10*time.Second, true,
		func(ctx context.Context) (bool, error) {
			var cached etcdv1alpha1.EtcdSnapshotList
			if err := mgr.GetClient().List(ctx, &cached, client.InNamespace(namespace)); err != nil {
				return false, err
			}
			return len(cached.Items) == 3, nil
		})
	if err != nil {
		t.Fatalf("the cache of the manager did not receive the EtcdSnapshots: %v", err)
	}

	want := []string{"a-east", "b-east"}
	selector := client.MatchingFields{"spec.cluster": "east"}
	var throughManager, straight etcdv1alpha1.EtcdSnapshotList
	if err := mgr.GetClient().List(ctx, &throughManager, client.InNamespace(namespace), selector); err != nil {
		t.Fatalf("listing the EtcdSnapshots of east through the client of the manager: %v", err)
	}
	if err := c.List(ctx, &straight, client.InNamespace(namespace), selector); err != nil {
		t.Fatalf("listing the EtcdSnapshots of east straight to the API server: %v", err)
	}
	for _, listed := range []struct {
		client string
		list   etcdv1alpha1.EtcdSnapshotList
	}{{"manager", throughManager}, {"API server", straight}} {
		names := snapshotNames(listed.list.Items)
		slices.Sort(names)
		if diff := cmp.Diff(want, names); diff != "" {
			t.Errorf("the EtcdSnapshots of east listed through the %s, diff (-want +got):\n%s", listed.client, diff)
		}
	}
}
