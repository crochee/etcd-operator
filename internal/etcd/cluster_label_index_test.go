package etcd

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// listedNames returns the names of the objects of a list, sorted.
func listedNames(list client.ObjectList) ([]string, error) {
	names := []string{}
	err := meta.EachListItem(list, func(object runtime.Object) error {
		names = append(names, object.(client.Object).GetName())
		return nil
	})
	slices.Sort(names)
	return names, err
}

// The EtcdMembers and the Pods of one EtcdCluster are listed by its cluster
// label through a manager too: the cluster reconciler indexes the label on
// the cache of the manager when it registers, and a list through the client
// of the manager with that field selector returns the members of the cluster
// and their Pods alone, never those of another cluster of the namespace.
func TestTheClientOfAManagerListsMembersAndPodsByTheirClusterLabel(t *testing.T) {
	f := newFleet(t, 2, 3)
	// The passes are counted from before the manager starts: a controller may
	// have made its first pass by the time its informers are synced.
	started := readReconcileCounts(t)
	mgr := startManagerWithCache(t, controlPlane(t), fleetCacheOptions(t, f.namespace), func(mgr ctrl.Manager) error {
		return SetupWithManager(mgr, Options{Client: mgr.GetClient(), Dial: f.dial})
	})
	// The controllers come up with the manager over the fleet. Their first
	// passes end before the test goes on, so that none is cut off by its end.
	err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 3*barrierTimeout, true,
		func(context.Context) (bool, error) {
			passes := readReconcileCounts(t).since(started)
			return passes["etcdcluster"] >= float64(len(f.clusters)) && passes["etcdmember"] >= float64(3*len(f.clusters)), nil
		})
	if err != nil {
		t.Fatalf("the first passes over the fleet never ended: %v", err)
	}

	for _, fc := range f.clusters {
		// Each member has its Pod under its own name.
		want := make([]string, 0, len(fc.members))
		for _, member := range fc.members {
			want = append(want, member.Name)
		}
		slices.Sort(want)
		selector := client.MatchingFields{etcdv1alpha1.EtcdClusterLabel: fc.cluster.Name}
		for _, list := range []struct {
			kind string
			list client.ObjectList
		}{{"EtcdMembers", &etcdv1alpha1.EtcdMemberList{}}, {"Pods", &corev1.PodList{}}} {
			if err := mgr.GetClient().List(t.Context(), list.list, client.InNamespace(f.namespace), selector); err != nil {
				t.Errorf("listing the %s of %s through the client of the manager: %v", list.kind, fc.cluster.Name, err)
				continue
			}
			got, err := listedNames(list.list)
			if err != nil {
				t.Fatalf("walking the %s of %s: %v", list.kind, fc.cluster.Name, err)
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("the %s of %s listed through the client of the manager, diff (-want +got):\n%s",
					list.kind, fc.cluster.Name, diff)
			}
		}
	}
}

// A client of the harness talks straight to the API server, which refuses a
// field selector on a label: newClient asks it for the label instead, the
// one the objects carry, with the same key and value. A field selector the
// API server answers itself, spec.cluster of EtcdSnapshot, goes out as it is.
func TestAClientOfTheHarnessListsByTheClusterLabelIndex(t *testing.T) {
	ctx := t.Context()
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	for _, cluster := range []string{"a", "b"} {
		labelled := map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster}
		member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
			Name: cluster + "-0", Namespace: namespace, Labels: labelled,
		}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: cluster + "-0", Namespace: namespace, Labels: labelled},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "etcd", Image: EtcdImageRepository + ":" + fleetEtcdVersion,
			}}},
		}
		for _, object := range []client.Object{member, pod} {
			if err := c.Create(ctx, object); err != nil {
				t.Fatalf("creating %T %s: %v", object, object.GetName(), err)
			}
		}
	}
	for _, snapshot := range []struct{ name, cluster string }{{"east-snap", "east"}, {"west-snap", "west"}} {
		created := &etcdv1alpha1.EtcdSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: snapshot.name, Namespace: namespace},
			Spec: etcdv1alpha1.EtcdSnapshotSpec{
				Cluster: snapshot.cluster, Member: "a-0",
				Destination: etcdv1alpha1.EtcdSnapshotDestination{
					S3: &etcdv1alpha1.EtcdS3Snapshot{Bucket: "backups", Key: "etcd/" + snapshot.name + ".db"},
				},
			},
		}
		if err := c.Create(ctx, created); err != nil {
			t.Fatalf("creating EtcdSnapshot %s: %v", snapshot.name, err)
		}
	}

	for _, tc := range []struct {
		kind  string
		field string
		value string
		want  []string
		list  client.ObjectList
	}{
		{"EtcdMembers", etcdv1alpha1.EtcdClusterLabel, "a", []string{"a-0"}, &etcdv1alpha1.EtcdMemberList{}},
		{"Pods", etcdv1alpha1.EtcdClusterLabel, "b", []string{"b-0"}, &corev1.PodList{}},
		{"EtcdSnapshots", "spec.cluster", "east", []string{"east-snap"}, &etcdv1alpha1.EtcdSnapshotList{}},
	} {
		if err := c.List(ctx, tc.list, client.InNamespace(namespace), client.MatchingFields{tc.field: tc.value}); err != nil {
			t.Errorf("listing the %s whose %s is %s through a client of the harness: %v", tc.kind, tc.field, tc.value, err)
			continue
		}
		got, err := listedNames(tc.list)
		if err != nil {
			t.Fatalf("walking the %s: %v", tc.kind, err)
		}
		if diff := cmp.Diff(tc.want, got); diff != "" {
			t.Errorf("the %s whose %s is %s listed through a client of the harness, diff (-want +got):\n%s",
				tc.kind, tc.field, tc.value, diff)
		}
	}
}
