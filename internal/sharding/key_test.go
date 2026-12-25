package sharding

import (
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// keyTable is the shard key of each kind of object the operator meets: an
// EtcdCluster and an EtcdSnapshot are placed under their own name, whatever
// they carry; the Job of a snapshot is placed with the snapshot, whatever the
// Job is called; anything else is placed with the EtcdCluster its cluster
// label names, else with its controller owner, else under its own name.
var keyTable = []struct {
	name string
	obj  client.Object
	want string
}{
	{"an object with the cluster label",
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name: "db-admin", Namespace: "ns", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "db"}}},
		"ns/db"},
	{"a member with the cluster label and the cluster as its controller owner",
		&etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
			Name: "db-0", Namespace: "ns", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "db"},
			OwnerReferences: []metav1.OwnerReference{controllerOf("EtcdCluster", "db")}}},
		"ns/db"},
	{"the cluster label over the controller owner of the rest",
		&etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
			Name: "joiner", Namespace: "ns", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "db"},
			OwnerReferences: []metav1.OwnerReference{controllerOf("EtcdCluster", "other")}}},
		"ns/db"},
	{"an owner reference that names no controller",
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Name: "restore", Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{{Kind: "EtcdCluster", Name: "db", Controller: ptr.To(false)}}}},
		"ns/restore"},
	{"an EtcdCluster a controller owns",
		&etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{
			Name: "db", Namespace: "ns", OwnerReferences: []metav1.OwnerReference{controllerOf("Cluster", "kcm-db")}}},
		"ns/db"},
	{"an EtcdCluster carrying the cluster label of another",
		&etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{
			Name: "db", Namespace: "ns", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "other"}}},
		"ns/db"},
	{"an EtcdSnapshot",
		&etcdv1alpha1.EtcdSnapshot{ObjectMeta: metav1.ObjectMeta{Name: "backup-7", Namespace: "ns"}},
		"ns/backup-7"},
	{"an EtcdSnapshot the backup schedule labelled with its cluster",
		&etcdv1alpha1.EtcdSnapshot{ObjectMeta: metav1.ObjectMeta{
			Name: "backup-7", Namespace: "ns", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "db"}}},
		"ns/backup-7"},
	{"an EtcdSnapshot whose name is too long for a Job",
		&etcdv1alpha1.EtcdSnapshot{ObjectMeta: metav1.ObjectMeta{
			Name: longSnapshot, Namespace: "ns", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "db"}}},
		"ns/" + longSnapshot},
	{"the Job of an EtcdSnapshot, named after it",
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Name: "backup-7", Namespace: "ns", OwnerReferences: []metav1.OwnerReference{controllerOf("EtcdSnapshot", "backup-7")}}},
		"ns/backup-7"},
	{"the controller owner of a Job over its cluster label",
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Name: "backup-7", Namespace: "ns", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "db"},
			OwnerReferences: []metav1.OwnerReference{controllerOf("EtcdSnapshot", "backup-7")}}},
		"ns/backup-7"},
	{"the Job of an EtcdSnapshot whose name is too long for a Job, named by a hash",
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Name: "team-with-a-long-name-etcd-cluster-with-a-long-name-memb-1c9b2a37", Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{controllerOf("EtcdSnapshot", longSnapshot)}}},
		"ns/" + longSnapshot},
}

// longSnapshot is the name of an EtcdSnapshot longer than the 63 characters
// a Job name may have: the Job of such a snapshot carries a hashed name.
const longSnapshot = "team-with-a-long-name-etcd-cluster-with-a-long-name-member-0-1700000000"

// controllerOf is a controller owner reference to the object called name of
// the kind.
func controllerOf(kind, name string) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: etcdv1alpha1.GroupVersion.String(), Kind: kind, Name: name, Controller: ptr.To(true)}
}

// TestKey is the shard key of each kind of object the operator meets: what
// carries the cluster label is placed with its EtcdCluster, what a controller
// owns with its owner, an EtcdSnapshot by its name, and its Job with it.
func TestKey(t *testing.T) {
	for _, tt := range keyTable {
		t.Run(tt.name, func(t *testing.T) {
			if got := Key(tt.obj); got != tt.want {
				t.Errorf("Key(%s %s) = %q, want %q", tt.obj.GetObjectKind().GroupVersionKind().Kind, tt.obj.GetName(), got, tt.want)
			}
		})
	}
}

// TestRequestKeyIsTheKeyOfTheObjectItNames: the key of a request is that of
// the object it names for the controllers whose requests are admitted before
// the object is read — the EtcdCluster and the EtcdSnapshot controllers —
// whatever the object carries. The event filter turns on the object's key
// and the entry of the pass on the request's: they are one key, or an event
// enqueues a request the replica that owns it never hears.
func TestRequestKeyIsTheKeyOfTheObjectItNames(t *testing.T) {
	req := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: "team-1", Name: "db"}}
	if got := RequestKey(req); got != "team-1/db" {
		t.Errorf("RequestKey = %q, want %q", got, "team-1/db")
	}
	metadata := metav1.ObjectMeta{Namespace: req.Namespace, Name: req.Name}
	owned := metadata
	owned.OwnerReferences = []metav1.OwnerReference{controllerOf("Cluster", "kcm-team-1")}
	labelled := metadata
	labelled.Labels = map[string]string{etcdv1alpha1.EtcdClusterLabel: "other"}
	snapshotted := metadata
	snapshotted.Labels = map[string]string{etcdv1alpha1.EtcdClusterLabel: "db"}
	for _, object := range []client.Object{
		&etcdv1alpha1.EtcdCluster{ObjectMeta: metadata},
		&etcdv1alpha1.EtcdCluster{ObjectMeta: owned},
		&etcdv1alpha1.EtcdCluster{ObjectMeta: labelled},
		&etcdv1alpha1.EtcdSnapshot{ObjectMeta: metadata},
		&etcdv1alpha1.EtcdSnapshot{ObjectMeta: snapshotted},
	} {
		if got, want := RequestKey(req), Key(object); got != want {
			t.Errorf("the key of a request for a %T carrying owner references %v and labels %v is %q, want the key of the object %q",
				object, object.GetOwnerReferences(), object.GetLabels(), got, want)
		}
	}
}
