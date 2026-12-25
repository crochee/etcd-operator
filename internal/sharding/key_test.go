package sharding

import (
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// TestKey is the shard key of each kind of object the operator meets: what
// carries the cluster label is placed with its EtcdCluster, what a controller
// owns with its owner, an EtcdSnapshot by its name, and its Job with it.
func TestKey(t *testing.T) {
	controllerOf := func(kind, name string) metav1.OwnerReference {
		return metav1.OwnerReference{APIVersion: etcdv1alpha1.GroupVersion.String(), Kind: kind, Name: name, Controller: ptr.To(true)}
	}
	tests := []struct {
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
		{"an object a controller owns and that carries no cluster label",
			&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
				Name: "backup-7", Namespace: "ns", OwnerReferences: []metav1.OwnerReference{controllerOf("EtcdSnapshot", "backup-7")}}},
			"ns/backup-7"},
		{"an EtcdSnapshot",
			&etcdv1alpha1.EtcdSnapshot{ObjectMeta: metav1.ObjectMeta{Name: "backup-7", Namespace: "ns"}},
			"ns/backup-7"},
		{"the cluster label over the controller owner",
			&etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
				Name: "joiner", Namespace: "ns", Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "db"},
				OwnerReferences: []metav1.OwnerReference{controllerOf("EtcdCluster", "other")}}},
			"ns/db"},
		{"an owner reference that names no controller",
			&batchv1.Job{ObjectMeta: metav1.ObjectMeta{
				Name: "restore", Namespace: "ns",
				OwnerReferences: []metav1.OwnerReference{{Kind: "EtcdCluster", Name: "db", Controller: ptr.To(false)}}}},
			"ns/restore"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Key(tt.obj); got != tt.want {
				t.Errorf("Key(%s %s) = %q, want %q", tt.obj.GetObjectKind().GroupVersionKind().Kind, tt.obj.GetName(), got, tt.want)
			}
		})
	}
}
