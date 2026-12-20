package etcd

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// A snapshot's claim carries the member label too; deleting a member must
// clean up only the claims the member owns and leave the snapshot data.
func TestMemberCleanupLeavesSnapshotClaims(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 1)
	member := &members[0]
	snapshotClaim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "snapshot-of-east-0-data",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel:  cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:   member.Name,
				etcdv1alpha1.EtcdSnapshotLabel: "snapshot-of-east-0",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}
	if err := h.client.Create(ctx, snapshotClaim); err != nil {
		t.Fatalf("creating the snapshot claim: %v", err)
	}
	if _, err := deleteMemberData(ctx, h.client, h.client, member); err != nil {
		t.Fatalf("deleteMemberData: %v", err)
	}
	stored := &corev1.PersistentVolumeClaim{}
	if err := h.client.Get(ctx, client.ObjectKeyFromObject(snapshotClaim), stored); err != nil {
		t.Fatalf("the snapshot claim should survive member cleanup: %v", err)
	}
	if !stored.DeletionTimestamp.IsZero() {
		t.Error("the snapshot claim should not be marked for deletion by member cleanup")
	}
	// The member's own claim is still cleaned up.
	memberClaim := &corev1.PersistentVolumeClaim{}
	err := h.client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: dataClaimName(member)}, memberClaim)
	if err == nil && memberClaim.DeletionTimestamp.IsZero() {
		t.Error("the member's own data claim should be deleted")
	} else if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("reading the member's data claim: %v", err)
	}
}

// Deleting an EtcdCluster deletes the Secrets the operator created for it,
// and never a Secret that merely shares the name and has no cluster label.
func TestClusterDeletionLeavesForeignSecrets(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster := h.createCluster("west", `{"version":"3.7.0","replicas":0}`)
	h.reconcile(cluster)
	h.gc(cluster.Namespace)
	foreign := map[string]*corev1.Secret{}
	for _, suffix := range []string{caSuffix, caRotatingSuffix, adminSuffix} {
		name := cluster.Name + suffix
		existing := &corev1.Secret{}
		err := h.client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: name}, existing)
		if err == nil {
			if err := h.client.Delete(ctx, existing); err != nil {
				t.Fatalf("removing the cluster's own Secret %s: %v", name, err)
			}
		} else if !apierrors.IsNotFound(err) {
			t.Fatalf("reading Secret %s: %v", name, err)
		}
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace},
			Data:       map[string][]byte{"tls.key": []byte("not-ours")},
		}
		if err := h.client.Create(ctx, secret); err != nil {
			t.Fatalf("creating foreign Secret %s: %v", name, err)
		}
		foreign[name] = secret
	}
	if err := h.client.Delete(ctx, cluster); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	for range 20 {
		h.reconcile(cluster)
		h.gc(cluster.Namespace)
		current := &etcdv1alpha1.EtcdCluster{}
		err := h.client.Get(ctx, client.ObjectKeyFromObject(cluster), current)
		if apierrors.IsNotFound(err) {
			break
		}
		if err != nil {
			t.Fatalf("reading the EtcdCluster: %v", err)
		}
		cluster = current
	}
	for name, secret := range foreign {
		if err := h.client.Get(ctx, client.ObjectKeyFromObject(secret), &corev1.Secret{}); err != nil {
			t.Errorf("foreign Secret %s should survive cluster deletion: %v", name, err)
		}
	}
}
