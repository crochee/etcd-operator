package etcd

import (
	"context"
	"errors"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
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
	if _, err := deleteMemberData(ctx, h.client, h.client, h.client, member); err != nil {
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
	// The cluster's own admin Secret carries its label and is the operator's
	// to delete; the CA Secrets are replaced by user Secrets that merely
	// share their names and carry no label.
	adminKey := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + adminSuffix}
	owned := &corev1.Secret{}
	if err := h.client.Get(ctx, adminKey, owned); err != nil {
		t.Fatalf("reading the cluster's own admin Secret: %v", err)
	}
	if owned.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name {
		t.Fatalf("the admin Secret should carry the cluster label, got %v", owned.Labels)
	}
	foreign := map[string]*corev1.Secret{}
	for _, suffix := range []string{caSuffix, caRotatingSuffix} {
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
	err := h.client.Get(ctx, adminKey, &corev1.Secret{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("the cluster's own admin Secret should go with it, got %v", err)
	}
}

// A Pod that got the member's name while the cache did not see it is read
// straight from the API server when Create collides: without the member's
// label, or owned by another identity, it is reported as foreign.
func TestMemberPodCreateCollisionReportsForeignPods(t *testing.T) {
	ctx := context.Background()
	controller := true
	for name, tc := range map[string]struct {
		labels map[string]string
		owner  *metav1.OwnerReference
	}{
		"a Pod without the member label": {},
		"a Pod owned by another identity": {
			labels: map[string]string{etcdv1alpha1.EtcdMemberLabel: "east-0"},
			owner: &metav1.OwnerReference{
				APIVersion: "etcd.crochee.io/v1alpha1", Kind: "EtcdMember", Name: "other",
				UID: "someone-else", Controller: &controller,
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			cluster, members := h.readyCluster("east", 1)
			member := members[0]
			pod := h.pod(&member)
			if pod == nil {
				t.Fatal("the ready member should have a Pod")
			}
			if err := h.client.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil {
				t.Fatalf("deleting the member's Pod: %v", err)
			}
			var owners []metav1.OwnerReference
			if tc.owner != nil {
				owners = []metav1.OwnerReference{*tc.owner}
			}
			foreign := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: member.Name, Namespace: cluster.Namespace, Labels: tc.labels, OwnerReferences: owners,
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
			}
			if err := h.client.Create(ctx, foreign); err != nil {
				t.Fatalf("creating the foreign Pod: %v", err)
			}
			rec := *h.memberReconciler
			rec.Client = &hidePodFromGetClient{Client: h.client, name: member.Name}
			rec.APIReader = h.client
			_, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&member)})
			var conflict *foreignError
			if !errors.As(err, &conflict) {
				t.Fatalf("creating over a foreign Pod should report a foreignError, got %v", err)
			}
		})
	}
}

// A Secret that goes away between the read and the delete of a cluster
// deletion — NotFound — does not fail the deletion.
func TestClusterDeletionIgnoresAlreadyGoneSecrets(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster := h.createCluster("west", `{"version":"3.7.0","replicas":0}`)
	h.reconcile(cluster)
	if err := h.client.Delete(ctx, cluster); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	rec := &EtcdClusterReconciler{Options: h.reconciler.Options}
	rec.PKI = &notFoundSecretDeleteClient{Client: h.client}
	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}); err != nil {
		t.Fatalf("a Secret that is already gone must not fail the deletion: %v", err)
	}
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := h.client.Get(ctx, client.ObjectKeyFromObject(cluster), stored); !apierrors.IsNotFound(err) {
		t.Errorf("the cluster should be deleted once its Secrets are gone, got %v", err)
	}
}

// hidePodFromGetClient hides one Pod from Get, as the label-scoped cache of
// the manager does for a Pod that carries no label of the operator.
type hidePodFromGetClient struct {
	client.Client
	name string
}

func (c *hidePodFromGetClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Pod); ok && key.Name == c.name {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// notFoundSecretDeleteClient answers Delete of any Secret with NotFound, as
// a Secret that went away between the read and the delete does.
type notFoundSecretDeleteClient struct{ client.Client }

func (c *notFoundSecretDeleteClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, obj.GetName())
	}
	return c.Client.Delete(ctx, obj, opts...)
}

// The cluster keeps its finalizer and its Secrets while a member is still
// there: a single terminating member holds the deletion back until it is
// gone.
func TestClusterDeletionWaitsForItsLastMember(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, _ := h.readyCluster("solo", 1)
	if err := h.client.Delete(ctx, cluster); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	h.reconcile(cluster)
	after := &etcdv1alpha1.EtcdCluster{}
	if err := h.client.Get(ctx, client.ObjectKeyFromObject(cluster), after); err != nil {
		t.Fatalf("the cluster must stay until its last member is gone: %v", err)
	}
	if !slices.Contains(after.Finalizers, etcdv1alpha1.EtcdClusterFinalizer) {
		t.Error("the cluster must keep its finalizer while its last member is still there")
	}
	admin := &corev1.Secret{}
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + adminSuffix}, admin); err != nil {
		t.Errorf("the cluster's admin Secret must stay while a member is still there: %v", err)
	}
}
