package etcd

import (
	"context"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The snapshot source of an EtcdCluster is read once at bootstrap: it can be
// given at creation and never added, removed or changed afterwards. Paused is
// free to toggle.
func TestEtcdClusterSnapshotIsImmutableAndPausedToggles(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	snapshot := `{"s3": {"bucket": "backups", "key": "etcd/db-1", "credentialsSecret": {"name": "s3-creds"}}}`
	withSnapshot := `{"version": "3.7.0", "snapshot": ` + snapshot + `}`

	cluster := newClusterUnstructured(t, namespace, objectName(t), withSnapshot)
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating an EtcdCluster with a snapshot: %v", err)
	}
	stored := unstructuredOf("EtcdCluster", namespace, cluster.GetName())
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	spec := stored.Object["spec"].(map[string]any)
	s3 := spec["snapshot"].(map[string]any)["s3"].(map[string]any)
	if s3["region"] != "us-east-1" {
		t.Errorf("region should default to us-east-1, got %v", s3["region"])
	}

	// Adding or changing a snapshot later is refused.
	withoutSnapshot := newClusterUnstructured(t, namespace, cluster.GetName(), etcdClusterSpec)
	for name, spec := range map[string]any{
		"removing the snapshot": withoutSnapshot.Object["spec"],
		"changing the key": newClusterUnstructured(t, namespace, cluster.GetName(),
			`{"version": "3.7.0", "snapshot": {"s3": {"bucket": "backups", "key": "etcd/db-2", "credentialsSecret": {"name": "s3-creds"}}}}`).Object["spec"],
	} {
		t.Run(name, func(t *testing.T) {
			stored := unstructuredOf("EtcdCluster", namespace, cluster.GetName())
			if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: cluster.GetName()}, stored); err != nil {
				t.Fatalf("reading the EtcdCluster back: %v", err)
			}
			stored.Object["spec"] = spec
			err := c.Update(ctx, stored)
			if !slices.Contains(invalidFields(t, err), "spec.snapshot") {
				t.Errorf("the API server should blame spec.snapshot, got %v", err)
			}
		})
	}

	// Adding a snapshot to an existing cluster is refused too.
	plain := newClusterUnstructured(t, namespace, objectName(t)+"-p", etcdClusterSpec)
	if err := c.Create(ctx, plain); err != nil {
		t.Fatalf("creating an EtcdCluster without a snapshot: %v", err)
	}
	plain.Object["spec"] = newClusterUnstructured(t, namespace, plain.GetName(), withSnapshot).Object["spec"]
	if err := c.Update(ctx, plain); !slices.Contains(invalidFields(t, err), "spec.snapshot") {
		t.Errorf("adding a snapshot after creation should be refused blaming spec.snapshot, got %v", err)
	}

	// Paused and the version are free to change.
	storedObj := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: cluster.GetName()}, storedObj); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	storedObj.Spec.Paused = true
	storedObj.Spec.Version = "3.7.1"
	if err := c.Update(ctx, storedObj); err != nil {
		t.Fatalf("toggling paused and changing the version should be accepted: %v", err)
	}
}

func TestEtcdClusterRejectsInvalidSnapshot(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	for _, tc := range []struct{ name, spec, field string }{
		{"no s3", `{"version": "3.7.0", "snapshot": {}}`, "spec.snapshot.s3"},
		{"no bucket", `{"version": "3.7.0", "snapshot": {"s3": {"key": "db", "credentialsSecret": {"name": "c"}}}}`, "spec.snapshot.s3.bucket"},
		{"no key", `{"version": "3.7.0", "snapshot": {"s3": {"bucket": "b", "credentialsSecret": {"name": "c"}}}}`, "spec.snapshot.s3.key"},
		{"no credentials", `{"version": "3.7.0", "snapshot": {"s3": {"bucket": "b", "key": "k"}}}`, "spec.snapshot.s3.credentialsSecret"},
		{"a plain http endpoint", `{"version": "3.7.0", "snapshot": {"s3": {"bucket": "b", "key": "k", "endpoint": "http://s3.example.com", "credentialsSecret": {"name": "c"}}}}`, "spec.snapshot.s3.endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := c.Create(context.Background(), newClusterUnstructured(t, namespace, objectName(t), tc.spec))
			if !slices.Contains(invalidFields(t, err), tc.field) {
				t.Errorf("the API server should blame %q for spec %s, got %v", tc.field, tc.spec, err)
			}
		})
	}
}

// The status of an EtcdCluster carries the latched cluster ID and the
// progress of the alarm remediation.
func TestEtcdClusterStatusKeepsClusterIDAndMaintenance(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
		Spec:       testClusterSpec(),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating an EtcdCluster: %v", err)
	}
	cluster.Status.ClusterID = "14841639068965178418"
	cluster.Status.Maintenance = &etcdv1alpha1.EtcdMaintenanceStatus{
		Alarm: "NOSPACE", CompactedRevision: 42, Defragmented: []string{"east-0"},
	}
	if err := c.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("setting the status: %v", err)
	}
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the status back: %v", err)
	}
	if diff := cmp.Diff(&etcdv1alpha1.EtcdMaintenanceStatus{
		Alarm: "NOSPACE", CompactedRevision: 42, Defragmented: []string{"east-0"},
	}, stored.Status.Maintenance); diff != "" {
		t.Errorf("maintenance status, diff (-want +got):\n%s", diff)
	}
	if stored.Status.ClusterID != "14841639068965178418" {
		t.Errorf("clusterID should survive as written, got %q", stored.Status.ClusterID)
	}
	stored.Status.ClusterID = "not a number"
	if err := c.Status().Update(ctx, stored); !slices.Contains(invalidFields(t, err), "status.clusterID") {
		t.Errorf("a non-numeric clusterID should be refused, got %v", err)
	}
}

// The status of an EtcdMember carries its phase and how many times its Pod
// was recreated; the phase is an enum the API server enforces.
func TestEtcdMemberStatusKeepsPhaseAndRecreateCount(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
	}
	if err := c.Create(ctx, member); err != nil {
		t.Fatalf("creating an EtcdMember: %v", err)
	}
	member.Status.Phase = etcdv1alpha1.EtcdMemberPhaseRecreating
	member.Status.RecreateCount = 2
	if err := c.Status().Update(ctx, member); err != nil {
		t.Fatalf("setting the status: %v", err)
	}
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the status back: %v", err)
	}
	if stored.Status.Phase != etcdv1alpha1.EtcdMemberPhaseRecreating || stored.Status.RecreateCount != 2 {
		t.Errorf("phase and recreateCount should survive, got %q and %d", stored.Status.Phase, stored.Status.RecreateCount)
	}
	stored.Status.Phase = "Sideways"
	if err := c.Status().Update(ctx, stored); !slices.Contains(invalidFields(t, err), "status.phase") {
		t.Errorf("an unknown phase should be refused, got %v", err)
	}
}

// The status of an EtcdMember remembers the hash of the Pod template it last
// answered the etcd protocol under: it is written through the status
// subresource and survives as written.
func TestEtcdMemberStatusKeepsTheReadyTemplateHash(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
	}
	if err := c.Create(ctx, member); err != nil {
		t.Fatalf("creating an EtcdMember: %v", err)
	}
	const hash = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	member.Status.ReadyTemplateHash = hash
	if err := c.Status().Update(ctx, member); err != nil {
		t.Fatalf("setting the status: %v", err)
	}
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
		t.Fatalf("reading the status back: %v", err)
	}
	if stored.Status.ReadyTemplateHash != hash {
		t.Errorf("readyTemplateHash should survive as written, got %q", stored.Status.ReadyTemplateHash)
	}
}

// The status of an EtcdCluster carries where clients reach it; the spec of an
// EtcdCluster carries the desired Pod template and the spec of an EtcdMember
// the template the member hands to its Pod.
func TestClusterTemplateAndEndpoints(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	template := &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "east"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "etcd", Image: "registry.k8s.io/etcd:3.7.0", Args: []string{"--name", "$(POD_NAME)"},
		}}},
	}
	spec := testClusterSpec()
	spec.Version = "3.7.0"
	spec.PodTemplate = template
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
		Spec:       spec,
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating an EtcdCluster: %v", err)
	}
	cluster.Status.Endpoints = []string{
		"https://east-0.east." + namespace + ".svc:2379",
		"https://east-1.east." + namespace + ".svc:2379",
	}
	if err := c.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("setting the status: %v", err)
	}
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	if diff := cmp.Diff(cluster.Status.Endpoints, stored.Status.Endpoints); diff != "" {
		t.Errorf("endpoints should survive as written, diff (-want +got):\n%s", diff)
	}
	if !apiequality.Semantic.DeepEqual(template, stored.Spec.PodTemplate) {
		t.Errorf("the Pod template in the spec of the cluster should survive as written, diff (-want +got):\n%s",
			cmp.Diff(template, stored.Spec.PodTemplate))
	}

	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
		Spec:       etcdv1alpha1.EtcdMemberSpec{PodTemplate: template},
	}
	if err := c.Create(ctx, member); err != nil {
		t.Fatalf("creating an EtcdMember: %v", err)
	}
	storedMember := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(member), storedMember); err != nil {
		t.Fatalf("reading the EtcdMember back: %v", err)
	}
	if !apiequality.Semantic.DeepEqual(template, storedMember.Spec.PodTemplate) {
		t.Errorf("the Pod template in the spec of the member should survive as written, diff (-want +got):\n%s",
			cmp.Diff(template, storedMember.Spec.PodTemplate))
	}
}

// The dedicated sample, which names a cert-manager Issuer at creation, is
// accepted: the CA immutability rules must not reject the create itself.
func TestTheDedicatedSampleIsAccepted(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	cluster := newClusterUnstructured(t, namespace, objectName(t),
		`{"version": "3.7.0-0", "ca": {"issuerRef": {"name": "cluster-ca"}}}`)
	if err := c.Create(context.Background(), cluster); err != nil {
		t.Fatalf("creating an EtcdCluster with an issuerRef: %v", err)
	}
}
