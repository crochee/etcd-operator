package etcd

import (
	"context"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The backup schedule of an EtcdCluster is given as one whole: every,
// retention and destination are all set together or all left out, and the
// destination is exactly one of s3 or pvc.
func TestEtcdClusterBackupIsAllOrNothing(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)

	withoutBackup := newClusterUnstructured(t, namespace, objectName(t)+"-none", `{"version": "3.7.0"}`)
	if err := c.Create(ctx, withoutBackup); err != nil {
		t.Fatalf("creating an EtcdCluster without backups should be accepted: %v", err)
	}

	withS3 := `{"version": "3.7.0", "backup": {"every": "1h", "retention": 2, ` +
		`"destination": {"s3": {"bucket": "backups", "key": "etcd/db", "credentialsSecret": {"name": "s3-creds"}}}}}`
	cluster := newClusterUnstructured(t, namespace, objectName(t)+"-s3", withS3)
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating an EtcdCluster with an s3 backup destination: %v", err)
	}
	stored := unstructuredOf("EtcdCluster", namespace, cluster.GetName())
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	backup := stored.Object["spec"].(map[string]any)["backup"].(map[string]any)
	s3 := backup["destination"].(map[string]any)["s3"].(map[string]any)
	if s3["region"] != "us-east-1" {
		t.Errorf("the s3 region inside backup should default to us-east-1, got %v", s3["region"])
	}

	withPVC := `{"version": "3.7.0", "backup": {"every": "1m", "retention": 1, ` +
		`"destination": {"pvc": {"size": "1Gi", "storageClassName": "fast"}}}}`
	if err := c.Create(ctx, newClusterUnstructured(t, namespace, objectName(t)+"-pvc", withPVC)); err != nil {
		t.Fatalf("creating an EtcdCluster with a pvc backup destination at the bounds: %v", err)
	}

	destination := `{"pvc": {"size": "1Gi"}}`
	for _, tc := range []struct{ name, backup, field string }{
		{"no fields", `{}`, "spec.backup"},
		{"only every", `{"every": "1h"}`, "spec.backup"},
		{"no every", `{"retention": 2, "destination": ` + destination + `}`, "spec.backup"},
		{"no retention", `{"every": "1h", "destination": ` + destination + `}`, "spec.backup"},
		{"no destination", `{"every": "1h", "retention": 2}`, "spec.backup"},
		{"every under a minute", `{"every": "30s", "retention": 2, "destination": ` + destination + `}`, "spec.backup.every"},
		{"every is not a duration", `{"every": "soon", "retention": 2, "destination": ` + destination + `}`, "spec.backup.every"},
		{"retention under one", `{"every": "1h", "retention": 0, "destination": ` + destination + `}`, "spec.backup.retention"},
		{"destination with both", `{"every": "1h", "retention": 2, "destination": {"s3": {"bucket": "b", "key": "k", "credentialsSecret": {"name": "c"}}, "pvc": {"size": "1Gi"}}}`, "spec.backup.destination"},
		{"destination with neither", `{"every": "1h", "retention": 2, "destination": {}}`, "spec.backup.destination"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := `{"version": "3.7.0", "backup": ` + tc.backup + `}`
			err := c.Create(ctx, newClusterUnstructured(t, namespace, objectName(t), spec))
			if !slices.Contains(invalidFields(t, err), tc.field) {
				t.Errorf("the API server should blame %q for backup %s, got %v", tc.field, tc.backup, err)
			}
		})
	}
}

// An EtcdCluster without a backup schedule keeps it: the fields stay absent
// rather than filled with defaults.
func TestEtcdClusterWithoutBackupHasNone(t *testing.T) {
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
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	if stored.Spec.Backup != nil {
		t.Errorf("a cluster without spec.backup should keep it absent, got %+v", stored.Spec.Backup)
	}
}
