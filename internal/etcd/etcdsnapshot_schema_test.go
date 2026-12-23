package etcd

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The tests in this file pin the API contract of the EtcdSnapshot CRD as the
// API server enforces it: the destination, immutability, defaults, the status
// subresource and what kubectl prints.

// etcdSnapshotS3Spec is the spec of a snapshot of a member, written to an
// object in S3-compatible storage.
func etcdSnapshotS3Spec(cluster, member, bucket, key string) string {
	return `{"cluster": "` + cluster + `", "member": "` + member +
		`", "destination": {"s3": {"bucket": "` + bucket + `", "key": "` + key +
		`", "credentialsSecret": {"name": "s3-creds"}}}}`
}

const etcdSnapshotPVCSpec = `{"cluster": "east", "member": "east-0", "destination": {"pvc": {"size": "1Gi", "storageClassName": "fast"}}}`

// A snapshot of a member is taken to the object or the claim its destination
// names, and the API server fills in what the destination leaves out.
func TestEtcdSnapshotWithS3DestinationIsAccepted(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	snapshot := newUnstructured(t, "EtcdSnapshot", namespace, objectName(t), etcdSnapshotS3Spec("east", "east-0", "backups", "etcd/east-0.db"))
	if err := c.Create(ctx, snapshot); err != nil {
		t.Fatalf("creating an EtcdSnapshot with an s3 destination: %v", err)
	}
	stored := unstructuredOf("EtcdSnapshot", namespace, snapshot.GetName())
	if err := c.Get(ctx, client.ObjectKeyFromObject(snapshot), stored); err != nil {
		t.Fatalf("reading the EtcdSnapshot back: %v", err)
	}
	destination := stored.Object["spec"].(map[string]any)["destination"].(map[string]any)
	if _, ok := destination["pvc"]; ok {
		t.Errorf("a destination of s3 alone should hold no pvc, got %v", destination["pvc"])
	}
	s3 := destination["s3"].(map[string]any)
	if s3["region"] != "us-east-1" {
		t.Errorf("region should default to us-east-1, got %v", s3["region"])
	}
	if s3["bucket"] != "backups" || s3["key"] != "etcd/east-0.db" {
		t.Errorf("bucket and key should survive as written, got %v and %v", s3["bucket"], s3["key"])
	}
}

// A snapshot kept in the cluster goes to a claim of its own, of the size and
// the storage class its destination asks for.
func TestEtcdSnapshotWithPVCDestinationIsAccepted(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	snapshot := newUnstructured(t, "EtcdSnapshot", namespace, objectName(t), etcdSnapshotPVCSpec)
	if err := c.Create(ctx, snapshot); err != nil {
		t.Fatalf("creating an EtcdSnapshot with a pvc destination: %v", err)
	}
	stored := unstructuredOf("EtcdSnapshot", namespace, snapshot.GetName())
	if err := c.Get(ctx, client.ObjectKeyFromObject(snapshot), stored); err != nil {
		t.Fatalf("reading the EtcdSnapshot back: %v", err)
	}
	destination := stored.Object["spec"].(map[string]any)["destination"].(map[string]any)
	if _, ok := destination["s3"]; ok {
		t.Errorf("a destination of pvc alone should hold no s3, got %v", destination["s3"])
	}
	pvc := destination["pvc"].(map[string]any)
	if pvc["size"] != "1Gi" || pvc["storageClassName"] != "fast" {
		t.Errorf("size and storageClassName should survive as written, got %v and %v", pvc["size"], pvc["storageClassName"])
	}
}

// The spec is the user's and the status is the operator's: a write to the
// main resource leaves the status alone, a write through the status
// subresource leaves the spec alone and does not count as a change of spec.
func TestEtcdSnapshotStatusIsASubresource(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        objectName(t),
			Namespace:   namespace,
			Labels:      map[string]string{etcdv1alpha1.EtcdSnapshotScheduledLabel: "true"},
			Annotations: map[string]string{etcdv1alpha1.EtcdSnapshotPruneAnnotation: "true"},
			Finalizers:  []string{etcdv1alpha1.EtcdSnapshotFinalizer},
		},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: "east",
			Member:  "east-0",
			Destination: etcdv1alpha1.EtcdSnapshotDestination{
				S3: &etcdv1alpha1.EtcdS3Snapshot{
					Bucket:            "backups",
					Key:               "etcd/east-0.db",
					CredentialsSecret: corev1.LocalObjectReference{Name: "s3-creds"},
				},
			},
		},
	}
	if err := c.Create(ctx, snapshot); err != nil {
		t.Fatalf("creating an EtcdSnapshot: %v", err)
	}
	key := client.ObjectKeyFromObject(snapshot)
	stored := &etcdv1alpha1.EtcdSnapshot{}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading the EtcdSnapshot back: %v", err)
	}
	if stored.Labels[etcdv1alpha1.EtcdSnapshotScheduledLabel] != "true" ||
		stored.Annotations[etcdv1alpha1.EtcdSnapshotPruneAnnotation] != "true" ||
		!slices.Contains(stored.Finalizers, etcdv1alpha1.EtcdSnapshotFinalizer) {
		t.Errorf("the label, the annotation and the finalizer should survive as written, got %v, %v and %v",
			stored.Labels, stored.Annotations, stored.Finalizers)
	}
	generation := stored.Generation

	// A write of a status through the main resource is dropped.
	changed := stored.DeepCopy()
	changed.Status.Phase = etcdv1alpha1.EtcdSnapshotPhaseRunning
	if err := c.Update(ctx, changed); err != nil {
		t.Fatalf("updating the EtcdSnapshot: %v", err)
	}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading the EtcdSnapshot back: %v", err)
	}
	if stored.Status.Phase != "" {
		t.Errorf("a status written through the main resource should be dropped, got %q", stored.Status.Phase)
	}

	// The API server keeps a timestamp to the second.
	started := metav1.NewTime(time.Now().Truncate(time.Second))
	completed := metav1.NewTime(started.Add(time.Minute))
	stored.Status = etcdv1alpha1.EtcdSnapshotStatus{
		Phase:       etcdv1alpha1.EtcdSnapshotPhaseSucceeded,
		JobName:     stored.Name,
		Location:    "s3://backups/etcd/east-0.db",
		SizeBytes:   1234567,
		Revision:    42,
		StartedAt:   &started,
		CompletedAt: &completed,
	}
	if err := c.Status().Update(ctx, stored); err != nil {
		t.Fatalf("setting the status: %v", err)
	}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading the EtcdSnapshot back: %v", err)
	}
	if stored.Generation != generation {
		t.Errorf("a status write should leave the generation at %d, got %d", generation, stored.Generation)
	}
	if stored.Status.Phase != etcdv1alpha1.EtcdSnapshotPhaseSucceeded ||
		stored.Status.JobName != snapshot.Name ||
		stored.Status.Location != "s3://backups/etcd/east-0.db" ||
		stored.Status.SizeBytes != 1234567 ||
		stored.Status.Revision != 42 ||
		stored.Status.StartedAt == nil || !stored.Status.StartedAt.Equal(&started) ||
		stored.Status.CompletedAt == nil || !stored.Status.CompletedAt.Equal(&completed) {
		t.Errorf("the status should survive as written, got %+v", stored.Status)
	}

	// A snapshot that waits says what it waits for.
	stored.Status = etcdv1alpha1.EtcdSnapshotStatus{
		Phase:   etcdv1alpha1.EtcdSnapshotPhasePending,
		Reason:  etcdv1alpha1.ReasonSnapshotMemberNotReady,
		Message: "member east-0 is not Ready",
	}
	if err := c.Status().Update(ctx, stored); err != nil {
		t.Fatalf("setting the status of a waiting snapshot: %v", err)
	}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading the EtcdSnapshot back: %v", err)
	}
	if stored.Status.Reason != etcdv1alpha1.ReasonSnapshotMemberNotReady || stored.Status.Message != "member east-0 is not Ready" {
		t.Errorf("reason and message should survive as written, got %q and %q", stored.Status.Reason, stored.Status.Message)
	}

	// The phase is an enum the API server enforces.
	stored.Status.Phase = "Sideways"
	if err := c.Status().Update(ctx, stored); !slices.Contains(invalidFields(t, err), "status.phase") {
		t.Errorf("an unknown phase should be refused, got %v", err)
	}
}

func TestEtcdSnapshotCRDShape(t *testing.T) {
	crd := servedCRD(t, "etcdsnapshots.etcd.crochee.io")

	if crd.Spec.Scope != apiextensionsv1.NamespaceScoped {
		t.Errorf("EtcdSnapshot must be namespaced, got scope %q", crd.Spec.Scope)
	}
	if crd.Spec.Names.Kind != "EtcdSnapshot" || crd.Spec.Names.ListKind != "EtcdSnapshotList" || crd.Spec.Names.Plural != "etcdsnapshots" {
		t.Errorf("names of the CRD: %+v", crd.Spec.Names)
	}
	if len(crd.Spec.Versions) != 1 {
		t.Fatalf("expected the single version v1alpha1, got %d versions", len(crd.Spec.Versions))
	}
	version := crd.Spec.Versions[0]
	if version.Name != "v1alpha1" || !version.Served || !version.Storage || version.Deprecated {
		t.Errorf("v1alpha1 must be served and stored and not deprecated, got %+v", version)
	}
	if version.Subresources == nil || version.Subresources.Status == nil {
		t.Error("EtcdSnapshot must enable the status subresource")
	}
	// spec.cluster is selectable: the operator and kubectl list the snapshots
	// of one EtcdCluster by it, straight to the API server as from the cache.
	wantFields := []apiextensionsv1.SelectableField{{JSONPath: ".spec.cluster"}}
	if diff := cmp.Diff(wantFields, version.SelectableFields); diff != "" {
		t.Errorf("selectable fields of the EtcdSnapshot CRD, diff (-want +got):\n%s", diff)
	}
	wantColumns := []apiextensionsv1.CustomResourceColumnDefinition{
		{Name: "Cluster", Type: "string", JSONPath: ".spec.cluster"},
		{Name: "Member", Type: "string", JSONPath: ".spec.member"},
		{Name: "Phase", Type: "string", JSONPath: ".status.phase"},
		{Name: "Size", Type: "integer", JSONPath: ".status.sizeBytes"},
		{Name: "Age", Type: "date", JSONPath: ".metadata.creationTimestamp"},
	}
	if diff := cmp.Diff(wantColumns, version.AdditionalPrinterColumns); diff != "" {
		t.Errorf("columns of `kubectl get etcdsnapshots`, diff (-want +got):\n%s", diff)
	}
	// A structural schema prunes what it does not know instead of keeping it.
	raw, err := json.Marshal(version.Schema)
	if err != nil {
		t.Fatalf("encoding the schema: %v", err)
	}
	if strings.Contains(string(raw), "preserve-unknown-fields") {
		t.Error("the schema must not preserve unknown fields")
	}
}

// The snapshots of one EtcdCluster are listed by its name alone, the way the
// operator lists them: the API server answers fieldSelector=spec.cluster on
// the EtcdSnapshots of the namespace, so `kubectl get etcdsnapshots
// --field-selector spec.cluster=<name>` works too.
func TestEtcdSnapshotsAreListedByTheirClusterField(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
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

	var list etcdv1alpha1.EtcdSnapshotList
	err := c.List(ctx, &list, client.InNamespace(namespace), client.MatchingFields{"spec.cluster": "east"})
	if err != nil {
		t.Fatalf("listing the EtcdSnapshots of east by spec.cluster: %v", err)
	}
	if diff := cmp.Diff([]string{"a-east", "b-east"}, snapshotNames(list.Items)); diff != "" {
		t.Errorf("only the EtcdSnapshots of east should be listed, diff (-want +got):\n%s", diff)
	}
}

// `kubectl get etcdsnapshots` shows what a snapshot is of, where it stands
// and how large it is.
func TestEtcdSnapshotColumnsAsKubectlPrintsThem(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	snapshot := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: "east",
			Member:  "east-0",
			Destination: etcdv1alpha1.EtcdSnapshotDestination{
				S3: &etcdv1alpha1.EtcdS3Snapshot{
					Bucket:            "backups",
					Key:               "etcd/east-0.db",
					CredentialsSecret: corev1.LocalObjectReference{Name: "s3-creds"},
				},
			},
		},
	}
	if err := c.Create(ctx, snapshot); err != nil {
		t.Fatalf("creating an EtcdSnapshot: %v", err)
	}
	snapshot.Status.Phase = etcdv1alpha1.EtcdSnapshotPhaseSucceeded
	snapshot.Status.SizeBytes = 1234567
	if err := c.Status().Update(ctx, snapshot); err != nil {
		t.Fatalf("setting the status: %v", err)
	}

	columns := columnsOf(t, namespace, "etcdsnapshots", snapshot.Name)
	if len(columns) != 5 {
		t.Fatalf("the table should hold Cluster, Member, Phase, Size and Age after the name, got %v", columns)
	}
	if diff := cmp.Diff([]any{"east", "east-0", "Succeeded", int64(1234567)}, columns[:4]); diff != "" {
		t.Errorf("the row of the EtcdSnapshot, diff (-want +got):\n%s", diff)
	}
}

// A snapshot goes to exactly one place: an EtcdSnapshot that names both
// destinations, or neither, is refused.
func TestEtcdSnapshotDestinationIsExactlyOne(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	for _, tc := range []struct{ name, spec, field string }{
		{"no destination", `{"cluster": "east", "member": "east-0"}`, "spec.destination"},
		{"an empty destination", `{"cluster": "east", "member": "east-0", "destination": {}}`, "spec.destination"},
		{"both destinations", `{"cluster": "east", "member": "east-0", "destination": {"s3": {"bucket": "backups", "key": "etcd/east-0.db", "credentialsSecret": {"name": "s3-creds"}}, "pvc": {"size": "1Gi"}}}`, "spec.destination"},
		{"a claim of no size", `{"cluster": "east", "member": "east-0", "destination": {"pvc": {}}}`, "spec.destination.pvc.size"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := c.Create(context.Background(), newUnstructured(t, "EtcdSnapshot", namespace, objectName(t), tc.spec))
			if !slices.Contains(invalidFields(t, err), tc.field) {
				t.Errorf("the API server should blame %q for spec %s, got %v", tc.field, tc.spec, err)
			}
		})
	}
}

// What a snapshot is taken from, and where it goes, cannot change once the
// EtcdSnapshot exists: a snapshot is one object at one place. Everything else
// is free to change.
func TestEtcdSnapshotKeepsItsClusterMemberAndDestination(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	from := etcdSnapshotS3Spec("east", "east-0", "backups", "etcd/east-0.db")
	for _, tc := range []struct{ name, from, to, field string }{
		{"another cluster", from, etcdSnapshotS3Spec("west", "east-0", "backups", "etcd/east-0.db"), "spec.cluster"},
		{"another member", from, etcdSnapshotS3Spec("east", "east-1", "backups", "etcd/east-0.db"), "spec.member"},
		{"another bucket", from, etcdSnapshotS3Spec("east", "east-0", "other", "etcd/east-0.db"), "spec.destination"},
		{"another key", from, etcdSnapshotS3Spec("east", "east-0", "backups", "etcd/east-1.db"), "spec.destination"},
		{"s3 to pvc", from, etcdSnapshotPVCSpec, "spec.destination"},
		{"pvc to s3", etcdSnapshotPVCSpec, from, "spec.destination"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := newUnstructured(t, "EtcdSnapshot", namespace, objectName(t), tc.from)
			if err := c.Create(ctx, snapshot); err != nil {
				t.Fatalf("creating an EtcdSnapshot with spec %s: %v", tc.from, err)
			}
			stored := unstructuredOf("EtcdSnapshot", namespace, snapshot.GetName())
			if err := c.Get(ctx, client.ObjectKeyFromObject(snapshot), stored); err != nil {
				t.Fatalf("reading the EtcdSnapshot back: %v", err)
			}
			stored.Object["spec"] = newUnstructured(t, "EtcdSnapshot", namespace, snapshot.GetName(), tc.to).Object["spec"]
			err := c.Update(ctx, stored)
			if !slices.Contains(invalidFields(t, err), tc.field) {
				t.Errorf("changing to %s should be refused blaming %q, got %v", tc.to, tc.field, err)
			}
		})
	}

	// A label on a snapshot whose spec is untouched is accepted.
	snapshot := newUnstructured(t, "EtcdSnapshot", namespace, objectName(t)+"-label", from)
	if err := c.Create(ctx, snapshot); err != nil {
		t.Fatalf("creating an EtcdSnapshot with spec %s: %v", from, err)
	}
	stored := unstructuredOf("EtcdSnapshot", namespace, snapshot.GetName())
	if err := c.Get(ctx, client.ObjectKeyFromObject(snapshot), stored); err != nil {
		t.Fatalf("reading the EtcdSnapshot back: %v", err)
	}
	stored.SetLabels(map[string]string{etcdv1alpha1.EtcdSnapshotScheduledLabel: "true"})
	if err := c.Update(ctx, stored); err != nil {
		t.Errorf("labelling an EtcdSnapshot should be accepted, got %v", err)
	}
}
