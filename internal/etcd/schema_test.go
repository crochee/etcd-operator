package etcd

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The tests in this file pin the API contract of the EtcdCluster and EtcdMember
// CRDs as the API server enforces it: defaults, validation, immutability, the
// status subresource and what kubectl prints.

const etcdClusterSpec = `{"version": "3.7.0", "storage": {"size": "1Gi"}}`

func TestEtcdClusterCRDShape(t *testing.T) {
	crd := servedCRD(t, "etcdclusters.etcd.crochee.io")

	if crd.Spec.Scope != apiextensionsv1.NamespaceScoped {
		t.Errorf("EtcdCluster must be namespaced, got scope %q", crd.Spec.Scope)
	}
	if crd.Spec.Names.Kind != "EtcdCluster" || crd.Spec.Names.ListKind != "EtcdClusterList" || crd.Spec.Names.Plural != "etcdclusters" {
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
		t.Error("EtcdCluster must enable the status subresource")
	}
	wantColumns := []apiextensionsv1.CustomResourceColumnDefinition{
		{Name: "Ready", Type: "string", JSONPath: `.status.conditions[?(@.type=="Ready")].status`},
		{Name: "Phase", Type: "string", JSONPath: ".status.phase"},
		{Name: "Version", Type: "string", JSONPath: ".status.version"},
		{Name: "Endpoint", Type: "string", JSONPath: ".status.endpoint"},
		{Name: "Admin Secret", Type: "string", JSONPath: ".status.adminSecret"},
		{Name: "Age", Type: "date", JSONPath: ".metadata.creationTimestamp"},
	}
	if diff := cmp.Diff(wantColumns, version.AdditionalPrinterColumns); diff != "" {
		t.Errorf("columns of `kubectl get etcdclusters`, diff (-want +got):\n%s", diff)
	}
	// A structural schema prunes what it does not know instead of keeping it.
	raw, err := json.Marshal(version.Schema)
	if err != nil {
		t.Fatalf("encoding the schema: %v", err)
	}
	if strings.Contains(string(raw), "preserve-unknown-fields") {
		t.Error("the schema must not preserve unknown fields")
	}
	// The odd-number rule judges a spec that leaves replicas out too, since
	// the API server checks the default against it before storing.
	if !strings.Contains(string(raw), "self.replicas % 2 == 1") {
		t.Error("replicas must be checked to be odd")
	}
}

func TestEtcdMemberCRDShape(t *testing.T) {
	crd := servedCRD(t, "etcdmembers.etcd.crochee.io")

	if crd.Spec.Scope != apiextensionsv1.NamespaceScoped {
		t.Errorf("EtcdMember must be namespaced, got scope %q", crd.Spec.Scope)
	}
	if crd.Spec.Names.Kind != "EtcdMember" || crd.Spec.Names.ListKind != "EtcdMemberList" || crd.Spec.Names.Plural != "etcdmembers" {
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
		t.Error("EtcdMember must enable the status subresource")
	}
	wantColumns := []apiextensionsv1.CustomResourceColumnDefinition{
		{Name: "Cluster", Type: "string", JSONPath: ".spec.cluster"},
		{Name: "Phase", Type: "string", JSONPath: ".status.phase"},
		{Name: "State", Type: "string", JSONPath: ".status.state"},
		{Name: "Ready", Type: "string", JSONPath: ".status.ready"},
		{Name: "Leader", Type: "string", JSONPath: ".status.leader"},
		{Name: "Member ID", Type: "string", JSONPath: ".status.memberID"},
		{Name: "Age", Type: "date", JSONPath: ".metadata.creationTimestamp"},
	}
	if diff := cmp.Diff(wantColumns, version.AdditionalPrinterColumns); diff != "" {
		t.Errorf("columns of `kubectl get etcdmembers`, diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]string{"cluster"}, version.Schema.OpenAPIV3Schema.Properties["spec"].Required); diff != "" {
		t.Errorf("spec.cluster must be required, diff (-want +got):\n%s", diff)
	}
}

// The EtcdCluster of config/samples is one the CRD accepts, with every
// default applied.
func TestTheEtcdClusterSampleIsAccepted(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	data, err := os.ReadFile(filepath.Join("..", "..", "config", "samples", "etcd.crochee.io_v1alpha1_etcdcluster.yaml"))
	if err != nil {
		t.Fatalf("reading the sample: %v", err)
	}
	var sample etcdv1alpha1.EtcdCluster
	if err := yaml.UnmarshalStrict(data, &sample); err != nil {
		t.Fatalf("parsing the sample: %v", err)
	}
	if sample.Namespace == "" || sample.Name == "" {
		t.Fatalf("the sample should name its namespace and itself:\n%s", data)
	}
	sample.Namespace = namespace
	if err := c.Create(ctx, &sample); err != nil {
		t.Fatalf("creating the sample EtcdCluster: %v", err)
	}
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(&sample), stored); err != nil {
		t.Fatalf("reading the sample EtcdCluster back: %v", err)
	}
	want := sample.Spec
	want.Replicas = 3
	if diff := cmp.Diff(want, stored.Spec); diff != "" {
		t.Errorf("the sample as stored should be what it declares with its defaults, diff (-want +stored):\n%s", diff)
	}
}

func TestEtcdClusterRejectsInvalidSpec(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	for _, tc := range []struct{ name, spec, field string }{
		{"no version", `{"storage": {"size": "1Gi"}}`, "spec.version"},
		{"a version with a v", `{"version": "v3.7.0", "storage": {"size": "1Gi"}}`, "spec.version"},
		{"two version numbers", `{"version": "3.7", "storage": {"size": "1Gi"}}`, "spec.version"},
		{"a floating tag", `{"version": "latest", "storage": {"size": "1Gi"}}`, "spec.version"},
		{"four version numbers", `{"version": "3.7.0.1", "storage": {"size": "1Gi"}}`, "spec.version"},
		{"even replicas", `{"version": "3.7.0", "replicas": 2, "storage": {"size": "1Gi"}}`, "spec.replicas"},
		{"four replicas", `{"version": "3.7.0", "replicas": 4, "storage": {"size": "1Gi"}}`, "spec.replicas"},
		{"zero replicas", `{"version": "3.7.0", "replicas": 0, "storage": {"size": "1Gi"}}`, "spec.replicas"},
		{"nine replicas", `{"version": "3.7.0", "replicas": 9, "storage": {"size": "1Gi"}}`, "spec.replicas"},
		{"a fraction of a member", `{"version": "3.7.0", "replicas": 1.5, "storage": {"size": "1Gi"}}`, "spec.replicas"},
		{"no storage", `{"version": "3.7.0"}`, "spec.storage"},
		{"storage without a size", `{"version": "3.7.0", "storage": {"storageClassName": "fast"}}`, "spec.storage.size"},
		{"a size that is no quantity", `{"version": "3.7.0", "storage": {"size": "a lot"}}`, "spec.storage.size"},
		{"an Issuer name with a capital", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": "Cluster-CA"}}}`, "spec.ca.issuerRef.name"},
		{"an Issuer name that is empty", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": ""}}}`, "spec.ca.issuerRef.name"},
		{"a CA rotation that is not a duration", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"rotateBefore": "soon"}}`, "spec.ca.rotateBefore"},
		{"a CA rotation that is not positive", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"rotateBefore": "0s"}}`, "spec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := c.Create(context.Background(), newUnstructured(t, "EtcdCluster", namespace, objectName(t), tc.spec))
			if !slices.Contains(invalidFields(t, err), tc.field) {
				t.Errorf("the API server should blame %q for spec %s", tc.field, tc.spec)
			}
		})
	}
}

// An EtcdCluster's name is at most 53 characters: its members are named
// <etcdcluster>-<5>, and that is a Pod hostname, at most 63 characters.
func TestEtcdClusterRejectsNamesTooLongForItsMembers(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	for _, tc := range []struct {
		length   int
		accepted bool
	}{{53, true}, {54, false}} {
		cluster := newUnstructured(t, "EtcdCluster", namespace, strings.Repeat("e", tc.length), etcdClusterSpec)
		err := c.Create(context.Background(), cluster)
		if tc.accepted && err != nil {
			t.Fatalf("a name of %d characters should be accepted, got %v", tc.length, err)
		}
		if !tc.accepted && (err == nil || !strings.Contains(err.Error(), "at most 53 characters")) {
			t.Errorf("a name of %d characters should be refused with the reason, got %v", tc.length, err)
		}
	}
}

func TestEtcdClusterKeepsExplicitValues(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	for _, tc := range []struct{ name, spec string }{
		{"one member", `{"version": "3.7.0", "replicas": 1, "storage": {"size": "1Gi"}}`},
		{"five members", `{"version": "3.7.0", "replicas": 5, "storage": {"size": "1Gi"}}`},
		{"seven members", `{"version": "3.7.0", "replicas": 7, "storage": {"size": "1Gi"}}`},
		{"a tag the way kubeadm pulls it", `{"version": "3.7.0-0", "storage": {"size": "1Gi"}}`},
		{"a storage class", `{"version": "3.7.0", "storage": {"size": "10Gi", "storageClassName": "fast"}}`},
		{"a size in bytes", `{"version": "3.7.0", "storage": {"size": 1073741824}}`},
		{"an Issuer of its own", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": "cluster-ca"}}}`},
		{"resources", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "resources": {"requests": {"cpu": "200m", "memory": "512Mi"}, "limits": {"cpu": "1", "memory": "2Gi"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newUnstructured(t, "EtcdCluster", namespace, objectName(t), tc.spec)
			if err := c.Create(context.Background(), cluster); err != nil {
				t.Fatalf("creating an EtcdCluster with spec %s: %v", tc.spec, err)
			}
			stored := unstructuredOf("EtcdCluster", namespace, cluster.GetName())
			if err := c.Get(context.Background(), client.ObjectKeyFromObject(cluster), stored); err != nil {
				t.Fatalf("reading the EtcdCluster back: %v", err)
			}
			got := stored.Object["spec"].(map[string]any)
			for field, value := range cluster.Object["spec"].(map[string]any) {
				if diff := cmp.Diff(value, got[field]); diff != "" {
					t.Errorf("%s should survive as written, diff (-want +got):\n%s", field, diff)
				}
			}
		})
	}
}

// The CA and the storage of an EtcdCluster are what its members were started
// with: neither can change once the EtcdCluster exists. Everything else is
// free to change.
func TestEtcdClusterKeepsItsCAAndStorage(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	for _, tc := range []struct {
		name, from, to, field string
		refused               bool
	}{
		{"a smaller size", etcdClusterSpec, `{"version": "3.7.0", "storage": {"size": "2Gi"}}`, "spec.storage", true},
		{"a storage class", etcdClusterSpec, `{"version": "3.7.0", "storage": {"size": "1Gi", "storageClassName": "fast"}}`, "spec.storage", true},
		{"another Issuer", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": "a"}}}`,
			`{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": "b"}}}`, "spec.ca", true},
		{"no Issuer after one", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": "a"}}}`, etcdClusterSpec, "spec.ca", true},
		{"an Issuer after none", etcdClusterSpec, `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": "a"}}}`, "spec.ca", true},
		{"a rotation policy after none", etcdClusterSpec, `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"rotateBefore": "720h"}}`, "", false},
		{"a rotation policy after one", `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": "a"}}}`, `{"version": "3.7.0", "storage": {"size": "1Gi"}, "ca": {"issuerRef": {"name": "a"}, "rotateBefore": "720h"}}`, "", false},
		{"another version", etcdClusterSpec, `{"version": "3.7.1", "storage": {"size": "1Gi"}}`, "", false},
		{"more replicas", etcdClusterSpec, `{"version": "3.7.0", "replicas": 5, "storage": {"size": "1Gi"}}`, "", false},
		{"resources", etcdClusterSpec, `{"version": "3.7.0", "storage": {"size": "1Gi"}, "resources": {"requests": {"cpu": "200m"}}}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newUnstructured(t, "EtcdCluster", namespace, objectName(t), tc.from)
			if err := c.Create(ctx, cluster); err != nil {
				t.Fatalf("creating an EtcdCluster with spec %s: %v", tc.from, err)
			}
			key := client.ObjectKeyFromObject(cluster)
			stored := unstructuredOf("EtcdCluster", namespace, cluster.GetName())
			if err := c.Get(ctx, key, stored); err != nil {
				t.Fatalf("reading the EtcdCluster back: %v", err)
			}
			stored.Object["spec"] = newUnstructured(t, "EtcdCluster", namespace, cluster.GetName(), tc.to).Object["spec"]
			err := c.Update(ctx, stored)
			switch {
			case tc.refused && !slices.Contains(invalidFields(t, err), tc.field):
				t.Errorf("changing to %s should be refused blaming %q, got %v", tc.to, tc.field, err)
			case !tc.refused && err != nil:
				t.Errorf("changing to %s should be accepted, got %v", tc.to, err)
			}
		})
	}
}

// The spec is the user's and the status is the operator's: a write to the
// main resource leaves the status alone, a write through the status
// subresource leaves the spec alone and does not count as a change of spec.
func TestEtcdClusterStatusIsASubresource(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	cluster := newUnstructured(t, "EtcdCluster", namespace, objectName(t), etcdClusterSpec)
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating an EtcdCluster: %v", err)
	}
	key := client.ObjectKeyFromObject(cluster)
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	generation := stored.Generation
	// A write of a status through the main resource is dropped.
	changed := stored.DeepCopy()
	changed.Status.Endpoint = "https://elsewhere:2379"
	if err := c.Update(ctx, changed); err != nil {
		t.Fatalf("updating the EtcdCluster: %v", err)
	}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	if stored.Status.Endpoint != "" {
		t.Errorf("a status written through the main resource should be dropped, got %q", stored.Status.Endpoint)
	}
	stored.Status.Endpoint = "https://etcd-client.default.svc:2379"
	stored.Status.Endpoints = []string{"https://etcd-abcde.etcd-peers.default.svc:2379"}
	stored.Status.Members = []etcdv1alpha1.EtcdClusterMember{{Name: "etcd-abcde", MemberID: "18281111111111111111", State: etcdv1alpha1.EtcdMemberVoter}}
	if err := c.Status().Update(ctx, stored); err != nil {
		t.Fatalf("setting the status: %v", err)
	}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	if stored.Generation != generation || len(stored.Status.Members) != 1 {
		t.Errorf("a status write should leave the generation at %d and keep the members, got generation %d and %+v",
			generation, stored.Generation, stored.Status.Members)
	}
}

func TestEtcdClusterColumnsAsKubectlPrintsThem(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
		Spec:       etcdv1alpha1.EtcdClusterSpec{Version: "3.7.0", Storage: etcdv1alpha1.EtcdClusterStorage{Size: resource.MustParse("1Gi")}},
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating an EtcdCluster: %v", err)
	}
	cluster.Status.Phase = etcdv1alpha1.EtcdClusterPhaseReady
	cluster.Status.Version = "3.7.0"
	cluster.Status.Endpoint = "https://" + cluster.Name + "-client." + namespace + ".svc:2379"
	cluster.Status.Endpoints = []string{"https://" + cluster.Name + "-0." + cluster.Name + "-peers." + namespace + ".svc:2379"}
	cluster.Status.AdminSecret = cluster.Name + "-admin"
	cluster.Status.Conditions = []metav1.Condition{
		{Type: "Ready", Status: metav1.ConditionTrue, Reason: "MembersReady", Message: "1 of 2", LastTransitionTime: metav1.Now()},
	}
	if err := c.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("setting the status: %v", err)
	}

	// kubectl get etcdclusters asks the API server for a Table of the list.
	clientset, err := kubernetes.NewForConfig(testCfg)
	if err != nil {
		t.Fatalf("creating a clientset: %v", err)
	}
	table := &metav1.Table{}
	err = clientset.RESTClient().Get().AbsPath("/apis/etcd.crochee.io/v1alpha1/namespaces/"+namespace+"/etcdclusters").
		SetHeader("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io").Do(ctx).Into(table)
	if err != nil {
		t.Fatalf("requesting the table of EtcdClusters: %v", err)
	}
	var columns []string
	for _, column := range table.ColumnDefinitions {
		columns = append(columns, column.Name)
	}
	if diff := cmp.Diff([]string{"Name", "Ready", "Phase", "Version", "Endpoint", "Admin Secret", "Age"}, columns); diff != "" {
		t.Errorf("columns of `kubectl get etcdclusters`, diff (-want +got):\n%s", diff)
	}
	for _, row := range table.Rows {
		if row.Cells[0] == cluster.Name {
			if diff := cmp.Diff([]any{"True", "Ready", "3.7.0", cluster.Status.Endpoint, cluster.Status.AdminSecret}, row.Cells[1:6]); diff != "" {
				t.Errorf("the row of the EtcdCluster, diff (-want +got):\n%s", diff)
			}
			return
		}
	}
	t.Errorf("the table has no row for %s", cluster.Name)
}

func TestEtcdMemberRejectsInvalidSpec(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	for _, tc := range []struct{ name, spec, field string }{
		{"no cluster", `{}`, "spec.cluster"},
		{"a cluster name with a capital", `{"cluster": "East"}`, "spec.cluster"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := c.Create(context.Background(), newUnstructured(t, "EtcdMember", namespace, objectName(t), tc.spec))
			if !slices.Contains(invalidFields(t, err), tc.field) {
				t.Errorf("the API server should blame %q for spec %s", tc.field, tc.spec)
			}
		})
	}
	// The ID of a member is a 64-bit number: it is written as its decimal
	// string, which the schema checks.
	member := newUnstructured(t, "EtcdMember", namespace, objectName(t), `{"cluster": "east"}`)
	if err := c.Create(context.Background(), member); err != nil {
		t.Fatalf("creating an EtcdMember: %v", err)
	}
	member.Object["status"] = map[string]any{"memberID": "zero"}
	if err := c.Status().Update(context.Background(), member); !slices.Contains(invalidFields(t, err), "status.memberID") {
		t.Errorf("the API server should blame \"status.memberID\", got %v", err)
	}
}

// An EtcdMember belongs to one EtcdCluster for good: spec.cluster cannot change.
func TestEtcdMemberKeepsItsCluster(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
		Spec:       etcdv1alpha1.EtcdMemberSpec{Cluster: "east"},
	}
	if err := c.Create(ctx, member); err != nil {
		t.Fatalf("creating an EtcdMember: %v", err)
	}
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: member.Name}, stored); err != nil {
		t.Fatalf("reading the EtcdMember back: %v", err)
	}
	stored.Spec.Cluster = "west"
	if err := c.Update(ctx, stored); !slices.Contains(invalidFields(t, err), "spec.cluster") {
		t.Errorf("changing the EtcdCluster of an EtcdMember should be refused blaming \"spec.cluster\", got %v", err)
	}
	stored.Spec.Cluster = "east"
	stored.Status = etcdv1alpha1.EtcdMemberStatus{Phase: etcdv1alpha1.EtcdMemberPhaseProvisioning, MemberID: "18281111111111111111", State: etcdv1alpha1.EtcdMemberLearner,
		Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, Reason: "MemberNotReady", LastTransitionTime: metav1.Now()}}}
	if err := c.Status().Update(ctx, stored); err != nil {
		t.Fatalf("setting the status of the EtcdMember: %v", err)
	}
	columns := columnsOf(t, namespace, "etcdmembers", member.Name)
	if diff := cmp.Diff([]any{"east", "Provisioning", "Learner", "false", "false", "18281111111111111111"}, columns[:6]); diff != "" {
		t.Errorf("the row of the EtcdMember, diff (-want +got):\n%s", diff)
	}
}

// columnsOf returns the cells of the row of the object in the table kubectl
// prints for the namespaced list of the kind, Name left out.
func columnsOf(t *testing.T, namespace, resource, name string) []any {
	t.Helper()
	clientset, err := kubernetes.NewForConfig(testCfg)
	if err != nil {
		t.Fatalf("creating a clientset: %v", err)
	}
	table := &metav1.Table{}
	err = clientset.RESTClient().Get().AbsPath("/apis/etcd.crochee.io/v1alpha1/namespaces/"+namespace+"/"+resource).
		SetHeader("Accept", "application/json;as=Table;v=v1;g=meta.k8s.io").Do(context.Background()).Into(table)
	if err != nil {
		t.Fatalf("requesting the table: %v", err)
	}
	for _, row := range table.Rows {
		if row.Cells[0] == name {
			return row.Cells[1:]
		}
	}
	t.Fatalf("the table has no row for %s", name)
	return nil
}
