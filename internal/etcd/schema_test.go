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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The tests in this file pin the API contract of the EtcdCluster and EtcdMember
// CRDs as the API server enforces it: defaults, validation, immutability, the
// status subresource and what kubectl prints.

const etcdClusterSpec = `{"version": "3.7.0"}`

func TestEtcdClusterCRDShape(t *testing.T) {
	crd := servedCRD(t, "etcdclusters.etcd.crochee.io")

	if crd.Spec.Scope != apiextensionsv1.NamespaceScoped {
		t.Errorf("EtcdCluster must be namespaced, got scope %q", crd.Spec.Scope)
	}
	if crd.Spec.Names.Kind != "EtcdCluster" || crd.Spec.Names.ListKind != "EtcdClusterList" || crd.Spec.Names.Plural != "etcdclusters" {
		t.Errorf("names of the CRD: %+v", crd.Spec.Names)
	}
	if !slices.Contains(crd.Spec.Names.ShortNames, "ec") || !slices.Contains(crd.Spec.Names.ShortNames, "etcd") {
		t.Errorf("kubectl should reach the cluster by ec and etcd, got %v", crd.Spec.Names.ShortNames)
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
		{Name: "Endpoints", Type: "string", JSONPath: ".status.endpoints"},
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
	// The zero-or-odd rule judges a spec that leaves replicas out too, since
	// the API server checks the default against it before storing.
	if !strings.Contains(string(raw), "self.replicas == 0 || self.replicas % 2 == 1") {
		t.Error("replicas must be checked to be 0 or odd")
	}
	// Leadership is transient, a fact of the protocol, not a property of a
	// member: the members of the status never carry it.
	membersSchema := version.Schema.OpenAPIV3Schema.Properties["status"].Properties["members"]
	if membersSchema.Items == nil || membersSchema.Items.Schema == nil {
		t.Fatal("the status members of an EtcdCluster must be an array of member schemas")
	}
	if _, found := membersSchema.Items.Schema.Properties["leader"]; found {
		t.Error("the members of an EtcdCluster status must not carry a leader field")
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
		{Name: "Cluster", Type: "string", JSONPath: `.metadata.labels.etcd\.crochee\.io/cluster`},
		{Name: "Phase", Type: "string", JSONPath: ".status.phase"},
		{Name: "State", Type: "string", JSONPath: ".status.state"},
		{Name: "Ready", Type: "string", JSONPath: ".status.ready"},
		{Name: "Member ID", Type: "string", JSONPath: ".status.memberID"},
		{Name: "Age", Type: "date", JSONPath: ".metadata.creationTimestamp"},
	}
	if diff := cmp.Diff(wantColumns, version.AdditionalPrinterColumns); diff != "" {
		t.Errorf("columns of `kubectl get etcdmembers`, diff (-want +got):\n%s", diff)
	}
	// Leadership is transient, a fact of the protocol, not a property of a
	// member: the status of an EtcdMember never carries it.
	if _, found := version.Schema.OpenAPIV3Schema.Properties["status"].Properties["leader"]; found {
		t.Error("the status of an EtcdMember must not carry a leader field")
	}
}

// The EtcdCluster of config/samples is one the CRD accepts, with every
// default applied. It is created from its YAML rather than from the typed
// value, so the fields it leaves out, replicas among them, are the ones the
// API server fills in.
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
	object := &unstructured.Unstructured{Object: map[string]any{}}
	if err := yaml.Unmarshal(data, &object.Object); err != nil {
		t.Fatalf("parsing the sample as an unstructured object: %v", err)
	}
	object.SetNamespace(namespace)
	if err := c.Create(ctx, object); err != nil {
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
		{"no version", `{}`, "spec.version"},
		{"a version with a v", `{"version": "v3.7.0"}`, "spec.version"},
		{"two version numbers", `{"version": "3.7"}`, "spec.version"},
		{"a floating tag", `{"version": "latest"}`, "spec.version"},
		{"four version numbers", `{"version": "3.7.0.1"}`, "spec.version"},
		{"even replicas", `{"version": "3.7.0", "replicas": 2}`, "spec.replicas"},
		{"four replicas", `{"version": "3.7.0", "replicas": 4}`, "spec.replicas"},
		{"six replicas", `{"version": "3.7.0", "replicas": 6}`, "spec.replicas"},
		{"nine replicas", `{"version": "3.7.0", "replicas": 9}`, "spec.replicas"},
		{"a fraction of a member", `{"version": "3.7.0", "replicas": 1.5}`, "spec.replicas"},
		{"no claim template named data", `{"version": "3.7.0", "volumeClaimTemplates": [{"name": "fast", "spec": {}}]}`, "spec.volumeClaimTemplates"},
		{"a claim template with a capital", `{"version": "3.7.0", "volumeClaimTemplates": [{"name": "Data", "spec": {}}]}`, "spec.volumeClaimTemplates[0].name"},
		{"an Issuer name with a capital", `{"version": "3.7.0", "ca": {"issuerRef": {"name": "Cluster-CA"}}}`, "spec.ca.issuerRef.name"},
		{"an Issuer name that is empty", `{"version": "3.7.0", "ca": {"issuerRef": {"name": ""}}}`, "spec.ca.issuerRef.name"},
		{"a CA rotation that is not a duration", `{"version": "3.7.0", "ca": {"rotateBefore": "soon"}}`, "spec.ca.rotateBefore"},
		{"a CA rotation that is not positive", `{"version": "3.7.0", "ca": {"rotateBefore": "0s"}}`, "spec"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := c.Create(context.Background(), newClusterUnstructured(t, namespace, objectName(t), tc.spec))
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
		cluster := newClusterUnstructured(t, namespace, strings.Repeat("e", tc.length), etcdClusterSpec)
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
		{"zero members", `{"version": "3.7.0", "replicas": 0}`},
		{"one member", `{"version": "3.7.0", "replicas": 1}`},
		{"five members", `{"version": "3.7.0", "replicas": 5}`},
		{"seven members", `{"version": "3.7.0", "replicas": 7}`},
		{"a tag the way kubeadm pulls it", `{"version": "3.7.0-0"}`},
		{"a repository of its own", `{"version": "3.7.0", "repository": "example.com/etcd"}`},
		{"a claim template of a storage class", `{"version": "3.7.0", "volumeClaimTemplates": [{"name": "data", "spec": {"accessModes": ["ReadWriteOnce"], "storageClassName": "fast", "resources": {"requests": {"storage": "10Gi"}}}}]}`},
		{"an Issuer of its own", `{"version": "3.7.0", "ca": {"issuerRef": {"name": "cluster-ca"}}}`},
		{"a pod template of its own", `{"version": "3.7.0", "podTemplate": {"spec": {"containers": [{"name": "etcd", "resources": {"limits": {"cpu": "2"}}}]}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newClusterUnstructured(t, namespace, objectName(t), tc.spec)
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

// The CA and the claims of an EtcdCluster are what its members were started
// with: neither can change once the EtcdCluster exists. Everything else is
// free to change.
func TestEtcdClusterKeepsItsCAAndClaimTemplates(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	for _, tc := range []struct {
		name, from, to, field string
		refused               bool
	}{
		{"a bigger size", etcdClusterSpec, `{"version": "3.7.0", "volumeClaimTemplates": [{"name": "data", "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "2Gi"}}}}]}`, "spec.volumeClaimTemplates", true},
		{"a storage class", etcdClusterSpec, `{"version": "3.7.0", "volumeClaimTemplates": [{"name": "data", "spec": {"accessModes": ["ReadWriteOnce"], "storageClassName": "fast", "resources": {"requests": {"storage": "1Gi"}}}}]}`, "spec.volumeClaimTemplates", true},
		{"another Issuer", `{"version": "3.7.0", "ca": {"issuerRef": {"name": "a"}}}`,
			`{"version": "3.7.0", "ca": {"issuerRef": {"name": "b"}}}`, "spec.ca", true},
		{"no Issuer after one", `{"version": "3.7.0", "ca": {"issuerRef": {"name": "a"}}}`, etcdClusterSpec, "spec.ca", true},
		{"an Issuer after none", etcdClusterSpec, `{"version": "3.7.0", "ca": {"issuerRef": {"name": "a"}}}`, "spec.ca", true},
		{"a rotation policy after none", etcdClusterSpec, `{"version": "3.7.0", "ca": {"rotateBefore": "720h"}}`, "", false},
		{"a rotation policy after one", `{"version": "3.7.0", "ca": {"issuerRef": {"name": "a"}}}`, `{"version": "3.7.0", "ca": {"issuerRef": {"name": "a"}, "rotateBefore": "720h"}}`, "", false},
		{"another version", etcdClusterSpec, `{"version": "3.7.1"}`, "", false},
		{"more replicas", etcdClusterSpec, `{"version": "3.7.0", "replicas": 5}`, "", false},
		{"no members", etcdClusterSpec, `{"version": "3.7.0", "replicas": 0}`, "", false},
		{"an even number of members", etcdClusterSpec, `{"version": "3.7.0", "replicas": 2}`, "spec.replicas", true},
		{"a pod template", etcdClusterSpec, `{"version": "3.7.0", "podTemplate": {"spec": {"containers": [{"name": "etcd", "resources": {"limits": {"cpu": "2"}}}]}}}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newClusterUnstructured(t, namespace, objectName(t), tc.from)
			if err := c.Create(ctx, cluster); err != nil {
				t.Fatalf("creating an EtcdCluster with spec %s: %v", tc.from, err)
			}
			key := client.ObjectKeyFromObject(cluster)
			stored := unstructuredOf("EtcdCluster", namespace, cluster.GetName())
			if err := c.Get(ctx, key, stored); err != nil {
				t.Fatalf("reading the EtcdCluster back: %v", err)
			}
			stored.Object["spec"] = newClusterUnstructured(t, namespace, cluster.GetName(), tc.to).Object["spec"]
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
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace},
		Spec:       testClusterSpec(),
	}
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
	changed.Status.Endpoints = []string{"https://elsewhere:2379"}
	if err := c.Update(ctx, changed); err != nil {
		t.Fatalf("updating the EtcdCluster: %v", err)
	}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading the EtcdCluster back: %v", err)
	}
	if len(stored.Status.Endpoints) != 0 {
		t.Errorf("a status written through the main resource should be dropped, got %v", stored.Status.Endpoints)
	}
	stored.Status.Endpoints = []string{"https://etcd-abcde.etcd.default.svc:2379"}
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
		Spec:       testClusterSpec(),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating an EtcdCluster: %v", err)
	}
	cluster.Status.Phase = etcdv1alpha1.EtcdClusterPhaseReady
	cluster.Status.Version = "3.7.0"
	cluster.Status.Endpoints = []string{
		"https://" + cluster.Name + "-0." + cluster.Name + "." + namespace + ".svc:2379",
		"https://" + cluster.Name + "-1." + cluster.Name + "." + namespace + ".svc:2379",
	}
	cluster.Status.AdminSecret = cluster.Name + "-admin"
	cluster.Status.Conditions = []metav1.Condition{
		{Type: "Ready", Status: metav1.ConditionTrue, Reason: "MembersReady", Message: "1 of 2", LastTransitionTime: metav1.Now()},
	}
	if err := c.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("setting the status: %v", err)
	}

	// kubectl get etcdclusters asks the API server for a Table of the list.
	clientset, err := kubernetes.NewForConfig(controlPlane(t))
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
	if diff := cmp.Diff([]string{"Name", "Ready", "Phase", "Version", "Endpoints", "Admin Secret", "Age"}, columns); diff != "" {
		t.Errorf("columns of `kubectl get etcdclusters`, diff (-want +got):\n%s", diff)
	}
	endpoints, err := json.Marshal(cluster.Status.Endpoints)
	if err != nil {
		t.Fatalf("marshalling the endpoints: %v", err)
	}
	for _, row := range table.Rows {
		if row.Cells[0] == cluster.Name {
			if diff := cmp.Diff([]any{"True", "Ready", "3.7.0", string(endpoints), cluster.Status.AdminSecret}, row.Cells[1:6]); diff != "" {
				t.Errorf("the row of the EtcdCluster, diff (-want +got):\n%s", diff)
			}
			return
		}
	}
	t.Errorf("the table has no row for %s", cluster.Name)
}

// The ID of a member is a 64-bit number: it is written as its decimal
// string, which the schema checks.
func TestEtcdMemberRejectsAnInvalidMemberID(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	member := newUnstructured(t, "EtcdMember", namespace, objectName(t), `{}`)
	if err := c.Create(context.Background(), member); err != nil {
		t.Fatalf("creating an EtcdMember: %v", err)
	}
	member.Object["status"] = map[string]any{"memberID": "zero"}
	if err := c.Status().Update(context.Background(), member); !slices.Contains(invalidFields(t, err), "status.memberID") {
		t.Errorf("the API server should blame \"status.memberID\", got %v", err)
	}
}

// An EtcdMember names its EtcdCluster by its label, and the columns of
// `kubectl get etcdmembers` show it.
func TestEtcdMemberNamesItsClusterByItsLabel(t *testing.T) {
	c := newClient(t, nil)
	ctx := context.Background()
	namespace := newNamespace(t, c)
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(t), Namespace: namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "east"}},
	}
	if err := c.Create(ctx, member); err != nil {
		t.Fatalf("creating an EtcdMember: %v", err)
	}
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: member.Name}, stored); err != nil {
		t.Fatalf("reading the EtcdMember back: %v", err)
	}
	stored.Status = etcdv1alpha1.EtcdMemberStatus{Phase: etcdv1alpha1.EtcdMemberPhaseProvisioning, MemberID: "18281111111111111111", State: etcdv1alpha1.EtcdMemberLearner,
		Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionFalse, Reason: "MemberNotReady", LastTransitionTime: metav1.Now()}}}
	if err := c.Status().Update(ctx, stored); err != nil {
		t.Fatalf("setting the status of the EtcdMember: %v", err)
	}
	columns := columnsOf(t, namespace, "etcdmembers", member.Name)
	if diff := cmp.Diff([]any{"east", "Provisioning", "Learner", "false", "18281111111111111111"}, columns[:5]); diff != "" {
		t.Errorf("the row of the EtcdMember, diff (-want +got):\n%s", diff)
	}
}

// columnsOf returns the cells of the row of the object in the table kubectl
// prints for the namespaced list of the kind, Name left out.
func columnsOf(t *testing.T, namespace, resource, name string) []any {
	t.Helper()
	clientset, err := kubernetes.NewForConfig(controlPlane(t))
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
