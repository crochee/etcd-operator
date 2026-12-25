package etcd

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"sigs.k8s.io/yaml"
)

// TestClusterRoleGrantsWhatTheOperatorNeeds pins the generated ClusterRole to
// the verbs the reconciler issues: every rule is read from the manifest `make
// manifests` writes, and the verbs are checked against the protocol and PKI
// operations of a pass.
func TestClusterRoleGrantsWhatTheOperatorNeeds(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "cluster_role.yaml"))
	if err != nil {
		t.Fatalf("reading the ClusterRole: %v", err)
	}
	type rule struct {
		APIGroups []string `json:"apiGroups"`
		Resources []string `json:"resources"`
		Verbs     []string `json:"verbs"`
	}
	var role struct {
		Rules []rule `json:"rules"`
	}
	if err := yaml.Unmarshal(data, &role); err != nil {
		t.Fatalf("parsing the ClusterRole: %v", err)
	}
	grants := func(group, resource, verb string) bool {
		for _, r := range role.Rules {
			if !slices.Contains(r.APIGroups, group) || !slices.Contains(r.Resources, resource) {
				continue
			}
			if slices.Contains(r.Verbs, verb) || slices.Contains(r.Verbs, "*") {
				return true
			}
		}
		return false
	}
	for _, r := range role.Rules {
		if slices.Contains(r.Verbs, "*") {
			t.Errorf("the operator ClusterRole must not grant * verbs: %+v", r)
		}
	}
	want := []struct{ group, resource, verb string }{
		{"etcd.crochee.io", "etcdclusters", "get"},
		{"etcd.crochee.io", "etcdclusters", "patch"},
		{"etcd.crochee.io", "etcdclusters/status", "patch"},
		{"etcd.crochee.io", "etcdmembers", "create"},
		{"etcd.crochee.io", "etcdmembers", "delete"},
		{"etcd.crochee.io", "etcdmembers", "patch"},
		{"etcd.crochee.io", "etcdmembers/status", "patch"},
		{"etcd.crochee.io", "etcdsnapshots", "get"},
		{"etcd.crochee.io", "etcdsnapshots", "list"},
		{"etcd.crochee.io", "etcdsnapshots", "watch"},
		{"etcd.crochee.io", "etcdsnapshots", "create"},
		{"etcd.crochee.io", "etcdsnapshots", "patch"},
		{"etcd.crochee.io", "etcdsnapshots", "delete"},
		{"etcd.crochee.io", "etcdsnapshots/status", "patch"},
		{"batch", "jobs", "get"},
		{"batch", "jobs", "list"},
		{"batch", "jobs", "watch"},
		{"batch", "jobs", "create"},
		{"batch", "jobs", "patch"},
		{"batch", "jobs", "delete"},
		{"", "services", "patch"},
		{"", "services", "delete"},
		{"", "configmaps", "patch"},
		{"", "configmaps", "delete"},
		{"", "pods", "get"},
		{"", "pods", "delete"},
		{"", "pods", "patch"},
		{"", "persistentvolumeclaims", "get"},
		{"", "persistentvolumeclaims", "create"},
		{"", "persistentvolumeclaims", "patch"},
		{"", "persistentvolumeclaims", "delete"},
		{"", "secrets", "get"},
		{"", "secrets", "list"},
		{"", "secrets", "create"},
		{"", "secrets", "patch"},
		{"", "secrets", "delete"},
		// The cache of the manager lists and watches the PKI kinds the
		// operator's own objects are read from.
		{"", "secrets", "watch"},
		{"cert-manager.io", "issuers", "list"},
		{"cert-manager.io", "issuers", "watch"},
		{"cert-manager.io", "certificates", "list"},
		{"cert-manager.io", "certificates", "watch"},
		{"events.k8s.io", "events", "create"},
		{"coordination.k8s.io", "leases", "get"},
		{"coordination.k8s.io", "leases", "create"},
		{"coordination.k8s.io", "leases", "update"},
		// The sharding of the replicas: every replica applies the Lease it
		// heartbeats with, the informer of the ring lists and watches the
		// Leases, and a replica that stops deletes its own.
		{"coordination.k8s.io", "leases", "patch"},
		{"coordination.k8s.io", "leases", "list"},
		{"coordination.k8s.io", "leases", "watch"},
		{"coordination.k8s.io", "leases", "delete"},
		{"policy", "poddisruptionbudgets", "patch"},
		{"cert-manager.io", "issuers", "patch"},
		{"cert-manager.io", "certificates", "patch"},
		{"cert-manager.io", "certificates", "delete"},
		{"cert-manager.io", "certificates/status", "patch"},
	}
	for _, w := range want {
		if !grants(w.group, w.resource, w.verb) {
			t.Errorf("the ClusterRole should grant %q on %s/%s", w.verb, w.group, w.resource)
		}
	}
}
