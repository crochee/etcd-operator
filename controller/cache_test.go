package controller

import (
	"reflect"
	"strings"
	"testing"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CacheOptions scopes every kind the operator reads in a settled pass to the
// labels it puts on its own objects, and strips managed fields everywhere. The
// PKI kinds are scoped the same way: the Secrets cert-manager issues for the
// operator's Certificates carry the cluster label, and a Client CA Secret a
// consumer declared, or a Secret of any other owner, stays out of the cache.
func TestCacheOptionsScopesHighCardinalityKinds(t *testing.T) {
	opts, err := CacheOptions()
	if err != nil {
		t.Fatalf("CacheOptions: %v", err)
	}
	if opts.DefaultTransform == nil {
		t.Fatal("CacheOptions should strip managed fields from cached objects")
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "test"}}}}
	transformed, err := opts.DefaultTransform(pod)
	if err != nil {
		t.Fatalf("transforming an object: %v", err)
	}
	if len(transformed.(*corev1.Pod).ManagedFields) != 0 {
		t.Error("the default transform should strip managed fields")
	}

	for _, tc := range []struct {
		name   string
		object client.Object
		labels []map[string]string
		want   []bool
	}{{
		name:   "pods",
		object: &corev1.Pod{},
		labels: []map[string]string{
			{"etcd.crochee.io/member": "east-0", "etcd.crochee.io/cluster": "east"},
			{"etcd.crochee.io/member": "east-0", "etcd.crochee.io/snapshot": "snap"},
			{"app": "unrelated"},
		},
		want: []bool{true, true, false},
	}, {
		name:   "claims",
		object: &corev1.PersistentVolumeClaim{},
		labels: []map[string]string{
			{"etcd.crochee.io/cluster": "east", "etcd.crochee.io/member": "east-0"},
			{"app": "unrelated"},
		},
		want: []bool{true, false},
	}, {
		name:   "configmaps",
		object: &corev1.ConfigMap{},
		labels: []map[string]string{
			{"etcd.crochee.io/cluster": "east"},
			{"app": "unrelated"},
		},
		want: []bool{true, false},
	}, {
		name:   "jobs",
		object: &batchv1.Job{},
		labels: []map[string]string{
			{"etcd.crochee.io/snapshot": "snap", "etcd.crochee.io/member": "east-0"},
			{"app": "unrelated"},
		},
		want: []bool{true, false},
	}, {
		name:   "services",
		object: &corev1.Service{},
		labels: []map[string]string{
			{"etcd.crochee.io/cluster": "east"},
			{"app": "unrelated"},
		},
		want: []bool{true, false},
	}, {
		name:   "disruption budgets",
		object: &policyv1.PodDisruptionBudget{},
		labels: []map[string]string{
			{"etcd.crochee.io/cluster": "east"},
			{"app": "unrelated"},
		},
		want: []bool{true, false},
	}, {
		name:   "secrets",
		object: &corev1.Secret{},
		labels: []map[string]string{
			{"etcd.crochee.io/cluster": "east", "etcd.crochee.io/member": "east-0"},
			{"etcd.crochee.io/client-ca": "true"},
			{"app": "unrelated"},
		},
		want: []bool{true, false, false},
	}, {
		name:   "certificates",
		object: &certmanagerv1.Certificate{},
		labels: []map[string]string{
			{"etcd.crochee.io/cluster": "east", "etcd.crochee.io/member": "east-0"},
			{"app": "unrelated"},
		},
		want: []bool{true, false},
	}, {
		name:   "issuers",
		object: &certmanagerv1.Issuer{},
		labels: []map[string]string{
			{"etcd.crochee.io/cluster": "east"},
			{"app": "unrelated"},
		},
		want: []bool{true, false},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			var byObject cache.ByObject
			found := false
			for object, scope := range opts.ByObject {
				if reflect.TypeOf(object) == reflect.TypeOf(tc.object) {
					byObject, found = scope, true
					break
				}
			}
			if !found {
				t.Fatalf("CacheOptions has no scope for %T", tc.object)
			}
			if byObject.Label == nil {
				t.Fatalf("CacheOptions has no label selector for %T", tc.object)
			}
			for i, kv := range tc.labels {
				if got := byObject.Label.Matches(labels.Set(kv)); got != tc.want[i] {
					t.Errorf("selector %q matches %v = %v, want %v", byObject.Label, kv, got, tc.want[i])
				}
			}
		})
	}
}

func TestCacheOptionsRejectsNoSelector(t *testing.T) {
	opts, err := CacheOptions()
	if err != nil {
		t.Fatalf("CacheOptions: %v", err)
	}
	for object, byObject := range opts.ByObject {
		if byObject.Label == nil || strings.Contains(byObject.Label.String(), "*") {
			t.Errorf("%T should carry a concrete label selector", object)
		}
	}
}
