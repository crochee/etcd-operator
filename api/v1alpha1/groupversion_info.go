// Package v1alpha1 defines the etcd.crochee.io/v1alpha1 API: EtcdCluster, an
// etcd cluster of its own, EtcdMember, one member of an EtcdCluster, and
// EtcdSnapshot, one snapshot of one member.
// +kubebuilder:object:generate=true
// +groupName=etcd.crochee.io
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GroupVersion is the group and version of the etcd.crochee.io API.
var GroupVersion = schema.GroupVersion{Group: "etcd.crochee.io", Version: "v1alpha1"}

// SchemeBuilder registers the etcd.crochee.io/v1alpha1 types in a runtime.Scheme.
var SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

// AddToScheme adds the etcd.crochee.io/v1alpha1 types to scheme.
var AddToScheme = SchemeBuilder.AddToScheme

func addKnownTypes(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &EtcdCluster{}, &EtcdClusterList{}, &EtcdMember{}, &EtcdMemberList{}, &EtcdSnapshot{}, &EtcdSnapshotList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
