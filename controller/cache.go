package controller

import (
	"fmt"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// CacheOptions returns the manager cache settings the etcd operator needs:
// the high-cardinality kinds it reads through the manager cache (Pods,
// PersistentVolumeClaims, ConfigMaps, Services, PodDisruptionBudgets and
// Jobs) are scoped to the labels the operator puts on its own objects, and
// managed fields are stripped from every cached object. A host embedding the
// operator (see SetupWithManager) should merge these settings into its own
// cache.Options; reads that bypass the cache use the manager's API reader, so
// an object of another owner that shares a name is still seen and reported as
// a conflict.
func CacheOptions() (cache.Options, error) {
	clusterLabel, err := labelExists(etcdv1alpha1.EtcdClusterLabel)
	if err != nil {
		return cache.Options{}, err
	}
	memberLabel, err := labelExists(etcdv1alpha1.EtcdMemberLabel)
	if err != nil {
		return cache.Options{}, err
	}
	snapshotLabel, err := labelExists(etcdv1alpha1.EtcdSnapshotLabel)
	if err != nil {
		return cache.Options{}, err
	}
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}:                   {Label: memberLabel},
			&corev1.PersistentVolumeClaim{}: {Label: clusterLabel},
			&corev1.ConfigMap{}:             {Label: clusterLabel},
			&corev1.Service{}:               {Label: clusterLabel},
			&policyv1.PodDisruptionBudget{}: {Label: clusterLabel},
			&batchv1.Job{}:                  {Label: snapshotLabel},
		},
	}, nil
}

// labelExists returns a selector matching objects that carry key.
func labelExists(key string) (labels.Selector, error) {
	requirement, err := labels.NewRequirement(key, selection.Exists, nil)
	if err != nil {
		return nil, fmt.Errorf("the label selector for %s: %w", key, err)
	}
	return labels.NewSelector().Add(*requirement), nil
}
