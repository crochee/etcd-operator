package etcd

import (
	"fmt"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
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
// every kind a settled pass reads (Pods, PersistentVolumeClaims, ConfigMaps,
// Services, PodDisruptionBudgets and Jobs, and the PKI kinds Secrets,
// Certificates and Issuers) is scoped to the labels the operator puts on its
// own objects, and managed fields are stripped from every cached object.
//
// The PKI scope is what lets a settled pass ask the API server for nothing:
// the Issuers and Certificates the operator creates, and the Secrets
// cert-manager issues for them (their spec.secretTemplate carries the cluster
// label), are read from this cache through Options.PKI. It is also what the
// watches of the controllers run on: both watch the Secrets and Certificates
// of their clusters to be woken when cert-manager issues them, so a host
// that does not merge these settings caches every Secret of its namespaces
// to watch it. The PKI objects a user owns never carry the label (the Issuer
// spec.ca.issuerRef names and its CA Secret, the S3 credentials Secret of a
// snapshot, the Client CA Secrets a consumer declares), so they are read
// through the API reader of the manager, as is whatever an irreversible
// decision is about to act on.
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
			&corev1.Secret{}:                {Label: clusterLabel},
			&certmanagerv1.Certificate{}:    {Label: clusterLabel},
			&certmanagerv1.Issuer{}:         {Label: clusterLabel},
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
