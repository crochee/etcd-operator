package controller

import (
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/crochee/etcd-operator/internal/etcd"
)

// CacheOptions returns the manager cache settings the etcd operator needs:
// every kind a pass reads through the client of the manager (Pods, claims,
// ConfigMaps, Services, PodDisruptionBudgets, Jobs, Secrets and the
// cert-manager Certificate and Issuer) is scoped to the labels the operator
// puts on its own objects, and managed fields are stripped from every cached
// object. A host embedding the operator (see SetupWithManager) should merge
// these settings into its own cache.Options: the operator's own PKI objects
// carry the cluster label and are then read from the cache, while the PKI
// objects a user owns, and every object an irreversible decision is about to
// act on, are read through the manager's API reader.
func CacheOptions() (cache.Options, error) {
	return etcd.CacheOptions()
}
