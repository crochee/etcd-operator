package sharding

import (
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// Key returns the shard key of obj, the string the shard ring places: an
// object with the cluster label is placed with its EtcdCluster, whatever of
// the cluster's objects it is and whoever owns it; one a controller owns with
// its owner, which puts the Job of an EtcdSnapshot on the snapshot's shard,
// the Job carrying the snapshot's name; and any other object by its name.
func Key(obj client.Object) string {
	if cluster := obj.GetLabels()[etcdv1alpha1.EtcdClusterLabel]; cluster != "" {
		return obj.GetNamespace() + "/" + cluster
	}
	for _, owner := range obj.GetOwnerReferences() {
		if owner.Controller != nil && *owner.Controller {
			return obj.GetNamespace() + "/" + owner.Name
		}
	}
	return obj.GetNamespace() + "/" + obj.GetName()
}

// RequestKey is the shard key of a request whose object is placed under its
// own name, as an EtcdCluster and an EtcdSnapshot are: the namespace and the
// name of the request, what Key gives the object it names.
func RequestKey(req reconcile.Request) string {
	return req.Namespace + "/" + req.Name
}
