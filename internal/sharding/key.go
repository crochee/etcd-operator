package sharding

import (
	batchv1 "k8s.io/api/batch/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// Key returns the shard key of obj, the string the shard ring places. An
// EtcdCluster and an EtcdSnapshot are placed under their own name, whatever
// they carry: a cluster another controller owns or that carries the cluster
// label of another is a cluster of its own still, and its pass is admitted
// under its name. The Job of an EtcdSnapshot is placed with the snapshot:
// the snapshot controller maps the Job to the snapshot that controls it, and
// the Job is not always named after it — a snapshot whose name is over 63
// characters gets a Job named by a hash. Any other object is placed with the
// EtcdCluster its cluster label names, whatever of the cluster's objects it
// is and whoever owns it; else with its controller owner; else under its own
// name. The event filters, the shard takeover and the entries of the passes
// all go by this one key: an object placed under another key than its pass
// is admitted under would be handed to a replica that refuses it, and kept
// from the one that owns it.
func Key(obj client.Object) string {
	namespace, name := obj.GetNamespace(), obj.GetName()
	switch obj.(type) {
	case *etcdv1alpha1.EtcdCluster, *etcdv1alpha1.EtcdSnapshot:
		return namespace + "/" + name
	case *batchv1.Job:
		if owner := controllerOwnerOf(obj); owner != "" {
			return namespace + "/" + owner
		}
	}
	if cluster := obj.GetLabels()[etcdv1alpha1.EtcdClusterLabel]; cluster != "" {
		return namespace + "/" + cluster
	}
	if owner := controllerOwnerOf(obj); owner != "" {
		return namespace + "/" + owner
	}
	return namespace + "/" + name
}

// controllerOwnerOf returns the name of the controller that owns obj, and ""
// when none does.
func controllerOwnerOf(obj client.Object) string {
	for _, owner := range obj.GetOwnerReferences() {
		if owner.Controller != nil && *owner.Controller {
			return owner.Name
		}
	}
	return ""
}

// RequestKey is the shard key of a request whose object is placed under its
// own name, as an EtcdCluster and an EtcdSnapshot are: the namespace and the
// name of the request, what Key gives the object it names. The controllers
// of the two kinds ask it at the entry of a pass, before the object is read;
// the member controller reads its member first, as a member is placed with
// its cluster.
func RequestKey(req reconcile.Request) string {
	return req.Namespace + "/" + req.Name
}
