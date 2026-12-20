package etcd

import (
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// statusOnlyUpdatesIgnored lets create, delete and generic events through
// and drops update events that changed nothing but status or bookkeeping
// metadata (resourceVersion, managedFields): the controllers are the only
// writers of the status of their own objects, so an update they cannot act on
// would only spend a pass.
func statusOnlyUpdatesIgnored() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldObj, okOld := e.ObjectOld.(metav1.Object)
			newObj, okNew := e.ObjectNew.(metav1.Object)
			if !okOld || !okNew {
				return true
			}
			return metadataChanged(oldObj, newObj)
		},
	}
}

// memberUpdates drops status updates of an EtcdMember that the member
// controller does not read: it needs the spec and metadata (the template, the
// restart annotations, deletion), and the member ID and state that decide
// whether its Pod starts and which role label it carries. The rest of the
// status is written by the cluster controller for observation.
func memberUpdates() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldMember, okOld := e.ObjectOld.(*etcdv1alpha1.EtcdMember)
			newMember, okNew := e.ObjectNew.(*etcdv1alpha1.EtcdMember)
			if !okOld || !okNew {
				return true
			}
			if metadataChanged(oldMember, newMember) {
				return true
			}
			return oldMember.Status.MemberID != newMember.Status.MemberID ||
				oldMember.Status.State != newMember.Status.State
		},
	}
}

// clusterPodUpdates drops Pod updates the cluster controller cannot act on:
// it reads the Pod labels and annotations, its deletion, and the status
// fields that decide whether a member is answering or its snapshot restore
// failed. Kubelet's periodic status churn stays out of the workqueue.
func clusterPodUpdates() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPod, okOld := e.ObjectOld.(*corev1.Pod)
			newPod, okNew := e.ObjectNew.(*corev1.Pod)
			if !okOld || !okNew {
				return true
			}
			if metadataChanged(oldPod, newPod) {
				return true
			}
			if oldPod.Status.Phase != newPod.Status.Phase {
				return true
			}
			if podReady(oldPod) != podReady(newPod) {
				return true
			}
			return !apiequality.Semantic.DeepEqual(oldPod.Status.InitContainerStatuses, newPod.Status.InitContainerStatuses)
		},
	}
}

// metadataChanged reports whether an update changed anything beyond status:
// the generation (the spec), labels, annotations, owner references,
// finalizers or the deletion timestamp.
func metadataChanged(oldObj, newObj metav1.Object) bool {
	if oldObj.GetGeneration() != newObj.GetGeneration() {
		return true
	}
	if !sameDeletionTimestamp(oldObj.GetDeletionTimestamp(), newObj.GetDeletionTimestamp()) {
		return true
	}
	if !slices.Equal(oldObj.GetFinalizers(), newObj.GetFinalizers()) {
		return true
	}
	if !maps.Equal(oldObj.GetLabels(), newObj.GetLabels()) {
		return true
	}
	if !maps.Equal(oldObj.GetAnnotations(), newObj.GetAnnotations()) {
		return true
	}
	return !apiequality.Semantic.DeepEqual(oldObj.GetOwnerReferences(), newObj.GetOwnerReferences())
}

func sameDeletionTimestamp(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Time.Equal(b.Time)
}
