package etcd

import (
	"bytes"
	"maps"
	"slices"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	certstate "github.com/crochee/etcd-operator/certificate"
)

// statusOnlyUpdatesIgnored lets create, delete and generic events through
// and drops update events that changed nothing but status or bookkeeping
// metadata (resourceVersion, managedFields): the controllers are the only
// writers of the status of their own objects, so an update they cannot act on
// would only spend a pass.
func statusOnlyUpdatesIgnored() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return metadataChanged(e.ObjectOld, e.ObjectNew)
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

// clusterPKIUpdates lets through the events of the PKI objects of a cluster:
// the Certificates it writes and the Secrets cert-manager issues for them,
// which carry the cluster label and no member label. The PKI of a member is
// the member controller's and does not wake the cluster: a pass of a forming
// cluster is the expensive one. An object that stops being the cluster's own
// no longer wakes it either; the next pass reads it by name.
func clusterPKIUpdates() predicate.Predicate {
	return pkiUpdates(func(object client.Object) bool {
		labels := object.GetLabels()
		return labels[etcdv1alpha1.EtcdClusterLabel] != "" && labels[etcdv1alpha1.EtcdMemberLabel] == ""
	})
}

// memberPKIUpdates lets through the events of the PKI objects of a member:
// the Certificates it writes and the Secrets cert-manager issues for them,
// which carry the member label.
func memberPKIUpdates() predicate.Predicate {
	return pkiUpdates(func(object client.Object) bool {
		return object.GetLabels()[etcdv1alpha1.EtcdMemberLabel] != ""
	})
}

// pkiUpdates returns the predicate of the PKI objects matches selects: every
// event of one, and of an update only one that changed what a pass reads.
func pkiUpdates(matches func(client.Object) bool) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return matches(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return matches(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return matches(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return matches(e.ObjectNew) && pkiChanged(e.ObjectOld, e.ObjectNew)
		},
	}
}

// pkiChanged reports whether an update of a PKI object changed what a pass
// reads: beyond what metadataChanged covers, the data of a Secret and the
// state cert-manager reports of a Certificate. A renewal that leaves the
// state of a Certificate where it was is a rewrite of its status, which no
// pass acts on.
func pkiChanged(oldObj, newObj client.Object) bool {
	if metadataChanged(oldObj, newObj) {
		return true
	}
	switch old := oldObj.(type) {
	case *corev1.Secret:
		updated, ok := newObj.(*corev1.Secret)
		return !ok || !maps.EqualFunc(old.Data, updated.Data, bytes.Equal)
	case *certmanagerv1.Certificate:
		updated, ok := newObj.(*certmanagerv1.Certificate)
		if !ok {
			return true
		}
		oldState, oldMessage := certstate.StateOf(old)
		newState, newMessage := certstate.StateOf(updated)
		return oldState != newState || oldMessage != newMessage
	}
	return true
}
