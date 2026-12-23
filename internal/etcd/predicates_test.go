package etcd

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

func TestStatusOnlyUpdatesAreIgnored(t *testing.T) {
	p := statusOnlyUpdatesIgnored()
	old := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "east", ResourceVersion: "1", Generation: 1},
		Status:     etcdv1alpha1.EtcdClusterStatus{Phase: etcdv1alpha1.EtcdClusterPhasePending},
	}
	statusOnly := old.DeepCopy()
	statusOnly.ResourceVersion = "2"
	statusOnly.Status.Phase = etcdv1alpha1.EtcdClusterPhaseReady
	if p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: statusOnly}) {
		t.Error("a status-only update must not enqueue a reconcile")
	}

	spec := old.DeepCopy()
	spec.Generation = 2
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: spec}) {
		t.Error("a spec change must enqueue a reconcile")
	}

	annotated := old.DeepCopy()
	annotated.Annotations = map[string]string{etcdv1alpha1.EtcdClusterAcceptEmptyAnnotation: "true"}
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: annotated}) {
		t.Error("an annotation change must enqueue a reconcile")
	}

	labelled := old.DeepCopy()
	labelled.Labels = map[string]string{"app": "etcd"}
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: labelled}) {
		t.Error("a label change must enqueue a reconcile")
	}

	finalized := old.DeepCopy()
	finalized.Finalizers = []string{etcdv1alpha1.EtcdClusterFinalizer}
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: finalized}) {
		t.Error("a finalizer change must enqueue a reconcile")
	}

	deleted := old.DeepCopy()
	now := metav1.Now()
	deleted.DeletionTimestamp = &now
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: deleted}) {
		t.Error("a deletion timestamp must enqueue a reconcile")
	}

	if !p.Create(event.CreateEvent{Object: old}) {
		t.Error("a create event must enqueue a reconcile")
	}
	if !p.Delete(event.DeleteEvent{Object: old}) {
		t.Error("a delete event must enqueue a reconcile")
	}
}

func TestMemberUpdatesForTheMemberController(t *testing.T) {
	p := memberUpdates()
	old := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-0", Generation: 1},
		Status: etcdv1alpha1.EtcdMemberStatus{
			Phase:    etcdv1alpha1.EtcdMemberPhaseProvisioning,
			MemberID: "1",
			State:    etcdv1alpha1.EtcdMemberLearner,
		},
	}

	ready := old.DeepCopy()
	ready.Status.Ready = true
	ready.Status.Phase = etcdv1alpha1.EtcdMemberPhaseReady
	ready.Status.ReadyTemplateHash = "the template the member answered on"
	ready.Status.Conditions = []metav1.Condition{{Type: etcdv1alpha1.ConditionReady}}
	if p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: ready}) {
		t.Error("health-only status updates must not wake the member controller")
	}

	promoted := old.DeepCopy()
	promoted.Status.State = etcdv1alpha1.EtcdMemberVoter
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: promoted}) {
		t.Error("a state change must wake the member controller so the Pod role label follows")
	}

	listed := old.DeepCopy()
	listed.Status.MemberID = "2"
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: listed}) {
		t.Error("a member ID change must wake the member controller")
	}

	restarted := old.DeepCopy()
	restarted.Annotations = map[string]string{etcdv1alpha1.EtcdRestartAnnotation: "recreate-1"}
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: restarted}) {
		t.Error("an annotation change must wake the member controller")
	}
}

// An event of the member or Pod watch that carries another kind than the
// predicate reads, or one of each kind, still enqueues: a predicate never
// swallows an event it cannot read.
func TestPredicatesPassUnexpectedObjectTypes(t *testing.T) {
	other := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "other"}}
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: "east-0"}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "east-0"}}
	for name, p := range map[string]predicate.Predicate{
		"member-updates": memberUpdates(),
		"cluster-pods":   clusterPodUpdates(),
	} {
		t.Run(name, func(t *testing.T) {
			if !p.Update(event.UpdateEvent{ObjectOld: other, ObjectNew: other}) {
				t.Error("an update of an unexpected kind must enqueue")
			}
			for _, pair := range [][2]client.Object{
				{member, other},
				{other, member},
				{pod, other},
				{other, pod},
			} {
				if !p.Update(event.UpdateEvent{ObjectOld: pair[0], ObjectNew: pair[1]}) {
					t.Errorf("an update mixing %T and %T must enqueue", pair[0], pair[1])
				}
			}
		})
	}
}

func TestClusterPodUpdatesOnlyWakeOnFieldsTheClusterReads(t *testing.T) {
	p := clusterPodUpdates()
	old := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "east-0", Generation: 1},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}

	ipOnly := old.DeepCopy()
	ipOnly.Status.PodIP = "10.0.0.2"
	if p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: ipOnly}) {
		t.Error("a PodIP-only change must not enqueue the cluster controller")
	}

	failed := old.DeepCopy()
	failed.Status.Phase = corev1.PodFailed
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: failed}) {
		t.Error("a phase change must enqueue the cluster controller")
	}

	unready := old.DeepCopy()
	unready.Status.Conditions[0].Status = corev1.ConditionFalse
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: unready}) {
		t.Error("a readiness change must enqueue the cluster controller")
	}

	restoring := old.DeepCopy()
	restoring.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: "restore", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
	}}
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: restoring}) {
		t.Error("a restore init container status change must enqueue the cluster controller")
	}

	relabelled := old.DeepCopy()
	relabelled.Labels = map[string]string{etcdv1alpha1.EtcdMemberLabel: "east-0"}
	if !p.Update(event.UpdateEvent{ObjectOld: old, ObjectNew: relabelled}) {
		t.Error("a Pod label change must enqueue the cluster controller")
	}
}
