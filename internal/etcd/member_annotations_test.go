package etcd

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The removed mark is a transition: set once, idempotent afterwards, and the
// member keeps its other annotations.
func TestMemberRemovedMarkTransition(t *testing.T) {
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{"other": "kept"},
	}}
	if memberRemoved(member) {
		t.Fatal("a member with no annotation is not marked removed")
	}
	if !markMemberRemovedAnnotation(member) {
		t.Fatal("marking a member removed should change it once")
	}
	if !memberRemoved(member) {
		t.Fatal("the member should be marked removed")
	}
	if member.Annotations["other"] != "kept" {
		t.Errorf("marking removed must keep the other annotations, got %v", member.Annotations)
	}
	if markMemberRemovedAnnotation(member) {
		t.Error("marking a member removed twice should change nothing")
	}
}

// The one token of a member and of its Pod: the cluster controller writes it
// on the member, the member controller stamps it on the Pod it starts, and a
// Pod that does not carry the token of its member is restarted. A roll writes
// the Pod hash the pass wants on the same token a recreate writes on.
func TestMemberTokenTransition(t *testing.T) {
	member := &etcdv1alpha1.EtcdMember{}
	pod := &corev1.Pod{}
	if memberToken(member) != "" {
		t.Errorf("a member with no token should carry the empty token, got %q", memberToken(member))
	}
	if !requestToken(member, "recreate-1") {
		t.Fatal("writing a token should change the member once")
	}
	if got := member.Annotations[etcdv1alpha1.EtcdRestartAnnotation]; got != "recreate-1" {
		t.Errorf("the member should carry its token under %s, got %q", etcdv1alpha1.EtcdRestartAnnotation, got)
	}
	if requestToken(member, "recreate-1") {
		t.Error("writing the same token again should change nothing")
	}
	if !restartRequested(member, pod) {
		t.Error("a Pod without the token of its member should be restarted")
	}
	stampPodToken(pod, member)
	if got := pod.Annotations[etcdv1alpha1.EtcdRestartAnnotation]; got != "recreate-1" {
		t.Errorf("the Pod should carry the token of its member under %s, got %q", etcdv1alpha1.EtcdRestartAnnotation, got)
	}
	if restartRequested(member, pod) {
		t.Error("a Pod carrying the token of its member should not be restarted")
	}
	if !requestToken(member, "pod-hash-2") {
		t.Fatal("a roll should write the Pod hash it wants on the same token")
	}
	if !restartRequested(member, pod) {
		t.Error("a Pod carrying an older token than its member should be restarted")
	}
}

// One token is the whole restart protocol: a roll writes the Pod hash the
// member's Pod must be built from, a recreate writes recreate-<n>, and a
// token the member already carries is not written again. No second channel
// survives beside it.
func TestMemberTokenIsTheOnlyRestartChannel(t *testing.T) {
	member := &etcdv1alpha1.EtcdMember{}
	if !requestToken(member, "hash-1") {
		t.Fatal("writing the Pod hash a roll wants should change the member once")
	}
	if !requestToken(member, "hash-2") {
		t.Fatal("writing another Pod hash should change the token")
	}
	if got := memberToken(member); got != "hash-2" {
		t.Errorf("token: want hash-2, got %q", got)
	}
	if requestToken(member, "hash-2") {
		t.Error("writing the same Pod hash again should change nothing")
	}
	if len(member.Annotations) != 1 {
		t.Errorf("the member should carry the token and nothing else, got %v", member.Annotations)
	}
}

// The token of a recreate never repeats one the member or its running Pod
// already carries: the budget starts over when the member is Ready again, and
// a roll may have replaced the token of the member with a Pod hash since, so
// the token of the Pod is what a reused number would go unnoticed by.
func TestNextRecreateTokenNeverRepeatsAReusedToken(t *testing.T) {
	for _, tc := range []struct {
		name, member, pod, want string
		count                   int32
	}{
		{"no token anywhere", "", "", "recreate-1", 1},
		{"the budget ahead of both tokens", "recreate-1", "recreate-1", "recreate-3", 3},
		{"the budget reset behind the token of the member", "recreate-1", "recreate-1", "recreate-2", 1},
		{"the budget reset behind the token of the Pod", "pod-hash-7", "recreate-2", "recreate-3", 1},
		{"the Pod ahead of the member", "recreate-1", "recreate-4", "recreate-5", 2},
		{"a token that is not a recreate counts as zero", "pod-hash-7", "", "recreate-1", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member := &etcdv1alpha1.EtcdMember{}
			if tc.member != "" {
				requestToken(member, tc.member)
			}
			pod := &corev1.Pod{}
			if tc.pod != "" {
				setAnnotation(&pod.Annotations, etcdv1alpha1.EtcdRestartAnnotation, tc.pod)
			}
			if got := nextRecreateToken(member, pod, tc.count); got != tc.want {
				t.Errorf("want %q, got %q", tc.want, got)
			}
		})
	}
}

// The ready template hash is recorded once per template and answers whether
// the member came up on the template its spec names.
func TestMemberReadyTemplateHashTransition(t *testing.T) {
	member := &etcdv1alpha1.EtcdMember{}
	if readyTemplateHash(member) != "" {
		t.Errorf("a member with no record should carry the empty hash, got %q", readyTemplateHash(member))
	}
	if !recordReadyTemplateHash(member, "template-1") {
		t.Fatal("recording the template hash should change it once")
	}
	if got := readyTemplateHash(member); got != "template-1" {
		t.Errorf("ready template hash: want template-1, got %q", got)
	}
	if !readyOnTemplate(member, "template-1") || readyOnTemplate(member, "template-2") {
		t.Error("the member should be Ready on template-1 and on no other template")
	}
	if recordReadyTemplateHash(member, "template-1") {
		t.Error("recording the same template hash again should change nothing")
	}
	if got := readyTemplateHash(member); got != "template-1" {
		t.Errorf("ready template hash after the second record: want template-1, got %q", got)
	}
}

// The Pod template hash annotation is written by the Pod builder and read
// back by both controllers.
func TestPodTemplateHashAnnotation(t *testing.T) {
	pod := &corev1.Pod{}
	if podTemplateHash(pod) != "" {
		t.Errorf("a Pod with no annotation should carry the empty hash, got %q", podTemplateHash(pod))
	}
	pod.Annotations = memberPodAnnotations("pod-hash")
	if got := podTemplateHash(pod); got != "pod-hash" {
		t.Errorf("Pod template hash: want pod-hash, got %q", got)
	}
	if !podBuiltFrom(pod, "pod-hash") || podBuiltFrom(pod, "other-hash") {
		t.Error("the Pod should be built from pod-hash and from no other hash")
	}
}

// An invalid member template is reported as a Warning event on the member,
// and the member controller looks again later, slowly: nothing else wakes
// the member while the template that breaks it stays, so a Pod it lost in
// the meantime comes back only through that look. No Pod is created and no
// error is retried hot.
func TestMemberControllerReportsInvalidTemplate(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	bad := testPodTemplate()
	bad.Spec.Containers = nil
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:      MemberName(cluster, 0),
			Namespace: cluster.Namespace,
			UID:       types.UID("33333333-3333-3333-3333-333333333333"),
			Labels:    map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
		},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: bad},
	}
	c := fake.NewClientBuilder().WithScheme(etcdScheme).WithObjects(cluster, member).Build()
	recorder := events.NewFakeRecorder(8)
	r := &EtcdMemberReconciler{Options: Options{
		Client: c, PKI: c, Scheme: etcdScheme, Recorder: recorder,
		MemberReadyTimeout: 5 * time.Minute, MaxRecreates: 3,
	}}

	result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(member)})
	if err != nil {
		t.Fatalf("an invalid template should not be a transient error: %v", err)
	}
	if result.RequeueAfter != settledRequeue {
		t.Errorf("an invalid template should requeue after %v, got %v", settledRequeue, result.RequeueAfter)
	}
	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, corev1.EventTypeWarning) || !strings.Contains(event, eventMemberTemplateInvalid) {
			t.Errorf("want a Warning %s event, got %q", eventMemberTemplateInvalid, event)
		}
	default:
		t.Error("an invalid template should record a Warning event")
	}
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(cluster.Namespace)); err != nil {
		t.Fatalf("listing the Pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("an invalid template should create no Pod, got %v", pods.Items)
	}
}

// A member without a template waits for the cluster controller to backfill
// one: an empty template is not an invalid one, so no event is recorded, the
// member is not requeued and no Pod is created.
func TestMemberControllerWaitsForAnEmptyTemplate(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:      MemberName(cluster, 0),
			Namespace: cluster.Namespace,
			UID:       types.UID("44444444-4444-4444-4444-444444444444"),
			Labels:    map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
		},
	}
	c := fake.NewClientBuilder().WithScheme(etcdScheme).WithObjects(cluster, member).Build()
	recorder := events.NewFakeRecorder(8)
	r := &EtcdMemberReconciler{Options: Options{Client: c, PKI: c, Scheme: etcdScheme, Recorder: recorder}}

	result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(member)})
	if err != nil {
		t.Fatalf("an empty template should not be a transient error: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Errorf("an empty template should wait for the cluster controller, got a requeue after %v", result.RequeueAfter)
	}
	select {
	case event := <-recorder.Events:
		t.Errorf("an empty template is not an invalid one: no event should be recorded, got %q", event)
	default:
	}
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(cluster.Namespace)); err != nil {
		t.Fatalf("listing the Pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("an empty template should create no Pod, got %v", pods.Items)
	}
}
