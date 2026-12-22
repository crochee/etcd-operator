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

// The recreate token is advanced by the cluster controller and copied onto
// the Pod at creation; a Pod carrying another token requests a recreate.
func TestMemberRecreateTokenTransition(t *testing.T) {
	member := &etcdv1alpha1.EtcdMember{}
	pod := &corev1.Pod{}
	if recreateToken(member) != "" {
		t.Errorf("a member with no token should carry the empty token, got %q", recreateToken(member))
	}
	if !requestRecreate(member, "recreate-1") {
		t.Fatal("requesting a recreate should change the token once")
	}
	if got := recreateToken(member); got != "recreate-1" {
		t.Errorf("token: want recreate-1, got %q", got)
	}
	if requestRecreate(member, "recreate-1") {
		t.Error("requesting the same recreate token again should change nothing")
	}
	if !recreateRequested(member, pod) {
		t.Error("a Pod without the member's token should request a recreate")
	}
	stampPodRecreateToken(pod, member)
	if got := podRecreateToken(pod); got != "recreate-1" {
		t.Errorf("the Pod should carry recreate-1, got %q", got)
	}
	if recreateRequested(member, pod) {
		t.Error("a Pod carrying the member's token should not request a recreate")
	}
}

// The token of a recreate never repeats one the member already carries: the
// recreate budget starts over when the member is Ready again, the token of
// its running Pod does not.
func TestNextRecreateTokenNeverRepeatsTheOneTheMemberCarries(t *testing.T) {
	for _, tc := range []struct {
		name, current, want string
		count               int32
	}{
		{"a member with no token", "", "recreate-1", 1},
		{"the budget ahead of the token", "recreate-1", "recreate-3", 3},
		{"the budget reset behind the token", "recreate-1", "recreate-2", 1},
		{"a token that is not a recreate", "roll-7", "recreate-1", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member := &etcdv1alpha1.EtcdMember{}
			if tc.current != "" {
				requestRecreate(member, tc.current)
			}
			if got := nextRecreateToken(member, tc.count); got != tc.want {
				t.Errorf("want %q, got %q", tc.want, got)
			}
		})
	}
}

// The restart authorization names the Pod hash the member may restart to; it
// is idempotent and independent of the recreate token.
func TestMemberRestartHashTransition(t *testing.T) {
	member := &etcdv1alpha1.EtcdMember{}
	if restartHash(member) != "" {
		t.Errorf("a member with no authorization should carry the empty hash, got %q", restartHash(member))
	}
	if !authorizeRestartHash(member, "hash-1") {
		t.Fatal("authorizing a restart should change the hash once")
	}
	if got := restartHash(member); got != "hash-1" {
		t.Errorf("restart hash: want hash-1, got %q", got)
	}
	if !restartAuthorized(member, "hash-1") || restartAuthorized(member, "hash-2") {
		t.Error("the member should be authorized to restart to hash-1 and to no other hash")
	}
	if authorizeRestartHash(member, "hash-1") {
		t.Error("authorizing the same hash again should change nothing")
	}
	if !authorizeRestartHash(member, "hash-2") {
		t.Fatal("authorizing another hash should change it")
	}
	if got := restartHash(member); got != "hash-2" {
		t.Errorf("restart hash: want hash-2, got %q", got)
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
