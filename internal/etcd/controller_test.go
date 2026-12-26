package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The tests drive the single EtcdCluster reconciler through the lifecycle:
// bootstrap, learner-first growth, quorum-safe scale-down, data-loss
// replacement, rolling restarts, deletion, Paused and a zero-write settled
// pass. The etcd protocol is the recording fake; the harness plays kubelet
// and etcd between passes.

func TestBootstrapAndScaleUpThroughLearners(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)

	if diff := memberNames(members); !slices.Equal(diff, []string{"east-0", "east-1", "east-2"}) {
		t.Errorf("members should be named by ordinal, got %v", diff)
	}
	if h.callCount("AddLearner") != 2 {
		t.Errorf("two members should be added as learners, got %d AddLearner calls", h.callCount("AddLearner"))
	}
	if h.callCount("Promote") < 2 {
		t.Errorf("two learners should be promoted, got %d Promote calls", h.callCount("Promote"))
	}
	if cluster.Status.Phase != etcdv1alpha1.EtcdClusterPhaseReady {
		t.Errorf("phase should be Ready, got %q", cluster.Status.Phase)
	}
	if cluster.Status.ClusterID == "" {
		t.Error("the cluster ID should be latched")
	}
	wantEndpoints := []string{ClientURL(cluster, "east-0"), ClientURL(cluster, "east-1"), ClientURL(cluster, "east-2")}
	if !slices.Equal(cluster.Status.Endpoints, wantEndpoints) ||
		cluster.Status.AdminSecret != "east-admin" || cluster.Status.Version != "3.7.0" {
		t.Errorf("user-facing status should carry the endpoints, admin secret and version, got %+v", cluster.Status)
	}
	if cluster.Spec.PodTemplate == nil || cluster.Spec.PodTemplate.Spec.Containers[0].Name != "etcd" {
		t.Errorf("the spec should carry the Pod template the user gave, got %+v", cluster.Spec.PodTemplate)
	}
	// The template lives in the CR: no ConfigMap holds it.
	if err := h.client.Get(context.Background(),
		client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + "-pod-template"}, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("no Pod template ConfigMap should be created, got %v", err)
	}
	if !h.protocol.authEnabled {
		t.Error("authentication should be enabled")
	}
	pdb := &policyv1.PodDisruptionBudget{}
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name}, pdb); err != nil {
		t.Fatalf("reading the PDB: %v", err)
	}
	if pdb.Spec.MinAvailable.IntValue() != 2 {
		t.Errorf("PDB minAvailable for 3 voters should be 2, got %d", pdb.Spec.MinAvailable.IntValue())
	}
	for i := range members {
		pod := h.pod(&members[i])
		if pod == nil {
			t.Fatalf("member %s has no Pod", members[i].Name)
		}
		if pod.Labels[etcdv1alpha1.EtcdMemberRoleLabel] != etcdv1alpha1.EtcdRoleVoter {
			t.Errorf("the Pod of %s should be labelled voter, got %q", members[i].Name, pod.Labels[etcdv1alpha1.EtcdMemberRoleLabel])
		}
		if members[i].Status.Phase != etcdv1alpha1.EtcdMemberPhaseReady {
			t.Errorf("member %s should be Ready, got phase %q", members[i].Name, members[i].Status.Phase)
		}
		if !apiequality.Semantic.DeepEqual(mustTemplate(t, cluster), members[i].Spec.PodTemplate) {
			t.Errorf("member %s should carry the template the cluster renders in its spec, got %+v", members[i].Name, members[i].Spec.PodTemplate)
		}
	}
}

// The ConfigMap an earlier version of the operator wrote the Pod template
// into is deleted once it is the cluster's own; one that is not is left
// alone.
func TestLeftoverPodTemplateConfigMapIsDeleted(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster := h.createCluster("east", `{"version": "3.7.0", "replicas": 1}`)
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + "-pod-template"}
	leftover := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: key.Name, Namespace: key.Namespace,
		Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
	}, Data: map[string]string{"template": "{}"}}
	if err := own(cluster, leftover, etcdScheme); err != nil {
		t.Fatalf("owning the leftover ConfigMap: %v", err)
	}
	if err := h.client.Create(ctx, leftover); err != nil {
		t.Fatalf("creating the leftover ConfigMap: %v", err)
	}
	h.reconcile(cluster)
	if err := h.client.Get(ctx, key, &corev1.ConfigMap{}); !apierrors.IsNotFound(err) {
		t.Errorf("the leftover Pod template ConfigMap should be deleted, got %v", err)
	}
	foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	if err := h.client.Create(ctx, foreign); err != nil {
		t.Fatalf("creating a ConfigMap of another owner: %v", err)
	}
	h.reconcile(cluster)
	if err := h.client.Get(ctx, key, &corev1.ConfigMap{}); err != nil {
		t.Errorf("a Pod template ConfigMap that is not the cluster's should be left alone, got %v", err)
	}
}

// The cluster publishes its per-member client URLs (status.endpoints) and no
// cluster-wide client Service: a single DNS name gives an etcd client one
// endpoint, not the list its failover needs.
func TestClusterHasNoClientService(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster := h.createCluster("east", `{"version": "3.7.0", "replicas": 1}`)
	h.reconcile(cluster)
	err := h.client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + "-client"}, &corev1.Service{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("there should be no <cluster>-client Service, got %v", err)
	}
}

// podTemplateHashOf returns the hash a Pod of the member is annotated with
// when it is made from template: the Pod hash of the member state built from
// the overlaid template, its peer and server Secrets, the admin Secret and
// the trust bundle.
func (h *harness) podTemplateHashOf(cluster *etcdv1alpha1.EtcdCluster, member string, template *corev1.PodTemplateSpec) string {
	h.t.Helper()
	ctx := context.Background()
	secrets := map[string]*corev1.Secret{}
	for _, name := range []string{member + peerSuffix, member + serverSuffix, cluster.Name + adminSuffix} {
		secret := &corev1.Secret{}
		if err := h.client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: name}, secret); err != nil {
			h.t.Fatalf("reading the Secret %s: %v", name, err)
		}
		secrets[name] = secret
	}
	bundle := &corev1.ConfigMap{}
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + trustedCASuffix}, bundle); err != nil {
		h.t.Fatalf("reading the trust bundle: %v", err)
	}
	m := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: member}}
	state, err := testMemberPodState(cluster, m, template, secrets, bundle.Data)
	if err != nil {
		h.t.Fatalf("rendering the Pod state of member %s: %v", member, err)
	}
	return state.PodHash
}

// A version change is visible at once in the cluster's spec template and
// reaches the members one per pass: a member takes the new template in its
// spec before its Pod is restarted from it, and its Pod hash is the hash of
// that template until the next change.
func TestVersionChangeMovesTheTemplateThroughTheMembers(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	oldHashes := map[string]string{}
	for i := range members {
		oldHashes[members[i].Name] = h.podTemplateHashOf(cluster, members[i].Name, members[i].Spec.PodTemplate)
	}
	cluster.Spec.Version = "3.7.1"
	cluster = h.reupdate(cluster)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	desired := mustTemplate(t, cluster)
	if got := desired.Spec.Containers[0].Image; got != Image(EtcdImageRepository, "3.7.1") {
		t.Fatalf("the template a member is built from should carry the image of the new version at once, got %q", got)
	}
	moved := 0
	for _, member := range h.members(cluster) {
		if member.Spec.PodTemplate == nil || len(member.Spec.PodTemplate.Spec.Containers) != 1 {
			t.Fatalf("member %s should carry a template in its spec, got %+v", member.Name, member.Spec.PodTemplate)
		}
		switch member.Spec.PodTemplate.Spec.Containers[0].Image {
		case Image(EtcdImageRepository, "3.7.1"):
			moved++
			pod := h.pod(&member)
			if pod == nil || pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != h.podTemplateHashOf(cluster, member.Name, member.Spec.PodTemplate) {
				t.Errorf("the Pod of %s, whose spec took the new template, should be restarted on it, got %+v", member.Name, pod)
			}
		case Image(EtcdImageRepository, "3.7.0"):
			pod := h.pod(&member)
			if pod == nil || pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != oldHashes[member.Name] {
				t.Errorf("member %s should still run a Pod made from its old template, got %+v", member.Name, pod)
			}
		default:
			t.Errorf("member %s carries an unexpected template image %s", member.Name, member.Spec.PodTemplate.Spec.Containers[0].Image)
		}
	}
	if moved != 1 {
		t.Errorf("one member should take the new template in its spec per pass, got %d", moved)
	}
	cluster, _ = h.settle(cluster)
	for _, member := range h.members(cluster) {
		if !apiequality.Semantic.DeepEqual(desired, member.Spec.PodTemplate) {
			t.Errorf("after the roll member %s should carry the template the cluster renders, got %+v", member.Name, member.Spec.PodTemplate)
		}
		pod := h.pod(&member)
		if pod == nil {
			t.Fatalf("member %s has no Pod", member.Name)
		}
		if pod.Spec.Containers[0].Image != Image(EtcdImageRepository, "3.7.1") {
			t.Errorf("member %s should run the new image, got %s", member.Name, pod.Spec.Containers[0].Image)
		}
		if got, want := pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation], h.podTemplateHashOf(cluster, member.Name, member.Spec.PodTemplate); got != want {
			t.Errorf("member %s: the Pod hash annotation should be the hash of its template, got %q want %q", member.Name, got, want)
		}
	}
}

// An EtcdMember created before its spec carried the template is handed the
// template the cluster renders; its Pod is kept when that Pod is already the
// one the template hashes to.
func TestEmptyMemberTemplateIsAdoptedWithoutRestartingItsPod(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	ctx := context.Background()
	stored := h.storedMember(&members[0])
	stored.Spec.PodTemplate = nil
	if err := h.client.Update(ctx, stored); err != nil {
		t.Fatalf("clearing the template of the member: %v", err)
	}
	h.counter.deletes = nil
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	adopted := h.storedMember(&members[0])
	if !apiequality.Semantic.DeepEqual(mustTemplate(t, cluster), adopted.Spec.PodTemplate) {
		t.Fatalf("the member should be handed the template the cluster renders, got %+v", adopted.Spec.PodTemplate)
	}
	if deleted := h.counter.deletedPods(); len(deleted) != 0 {
		t.Errorf("a member whose Pod is already current should not be restarted, deleted %v", deleted)
	}
	if pod := h.pod(adopted); pod == nil {
		t.Error("the Pod of the member should still be there")
	}
}

// An EtcdMember whose spec carries no template and whose Pod is not the one
// the cluster renders now is handed the template and its Pod is restarted.
func TestEmptyMemberTemplateWithAnOldPodIsPatchedAndRolled(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 1)
	ctx := context.Background()
	stored := h.storedMember(&members[0])
	stored.Spec.PodTemplate = nil
	if err := h.client.Update(ctx, stored); err != nil {
		t.Fatalf("clearing the template of the member: %v", err)
	}
	pod := h.pod(&members[0])
	base := pod.DeepCopy()
	pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] = "an-older-template"
	if err := h.client.Patch(ctx, pod, client.MergeFrom(base)); err != nil {
		t.Fatalf("re-annotating the Pod: %v", err)
	}
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	rolled := h.storedMember(&members[0])
	if !apiequality.Semantic.DeepEqual(mustTemplate(t, cluster), rolled.Spec.PodTemplate) {
		t.Fatalf("the member should be handed the template the cluster renders, got %+v", rolled.Spec.PodTemplate)
	}
	pod = h.pod(rolled)
	if pod == nil {
		t.Fatal("the Pod of the member should have been recreated")
	}
	if pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != h.podTemplateHashOf(cluster, rolled.Name, rolled.Spec.PodTemplate) {
		t.Error("the Pod made from an earlier template should be restarted on the template the cluster renders")
	}
}

var errUnreachable = errors.New("etcd is unreachable")

func memberNames(members []etcdv1alpha1.EtcdMember) []string {
	names := make([]string, 0, len(members))
	for _, member := range members {
		names = append(names, member.Name)
	}
	slices.Sort(names)
	return names
}

func TestSettledPassWritesNothing(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	before := h.versionsOf(cluster.Namespace)
	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a settled pass should write nothing, made %d writes", h.counter.writes)
	}
	after := h.versionsOf(cluster.Namespace)
	for key, version := range before {
		if after[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s on a settled pass", key, version, after[key])
		}
	}
}

func TestScaleDownRemovesHighestOrdinalAndMovesLeader(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	// Make the highest ordinal the leader: the scale-down must move
	// leadership before removing it.
	h.setLeader(cluster, "east-2")
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.protocol.calls = nil
	cluster.Spec.Replicas = 1
	cluster = h.reupdate(cluster)
	_, members := h.settle(cluster)
	if len(members) != 1 || members[0].Name != "east-0" {
		t.Fatalf("scale-down should leave east-0, got %v", memberNames(members))
	}
	calls := h.callOrder()
	if move, remove := slices.Index(calls, "MoveLeader"), slices.Index(calls, "Remove"); move < 0 || remove < 0 || move > remove {
		t.Errorf("the leader should have been moved before removal, got calls %v", calls)
	}
	if h.callCount("Remove") != 2 {
		t.Errorf("two members should be removed, got %d Remove calls", h.callCount("Remove"))
	}
}

// Leadership is transient, a fact of the protocol, not an attribute of a
// member: whatever etcd answers, neither the status of an EtcdMember nor the
// members of the EtcdCluster status carry it.
func TestStatusCarriesNoLeadership(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	h.setLeader(cluster, "east-1")
	h.reconcile(cluster)
	ctx := context.Background()

	storedCluster := unstructuredOf("EtcdCluster", cluster.Namespace, cluster.Name)
	if err := h.client.Get(ctx, client.ObjectKeyFromObject(cluster), storedCluster); err != nil {
		t.Fatalf("reading the EtcdCluster: %v", err)
	}
	status, _ := storedCluster.Object["status"].(map[string]any)
	if _, found := status["leader"]; found {
		t.Error("the status of an EtcdCluster must not carry a leader field")
	}
	listed, _ := status["members"].([]any)
	if len(listed) != 3 {
		t.Fatalf("the status of an EtcdCluster should list 3 members, got %v", status["members"])
	}
	for _, member := range listed {
		entry, _ := member.(map[string]any)
		if _, found := entry["leader"]; found {
			t.Errorf("the members of an EtcdCluster status must not carry a leader field, got %v", entry)
		}
	}

	for _, member := range h.members(cluster) {
		storedMember := unstructuredOf("EtcdMember", member.Namespace, member.Name)
		if err := h.client.Get(ctx, client.ObjectKeyFromObject(&member), storedMember); err != nil {
			t.Fatalf("reading EtcdMember %s: %v", member.Name, err)
		}
		memberStatus, _ := storedMember.Object["status"].(map[string]any)
		if _, found := memberStatus["leader"]; found {
			t.Errorf("the status of EtcdMember %s must not carry a leader field, got %v", member.Name, memberStatus)
		}
	}
}

func TestTerminatingMemberRefusedWhenQuorumWouldBreak(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	// One voter is down; removing another one would leave 1 of 2 voters
	// answering, fewer than a majority.
	h.setMemberReady(cluster, "east-2", false)
	victim := memberByName(t, members, "east-1").DeepCopy()
	if err := h.client.Delete(context.Background(), victim); err != nil {
		t.Fatalf("deleting the EtcdMember: %v", err)
	}
	h.protocol.calls = nil
	for range 3 {
		h.reconcile(cluster)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	quorum := h.conditionOf(cluster, etcdv1alpha1.ConditionQuorumAtRisk)
	if quorum == nil || quorum.Status != metav1.ConditionTrue || quorum.Reason != etcdv1alpha1.ReasonEtcdQuorumWouldBreak {
		t.Errorf("QuorumAtRisk should be True with QuorumWouldBreak, got %+v", quorum)
	}
	if h.callCount("Remove") != 0 {
		t.Errorf("no member should be removed when quorum would break, got %d Remove calls", h.callCount("Remove"))
	}
	stored := h.storedMember(victim)
	if stored.Status.Phase != etcdv1alpha1.EtcdMemberPhaseTerminating {
		t.Errorf("the terminating member should report phase Terminating, got %q", stored.Status.Phase)
	}
	if len(h.members(cluster)) != 3 {
		t.Errorf("all 3 members should remain, got %d", len(h.members(cluster)))
	}
}

// A terminating member whose etcd cluster cannot list its membership (quorum
// lost) must say why it is held back: QuorumAtRisk on the member, not the
// stale MembershipPending it had before.
func TestTerminatingMemberReportsQuorumAtRiskWhileMembershipCannotBeListed(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	victim := memberByName(t, members, "east-1").DeepCopy()
	if err := h.client.Delete(context.Background(), victim); err != nil {
		t.Fatalf("deleting the EtcdMember: %v", err)
	}
	h.setMemberReady(cluster, "east-1", false)
	h.setMemberReady(cluster, "east-2", false)
	h.protocol.mu.Lock()
	h.protocol.failures["Members"] = errUnreachable
	h.protocol.mu.Unlock()
	h.reconcile(cluster)
	stored := h.storedMember(victim)
	if stored.Status.Phase != etcdv1alpha1.EtcdMemberPhaseTerminating {
		t.Errorf("the terminating member should report phase Terminating, got %q", stored.Status.Phase)
	}
	if stored.Status.Ready {
		t.Errorf("a terminating member should not report Ready")
	}
	var quorum *metav1.Condition
	for i := range stored.Status.Conditions {
		if stored.Status.Conditions[i].Type == etcdv1alpha1.ConditionQuorumAtRisk {
			quorum = &stored.Status.Conditions[i]
		}
	}
	if quorum == nil || quorum.Status != metav1.ConditionTrue || quorum.Reason != etcdv1alpha1.ReasonEtcdQuorumAtRisk {
		t.Errorf("the terminating member should report QuorumAtRisk=True (QuorumAtRisk), got %+v", quorum)
	}
	if h.callCount("Remove") != 0 {
		t.Errorf("no member should be removed while membership cannot be listed, got %d Remove calls", h.callCount("Remove"))
	}
}

// Holding a terminating member while etcd is unreachable must not stop the
// pass: the missing Pods of the other members are how quorum comes back.
func TestTerminatingMemberHeldWhileUnreachableStillRecreatesMissingMemberPods(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	victim := memberByName(t, members, "east-0").DeepCopy()
	if err := h.client.Delete(context.Background(), victim); err != nil {
		t.Fatalf("deleting the EtcdMember: %v", err)
	}
	for _, name := range []string{"east-1", "east-2"} {
		if err := h.client.Delete(context.Background(), h.pod(memberByName(t, members, name))); err != nil {
			t.Fatalf("deleting the Pod of %s: %v", name, err)
		}
		h.setMemberReady(cluster, name, false)
	}
	h.protocol.mu.Lock()
	h.protocol.failures["Members"] = errUnreachable
	h.protocol.mu.Unlock()
	// One write per pass: each missing Pod is created in its own pass.
	for range 3 {
		h.reconcile(cluster)
	}
	for _, name := range []string{"east-1", "east-2"} {
		if h.pod(memberByName(t, members, name)) == nil {
			t.Errorf("the Pod of %s should be recreated while the terminating member is held", name)
		}
	}
	stored := h.storedMember(victim)
	var quorum *metav1.Condition
	for i := range stored.Status.Conditions {
		if stored.Status.Conditions[i].Type == etcdv1alpha1.ConditionQuorumAtRisk {
			quorum = &stored.Status.Conditions[i]
		}
	}
	if quorum == nil || quorum.Status != metav1.ConditionTrue || quorum.Reason != etcdv1alpha1.ReasonEtcdQuorumAtRisk {
		t.Errorf("the terminating member should report QuorumAtRisk=True (QuorumAtRisk), got %+v", quorum)
	}
}

// A replacement takes the ordinal of the terminating member it replaces,
// never the next free one: the new member waits for the old one to go.
func TestReplacementWaitsForTheTerminatingMemberInsteadOfTakingAHigherOrdinal(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	victim := memberByName(t, members, "east-1").DeepCopy()
	victim.Finalizers = append(victim.Finalizers, "test.io/hold")
	if err := h.client.Update(context.Background(), victim); err != nil {
		t.Fatalf("holding the member: %v", err)
	}
	if claim := h.claim(victim); claim == nil {
		t.Fatalf("member east-1 has no claim")
	} else if err := h.client.Delete(context.Background(), claim); err != nil {
		t.Fatalf("deleting the claim: %v", err)
	}
	h.advance(time.Minute)
	for range 8 {
		if !h.storedMember(victim).DeletionTimestamp.IsZero() {
			break
		}
		h.reconcile(cluster)
	}
	if h.storedMember(victim).DeletionTimestamp.IsZero() {
		t.Fatalf("east-1 should be terminating (phase %q)", h.storedMember(victim).Status.Phase)
	}
	for range 5 {
		h.reconcile(cluster)
	}
	for _, member := range h.members(cluster) {
		if ordinal, ok := ordinalOf(member.Name); ok && ordinal > 2 {
			t.Errorf("no member past ordinal 2 should be created while east-1 terminates, got %s", member.Name)
		}
	}
	stored := h.storedMember(victim)
	stored.Finalizers = slices.DeleteFunc(stored.Finalizers, func(finalizer string) bool { return finalizer == "test.io/hold" })
	if err := h.client.Update(context.Background(), stored); err != nil {
		t.Fatalf("releasing the hold: %v", err)
	}
	h.advance(time.Minute)
	cluster, after := h.settle(cluster)
	if len(after) != 3 {
		t.Fatalf("the cluster should have 3 members again, got %v", memberNames(after))
	}
	if memberByName(t, after, "east-1").UID == victim.UID {
		t.Errorf("east-1 should be a new EtcdMember")
	}
	if !h.allReady(cluster) {
		t.Errorf("the cluster should settle Ready again, got %+v", cluster.Status)
	}
}

// A terminating member refused by the quorum check must not stop the pass
// before the missing Pod of another member is recreated.
func TestTerminatingMemberRefusedWhileAnotherMemberPodIsMissingStillCreatesIt(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	victim := memberByName(t, members, "east-0").DeepCopy()
	if err := h.client.Delete(context.Background(), victim); err != nil {
		t.Fatalf("deleting the EtcdMember: %v", err)
	}
	// east-2 does not answer and its Pod is gone: removing east-0 is refused
	// while east-2's Pod is the way quorum comes back.
	h.setMemberReady(cluster, "east-2", false)
	if err := h.client.Delete(context.Background(), h.pod(memberByName(t, members, "east-2"))); err != nil {
		t.Fatalf("deleting the Pod of east-2: %v", err)
	}
	h.protocol.calls = nil
	h.reconcile(cluster)
	if h.pod(memberByName(t, members, "east-2")) == nil {
		t.Errorf("the Pod of east-2 should be recreated even though the terminating member is refused")
	}
	if h.callCount("Remove") != 0 {
		t.Errorf("east-0 must not be removed while quorum would break, got %d Remove calls", h.callCount("Remove"))
	}
}

// setLeader makes the listed member called name the leader in the fake.
func (h *harness) setLeader(cluster *etcdv1alpha1.EtcdCluster, name string) {
	h.t.Helper()
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	for i := range h.protocol.members {
		h.protocol.members[i].Leader = h.protocol.members[i].PeerURL == PeerURL(cluster, name)
	}
}

// leaderName returns the name of the member the fake etcd lists as leader.
func (h *harness) leaderName() string {
	h.t.Helper()
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	for _, listed := range h.protocol.members {
		if listed.Leader {
			return listed.Name
		}
	}
	h.t.Fatal("the fake etcd lists no leader")
	return ""
}

func TestDataLossReplacesMemberAtSameOrdinal(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	var victim etcdv1alpha1.EtcdMember
	for _, member := range members {
		if member.Name == "east-1" {
			victim = member
		}
	}
	oldID := h.memberIDOf(cluster, "east-1")
	claim := h.claim(&victim)
	if claim == nil {
		t.Fatalf("member east-1 has no claim")
	}
	if err := h.client.Delete(context.Background(), claim); err != nil {
		t.Fatalf("deleting the claim: %v", err)
	}
	// Drive until the replacement member is Ready again.
	h.advance(time.Minute)
	cluster, after := h.settle(cluster)
	if len(after) != 3 {
		t.Fatalf("the cluster should have 3 members again, got %v", memberNames(after))
	}
	newID := h.memberIDOf(cluster, "east-1")
	if newID == oldID {
		t.Errorf("the replacement should have a new member ID, old %d", oldID)
	}
	if h.claim(h.storedMember(memberByName(t, after, "east-1"))) == nil {
		t.Error("the replacement should have a new claim")
	}
	if !h.allReady(cluster) {
		t.Errorf("the cluster should settle Ready again, got %+v", cluster.Status)
	}
}

// A replacement moves leadership away from the member before removing it,
// exactly as a scale-down does: the leader is not taken out from under the
// cluster.
func TestReplacementMovesLeaderBeforeRemovingIt(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	h.setLeader(cluster, "east-1")
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	victim := memberByName(t, members, "east-1")
	claim := h.claim(victim)
	if claim == nil {
		t.Fatalf("member east-1 has no claim")
	}
	if err := h.client.Delete(context.Background(), claim); err != nil {
		t.Fatalf("deleting the claim: %v", err)
	}
	h.protocol.calls = nil
	h.reconcile(cluster)
	calls := h.callOrder()
	if move, remove := slices.Index(calls, "MoveLeader"), slices.Index(calls, "Remove"); move < 0 || remove < 0 || move > remove {
		t.Errorf("the leader should have been moved before the replacement removed it, got calls %v", calls)
	}
}

func memberByName(t *testing.T, members []etcdv1alpha1.EtcdMember, name string) *etcdv1alpha1.EtcdMember {
	t.Helper()
	for i := range members {
		if members[i].Name == name {
			return &members[i]
		}
	}
	t.Fatalf("no EtcdMember called %s", name)
	return nil
}

func TestRollOnVersionChangeRestartsFollowersThenLeader(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	h.setLeader(cluster, "east-1")
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.counter.deletes = nil
	h.protocol.calls = nil
	cluster.Spec.Version = "3.7.1"
	cluster = h.reupdate(cluster)
	h.settle(cluster)

	deleted := h.counter.deletedPods()
	if len(deleted) != 3 {
		t.Fatalf("all 3 Pods should be restarted, got %v", deleted)
	}
	if deleted[len(deleted)-1] != "east-1" {
		t.Errorf("the leader east-1 should be restarted last, got order %v", deleted)
	}
	if h.callCount("MoveLeader") == 0 {
		t.Error("leadership should be moved before restarting the leader")
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if cluster.Status.Version != "3.7.1" {
		t.Errorf("status version should follow the running leader, got %q", cluster.Status.Version)
	}
	for _, member := range h.members(cluster) {
		pod := h.pod(&member)
		if pod == nil || !strings.HasPrefix(pod.Spec.Containers[0].Image, "registry.k8s.io/etcd:3.7.1") {
			t.Errorf("member %s should run 3.7.1, got %v", member.Name, pod)
		}
	}
}

// A roll refused by the quorum precheck must not move the leader or write the
// new template into a member: the refused restart has no side effect.
func TestRollQuorumRefusalDoesNotMoveLeaderOrPatchTemplate(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	h.setLeader(cluster, "east-0")
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	ctx := context.Background()

	// A fourth voter listed by etcd belongs to a foreign EtcdMember: the
	// readiness gate leaves it alone, and because it does not answer there
	// are 3 answering voters out of 4, exactly a majority. Restarting the
	// stale leader east-0 would leave 2 answering out of 4, fewer than a
	// majority.
	template := mustTemplate(t, cluster)
	controlled := true
	foreign := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: "ConfigMap", Name: "someone", UID: "foreign",
				Controller: &controlled,
			}},
		},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: template},
	}
	if err := h.client.Create(ctx, foreign); err != nil {
		t.Fatalf("creating the foreign EtcdMember: %v", err)
	}
	foreign = h.storedMember(foreign)
	h.issueMemberCertificates(cluster, []etcdv1alpha1.EtcdMember{*foreign})
	h.protocol.mu.Lock()
	h.protocol.members = append(h.protocol.members, Member{
		ID: 9001, Name: "east-3", PeerURL: PeerURL(cluster, "east-3"),
		ClientURL: ClientURL(cluster, "east-3"), Ready: false, Version: "3.7.0",
	})
	h.protocol.mu.Unlock()
	controller := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel:    cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:     "east-3",
				etcdv1alpha1.EtcdMemberRoleLabel: etcdv1alpha1.EtcdRoleVoter,
			},
			Annotations: map[string]string{
				etcdv1alpha1.EtcdPodTemplateHashAnnotation: h.podTemplateHashOf(cluster, "east-3", template),
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: etcdv1alpha1.GroupVersion.String(), Kind: "EtcdMember",
				Name: foreign.Name, UID: foreign.UID, Controller: &controller,
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd", Image: "busybox"}}},
	}
	if err := h.client.Create(ctx, pod); err != nil {
		t.Fatalf("creating the Pod of the foreign EtcdMember: %v", err)
	}
	// Only the leader is stale: its spec carries an older Pod template than
	// the one the cluster renders now.
	victim := memberByName(t, members, "east-0").DeepCopy()
	stale := h.storedMember(victim)
	stale.Spec.PodTemplate = stale.Spec.PodTemplate.DeepCopy()
	stale.Spec.PodTemplate.Spec.Containers[0].Env = append(stale.Spec.PodTemplate.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "OLD_TEMPLATE", Value: "true"})
	if err := h.client.Update(ctx, stale); err != nil {
		t.Fatalf("making the template of %s stale: %v", victim.Name, err)
	}
	oldTemplate := stale.Spec.PodTemplate.DeepCopy()

	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.protocol.calls = nil
	h.counter.deletes = nil
	h.reconcile(cluster)

	if h.callCount("MoveLeader") != 0 {
		t.Errorf("a refused restart must not move the leader, got calls %v", h.callOrder())
	}
	stored := h.storedMember(victim)
	if !apiequality.Semantic.DeepEqual(oldTemplate, stored.Spec.PodTemplate) {
		t.Errorf("a refused restart must not patch the Pod template of %s, got %+v", victim.Name, stored.Spec.PodTemplate)
	}
}

// The arguments a user writes in the Pod template reach every member Pod, the
// operator's first and the user's after with the user's value where a flag
// is named twice; changing them rolls the members one at a time, followers
// first and the leader last.
func TestArgChangeRollsMembersOneByOneLeadersLast(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	h.setLeader(cluster, "east-1")
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{
		"--quota-backend-bytes", "1024",
		"--feature-gates=Example=true",
		"--experimental-initial-corrupt-check",
	}
	cluster = h.reupdate(cluster)
	h.counter.deletes = nil
	cluster, members := h.settle(cluster)
	for _, member := range members {
		pod := h.pod(&member)
		if pod == nil {
			t.Fatalf("member %s has no Pod", member.Name)
		}
		args := pod.Spec.Containers[0].Args
		joined := strings.Join(args, " ")
		for _, want := range []string{" --quota-backend-bytes 1024 ", " --feature-gates=Example=true ", " --experimental-initial-corrupt-check"} {
			if !strings.Contains(joined, want) {
				t.Errorf("the Pod of %s should carry %q, got %v", member.Name, strings.TrimSpace(want), args)
			}
		}
		if strings.Contains(joined, " --quota-backend-bytes 2147483648 ") {
			t.Errorf("the user's --quota-backend-bytes should replace the operator's in the Pod of %s, got %v", member.Name, args)
		}
		if args[0] != "--name" || args[1] != "$(POD_NAME)" {
			t.Errorf("the operator's args should stay first in the Pod of %s, got %v", member.Name, args)
		}
	}
	deleted := h.counter.deletedPods()
	if len(deleted) != 3 {
		t.Fatalf("all 3 Pods should be restarted once, got %v", deleted)
	}
	if deleted[len(deleted)-1] != "east-1" {
		t.Errorf("the leader east-1 should be restarted last, got order %v", deleted)
	}
	if h.callCount("MoveLeader") == 0 {
		t.Error("leadership should be moved before restarting the leader")
	}
	// A settled pass with the merged args in every member's template writes
	// nothing: overlaying what the members carry leaves it as it is.
	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a settled pass with user args should write nothing, made %d writes", h.counter.writes)
	}
}

// A roll moves one member at a time: the pass writes the Pod hash it wants on
// the token of one member, the member controller restarts that Pod and leaves
// the Pods of the other members alone.
func TestRollRestartsOnlyTheAuthorizedMember(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	uids := map[string]string{}
	for i := range members {
		pod := h.pod(&members[i])
		if pod == nil {
			t.Fatalf("member %s has no Pod", members[i].Name)
		}
		uids[members[i].Name] = string(pod.UID)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{"--quota-backend-bytes", "1024"}
	cluster = h.reupdate(cluster)
	h.counter.deletes = nil
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)

	deleted := h.counter.deletedPods()
	if len(deleted) != 1 {
		t.Fatalf("one pass should restart exactly one Pod, got %v", deleted)
	}
	restarted := h.storedMember(memberByName(t, h.members(cluster), deleted[0]))
	if got, want := memberToken(restarted), h.podTemplateHashOf(cluster, restarted.Name, restarted.Spec.PodTemplate); got != want {
		t.Errorf("the token of the restarted member should be the Pod hash the pass wants, got %q want %q", got, want)
	}
	pod := h.pod(restarted)
	if pod == nil || pod.Annotations[etcdv1alpha1.EtcdRestartAnnotation] != memberToken(restarted) {
		t.Errorf("the restarted Pod should carry the token of its member, got %+v", pod)
	}
	for name, uid := range uids {
		if name == deleted[0] {
			continue
		}
		if pod := h.pod(memberByName(t, h.members(cluster), name)); pod == nil || string(pod.UID) != uid {
			t.Errorf("the Pod of %s should not have been restarted, got %+v", name, pod)
		}
	}
}

// A member that already carries the token the roll wants is not asked again.
// A Pod may carry the token of its member and still be built from another
// hash than the pass computes: the pass keeps reporting the roll, and a pass
// that reports what it reported before writes nothing, the token included.
// The member is one a user created by hand: the roll of a member the operator
// manages rewrites its template on every pass, the roll of a manual member
// has the token as the only thing it could write.
func TestRollDoesNotPatchAMemberThatAlreadyCarriesTheToken(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	ctx := context.Background()
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: mustTemplate(t, cluster)},
	}
	if err := h.client.Create(ctx, manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, _ = h.settleMembers(cluster, 4)
	member := h.storedMember(manual)
	pod := h.pod(member)
	if pod == nil {
		t.Fatalf("member %s has no Pod", member.Name)
	}
	// The Pod carries the token of its member, yet was built from another
	// hash than the one the pass computes for the template of the member.
	token := h.podTemplateHashOf(cluster, member.Name, member.Spec.PodTemplate)
	base := member.DeepCopy()
	requestToken(member, token)
	if err := h.client.Patch(ctx, member, client.MergeFrom(base)); err != nil {
		t.Fatalf("writing the token of the member: %v", err)
	}
	podBase := pod.DeepCopy()
	setAnnotation(&pod.Annotations, etcdv1alpha1.EtcdRestartAnnotation, token)
	setAnnotation(&pod.Annotations, etcdv1alpha1.EtcdPodTemplateHashAnnotation, "another-template")
	if err := h.client.Patch(ctx, pod, client.MergeFrom(podBase)); err != nil {
		t.Fatalf("stamping the Pod with the token of its member: %v", err)
	}
	// The first pass reports the stale Pod as a roll in progress; the next
	// one has nothing new to say.
	h.reconcile(cluster)
	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a member that already carries its token should not be patched again, made %d writes", h.counter.writes)
	}
	if got := memberToken(h.storedMember(member)); got != token {
		t.Errorf("the token of the member should stay %q, got %q", token, got)
	}
}

// A renewed certificate is not a template change: the Secrets the Pod mounts
// change, so every member's Pod is out of date and is restarted one member at
// a time, while the template hash each member last answered under stays what
// it was.
func TestCertificateRotationRestartsOneMemberAtATimeAndKeepsTheTemplateHash(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 3)
	templates := map[string]string{}
	for i := range members {
		stored := h.storedMember(&members[i])
		hash, err := memberTemplateHash(cluster, stored, stored.Spec.PodTemplate)
		if err != nil {
			t.Fatalf("the Pod template of %s should render", stored.Name)
		}
		if !readyOnTemplate(stored, hash) {
			t.Fatalf("the member %s should have answered on its template, got %q", stored.Name, stored.Status.ReadyTemplateHash)
		}
		templates[stored.Name] = hash
	}
	// cert-manager renews the peer certificate of every member.
	for i := range members {
		secret := &corev1.Secret{}
		key := client.ObjectKey{Namespace: cluster.Namespace, Name: members[i].Name + peerSuffix}
		if err := h.client.Get(ctx, key, secret); err != nil {
			t.Fatalf("reading the peer Secret of %s: %v", members[i].Name, err)
		}
		base := secret.DeepCopy()
		secret.Data["tls.crt"] = []byte("a renewed peer certificate of " + members[i].Name)
		if err := h.client.Patch(ctx, secret, client.MergeFrom(base)); err != nil {
			t.Fatalf("renewing the peer certificate of %s: %v", members[i].Name, err)
		}
	}
	h.counter.deletes = nil
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	deleted := h.counter.deletedPods()
	if len(deleted) != 1 {
		t.Fatalf("a renewed certificate should restart one member per pass, got %v", deleted)
	}
	cluster, members = h.settle(cluster)
	restarted := len(h.counter.deletedPods())
	if restarted != 3 {
		t.Errorf("every member should be restarted once for the renewed certificate, got %d Pod deletes", restarted)
	}
	for i := range members {
		stored := h.storedMember(&members[i])
		hash, err := memberTemplateHash(cluster, stored, stored.Spec.PodTemplate)
		if err != nil {
			t.Fatalf("the Pod template of %s should render", stored.Name)
		}
		if hash != templates[stored.Name] {
			t.Errorf("a renewed certificate is not a template change: the template hash of %s should stay %q, got %q",
				stored.Name, templates[stored.Name], hash)
		}
		if !readyOnTemplate(stored, hash) {
			t.Errorf("the member %s should still be recorded as having answered on its template", stored.Name)
		}
		pod := h.pod(stored)
		if pod == nil || pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] !=
			h.podTemplateHashOf(cluster, stored.Name, stored.Spec.PodTemplate) {
			t.Errorf("the Pod of %s should be built from the renewed certificates, got %+v", stored.Name, pod)
		}
	}
}

// A template that tries to set a flag the operator owns is a permanent
// failure: the cluster reports the stable reason naming the flag, and the
// members, their Pods and their claims are left as they were.
func TestProtectedArgInTemplateIsRefusedWithoutChangingMembersOrPods(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{
		"--experimental-initial-corrupt-check",
		"--data-dir=/tmp/etcd",
		"--feature-gates=Example=true",
	}
	cluster = h.reupdate(cluster)
	before := h.versionsOf(cluster.Namespace)
	pods := map[string][]string{}
	for _, member := range h.members(cluster) {
		pods[member.Name] = h.pod(&member).Spec.Containers[0].Args
	}
	h.counter.writes = 0
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	ready := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != etcdv1alpha1.ReasonEtcdProtectedFlag {
		t.Fatalf("Ready should be False with reason %s, got %+v", etcdv1alpha1.ReasonEtcdProtectedFlag, ready)
	}
	if !strings.Contains(ready.Message, "--data-dir") {
		t.Errorf("the condition should name the offending flag --data-dir, got %q", ready.Message)
	}
	if cluster.Status.Phase != etcdv1alpha1.EtcdClusterPhaseFailed {
		t.Errorf("the phase should be Failed for a permanent template error, got %q", cluster.Status.Phase)
	}
	after := h.versionsOf(cluster.Namespace)
	for key, version := range before {
		if key == "EtcdCluster/"+cluster.Name || strings.HasPrefix(key, "Secret/") ||
			strings.HasPrefix(key, "Certificate/") || strings.HasPrefix(key, "Issuer/") ||
			strings.HasPrefix(key, "Service/") || strings.HasPrefix(key, "ConfigMap/") ||
			strings.HasPrefix(key, "PodDisruptionBudget/") || strings.HasPrefix(key, "Job/") ||
			strings.HasPrefix(key, "EtcdSnapshot/") {
			continue
		}
		if after[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s under a refused template", key, version, after[key])
		}
	}
	for name, want := range pods {
		if got := h.pod(memberByName(t, h.members(cluster), name)).Spec.Containers[0].Args; !slices.Equal(got, want) {
			t.Errorf("the Pod of %s should keep its args %v, got %v", name, want, got)
		}
	}
	for _, member := range h.members(cluster) {
		if member.Spec.PodTemplate.Spec.Containers[0].Args == nil {
			t.Errorf("member %s should keep its template", member.Name)
		}
	}
}

func TestDeletionWaitsForOtherFinalizersThenTearsDown(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	// A consumer holds the cluster with its own finalizer: the etcd cluster
	// keeps serving.
	cluster.Finalizers = append(cluster.Finalizers, "kcm.io/etcd-in-use")
	cluster = h.reupdate(cluster)
	if err := h.client.Delete(context.Background(), cluster); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.protocol.calls = nil
	h.reconcile(cluster)
	if len(h.members(cluster)) != 1 {
		t.Error("the member should stay while another finalizer holds the cluster")
	}
	if h.callCount("Remove") != 0 {
		t.Error("no etcd call should run while another finalizer holds the cluster")
	}
	// The consumer releases its finalizer; the next passes tear down.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Finalizers = []string{etcdv1alpha1.EtcdClusterFinalizer}
	cluster = h.reupdate(cluster)
	for range 30 {
		h.reconcile(cluster)
		h.gc(cluster.Namespace)
		err := h.client.Get(context.Background(), client.ObjectKeyFromObject(cluster), &etcdv1alpha1.EtcdCluster{})
		if apierrors.IsNotFound(err) {
			return
		}
		if err != nil {
			t.Fatalf("reading the EtcdCluster: %v", err)
		}
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	}
	t.Error("the EtcdCluster should be gone after deletion")
}

// Flags outside the protected list still reach every member Pod.
func TestUnprotectedArgInTemplateReachesMemberPods(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{
		"--feature-gates=Example=true",
		"--experimental-initial-corrupt-check",
	}
	cluster = h.reupdate(cluster)
	_, members := h.settle(cluster)
	for _, member := range members {
		pod := h.pod(&member)
		if pod == nil {
			t.Fatalf("member %s has no Pod", member.Name)
		}
		joined := strings.Join(pod.Spec.Containers[0].Args, " ")
		for _, want := range []string{"--feature-gates=Example=true", "--experimental-initial-corrupt-check"} {
			if !strings.Contains(joined, want) {
				t.Errorf("the Pod of %s should carry %q, got %v", member.Name, want, pod.Spec.Containers[0].Args)
			}
		}
	}
}

func TestPausedStopsMutationsButRefreshesStatus(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	cluster.Spec.Paused = true
	cluster.Spec.Version = "3.7.1"
	cluster.Spec.Replicas = 5
	cluster = h.reupdate(cluster)
	h.counter.deletes = nil
	h.counter.writes = 0
	h.resetProtocolCalls()
	dials := len(h.protocol.dials)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if opened, closed := len(h.protocol.dials)-dials, h.callCount("Close"); opened == 0 || closed != opened {
		t.Errorf("a paused pass should close every protocol client it opened, opened %d closed %d", opened, closed)
	}
	if len(h.members(cluster)) != 3 {
		t.Errorf("paused should not scale: got %d members", len(h.members(cluster)))
	}
	if deleted := h.counter.deletedPods(); len(deleted) != 0 {
		t.Errorf("paused should not restart Pods, deleted %v", deleted)
	}
	if ready := h.conditionOf(cluster, etcdv1alpha1.ConditionReady); ready == nil || ready.Status != metav1.ConditionTrue {
		t.Errorf("paused should still report the observed Ready state, got %+v", ready)
	}
}

func TestOrphanedMemberFinalizerIsReleased(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 1)
	member := members[0]
	// Remove the cluster's finalizer to mimic a cluster object that is gone,
	// then delete it while the member still carries its finalizer.
	stored := h.storedCluster(cluster.Namespace, cluster.Name)
	stored.Finalizers = nil
	stored = h.reupdate(stored)
	if err := h.client.Delete(context.Background(), stored); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	if err := h.client.Delete(context.Background(), &member); err != nil {
		t.Fatalf("deleting the EtcdMember: %v", err)
	}
	_, err := h.reconciler.Reconcile(context.Background(), requestFor(stored))
	if err != nil {
		t.Fatalf("reconciling the orphaned member: %v", err)
	}
	// The member's finalizer should be gone; in envtest the object is then
	// gone too.
	err = h.client.Get(context.Background(), client.ObjectKeyFromObject(&member), &etcdv1alpha1.EtcdMember{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("the orphaned EtcdMember should be gone, got %v", err)
	}
}

func requestFor(object client.Object) ctrl.Request {
	return ctrl.Request{NamespacedName: client.ObjectKeyFromObject(object)}
}

// A pass that cannot reach etcd keeps the members the last pass observed as
// they were: a transient Members failure (a member restarting) must not read
// as every member going down at once.
func TestMembersErrorKeepsLastKnownMemberStatus(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	before := slices.Clone(cluster.Status.Members)
	h.protocol.mu.Lock()
	h.protocol.failures["Members"] = errUnreachable
	h.protocol.mu.Unlock()
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if !slices.EqualFunc(before, cluster.Status.Members, func(a, b etcdv1alpha1.EtcdClusterMember) bool {
		return a.Name == b.Name && a.MemberID == b.MemberID && a.State == b.State &&
			a.Ready == b.Ready
	}) {
		t.Errorf("an unreachable etcd should keep the last observed members, before %+v got %+v", before, cluster.Status.Members)
	}
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Reason != etcdv1alpha1.ReasonEtcdUnavailable {
		t.Errorf("the cluster should report Unavailable, got %+v", condition)
	}
}

// When the membership cannot be listed (quorum lost), the known members are
// still probed: a Status RPC needs no quorum, so the status says which of
// them answer and QuorumAtRisk reflects it.
func TestMembersErrorStillProbesKnownMembers(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	leader := h.leaderName()
	down := map[string]bool{}
	for _, member := range cluster.Status.Members {
		if member.Name != leader {
			down[member.Name] = true
			h.setMemberReady(cluster, member.Name, false)
		}
	}
	h.protocol.mu.Lock()
	h.protocol.failures["Members"] = errUnreachable
	h.protocol.mu.Unlock()
	dials, closes := h.dialMark(), h.callCount("Close")
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	for _, member := range cluster.Status.Members {
		want := !down[member.Name]
		if member.Ready != want {
			t.Errorf("member %s Ready = %v, want %v", member.Name, member.Ready, want)
		}
	}
	if condition := h.conditionOf(cluster, etcdv1alpha1.ConditionQuorumAtRisk); condition == nil || condition.Status != metav1.ConditionTrue {
		t.Errorf("QuorumAtRisk should be True with one of three members answering, got %+v", condition)
	}
	// Every known member is probed over a connection dialed to its client
	// URL alone, at steady state the pooled one its last live pass left, and
	// every connection the pass dialed is released.
	var want []string
	for _, member := range cluster.Status.Members {
		want = append(want, ClientURL(cluster, member.Name))
	}
	slices.Sort(want)
	if got := h.probedDialsSince(dials); !slices.Equal(got, want) {
		t.Errorf("the fallback should probe every known member on a connection of its own, dialed %v, want %v", got, want)
	}
	if opened, released := h.dialMark()-dials, h.callCount("Close")-closes; opened != len(want)+1 || released != opened {
		t.Errorf("the fallback should dial the cluster once and every member once, and release each: opened %d, released %d", opened, released)
	}
}

// A listed member whose claim is being deleted is data loss: the repair must
// replace the member even though the Pod still mounts the claim (and the
// PVC protection finalizer keeps it alive until that Pod is deleted).
func TestListedMemberWithTerminatingClaimIsReplaced(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	victim := memberByName(t, members, "east-0")
	claim := h.claim(victim)
	if claim == nil {
		t.Fatal("east-0 has no claim")
	}
	claim.Finalizers = append(claim.Finalizers, "kubernetes.io/pvc-protection")
	if err := h.client.Update(context.Background(), claim); err != nil {
		t.Fatalf("adding the PVC protection finalizer: %v", err)
	}
	if err := h.client.Delete(context.Background(), claim); err != nil {
		t.Fatalf("deleting the claim: %v", err)
	}
	h.protocol.calls = nil
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	member := memberByName(t, h.members(cluster), "east-0")
	if member.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing && member.DeletionTimestamp.IsZero() {
		t.Fatalf("the member should be Replacing, got phase %q deleting %v (status %+v)",
			member.Status.Phase, !member.DeletionTimestamp.IsZero(), cluster.Status.Conditions)
	}
	if h.callCount("Remove") == 0 {
		t.Error("the member should have been removed from etcd")
	}
	// Once the old Pod and claim are gone the same ordinal comes back Ready.
	cluster, after := h.settle(cluster)
	if len(after) != 3 || !h.allReady(cluster) {
		t.Errorf("the cluster should settle Ready with 3 members, got %d members, status %+v", len(after), cluster.Status)
	}
	if h.claim(memberByName(t, after, "east-0")) == nil {
		t.Error("the replacement should have a new claim")
	}
}

// A one-member cluster whose Pod is rolled or gone has no quorum to answer
// with: the Pod of a member etcd listed before must come back even while
// etcd is unreachable, or the cluster could never answer again.
func TestKnownMemberPodIsRecreatedWhileEtcdIsUnreachable(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 1)
	seed := memberByName(t, members, "east-0")
	pod := h.pod(seed)
	if pod == nil {
		t.Fatal("the seed should have a Pod")
	}
	if err := h.client.Delete(context.Background(), pod, client.GracePeriodSeconds(0)); err != nil {
		t.Fatalf("deleting the seed Pod: %v", err)
	}
	// With the only member gone, etcd cannot list anything.
	h.protocol.mu.Lock()
	h.protocol.failures["Members"] = errUnreachable
	h.protocol.mu.Unlock()
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if h.pod(memberByName(t, h.members(cluster), "east-0")) == nil {
		t.Fatal("the Pod of the known member must be recreated while etcd is unreachable")
	}
	// Once etcd answers again the cluster settles.
	h.protocol.mu.Lock()
	delete(h.protocol.failures, "Members")
	h.protocol.mu.Unlock()
	cluster, after := h.settle(cluster)
	if len(after) != 1 || !h.allReady(cluster) {
		t.Errorf("the cluster should settle Ready with one member, got %+v", cluster.Status)
	}
}

func TestDeleteSecretsOnClusterDeletion(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	if err := h.client.Delete(context.Background(), cluster); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	for range 30 {
		h.reconcile(cluster)
		h.gc(cluster.Namespace)
		err := h.client.Get(context.Background(), client.ObjectKeyFromObject(cluster), &etcdv1alpha1.EtcdCluster{})
		if apierrors.IsNotFound(err) {
			break
		}
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	}
	for _, name := range []string{cluster.Name + caSuffix, cluster.Name + adminSuffix,
		cluster.Name + "-0" + peerSuffix, cluster.Name + "-0" + serverSuffix} {
		secret := &corev1.Secret{}
		err := h.client.Get(context.Background(), client.ObjectKey{Namespace: cluster.Namespace, Name: name}, secret)
		if !apierrors.IsNotFound(err) {
			t.Errorf("Secret %s should be deleted with the cluster, got %v", name, err)
		}
	}
}

// A desired etcd version a member cannot be rolled to — a downgrade or a
// jump of more than one minor — leaves every member's template and Pod as
// they are, reports UpgradeBlocked naming both versions, and leaves the
// cluster Ready serving the old members.
func TestIncompatibleVersionLeavesMembersUntouchedAndReportsUpgradeBlocked(t *testing.T) {
	for _, tc := range []struct{ name, version string }{
		{"downgrade", "3.6.0"},
		{"skip a minor", "3.9.0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			cluster, members := h.readyCluster("east", 3)
			before := map[string]*corev1.PodTemplateSpec{}
			beforeHashes := map[string]string{}
			for i := range members {
				before[members[i].Name] = members[i].Spec.PodTemplate.DeepCopy()
				// The hash the Pod carries now, of the version it runs. While
				// the upgrade is blocked the member controller renders the
				// desired state with the version the cluster asks for and
				// waits for the cluster controller, so the Pod keeps the hash
				// it had, not the one the blocked template would give it.
				beforeHashes[members[i].Name] = h.podTemplateHashOf(cluster, members[i].Name, members[i].Spec.PodTemplate)
			}
			cluster.Spec.Version = tc.version
			cluster = h.reupdate(cluster)
			h.counter.deletes = nil
			cluster, after := h.settle(cluster)
			if len(after) != 3 {
				t.Fatalf("the cluster should keep its 3 members, got %v", memberNames(after))
			}
			if template := mustTemplate(t, cluster); template.Spec.Containers[0].Image != Image(EtcdImageRepository, tc.version) {
				t.Errorf("the cluster's template should carry the image of the version it asks for, got %+v", template)
			}
			for i := range after {
				member := &after[i]
				if !apiequality.Semantic.DeepEqual(before[member.Name], member.Spec.PodTemplate) {
					t.Errorf("member %s should keep the template it runs, got %+v", member.Name, member.Spec.PodTemplate)
				}
				pod := h.pod(member)
				if pod == nil {
					t.Errorf("member %s should keep its Pod", member.Name)
					continue
				}
				if got, want := pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation], beforeHashes[member.Name]; got != want {
					t.Errorf("member %s: the Pod should still be the one it was, got %q want %q", member.Name, got, want)
				}
			}
			if deleted := h.counter.deletedPods(); len(deleted) != 0 {
				t.Errorf("no Pod should be restarted while the upgrade is blocked, deleted %v", deleted)
			}
			blocked := h.conditionOf(cluster, etcdv1alpha1.ConditionUpgradeBlocked)
			if blocked == nil || blocked.Status != metav1.ConditionTrue || blocked.Reason != etcdv1alpha1.ReasonVersionIncompatible {
				t.Fatalf("UpgradeBlocked should be True with VersionIncompatible, got %+v", blocked)
			}
			for _, version := range []string{tc.version, "3.7.0"} {
				if !strings.Contains(blocked.Message, version) {
					t.Errorf("the UpgradeBlocked message should name %s, got %q", version, blocked.Message)
				}
			}
			if ready := h.conditionOf(cluster, etcdv1alpha1.ConditionReady); ready == nil || ready.Status != metav1.ConditionTrue {
				t.Errorf("Ready should stay True serving the old members, got %+v", ready)
			}
			if !strings.Contains(strings.Join(h.events(), " "), etcdv1alpha1.ReasonVersionIncompatible) {
				t.Error("a blocked upgrade should record an event")
			}
		})
	}
}

// One minor version up is an etcd rolling upgrade: the members move to the
// desired template one per pass, and every Pod carries the hash of the
// template of its member.
func TestOneMinorUpgradeRollsMembersOneByOne(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	cluster.Spec.Version = "3.8.0"
	cluster = h.reupdate(cluster)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	moved := 0
	for _, member := range h.members(cluster) {
		if member.Spec.PodTemplate != nil && member.Spec.PodTemplate.Spec.Containers[0].Image == Image(EtcdImageRepository, "3.8.0") {
			moved++
		}
	}
	if moved != 1 {
		t.Errorf("one member should take the new template per pass, got %d", moved)
	}
	cluster, members := h.settle(cluster)
	for i := range members {
		member := &members[i]
		if member.Spec.PodTemplate == nil || member.Spec.PodTemplate.Spec.Containers[0].Image != Image(EtcdImageRepository, "3.8.0") {
			t.Errorf("member %s should run the one minor newer version, got %+v", member.Name, member.Spec.PodTemplate)
			continue
		}
		pod := h.pod(member)
		if pod == nil || pod.Spec.Containers[0].Image != Image(EtcdImageRepository, "3.8.0") {
			t.Errorf("member %s should run a Pod of 3.8.0, got %v", member.Name, pod)
			continue
		}
		if got, want := pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation], h.podTemplateHashOf(cluster, member.Name, member.Spec.PodTemplate); got != want {
			t.Errorf("member %s: the Pod hash annotation should be the hash of its template, got %q want %q", member.Name, got, want)
		}
	}
	blocked := h.conditionOf(cluster, etcdv1alpha1.ConditionUpgradeBlocked)
	if blocked == nil || blocked.Status != metav1.ConditionFalse || blocked.Reason != etcdv1alpha1.ReasonVersionsCompatible {
		t.Errorf("UpgradeBlocked should be False with VersionsCompatible, got %+v", blocked)
	}
}

// A scale up under a desired version the members cannot be rolled to waits:
// no member is created until the desired version is compatible again.
func TestScaleUpWaitsUnderAnIncompatibleVersion(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	cluster.Spec.Version = "3.6.0"
	cluster.Spec.Replicas = 5
	cluster = h.reupdate(cluster)
	for range 10 {
		h.reconcile(cluster)
		h.etcdTurn(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	}
	if got := len(h.members(cluster)); got != 3 {
		t.Errorf("no member should be created while the upgrade is blocked, got %d members", got)
	}
	blocked := h.conditionOf(cluster, etcdv1alpha1.ConditionUpgradeBlocked)
	if blocked == nil || blocked.Status != metav1.ConditionTrue || blocked.Reason != etcdv1alpha1.ReasonVersionIncompatible {
		t.Fatalf("UpgradeBlocked should be True with VersionIncompatible, got %+v", blocked)
	}
	// The desired version becomes one minor above what the members run: the
	// scale up goes on and the members roll to it.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.Version = "3.8.0"
	cluster = h.reupdate(cluster)
	cluster, members := h.settle(cluster)
	if len(members) != 5 {
		t.Fatalf("the cluster should scale to 5 members once the version is compatible, got %v", memberNames(members))
	}
	if blocked := h.conditionOf(cluster, etcdv1alpha1.ConditionUpgradeBlocked); blocked == nil || blocked.Status != metav1.ConditionFalse {
		t.Errorf("UpgradeBlocked should clear once the version is compatible, got %+v", blocked)
	}
}

// A user may create an EtcdMember by hand for a cluster: it joins as a
// learner and is promoted like any member, keeps the Pod template its own
// spec carries (a later edit of it restarts its Pod), is never rewritten to
// the cluster's template, is listed in status.endpoints and survives a
// scale-down that removes the members the operator owns.
func TestManualMemberKeepsItsOwnTemplateAndSurvivesScaleDown(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	ctx := context.Background()
	ownTemplate := mustTemplate(t, cluster)
	ownTemplate.Spec.Containers[0].Resources = corev1.ResourceRequirements{
		Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}}
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: ownTemplate},
	}
	if err := h.client.Create(ctx, manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, members := h.settleMembers(cluster, 4)
	if len(members) != 4 {
		t.Fatalf("the manual member should join the cluster, got %v", memberNames(members))
	}
	joined := h.storedMember(manual)
	if !apiequality.Semantic.DeepEqual(ownTemplate, joined.Spec.PodTemplate) {
		t.Errorf("the template of the manual member should be kept as its user set it, got %+v", joined.Spec.PodTemplate)
	}
	pod := h.pod(joined)
	if pod == nil || pod.Spec.Containers[0].Resources.Limits.Cpu().String() != "3" {
		t.Errorf("the Pod of the manual member should run with the resources of its own template, got %v", pod)
	} else if got, want := pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation], h.podTemplateHashOf(cluster, joined.Name, ownTemplate); got != want {
		t.Errorf("the Pod of the manual member should carry the hash of its own template, got %q want %q", got, want)
	}
	wantEndpoints := []string{ClientURL(cluster, "east-0"), ClientURL(cluster, "east-1"), ClientURL(cluster, "east-2"), ClientURL(cluster, "east-3")}
	if !slices.Equal(cluster.Status.Endpoints, wantEndpoints) {
		t.Errorf("status.endpoints should list the manual member too, want %v, got %v", wantEndpoints, cluster.Status.Endpoints)
	}

	// A user edit of the manual member's template restarts its Pod from it.
	edited := joined.DeepCopy()
	edited.Spec.PodTemplate = ownTemplate.DeepCopy()
	edited.Spec.PodTemplate.Spec.Containers[0].Resources = corev1.ResourceRequirements{
		Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}}
	if err := h.client.Update(ctx, edited); err != nil {
		t.Fatalf("editing the manual member: %v", err)
	}
	cluster, _ = h.settleMembers(cluster, 4)
	joined = h.storedMember(manual)
	if !apiequality.Semantic.DeepEqual(edited.Spec.PodTemplate, joined.Spec.PodTemplate) {
		t.Errorf("the edited template of the manual member should be kept, got %+v", joined.Spec.PodTemplate)
	}
	pod = h.pod(joined)
	if pod == nil || pod.Spec.Containers[0].Resources.Limits.Cpu().String() != "4" {
		t.Errorf("the Pod of the manual member should be restarted from the edited template, got %v", pod)
	} else if got, want := pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation], h.podTemplateHashOf(cluster, joined.Name, joined.Spec.PodTemplate); got != want {
		t.Errorf("the Pod of the manual member should carry the hash of the edited template, got %q want %q", got, want)
	}

	// Scaling down to one member removes the members the operator owns and
	// keeps the manual one.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.Replicas = 1
	cluster = h.reupdate(cluster)
	cluster, members = h.settleMembers(cluster, 2)
	if got := memberNames(members); !slices.Equal(got, []string{"east-0", "east-3"}) {
		t.Fatalf("scale-down should keep east-0 and the manual east-3, got %v", got)
	}
	if !apiequality.Semantic.DeepEqual(edited.Spec.PodTemplate, h.storedMember(manual).Spec.PodTemplate) {
		t.Error("scale-down should not rewrite the manual member's template")
	}
	wantEndpoints = []string{ClientURL(cluster, "east-0"), ClientURL(cluster, "east-3")}
	if !slices.Equal(cluster.Status.Endpoints, wantEndpoints) {
		t.Errorf("status.endpoints after scale-down, want %v, got %v", wantEndpoints, cluster.Status.Endpoints)
	}
}

// Cluster-level etcd args reach a manual member's Pod without rewriting the
// manual member's own template, and changing the cluster args rolls the
// manual member's Pod.
func TestClusterArgsReachAndRollManualMember(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	ctx := context.Background()
	own := cluster.Spec.PodTemplate.DeepCopy()
	own.Spec.Containers[0].Args = []string{"--logger", "zap"}
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-3", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: own},
	}
	if err := h.client.Create(ctx, manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, _ = h.settleMembers(cluster, 4)
	joined := h.storedMember(manual)
	pod := h.pod(joined)
	if pod == nil {
		t.Fatal("the manual member should have a Pod")
	}
	joinedArgs := " " + strings.Join(pod.Spec.Containers[0].Args, " ") + " "
	if !strings.Contains(joinedArgs, " --logger zap ") {
		t.Errorf("the manual member's Pod should carry its own arg, got %v", pod.Spec.Containers[0].Args)
	}
	beforeUID := pod.UID

	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{
		"--quota-backend-bytes", "1024",
		"--log-level=debug",
	}
	cluster = h.reupdate(cluster)
	h.settleMembers(cluster, 4)
	joined = h.storedMember(manual)
	if !apiequality.Semantic.DeepEqual(own, joined.Spec.PodTemplate) {
		t.Errorf("the manual member's template should stay the user's own, got %+v", joined.Spec.PodTemplate)
	}
	pod = h.pod(joined)
	if pod == nil {
		t.Fatal("the manual member should have a Pod after the cluster args change")
	}
	if pod.UID == beforeUID {
		t.Error("changing the cluster args should roll the manual member's Pod")
	}
	joinedArgs = " " + strings.Join(pod.Spec.Containers[0].Args, " ") + " "
	for _, want := range []string{" --quota-backend-bytes 1024 ", " --log-level=debug ", " --logger zap "} {
		if !strings.Contains(joinedArgs, want) {
			t.Errorf("the manual member's Pod should carry %q, got %v", strings.TrimSpace(want), pod.Spec.Containers[0].Args)
		}
	}
	if strings.Contains(joinedArgs, "--quota-backend-bytes 2147483648") {
		t.Errorf("the cluster's --quota-backend-bytes should replace the operator's, got %v", pod.Spec.Containers[0].Args)
	}
}

// A protected flag in a member-level template is reported on the cluster with
// the stable ProtectedFlag condition naming the flag, not swallowed by the
// member controller.
func TestProtectedArgInManualMemberTemplateIsReportedOnTheCluster(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	ctx := context.Background()
	own := mustTemplate(t, cluster)
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-1", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: own},
	}
	if err := h.client.Create(ctx, manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, _ = h.settleMembers(cluster, 2)
	joined := h.storedMember(manual)
	pod := h.pod(joined)
	if pod == nil {
		t.Fatal("the manual member should have a Pod")
	}
	podUID := pod.UID

	joined.Spec.PodTemplate.Spec.Containers[0].Args = []string{"--data-dir=/tmp/etcd"}
	if err := h.client.Update(ctx, joined); err != nil {
		t.Fatalf("editing the manual member's template: %v", err)
	}
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	ready := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != etcdv1alpha1.ReasonEtcdProtectedFlag {
		t.Fatalf("Ready should be False with reason %s, got %+v", etcdv1alpha1.ReasonEtcdProtectedFlag, ready)
	}
	if !strings.Contains(ready.Message, "--data-dir") {
		t.Errorf("the condition should name the offending flag --data-dir, got %q", ready.Message)
	}
	if got := h.pod(h.storedMember(manual)); got == nil || got.UID != podUID {
		t.Errorf("the manual member's Pod should be left as it was, got %+v", got)
	}
}

// A member a user created by hand without a template is handed the template
// the cluster renders once, and joins with it.
func TestManualMemberWithoutATemplateTakesTheClusterTemplate(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	ctx := context.Background()
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-1", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
	}
	if err := h.client.Create(ctx, manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, members := h.settleMembers(cluster, 2)
	if len(members) != 2 {
		t.Fatalf("the manual member should join the cluster, got %v", memberNames(members))
	}
	joined := h.storedMember(manual)
	if !apiequality.Semantic.DeepEqual(mustTemplate(t, cluster), joined.Spec.PodTemplate) {
		t.Errorf("a manual member without a template should take the template the cluster renders, got %+v", joined.Spec.PodTemplate)
	}
	wantEndpoints := []string{ClientURL(cluster, "east-0"), ClientURL(cluster, "east-1")}
	if !slices.Equal(cluster.Status.Endpoints, wantEndpoints) {
		t.Errorf("status.endpoints should list the manual member, want %v, got %v", wantEndpoints, cluster.Status.Endpoints)
	}
}

// A permanent refusal by the API server when the operator creates an
// EtcdMember is a condition on the cluster, not an error returned to the
// queue: no retry fixes a forbidden or invalid Create. Both places that
// create a member report it the same way: the seed of an empty cluster, and
// a scale-up.
func TestAPermanentMemberCreateFailureIsAConditionOnTheCluster(t *testing.T) {
	refused := apierrors.NewForbidden(
		schema.GroupResource{Group: etcdv1alpha1.GroupVersion.Group, Resource: "etcdmembers"}, "etcdmembers",
		errors.New("cannot create resource \"etcdmembers\""))
	for _, tc := range []struct {
		name string
		seed bool
	}{
		{name: "the seed of a new cluster", seed: true},
		{name: "a member a scale-up adds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			var cluster *etcdv1alpha1.EtcdCluster
			var member string
			if tc.seed {
				cluster = h.createCluster(objectName(t), `{"version": "3.7.0", "replicas": 3}`)
				member = MemberName(cluster, 0)
			} else {
				cluster, _ = h.readyCluster(objectName(t), 3)
				member = MemberName(cluster, 3)
				cluster.Spec.Replicas = 5
				if err := h.client.Update(ctx, cluster); err != nil {
					t.Fatalf("raising spec.replicas to 5: %v", err)
				}
			}
			c := interceptor.NewClient(newDirectClient(t, interceptor.Funcs{}), interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*etcdv1alpha1.EtcdMember); ok && obj.GetName() == member {
						return refused
					}
					return c.Create(ctx, obj, opts...)
				},
			})
			h.reconciler.Client = c
			h.reconciler.PKI = c
			result, err := h.reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
			if err != nil {
				t.Fatalf("a permanent Create refusal is a condition, not an error: %v", err)
			}
			stored := h.storedCluster(cluster.Namespace, cluster.Name)
			ready := h.conditionOf(stored, etcdv1alpha1.ConditionReady)
			if stored.Status.Phase != etcdv1alpha1.EtcdClusterPhaseFailed || ready == nil ||
				ready.Status != metav1.ConditionFalse || ready.Reason != etcdv1alpha1.ReasonEtcdProvisioningFailed ||
				!strings.Contains(ready.Message, member) {
				t.Errorf("want phase Failed and Ready=False/%s naming %s, got phase %q and %+v",
					etcdv1alpha1.ReasonEtcdProvisioningFailed, member, stored.Status.Phase, ready)
			}
			if result.RequeueAfter != retryDelay {
				t.Errorf("want a requeue after %v, got %+v", retryDelay, result)
			}
		})
	}
}

// setClockable is used by tests that script an unready member.
var _ = fmt.Sprintf
