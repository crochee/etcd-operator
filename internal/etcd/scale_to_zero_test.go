package etcd

import (
	"context"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The tests in this file pin scaling an EtcdCluster to zero: the last
// operator-managed member's data claim is re-parented to the EtcdCluster and
// marked retained before the member is stopped without a protocol
// MemberRemove, the member controller cleans up everything but that claim,
// and the cluster reports the retained claim and a dedicated reason.

// scaleToZero drives the reconciler, the kubelet and the etcd stand-in until
// the cluster has no member left and reports it is scaled to zero.
func (h *harness) scaleToZero(cluster *etcdv1alpha1.EtcdCluster) *etcdv1alpha1.EtcdCluster {
	h.t.Helper()
	for range 300 {
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		h.etcdTurn(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		if len(h.members(cluster)) != 0 || len(cluster.Status.Members) != 0 {
			continue
		}
		condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
		if condition != nil && condition.Status == metav1.ConditionFalse && condition.Reason == etcdv1alpha1.ReasonEtcdScaledToZero {
			return cluster
		}
	}
	h.t.Fatalf("EtcdCluster %s never settled at zero members; status %+v, members %v",
		cluster.Name, cluster.Status, memberNames(h.members(cluster)))
	return nil
}

// claimsIn lists every claim of the namespace, by name.
func (h *harness) claimsIn(namespace string) []corev1.PersistentVolumeClaim {
	h.t.Helper()
	var claims corev1.PersistentVolumeClaimList
	if err := h.client.List(context.Background(), &claims, client.InNamespace(namespace)); err != nil {
		h.t.Fatalf("listing the claims of %s: %v", namespace, err)
	}
	slices.SortFunc(claims.Items, func(a, b corev1.PersistentVolumeClaim) int { return strings.Compare(a.Name, b.Name) })
	return claims.Items
}

// podsIn lists every Pod of the namespace, by name.
func (h *harness) podsIn(namespace string) []corev1.Pod {
	h.t.Helper()
	var pods corev1.PodList
	if err := h.client.List(context.Background(), &pods, client.InNamespace(namespace)); err != nil {
		h.t.Fatalf("listing the Pods of %s: %v", namespace, err)
	}
	return pods.Items
}

// claimNamed reads the claim called name, nil when it is gone.
func (h *harness) claimNamed(namespace, name string) *corev1.PersistentVolumeClaim {
	h.t.Helper()
	claim := &corev1.PersistentVolumeClaim{}
	err := h.client.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, claim)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		h.t.Fatalf("reading the claim %s/%s: %v", namespace, name, err)
	}
	return claim
}

func claimNames(claims []corev1.PersistentVolumeClaim) []string {
	names := make([]string, 0, len(claims))
	for _, claim := range claims {
		names = append(names, claim.Name)
	}
	return names
}

// A scale down from three members to zero keeps the data claim of the last
// member only: it is owned by the EtcdCluster and carries the retention
// marker, the other members and claims are gone, and the status names the
// claim with the dedicated scaled-to-zero reason. A settled pass writes
// nothing.
func TestScaleToZeroRetainsLastMembersDataClaim(t *testing.T) {
	h := newHarness(t)
	cluster := h.createCluster("east", `{"version": "3.7.0", "replicas": 3, "volumeClaimTemplates": [
		{"name": "data", "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}},
		{"name": "extra", "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "1Gi"}}}}]}`)
	cluster, members := h.settle(cluster)
	if len(members) != 3 {
		t.Fatalf("the cluster should have 3 members, got %v", memberNames(members))
	}
	if got := len(h.claimsIn(cluster.Namespace)); got != 6 {
		t.Fatalf("every member should have its data and extra claims, got %d claims", got)
	}
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)
	cluster = h.scaleToZero(cluster)

	if got := len(h.members(cluster)); got != 0 {
		t.Errorf("no EtcdMember should be left, got %d", got)
	}
	if pods := h.podsIn(cluster.Namespace); len(pods) != 0 {
		t.Errorf("no Pod should be left, got %d", len(pods))
	}
	claims := h.claimsIn(cluster.Namespace)
	if len(claims) != 1 || claims[0].Name != "data-east-0" {
		t.Fatalf("only the last member's data claim should be left, got %v", claimNames(claims))
	}
	claim := claims[0]
	if !metav1.IsControlledBy(&claim, cluster) {
		t.Errorf("the retained claim should be controlled by the EtcdCluster, got %+v", metav1.GetControllerOf(&claim))
	}
	if owner := metav1.GetControllerOf(&claim); owner == nil || owner.Kind != "EtcdCluster" || owner.Name != cluster.Name {
		t.Errorf("the retained claim's controller should be the EtcdCluster, got %+v", owner)
	}
	if claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "true" {
		t.Errorf("the retained claim should carry the retention marker, got labels %v", claim.Labels)
	}
	if claim.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name || claim.Labels[etcdv1alpha1.EtcdMemberLabel] != "east-0" {
		t.Errorf("the retained claim should keep its cluster and member labels, got %v", claim.Labels)
	}
	if cluster.Status.RetainedDataClaim != "data-east-0" {
		t.Errorf("status.retainedDataClaim should name the retained claim, got %q", cluster.Status.RetainedDataClaim)
	}
	if len(cluster.Status.Members) != 0 || len(cluster.Status.Endpoints) != 0 {
		t.Errorf("status should report no members and no endpoints, got %+v", cluster.Status)
	}
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdScaledToZero {
		t.Errorf("Ready should be False with %s, got %+v", etcdv1alpha1.ReasonEtcdScaledToZero, condition)
	}
	// The earlier removals of east-2 and east-1 went through the protocol;
	// east-0 was stopped without a MemberRemove.
	if got := h.callCount("Remove"); got != 2 {
		t.Errorf("two members should have been removed through the protocol, got %d Remove calls", got)
	}
	h.protocol.mu.Lock()
	listed := slices.Clone(h.protocol.members)
	h.protocol.mu.Unlock()
	if !slices.ContainsFunc(listed, func(member Member) bool { return member.PeerURL == PeerURL(cluster, "east-0") }) {
		t.Error("the retained member should still be listed by etcd: no MemberRemove was issued for it")
	}

	before := h.versionsOf(cluster.Namespace)
	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a settled scale-to-zero pass should write nothing, made %d writes", h.counter.writes)
	}
	after := h.versionsOf(cluster.Namespace)
	for key, version := range before {
		if after[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s on a settled pass", key, version, after[key])
		}
	}
}

// Scaling one member to zero retains its data claim in one pass and stops
// the member in the next: no protocol MemberRemove is ever called, and the
// member controller deletes the Pod and every claim but the retained one.
func TestScaleToZeroStopsLastMemberWithoutProtocolRemove(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 1)
	last := memberByName(t, members, "east-0")
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)

	// First pass: the data claim moves to the EtcdCluster and is marked
	// retained; the member and its Pod stay running.
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	stored := h.members(cluster)
	if len(stored) != 1 || stored[0].Name != "east-0" {
		t.Fatalf("the member should stay after the retention pass, got %v", memberNames(stored))
	}
	if !stored[0].DeletionTimestamp.IsZero() {
		t.Error("the member should not be deleted in the retention pass")
	}
	if pod := h.pod(&stored[0]); pod == nil {
		t.Error("the Pod should stay in the retention pass")
	}
	claim := h.claimNamed(cluster.Namespace, "data-east-0")
	if claim == nil {
		t.Fatal("the data claim should still exist")
	}
	if !metav1.IsControlledBy(claim, cluster) {
		t.Errorf("the data claim should move to the EtcdCluster, got %+v", metav1.GetControllerOf(claim))
	}
	if claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "true" {
		t.Errorf("the data claim should be marked retained, got labels %v", claim.Labels)
	}
	if cluster.Status.RetainedDataClaim != "data-east-0" {
		t.Errorf("status.retainedDataClaim should name the retained claim, got %q", cluster.Status.RetainedDataClaim)
	}
	if h.callCount("Remove") != 0 {
		t.Errorf("no MemberRemove should be called, got %d", h.callCount("Remove"))
	}

	// Next passes: the member is stopped and cleaned up.
	cluster = h.scaleToZero(cluster)
	if h.callCount("Remove") != 0 {
		t.Errorf("the last member's stopping must not call MemberRemove, got %d Remove calls", h.callCount("Remove"))
	}
	if got := len(h.members(cluster)); got != 0 {
		t.Errorf("the EtcdMember should be gone, got %d", got)
	}
	if got := len(h.podsIn(cluster.Namespace)); got != 0 {
		t.Errorf("the Pod should be gone, got %d", got)
	}
	claims := h.claimsIn(cluster.Namespace)
	if len(claims) != 1 || claims[0].Name != "data-east-0" {
		t.Fatalf("only the retained data claim should be left, got %v", claimNames(claims))
	}
	if claim := h.claimNamed(cluster.Namespace, "data-east-0"); claim == nil || !metav1.IsControlledBy(claim, cluster) {
		t.Errorf("the data claim should stay owned by the EtcdCluster, got %+v", claim)
	} else if claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "true" {
		t.Errorf("the retained claim should keep the marker, got labels %v", claim.Labels)
	}
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdScaledToZero {
		t.Errorf("Ready should be False with %s, got %+v", etcdv1alpha1.ReasonEtcdScaledToZero, condition)
	}
	if want := dataClaimName(last); cluster.Status.RetainedDataClaim != want {
		t.Errorf("status.retainedDataClaim should be %q, got %q", want, cluster.Status.RetainedDataClaim)
	}
}

// A cluster created with replicas 0 runs no member at all and reports the
// dedicated scaled-to-zero reason without retaining anything; a settled pass
// writes nothing.
func TestClusterCreatedAtZeroMembersReportsScaledToZero(t *testing.T) {
	h := newHarness(t)
	cluster := h.createCluster("east", `{"version": "3.7.0", "replicas": 0}`)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if len(h.members(cluster)) != 0 || len(h.podsIn(cluster.Namespace)) != 0 || len(h.claimsIn(cluster.Namespace)) != 0 {
		t.Errorf("a cluster created at replicas 0 should run no member, got members %v, pods %d, claims %d",
			memberNames(h.members(cluster)), len(h.podsIn(cluster.Namespace)), len(h.claimsIn(cluster.Namespace)))
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("nothing should be retained, got %q", cluster.Status.RetainedDataClaim)
	}
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdScaledToZero {
		t.Errorf("Ready should be False with %s, got %+v", etcdv1alpha1.ReasonEtcdScaledToZero, condition)
	}
	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a settled zero-member pass should write nothing, made %d writes", h.counter.writes)
	}
}

// Scaling to a non-zero replica count keeps nothing: the surviving member
// still owns its claim, no claim carries the retention marker, and the
// cluster reports the ordinary MembersReady reason.
func TestScaleToPositiveReplicasRetainsNoClaim(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	cluster.Spec.Replicas = 1
	cluster = h.reupdate(cluster)
	cluster, members := h.settle(cluster)
	if len(members) != 1 || members[0].Name != "east-0" {
		t.Fatalf("scale-down should leave east-0, got %v", memberNames(members))
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("scaling to one member should retain nothing, got %q", cluster.Status.RetainedDataClaim)
	}
	claims := h.claimsIn(cluster.Namespace)
	if len(claims) != 1 || claims[0].Name != "data-east-0" {
		t.Fatalf("only east-0's data claim should be left, got %v", claimNames(claims))
	}
	if !metav1.IsControlledBy(&claims[0], &members[0]) {
		t.Errorf("the surviving claim should stay owned by its EtcdMember, got %+v", metav1.GetControllerOf(&claims[0]))
	}
	if claims[0].Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "" {
		t.Errorf("no claim should carry the retention marker, got labels %v", claims[0].Labels)
	}
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != etcdv1alpha1.ReasonEtcdMembersReady {
		t.Errorf("Ready should be True with MembersReady, got %+v", condition)
	}
}

// A user's hand-made EtcdMember is not sized by spec.replicas and is never
// removed to scale down: with replicas 0 it stays in etcd with its Pod and
// claims, the managed member goes without retaining anything (the manual
// member keeps the cluster serving), and the cluster reports it Ready.
func TestManualMemberSurvivesScaleToZeroWithoutRetention(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	manual := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "east-1", Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
	}
	if err := h.client.Create(context.Background(), manual); err != nil {
		t.Fatalf("creating the manual EtcdMember: %v", err)
	}
	cluster, members := h.settleMembers(cluster, 2)
	if len(members) != 2 {
		t.Fatalf("the manual member should join the cluster, got %v", memberNames(members))
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)
	for range 300 {
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		h.etcdTurn(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		members = h.members(cluster)
		if len(members) != 1 || members[0].Name != "east-1" || len(cluster.Status.Members) != 1 {
			continue
		}
		if condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady); condition != nil && condition.Status == metav1.ConditionTrue {
			break
		}
	}
	if len(members) != 1 || members[0].Name != "east-1" {
		t.Fatalf("only the manual member should remain, got %v", memberNames(members))
	}
	if !h.storedMember(memberByName(t, members, "east-1")).DeletionTimestamp.IsZero() {
		t.Error("the manual member must not be deleted to scale down")
	}
	if pod := h.pod(memberByName(t, members, "east-1")); pod == nil {
		t.Error("the Pod of the manual member should survive")
	}
	if claim := h.claimNamed(cluster.Namespace, "data-east-1"); claim == nil || !metav1.IsControlledBy(claim, memberByName(t, members, "east-1")) {
		t.Errorf("the claim of the manual member should stay its own, got %+v", claim)
	} else if claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "" {
		t.Errorf("the manual member's claim must not carry the retention marker, got %v", claim.Labels)
	}
	if claim := h.claimNamed(cluster.Namespace, "data-east-0"); claim != nil {
		t.Errorf("the managed member's claim should be gone, got %s", claim.Name)
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("no data claim should be retained while a manual member keeps the cluster, got %q", cluster.Status.RetainedDataClaim)
	}
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != etcdv1alpha1.ReasonEtcdMembersReady {
		t.Errorf("Ready should be True with MembersReady, got %+v", condition)
	}
}

// When the etcd cluster does not answer, scaling the last member to zero is
// refused: the claim is not moved or marked, the member and its Pod stay,
// no MemberRemove is called, and the cluster reports it is unavailable.
func TestScaleToZeroRefusedWhenEtcdUnreachable(t *testing.T) {
	for _, method := range []string{"Dial", "Members"} {
		t.Run(method, func(t *testing.T) {
			h := newHarness(t)
			cluster, members := h.readyCluster("east", 1)
			last := memberByName(t, members, "east-0")
			cluster = h.storedCluster(cluster.Namespace, cluster.Name)
			cluster.Spec.Replicas = 0
			cluster = h.reupdate(cluster)
			claimBefore := h.claim(last).ResourceVersion
			podBefore := h.pod(last).ResourceVersion
			h.protocol.mu.Lock()
			h.protocol.failures[method] = errUnreachable
			h.protocol.mu.Unlock()
			h.protocol.calls = nil
			for range 2 {
				h.reconcile(cluster)
			}
			cluster = h.storedCluster(cluster.Namespace, cluster.Name)
			if h.callCount("Remove") != 0 {
				t.Errorf("no MemberRemove should be called while etcd is unreachable, got %d", h.callCount("Remove"))
			}
			stored := h.storedMember(last)
			if !stored.DeletionTimestamp.IsZero() {
				t.Error("the last member must not be deleted while etcd is unreachable")
			}
			if pod := h.pod(stored); pod == nil {
				t.Error("the Pod of the last member must stay while etcd is unreachable")
			} else if pod.ResourceVersion != podBefore {
				t.Errorf("the Pod should not be written while etcd is unreachable, got resourceVersion %s want %s", pod.ResourceVersion, podBefore)
			}
			claim := h.claimNamed(cluster.Namespace, "data-east-0")
			if claim == nil {
				t.Fatal("the data claim must stay")
			}
			if claim.ResourceVersion != claimBefore {
				t.Errorf("the data claim should not be written while etcd is unreachable, got resourceVersion %s want %s", claim.ResourceVersion, claimBefore)
			}
			if metav1.IsControlledBy(claim, cluster) {
				t.Error("the data claim must not move to the EtcdCluster while etcd is unreachable")
			}
			if claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "" {
				t.Errorf("the data claim must not be marked retained while etcd is unreachable, got labels %v", claim.Labels)
			}
			if cluster.Status.RetainedDataClaim != "" {
				t.Errorf("status.retainedDataClaim should be empty, got %q", cluster.Status.RetainedDataClaim)
			}
			condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
			if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdUnavailable {
				t.Errorf("Ready should be False with %s, got %+v", etcdv1alpha1.ReasonEtcdUnavailable, condition)
			}
		})
	}
}

// When the last member is not an answering voter, scaling to zero is
// refused: no claim moves or is marked, the member and its Pod stay, no
// MemberRemove is called, and the cluster reports a condition.
func TestScaleToZeroRefusedWhenLastMemberIsNotAHealthyVoter(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 1)
	last := memberByName(t, members, "east-0")
	h.setMemberReady(cluster, "east-0", false)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)
	claimBefore := h.claim(last).ResourceVersion
	podBefore := h.pod(last).ResourceVersion
	h.protocol.calls = nil
	for range 2 {
		h.reconcile(cluster)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if h.callCount("Remove") != 0 {
		t.Errorf("no MemberRemove should be called for an unhealthy last member, got %d", h.callCount("Remove"))
	}
	stored := h.storedMember(last)
	if !stored.DeletionTimestamp.IsZero() {
		t.Error("the unhealthy last member must not be deleted")
	}
	if pod := h.pod(stored); pod == nil {
		t.Error("the Pod of the unhealthy last member must stay")
	} else if pod.ResourceVersion != podBefore {
		t.Errorf("the Pod should not be written, got resourceVersion %s want %s", pod.ResourceVersion, podBefore)
	}
	claim := h.claimNamed(cluster.Namespace, "data-east-0")
	if claim == nil {
		t.Fatal("the data claim must stay")
	}
	if claim.ResourceVersion != claimBefore {
		t.Errorf("the data claim should not be written, got resourceVersion %s want %s", claim.ResourceVersion, claimBefore)
	}
	if metav1.IsControlledBy(claim, cluster) || claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "" {
		t.Errorf("the data claim must not be retained, got owner %+v labels %v", metav1.GetControllerOf(claim), claim.Labels)
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should be empty, got %q", cluster.Status.RetainedDataClaim)
	}
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Status != metav1.ConditionFalse {
		t.Errorf("Ready should be False with a condition, got %+v", condition)
	}
}

// retainDataClaim moves a claim from its EtcdMember to the EtcdCluster and
// marks it retained, keeping the rest of its labels; a claim already
// retained is left untouched.
func TestRetainDataClaimIsIdempotent(t *testing.T) {
	cluster := testCluster()
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
		Name: "events-0", Namespace: cluster.Namespace, UID: types.UID("22222222-2222-2222-2222-222222222222")}}
	claim, err := MemberClaim(cluster, member, cluster.Spec.VolumeClaimTemplates[0], testScheme)
	if err != nil {
		t.Fatalf("building the claim: %v", err)
	}
	if retainedDataClaim(cluster, claim) {
		t.Fatal("a fresh claim should not be retained")
	}
	changed, err := retainDataClaim(cluster, claim, testScheme)
	if err != nil {
		t.Fatalf("retaining the claim: %v", err)
	}
	if !changed {
		t.Error("retaining a fresh claim should report a change")
	}
	if !metav1.IsControlledBy(claim, cluster) {
		t.Errorf("the retained claim should be controlled by the EtcdCluster, got %+v", metav1.GetControllerOf(claim))
	}
	if owner := metav1.GetControllerOf(claim); owner == nil || owner.Kind != "EtcdCluster" || owner.UID != cluster.UID {
		t.Errorf("the controller owner should be the EtcdCluster, got %+v", owner)
	}
	if claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "true" {
		t.Errorf("the claim should carry the retention marker, got labels %v", claim.Labels)
	}
	if claim.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name || claim.Labels[etcdv1alpha1.EtcdMemberLabel] != member.Name {
		t.Errorf("the claim should keep its cluster and member labels, got %v", claim.Labels)
	}
	if !retainedDataClaim(cluster, claim) {
		t.Error("the claim should report retained")
	}
	before := claim.DeepCopy()
	changed, err = retainDataClaim(cluster, claim, testScheme)
	if err != nil {
		t.Fatalf("retaining the claim again: %v", err)
	}
	if changed {
		t.Error("retaining an already retained claim should report no change")
	}
	if !apiequality.Semantic.DeepEqual(before, claim) {
		t.Errorf("an already retained claim should not be touched, got %+v want %+v", claim, before)
	}
}
