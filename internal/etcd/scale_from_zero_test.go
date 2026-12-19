package etcd

import (
	"context"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// resetProtocolCalls forgets the protocol calls made so far.
func (h *harness) resetProtocolCalls() {
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	h.protocol.calls = nil
}

// podEnv returns the value of the named environment variable of the etcd
// container of pod.
func podEnv(pod *corev1.Pod, name string) string {
	for _, container := range pod.Spec.Containers {
		if container.Name != etcdContainerName {
			continue
		}
		for _, env := range container.Env {
			if env.Name == name {
				return env.Value
			}
		}
	}
	return ""
}

// podClaim returns the claim name the named volume of pod mounts.
func podClaim(pod *corev1.Pod, volume string) string {
	for _, v := range pod.Spec.Volumes {
		if v.Name != volume {
			continue
		}
		if v.PersistentVolumeClaim != nil {
			return v.PersistentVolumeClaim.ClaimName
		}
	}
	return ""
}

// Scaling from zero back to one recreates the member named by the retained
// claim, starts its Pod on the retained data claim without creating a fresh
// claim, never calls MemberAddAsLearner for it, and once it answers as a
// healthy voter returns the claim to the member and clears the retention
// marker and status. A settled pass writes nothing.
func TestScaleUpFromZeroResumesRetainedMember(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 1)
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)
	cluster = h.scaleToZero(cluster)
	before := h.claimNamed(cluster.Namespace, "data-east-0")
	if before == nil {
		t.Fatal("the data claim should be retained after scaling to zero")
	}
	h.resetProtocolCalls()
	cluster.Spec.Replicas = 1
	cluster = h.reupdate(cluster)

	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	members := h.members(cluster)
	if len(members) != 1 || members[0].Name != "east-0" {
		t.Fatalf("the retained member east-0 should be recreated, got %v", memberNames(members))
	}
	claim := h.claimNamed(cluster.Namespace, "data-east-0")
	if claim == nil || claim.UID != before.UID {
		t.Fatalf("the retained data claim should be reused, not recreated, got %+v", claim)
	}
	if !metav1.IsControlledBy(claim, cluster) || claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "true" {
		t.Errorf("the claim should stay retained until the member answers, got owner %+v labels %v",
			metav1.GetControllerOf(claim), claim.Labels)
	}
	pod := h.pod(&members[0])
	if pod == nil {
		t.Fatal("the member controller should start the Pod of the resumed member on its retained data claim")
	}
	if got := podClaim(pod, dataVolume); got != "data-east-0" {
		t.Errorf("the Pod should mount the retained claim data-east-0, got %q", got)
	}
	if got := podEnv(pod, envInitialState); got != initialStateExisting {
		t.Errorf("the resumed member should join as existing, not seed a new cluster, got state %q", got)
	}
	if got := h.callCount("AddLearner"); got != 0 {
		t.Errorf("the resumed member is already in etcd and must not be added as a learner, got %d calls", got)
	}

	cluster, members = h.settle(cluster)
	if len(members) != 1 || members[0].Name != "east-0" {
		t.Fatalf("the cluster should settle with east-0, got %v", memberNames(members))
	}
	if got := h.callCount("AddLearner"); got != 0 {
		t.Errorf("resuming the retained member must not call MemberAddAsLearner, got %d calls", got)
	}
	member := &members[0]
	claim = h.claimNamed(cluster.Namespace, "data-east-0")
	if claim == nil || claim.UID != before.UID {
		t.Fatalf("the data claim should stay the one that was retained, got %+v", claim)
	}
	if !metav1.IsControlledBy(claim, member) {
		t.Errorf("after the restore the claim should be owned by east-0 again, got %+v", metav1.GetControllerOf(claim))
	}
	if _, ok := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; ok {
		t.Errorf("after the restore the retention marker should be gone, got labels %v", claim.Labels)
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should clear after the restore, got %q", cluster.Status.RetainedDataClaim)
	}
	if pod := h.pod(member); pod == nil || pod.Status.Phase != corev1.PodRunning {
		t.Errorf("the resumed member Pod should be running, got %+v", pod)
	}

	beforeVersions := h.versionsOf(cluster.Namespace)
	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a settled pass after resuming should write nothing, made %d writes", h.counter.writes)
	}
	afterVersions := h.versionsOf(cluster.Namespace)
	for key, version := range beforeVersions {
		if afterVersions[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s on a settled pass", key, version, afterVersions[key])
		}
	}
}

// Scaling from zero back to three resumes the retained voter first and then
// adds the remaining ordinals as learners through the existing scale-up path.
func TestScaleUpFromZeroRestoresThenAddsOrdinalsAsLearners(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)
	cluster = h.scaleToZero(cluster)
	before := h.claimNamed(cluster.Namespace, "data-east-0")
	if before == nil {
		t.Fatal("the data claim should be retained after scaling to zero")
	}
	h.resetProtocolCalls()
	cluster.Spec.Replicas = 3
	cluster = h.reupdate(cluster)

	cluster, members := h.settle(cluster)
	if got := memberNames(members); !slices.Equal(got, []string{"east-0", "east-1", "east-2"}) {
		t.Fatalf("the cluster should scale back to east-0, east-1 and east-2, got %v", got)
	}
	if got := h.callCount("AddLearner"); got != 2 {
		t.Errorf("only ordinals 1 and 2 should be added as learners, got %d AddLearner calls", got)
	}
	if got := h.callCount("Promote"); got < 2 {
		t.Errorf("the two new learners should be promoted, got %d Promote calls", got)
	}
	resumed := memberByName(t, members, "east-0")
	claim := h.claimNamed(cluster.Namespace, "data-east-0")
	if claim == nil || claim.UID != before.UID {
		t.Fatalf("the retained data claim should be reused, got %+v", claim)
	}
	if !metav1.IsControlledBy(claim, resumed) {
		t.Errorf("the resumed claim should be owned by east-0 again, got %+v", metav1.GetControllerOf(claim))
	}
	if _, ok := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; ok {
		t.Errorf("the retention marker should be gone, got labels %v", claim.Labels)
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should clear after the restore, got %q", cluster.Status.RetainedDataClaim)
	}
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != etcdv1alpha1.ReasonEtcdMembersReady {
		t.Errorf("Ready should be True with MembersReady, got %+v", condition)
	}
}

// The resumed member is named by the retained claim (data-<member>), not by
// an unconditional ordinal zero: a claim data-east-2 resumes east-2.
func TestScaleUpFromZeroUsesTheMemberNameOfTheRetainedClaim(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, _ := h.readyCluster("east", 1)
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)
	cluster = h.scaleToZero(cluster)
	old := h.claimNamed(cluster.Namespace, "data-east-0")
	if old == nil {
		t.Fatal("the data claim should be retained after scaling to zero")
	}
	retained := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "data-east-2",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel:      cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:       "east-2",
				etcdv1alpha1.EtcdRetainedDataLabel: "true",
			},
		},
		Spec: *old.Spec.DeepCopy(),
	}
	if err := own(cluster, retained, etcdScheme); err != nil {
		t.Fatalf("owning the retained claim of east-2: %v", err)
	}
	if err := h.client.Create(ctx, retained); err != nil {
		t.Fatalf("creating the retained claim of east-2: %v", err)
	}
	if err := h.client.Delete(ctx, old); err != nil {
		t.Fatalf("deleting the old retained claim: %v", err)
	}
	h.gc(cluster.Namespace)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Status.RetainedDataClaim = "data-east-2"
	if err := h.client.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("recording the retained claim of east-2: %v", err)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if err := h.client.Get(ctx, client.ObjectKeyFromObject(retained), retained); err != nil {
		t.Fatalf("reading the retained claim of east-2: %v", err)
	}
	retainedUID := retained.UID

	// etcd's WAL still lists the member that was retained, east-2.
	h.protocol.mu.Lock()
	for i := range h.protocol.members {
		if h.protocol.members[i].PeerURL == PeerURL(cluster, "east-0") {
			h.protocol.members[i].Name = "east-2"
			h.protocol.members[i].PeerURL = PeerURL(cluster, "east-2")
			h.protocol.members[i].ClientURL = ClientURL(cluster, "east-2")
		}
	}
	h.protocol.mu.Unlock()
	h.resetProtocolCalls()

	cluster.Spec.Replicas = 1
	cluster = h.reupdate(cluster)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	members := h.members(cluster)
	if len(members) != 1 || members[0].Name != "east-2" {
		t.Fatalf("the retained member east-2 should be recreated, got %v", memberNames(members))
	}
	if pod := h.pod(&members[0]); pod == nil {
		t.Fatal("the member controller should start the Pod of east-2 on its retained data claim")
	}
	cluster, members = h.settle(cluster)
	if len(members) != 1 || members[0].Name != "east-2" {
		t.Fatalf("the cluster should settle with east-2, got %v", memberNames(members))
	}
	claim := h.claimNamed(cluster.Namespace, "data-east-2")
	if claim == nil || claim.UID != retainedUID {
		t.Fatalf("the retained claim data-east-2 should be reused, got %+v", claim)
	}
	if !metav1.IsControlledBy(claim, &members[0]) {
		t.Errorf("the restored claim should be owned by east-2, got %+v", metav1.GetControllerOf(claim))
	}
	if _, ok := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; ok {
		t.Errorf("the retention marker should be gone, got labels %v", claim.Labels)
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should clear after the restore, got %q", cluster.Status.RetainedDataClaim)
	}
	if got := h.callCount("AddLearner"); got != 0 {
		t.Errorf("east-2 is already in etcd and must not be added as a learner, got %d calls", got)
	}
}

// Scaling up from zero under an etcd version the retained member cannot be
// rolled to neither resumes it nor creates any member, and reports
// UpgradeBlocked; once the version is compatible again the restore proceeds.
func TestScaleUpFromZeroWaitsUnderAnIncompatibleVersion(t *testing.T) {
	for _, tc := range []struct{ name, version string }{
		{"downgrade", "3.6.0"},
		{"skip a minor", "3.9.0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			cluster, _ := h.readyCluster("east", 1)
			cluster.Spec.Replicas = 0
			cluster = h.reupdate(cluster)
			cluster = h.scaleToZero(cluster)
			before := h.claimNamed(cluster.Namespace, "data-east-0")
			if before == nil {
				t.Fatal("the data claim should be retained after scaling to zero")
			}
			cluster.Spec.Replicas = 1
			cluster.Spec.Version = tc.version
			cluster = h.reupdate(cluster)
			for range 5 {
				h.reconcile(cluster)
				cluster = h.storedCluster(cluster.Namespace, cluster.Name)
				h.etcdTurn(cluster)
				cluster = h.storedCluster(cluster.Namespace, cluster.Name)
			}
			if got := len(h.members(cluster)); got != 0 {
				t.Fatalf("no member should be resumed under an incompatible version, got %d", got)
			}
			if pods := h.podsIn(cluster.Namespace); len(pods) != 0 {
				t.Errorf("no Pod should start under an incompatible version, got %d", len(pods))
			}
			claim := h.claimNamed(cluster.Namespace, "data-east-0")
			if claim == nil || claim.UID != before.UID || !metav1.IsControlledBy(claim, cluster) ||
				claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "true" {
				t.Errorf("the retained claim should stay untouched, got %+v", claim)
			}
			if cluster.Status.RetainedDataClaim != "data-east-0" {
				t.Errorf("status.retainedDataClaim should stay, got %q", cluster.Status.RetainedDataClaim)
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
			if ready := h.conditionOf(cluster, etcdv1alpha1.ConditionReady); ready != nil && ready.Status == metav1.ConditionTrue {
				t.Errorf("the cluster should not report Ready while it cannot resume, got %+v", ready)
			}

			cluster = h.storedCluster(cluster.Namespace, cluster.Name)
			cluster.Spec.Version = "3.8.0"
			cluster = h.reupdate(cluster)
			cluster, members := h.settle(cluster)
			if len(members) != 1 || members[0].Name != "east-0" {
				t.Fatalf("the member should resume once the version is compatible, got %v", memberNames(members))
			}
			if cluster.Status.RetainedDataClaim != "" {
				t.Errorf("status.retainedDataClaim should clear after the restore, got %q", cluster.Status.RetainedDataClaim)
			}
			if blocked := h.conditionOf(cluster, etcdv1alpha1.ConditionUpgradeBlocked); blocked == nil || blocked.Status != metav1.ConditionFalse {
				t.Errorf("UpgradeBlocked should clear once compatible again, got %+v", blocked)
			}
		})
	}
}

// A missing retained data claim is never replaced by a fresh empty claim
// under the old identity: the member controller waits instead of creating
// one while the resumed member has not started.
func TestScaleUpFromZeroDoesNotCreateAMissingRetainedDataClaim(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, _ := h.readyCluster("east", 1)
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)
	cluster = h.scaleToZero(cluster)
	claim := h.claimNamed(cluster.Namespace, "data-east-0")
	if claim == nil {
		t.Fatal("the data claim should be retained after scaling to zero")
	}
	if err := h.client.Delete(ctx, claim); err != nil {
		t.Fatalf("deleting the retained claim: %v", err)
	}
	h.gc(cluster.Namespace)
	cluster.Spec.Replicas = 1
	cluster = h.reupdate(cluster)
	for range 3 {
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		h.etcdTurn(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	}
	if got := h.claimNamed(cluster.Namespace, "data-east-0"); got != nil {
		t.Errorf("the operator must not create a fresh data claim under the old identity, got %s", got.Name)
	}
	if pods := h.podsIn(cluster.Namespace); len(pods) != 0 {
		t.Errorf("no Pod should start without the retained data claim, got %d", len(pods))
	}
}

// restoreDataClaim moves the controller owner reference back from the
// EtcdCluster to the EtcdMember and removes the retention marker; an already
// restored claim is left untouched.
func TestRestoreDataClaimIsIdempotent(t *testing.T) {
	cluster := testCluster()
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
		Name: "events-0", Namespace: cluster.Namespace, UID: types.UID("22222222-2222-2222-2222-222222222222")}}
	claim, err := MemberClaim(cluster, member, cluster.Spec.VolumeClaimTemplates[0], testScheme)
	if err != nil {
		t.Fatalf("building the claim: %v", err)
	}
	if _, err := retainDataClaim(cluster, claim, testScheme); err != nil {
		t.Fatalf("retaining the claim: %v", err)
	}
	changed, err := restoreDataClaim(member, claim, testScheme)
	if err != nil {
		t.Fatalf("restoring the claim: %v", err)
	}
	if !changed {
		t.Error("restoring a retained claim should report a change")
	}
	if !metav1.IsControlledBy(claim, member) {
		t.Errorf("the restored claim should be controlled by the member, got %+v", metav1.GetControllerOf(claim))
	}
	if _, ok := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; ok {
		t.Errorf("the retention marker should be removed, got labels %v", claim.Labels)
	}
	if claim.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name || claim.Labels[etcdv1alpha1.EtcdMemberLabel] != member.Name {
		t.Errorf("the claim should keep its cluster and member labels, got %v", claim.Labels)
	}
	before := claim.DeepCopy()
	changed, err = restoreDataClaim(member, claim, testScheme)
	if err != nil {
		t.Fatalf("restoring the claim again: %v", err)
	}
	if changed {
		t.Error("restoring an already restored claim should report no change")
	}
	if !apiequality.Semantic.DeepEqual(before, claim) {
		t.Errorf("an already restored claim should not be touched, got %+v want %+v", claim, before)
	}
}
