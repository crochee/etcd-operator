package etcd

import (
	"context"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// scaledToZeroRetainingData scales a one-member cluster to zero and returns
// it with its latched cluster ID and the name of its retained data claim.
func (h *harness) scaledToZeroRetainingData(name string) (*etcdv1alpha1.EtcdCluster, string, string) {
	h.t.Helper()
	cluster, _ := h.readyCluster(name, 1)
	oldID := cluster.Status.ClusterID
	if oldID == "" {
		h.t.Fatal("the ready cluster should have latched a cluster ID")
	}
	cluster.Spec.Replicas = 0
	cluster = h.reupdate(cluster)
	cluster = h.scaleToZero(cluster)
	claimName := dataClaimName(&etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{Name: name + "-0"}})
	if cluster.Status.RetainedDataClaim != claimName {
		h.t.Fatalf("status.retainedDataClaim should be %q, got %q", claimName, cluster.Status.RetainedDataClaim)
	}
	if h.claimNamed(cluster.Namespace, claimName) == nil {
		h.t.Fatalf("the retained data claim %s should be there", claimName)
	}
	return cluster, oldID, claimName
}

func (h *harness) setAcceptEmptyCluster(cluster *etcdv1alpha1.EtcdCluster) *etcdv1alpha1.EtcdCluster {
	h.t.Helper()
	if cluster.Annotations == nil {
		cluster.Annotations = map[string]string{}
	}
	cluster.Annotations[etcdv1alpha1.EtcdClusterAcceptEmptyAnnotation] = "true"
	return h.reupdate(cluster)
}

func (h *harness) setLiveClusterID(id uint64) {
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	h.protocol.clusterID = id
}

// When the retained data claim is gone or terminating, scaling up from zero
// refuses with a stable reason and touches nothing: no member, Pod or claim
// is created or deleted, no removal is added to etcd, and a second pass
// writes nothing.
func TestScaleUpFromZeroRefusesWhenRetainedDataClaimIsUnusable(t *testing.T) {
	for _, mode := range []string{"missing", "terminating"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			cluster, oldID, claimName := h.scaledToZeroRetainingData("east")
			claim := h.claimNamed(cluster.Namespace, claimName)
			switch mode {
			case "missing":
				if err := h.client.Delete(ctx, claim); err != nil {
					t.Fatalf("deleting the retained claim: %v", err)
				}
				h.gc(cluster.Namespace)
				if h.claimNamed(cluster.Namespace, claimName) != nil {
					t.Fatal("the retained claim should be gone")
				}
			case "terminating":
				base := claim.DeepCopy()
				claim.Finalizers = append(claim.Finalizers, "test.etcd.crochee.io/hold")
				if err := h.client.Patch(ctx, claim, client.MergeFrom(base)); err != nil {
					t.Fatalf("holding the retained claim: %v", err)
				}
				if err := h.client.Delete(ctx, claim); err != nil {
					t.Fatalf("deleting the retained claim: %v", err)
				}
				claim = h.claimNamed(cluster.Namespace, claimName)
				if claim == nil || claim.DeletionTimestamp.IsZero() {
					t.Fatal("the retained claim should be terminating")
				}
			}
			claimVersion := ""
			if mode == "terminating" {
				claimVersion = claim.ResourceVersion
			}
			cluster = h.storedCluster(cluster.Namespace, cluster.Name)
			cluster.Spec.Replicas = 1
			cluster = h.reupdate(cluster)
			before := h.versionsOf(cluster.Namespace)
			h.resetProtocolCalls()
			h.reconcile(cluster)
			cluster = h.storedCluster(cluster.Namespace, cluster.Name)

			condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
			if condition == nil || condition.Status != metav1.ConditionFalse ||
				condition.Reason != etcdv1alpha1.ReasonEtcdRetainedDataUnavailable {
				t.Fatalf("Ready should be False with %s, got %+v", etcdv1alpha1.ReasonEtcdRetainedDataUnavailable, condition)
			}
			if members := h.members(cluster); len(members) != 0 {
				t.Errorf("no member should be created while the retained claim is unusable, got %v", memberNames(members))
			}
			if pods := h.podsIn(cluster.Namespace); len(pods) != 0 {
				t.Errorf("no Pod should run while the retained claim is unusable, got %d", len(pods))
			}
			if cluster.Status.RetainedDataClaim != claimName {
				t.Errorf("status.retainedDataClaim should stay %q, got %q", claimName, cluster.Status.RetainedDataClaim)
			}
			if cluster.Status.ClusterID != oldID {
				t.Errorf("status.clusterID should stay the latched %q, got %q", oldID, cluster.Status.ClusterID)
			}
			switch mode {
			case "missing":
				if h.claimNamed(cluster.Namespace, claimName) != nil {
					t.Errorf("the operator must not create a fresh claim %s", claimName)
				}
			case "terminating":
				stored := h.claimNamed(cluster.Namespace, claimName)
				if stored == nil || stored.DeletionTimestamp.IsZero() {
					t.Fatal("the terminating claim should be left as it is")
				}
				if stored.ResourceVersion != claimVersion {
					t.Errorf("the terminating claim should not be written, resourceVersion %s want %s",
						stored.ResourceVersion, claimVersion)
				}
			}
			for _, method := range []string{"AddLearner", "Promote", "Remove", "MoveLeader"} {
				if got := h.callCount(method); got != 0 {
					t.Errorf("no %s should be called while the retained claim is unusable, got %d", method, got)
				}
			}

			afterRefusal := h.versionsOf(cluster.Namespace)
			for key, version := range before {
				if strings.HasPrefix(key, "EtcdCluster/") {
					continue
				}
				if afterRefusal[key] != version {
					t.Errorf("%s changed resourceVersion from %s to %s on the refusal pass", key, version, afterRefusal[key])
				}
			}
			h.counter.writes = 0
			h.reconcile(cluster)
			if h.counter.writes != 0 {
				t.Errorf("a second refusal pass should write nothing, made %d writes", h.counter.writes)
			}
			after := h.versionsOf(cluster.Namespace)
			for key, version := range afterRefusal {
				if after[key] != version {
					t.Errorf("%s changed resourceVersion from %s to %s on a settled refusal pass", key, version, after[key])
				}
			}
		})
	}
}

// resumedCluster starts a retained member pod on an unchanged cluster ID and
// returns the cluster, its member, the old latched ID and the claim name.
func (h *harness) resumedCluster(name string) (*etcdv1alpha1.EtcdCluster, *etcdv1alpha1.EtcdMember, string, string) {
	h.t.Helper()
	cluster, oldID, claimName := h.scaledToZeroRetainingData(name)
	cluster.Spec.Replicas = 1
	cluster = h.reupdate(cluster)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	members := h.members(cluster)
	if len(members) != 1 || members[0].Name != name+"-0" {
		h.t.Fatalf("the retained member %s-0 should be recreated, got %v", name, memberNames(members))
	}
	member := &members[0]
	h.etcdTurn(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	pod := h.pod(member)
	if pod == nil {
		h.t.Fatal("the resumed member Pod should be running")
	}
	return cluster, member, oldID, claimName
}

// When the resumed member reports a different live cluster ID than the one
// latched in status.clusterID, the pass refuses with a stable reason, stops
// all further actions, leaves the member, Pod and claim untouched, and a
// second pass writes nothing.
func TestScaleUpFromZeroRefusesWhenLiveClusterIDDiffers(t *testing.T) {
	h := newHarness(t)
	cluster, member, oldID, claimName := h.resumedCluster("east")
	h.setLiveClusterID(42)

	claimBefore := h.claimNamed(cluster.Namespace, claimName)
	memberBefore := h.storedMember(member)
	podBefore := h.pod(member)
	if claimBefore == nil || podBefore == nil {
		t.Fatal("the retained claim and the resumed Pod should be there")
	}
	before := h.versionsOf(cluster.Namespace)
	h.resetProtocolCalls()
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)

	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Status != metav1.ConditionFalse ||
		condition.Reason != etcdv1alpha1.ReasonEtcdRetainedDataUnavailable {
		t.Fatalf("Ready should be False with %s, got %+v", etcdv1alpha1.ReasonEtcdRetainedDataUnavailable, condition)
	}
	if cluster.Status.ClusterID != oldID {
		t.Errorf("status.clusterID should stay the latched %q, got %q", oldID, cluster.Status.ClusterID)
	}
	if cluster.Status.RetainedDataClaim != claimName {
		t.Errorf("status.retainedDataClaim should stay %q, got %q", claimName, cluster.Status.RetainedDataClaim)
	}
	if len(cluster.Status.Members) != 1 || cluster.Status.Members[0].Name != member.Name {
		t.Errorf("status.members should record the member live etcd lists, got %+v", cluster.Status.Members)
	}
	if stored := h.storedMember(member); stored.ResourceVersion != memberBefore.ResourceVersion ||
		!stored.DeletionTimestamp.IsZero() {
		t.Errorf("the member should not be written or deleted, got resourceVersion %s want %s",
			stored.ResourceVersion, memberBefore.ResourceVersion)
	}
	if pod := h.pod(member); pod == nil || pod.ResourceVersion != podBefore.ResourceVersion {
		t.Errorf("the Pod should not be written or deleted, got %+v", pod)
	}
	if claim := h.claimNamed(cluster.Namespace, claimName); claim == nil ||
		claim.ResourceVersion != claimBefore.ResourceVersion ||
		!metav1.IsControlledBy(claim, cluster) ||
		claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "true" {
		t.Errorf("the retained claim should stay untouched, got %+v", claim)
	}
	for _, method := range []string{"AddLearner", "Promote", "Remove", "MoveLeader"} {
		if got := h.callCount(method); got != 0 {
			t.Errorf("no %s should be called when the cluster ID differs, got %d", method, got)
		}
	}
	after := h.versionsOf(cluster.Namespace)
	for key, version := range before {
		if strings.HasPrefix(key, "EtcdCluster/") {
			continue
		}
		if after[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s on the mismatch refusal pass", key, version, after[key])
		}
	}

	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a second mismatch pass should write nothing, made %d writes", h.counter.writes)
	}
}

// Accepting an empty cluster when the retained claim is gone seeds a new
// empty cluster, latches the new cluster ID instead of the old one, clears
// the retained record, and leaves a settled pass writing nothing.
func TestAcceptEmptyClusterWhenRetainedClaimIsGoneSeedsNewCluster(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, oldID, claimName := h.scaledToZeroRetainingData("east")
	claim := h.claimNamed(cluster.Namespace, claimName)
	if err := h.client.Delete(ctx, claim); err != nil {
		t.Fatalf("deleting the retained claim: %v", err)
	}
	h.gc(cluster.Namespace)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.Replicas = 1
	cluster = h.setAcceptEmptyCluster(cluster)
	h.setLiveClusterID(42)
	h.resetProtocolCalls()

	cluster, members := h.settle(cluster)
	if len(members) != 1 || members[0].Name != "east-0" {
		t.Fatalf("the new seed cluster should settle with east-0, got %v", memberNames(members))
	}
	if cluster.Status.ClusterID != "42" {
		t.Errorf("status.clusterID should latch the new cluster ID 42, got %q", cluster.Status.ClusterID)
	}
	if cluster.Status.ClusterID == oldID {
		t.Errorf("status.clusterID should not keep the old %q", oldID)
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should clear after accepting an empty cluster, got %q", cluster.Status.RetainedDataClaim)
	}
	claim = h.claimNamed(cluster.Namespace, claimName)
	if claim == nil {
		t.Fatalf("the new seed should create a fresh %s claim", claimName)
	}
	if !metav1.IsControlledBy(claim, &members[0]) {
		t.Errorf("the fresh claim should be owned by east-0, got %+v", metav1.GetControllerOf(claim))
	}
	if _, ok := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; ok {
		t.Errorf("the fresh claim must not carry the retention marker, got labels %v", claim.Labels)
	}
	pod := h.pod(&members[0])
	if pod == nil {
		t.Fatal("the seed Pod should be running")
	}
	if got := podEnv(pod, envInitialState); got != initialStateNew {
		t.Errorf("the seed should bootstrap a new cluster, got initial state %q", got)
	}
	if got := h.callCount("AddLearner"); got != 0 {
		t.Errorf("the seed should not be added as a learner, got %d calls", got)
	}

	before := h.versionsOf(cluster.Namespace)
	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a settled pass after accepting an empty cluster should write nothing, made %d writes", h.counter.writes)
	}
	after := h.versionsOf(cluster.Namespace)
	for key, version := range before {
		if after[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s on a settled pass", key, version, after[key])
		}
	}
}

// Accepting an empty cluster while the retained claim is still terminating
// waits for it to go, then seeds a fresh cluster instead of colliding with
// the old claim.
func TestAcceptEmptyClusterWaitsForTerminatingRetainedClaim(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, oldID, claimName := h.scaledToZeroRetainingData("east")
	claim := h.claimNamed(cluster.Namespace, claimName)
	base := claim.DeepCopy()
	claim.Finalizers = append(claim.Finalizers, "test.etcd.crochee.io/hold")
	if err := h.client.Patch(ctx, claim, client.MergeFrom(base)); err != nil {
		t.Fatalf("holding the retained claim: %v", err)
	}
	if err := h.client.Delete(ctx, claim); err != nil {
		t.Fatalf("deleting the retained claim: %v", err)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.Replicas = 1
	cluster = h.setAcceptEmptyCluster(cluster)
	h.setLiveClusterID(42)
	h.resetProtocolCalls()

	cluster, members := h.settle(cluster)
	if len(members) != 1 || members[0].Name != "east-0" {
		t.Fatalf("the new seed cluster should settle with east-0, got %v", memberNames(members))
	}
	if cluster.Status.ClusterID != "42" || cluster.Status.ClusterID == oldID {
		t.Errorf("status.clusterID should latch the new 42, got %q (old %q)", cluster.Status.ClusterID, oldID)
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should clear, got %q", cluster.Status.RetainedDataClaim)
	}
	claim = h.claimNamed(cluster.Namespace, claimName)
	if claim == nil || !metav1.IsControlledBy(claim, &members[0]) {
		t.Fatalf("the seed should have a fresh claim owned by east-0, got %+v", claim)
	}
	if _, ok := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; ok {
		t.Errorf("the fresh claim must not carry the retention marker, got labels %v", claim.Labels)
	}
	pod := h.pod(&members[0])
	if pod == nil {
		t.Fatal("the seed Pod should be running")
	}
	if got := podEnv(pod, envInitialState); got != initialStateNew {
		t.Errorf("the seed should bootstrap a new cluster, got initial state %q", got)
	}
}

// Accepting an empty cluster after a live cluster ID mismatch discards the
// unusable retained data and seeds a new cluster that reports the new ID.
func TestAcceptEmptyClusterWhenLiveClusterIDDiffersSeedsNewCluster(t *testing.T) {
	h := newHarness(t)
	cluster, _, oldID, claimName := h.resumedCluster("east")
	h.setLiveClusterID(42)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady); condition == nil ||
		condition.Reason != etcdv1alpha1.ReasonEtcdRetainedDataUnavailable {
		t.Fatalf("Ready should report %s before acceptance, got %+v", etcdv1alpha1.ReasonEtcdRetainedDataUnavailable, condition)
	}

	cluster = h.setAcceptEmptyCluster(cluster)
	h.resetProtocolCalls()
	cluster, members := h.settle(cluster)
	if len(members) != 1 || members[0].Name != "east-0" {
		t.Fatalf("the new seed cluster should settle with east-0, got %v", memberNames(members))
	}
	if cluster.Status.ClusterID != "42" {
		t.Errorf("status.clusterID should latch the new cluster ID 42, got %q", cluster.Status.ClusterID)
	}
	if cluster.Status.ClusterID == oldID {
		t.Errorf("status.clusterID should not keep the old %q", oldID)
	}
	if cluster.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should clear after accepting an empty cluster, got %q", cluster.Status.RetainedDataClaim)
	}
	claim := h.claimNamed(cluster.Namespace, claimName)
	if claim == nil {
		t.Fatalf("the new seed should have a %s claim", claimName)
	}
	if !metav1.IsControlledBy(claim, &members[0]) {
		t.Errorf("the claim should be owned by east-0, got %+v", metav1.GetControllerOf(claim))
	}
	if _, ok := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; ok {
		t.Errorf("the claim must not carry the retention marker, got labels %v", claim.Labels)
	}
	pod := h.pod(&members[0])
	if pod == nil {
		t.Fatal("the seed Pod should be running")
	}
	if got := podEnv(pod, envInitialState); got != initialStateNew {
		t.Errorf("the seed should bootstrap a new cluster, got initial state %q", got)
	}
	if got := h.callCount("AddLearner"); got != 0 {
		t.Errorf("the seed should not be added as a learner, got %d calls", got)
	}

	// The settled cluster keeps reporting the new ID and writes nothing.
	before := h.versionsOf(cluster.Namespace)
	h.counter.writes = 0
	h.reconcile(cluster)
	if h.counter.writes != 0 {
		t.Errorf("a settled pass after accepting an empty cluster should write nothing, made %d writes", h.counter.writes)
	}
	after := h.versionsOf(cluster.Namespace)
	for key, version := range before {
		if after[key] != version {
			t.Errorf("%s changed resourceVersion from %s to %s on a settled pass", key, version, after[key])
		}
	}
	if stored := h.storedCluster(cluster.Namespace, cluster.Name); stored.Status.ClusterID != "42" {
		t.Errorf("status.clusterID should stay 42 after the settled pass, got %q", stored.Status.ClusterID)
	}
	if got := slices.ContainsFunc(h.podsIn(cluster.Namespace), func(p corev1.Pod) bool {
		return p.Name == "east-0" && p.Status.Phase == corev1.PodRunning
	}); !got {
		t.Error("the seed Pod should stay running")
	}
}
