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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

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
	if cluster.Status.Endpoints == "" || cluster.Status.AdminSecret != "east-admin" || cluster.Status.Version != "3.7.0" {
		t.Errorf("user-facing status should carry endpoint, admin secret and version, got %+v", cluster.Status)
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
	if h.callCount("MoveLeader") == 0 {
		t.Error("the leader should have been moved before removal")
	}
	if h.callCount("Remove") != 2 {
		t.Errorf("two members should be removed, got %d Remove calls", h.callCount("Remove"))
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

// setLeader makes the listed member called name the leader in the fake.
func (h *harness) setLeader(cluster *etcdv1alpha1.EtcdCluster, name string) {
	h.t.Helper()
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	for i := range h.protocol.members {
		h.protocol.members[i].Leader = h.protocol.members[i].PeerURL == PeerURL(cluster, name)
	}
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

	var deleted []string
	for _, d := range h.counter.deletes {
		if d.kind == "*v1.Pod" {
			deleted = append(deleted, d.name)
		}
	}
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
		_, err := h.reconciler.Reconcile(context.Background(), requestFor(cluster))
		if err != nil {
			t.Fatalf("reconciling deletion: %v", err)
		}
		h.gc(cluster.Namespace)
		err = h.client.Get(context.Background(), client.ObjectKeyFromObject(cluster), &etcdv1alpha1.EtcdCluster{})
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

func TestPausedStopsMutationsButRefreshesStatus(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	cluster.Spec.Paused = true
	cluster.Spec.Version = "3.7.1"
	cluster.Spec.Replicas = 5
	cluster = h.reupdate(cluster)
	h.counter.deletes = nil
	h.counter.writes = 0
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if len(h.members(cluster)) != 3 {
		t.Errorf("paused should not scale: got %d members", len(h.members(cluster)))
	}
	for _, d := range h.counter.deletes {
		if d.kind == "*v1.Pod" {
			t.Errorf("paused should not restart Pods, deleted %s", d.name)
		}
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
			a.Ready == b.Ready && a.Leader == b.Leader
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
	leader := ""
	for _, member := range cluster.Status.Members {
		if member.Leader {
			leader = member.Name
		}
	}
	if leader == "" {
		t.Fatalf("no leader member in %+v", cluster.Status.Members)
	}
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
		_, err := h.reconciler.Reconcile(context.Background(), requestFor(cluster))
		if err != nil {
			t.Fatalf("reconciling deletion: %v", err)
		}
		h.gc(cluster.Namespace)
		err = h.client.Get(context.Background(), client.ObjectKeyFromObject(cluster), &etcdv1alpha1.EtcdCluster{})
		if apierrors.IsNotFound(err) {
			break
		}
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	}
	for _, suffix := range []string{caSuffix, peerSuffix, serverSuffix, adminSuffix} {
		secret := &corev1.Secret{}
		err := h.client.Get(context.Background(), client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + suffix}, secret)
		if !apierrors.IsNotFound(err) {
			t.Errorf("Secret %s should be deleted with the cluster, got %v", cluster.Name+suffix, err)
		}
	}
}

// setClockable is used by tests that script an unready member.
var _ = fmt.Sprintf
