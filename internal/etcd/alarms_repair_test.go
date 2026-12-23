package etcd

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

func TestNoSpaceAlarmCompactsDefragsLeaderLastThenDisarms(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	h.setLeader(cluster, "east-1")
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.raiseAlarm(Alarm{Type: "NOSPACE", MemberID: h.memberIDOf(cluster, "east-0")})
	h.protocol.mu.Lock()
	h.protocol.revision = 42
	h.protocol.mu.Unlock()
	h.protocol.calls = nil

	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if cluster.Status.Maintenance == nil || cluster.Status.Maintenance.Alarm != "NOSPACE" {
		t.Fatalf("the pass should record the NOSPACE maintenance, got %+v", cluster.Status.Maintenance)
	}
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if cluster.Status.Maintenance.CompactedRevision != 42 || h.callCount("Compact") != 1 {
		t.Fatalf("the cluster should be compacted once to 42, got revision %d and %d Compact calls",
			cluster.Status.Maintenance.CompactedRevision, h.callCount("Compact"))
	}
	for i := range 3 {
		// followers first (east-0, east-2), the leader east-1 last.
		order := [][]string{{"east-0"}, {"east-0", "east-2"}, {"east-0", "east-2", "east-1"}}[i]
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		if !slices.Equal(cluster.Status.Maintenance.Defragmented, order) {
			t.Errorf("after %d defragment passes expected %v, got %v", i+1, order, cluster.Status.Maintenance.Defragmented)
		}
		if h.callCount("Defragment") != i+1 {
			t.Errorf("expected %d Defragment calls, got %d", i+1, h.callCount("Defragment"))
		}
	}
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if h.callCount("Disarm") == 0 {
		t.Error("the NOSPACE alarm should be disarmed")
	}
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	if cluster.Status.Maintenance != nil {
		t.Errorf("the maintenance should clear once the alarm is gone, got %+v", cluster.Status.Maintenance)
	}
	if !strings.Contains(strings.Join(h.events(), " "), eventAlarmRemediated) {
		t.Errorf("the remediation should record an event, got %v", h.events())
	}
}

func TestNoSpaceInterruptionDoesNotRedoSteps(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	h.setLeader(cluster, "east-1")
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.raiseAlarm(Alarm{Type: "NOSPACE", MemberID: h.memberIDOf(cluster, "east-0")})
	h.protocol.mu.Lock()
	h.protocol.revision = 42
	h.protocol.mu.Unlock()
	h.protocol.calls = nil
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.reconcile(cluster) // compact
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.reconcile(cluster) // defragment east-0
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.reconcile(cluster) // defragment east-2
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	// A pass that succeeds again after defragmenting two members must not
	// compact or defragment them again.
	h.reconcile(cluster)
	if h.callCount("Compact") != 1 {
		t.Errorf("compaction should not be repeated, got %d", h.callCount("Compact"))
	}
	if h.callCount("Defragment") != 3 {
		t.Errorf("three members should be defragmented exactly once each, got %d Defragment calls", h.callCount("Defragment"))
	}
}

func TestCorruptAlarmReplacesMemberAndDisarms(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	oldID := h.memberIDOf(cluster, "east-1")
	h.raiseAlarm(Alarm{Type: "CORRUPT", MemberID: oldID})
	cluster, members := h.settle(cluster)
	if len(members) != 3 {
		t.Fatalf("the cluster should have 3 members again, got %v", memberNames(members))
	}
	newID := h.memberIDOf(cluster, "east-1")
	if newID == oldID {
		t.Errorf("the corrupt member should be replaced with a new ID, old %d", oldID)
	}
	wantEndpoints := []string{ClientURL(cluster, "east-0"), ClientURL(cluster, "east-1"), ClientURL(cluster, "east-2")}
	if !slices.Equal(cluster.Status.Endpoints, wantEndpoints) {
		t.Errorf("the status should carry the client URL of every member, want %v, got %v", wantEndpoints, cluster.Status.Endpoints)
	}
	if h.callCount("Disarm") == 0 {
		t.Error("the CORRUPT alarm should be disarmed")
	}
	h.protocol.mu.Lock()
	alarms := slices.Clone(h.protocol.alarms)
	h.protocol.mu.Unlock()
	if len(alarms) != 0 {
		t.Errorf("the alarms should be clear, got %+v", alarms)
	}
	if !strings.Contains(strings.Join(h.events(), " "), eventMemberReplaced) {
		t.Errorf("the replacement should record an event, got %v", h.events())
	}
}

func TestUnreadyMemberIsRecreatedThenReplaced(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	oldID := h.memberIDOf(cluster, "east-2")
	h.setMemberReady(cluster, "east-2", false)
	h.reconcile(cluster) // records the not-ready transition time
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	for attempt := 1; attempt <= 3; attempt++ {
		h.advance(6 * time.Minute)
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		member := memberByName(t, h.members(cluster), "east-2")
		stored := h.storedMember(member)
		if stored.Status.RecreateCount != int32(attempt) {
			t.Fatalf("attempt %d: recreateCount should be %d, got %d (phase %q)", attempt, attempt, stored.Status.RecreateCount, stored.Status.Phase)
		}
		if stored.Status.Phase != etcdv1alpha1.EtcdMemberPhaseRecreating {
			t.Errorf("attempt %d: phase should be Recreating, got %q", attempt, stored.Status.Phase)
		}
		pod := h.pod(stored)
		if pod == nil {
			t.Fatalf("attempt %d: the Pod should be there", attempt)
		}
		if pod.Annotations[etcdv1alpha1.EtcdRestartAnnotation] != memberToken(stored) {
			t.Errorf("attempt %d: the Pod should have been recreated for the restart token", attempt)
		}
		// Let the Pod come back, still without etcd answering.
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		pod = h.pod(memberByName(t, h.members(cluster), "east-2"))
		if pod == nil {
			t.Fatalf("attempt %d: the Pod should be recreated", attempt)
		}
		recreated := h.storedMember(memberByName(t, h.members(cluster), "east-2"))
		if !apiequality.Semantic.DeepEqual(mustTemplate(t, cluster), recreated.Spec.PodTemplate) {
			t.Errorf("attempt %d: the member should hand its recreated Pod the template the cluster renders, got %+v",
				attempt, recreated.Spec.PodTemplate)
		}
		pod.Status.Phase = corev1.PodRunning
		if err := h.client.Status().Update(context.Background(), pod); err != nil {
			t.Fatalf("marking the recreated Pod running: %v", err)
		}
		h.setMemberReady(cluster, "east-2", false)
	}
	// A fourth timeout replaces the member at the same ordinal.
	h.advance(6 * time.Minute)
	h.protocol.calls = nil
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	member := memberByName(t, h.members(cluster), "east-2")
	if member.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing && member.DeletionTimestamp.IsZero() {
		t.Errorf("the member should be Replacing, got phase %q deleting %v", member.Status.Phase, !member.DeletionTimestamp.IsZero())
	}
	if h.callCount("Remove") == 0 {
		t.Error("the replaced member should be removed from etcd")
	}
	cluster, members := h.settle(cluster)
	newID := h.memberIDOf(cluster, "east-2")
	if newID == oldID {
		t.Errorf("the replacement should have a new member ID, old %d", oldID)
	}
	if len(members) != 3 {
		t.Errorf("the cluster should have 3 members again, got %v", memberNames(members))
	}
	events := strings.Join(h.events(), " ")
	for _, want := range []string{eventMemberRestarted, eventMemberReplaced} {
		if !strings.Contains(events, want) {
			t.Errorf("events should include %s, got %s", want, events)
		}
	}
}

// A member that answered again has its recreate budget reset while its Pod
// keeps the token of the last recreate: every recreate the next not-ready
// episode asks for must still recreate the Pod, and the budget is spent on
// real recreates only.
func TestRecreateAfterTheBudgetWasResetRecreatesThePodAtOnce(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)

	// One recreate: the member stops answering and its Pod comes back.
	h.setMemberReady(cluster, "east-2", false)
	h.reconcile(cluster) // records the not-ready transition time
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.advance(6 * time.Minute)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	member := h.storedMember(memberByName(t, h.members(cluster), "east-2"))
	if member.Status.RecreateCount != 1 {
		t.Fatalf("the first recreate should spend one of the budget, got %d", member.Status.RecreateCount)
	}
	pod := h.pod(member)
	if pod == nil {
		t.Fatal("the recreated Pod should be there")
	}
	pod.Status.Phase = corev1.PodRunning
	if err := h.client.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("marking the recreated Pod running: %v", err)
	}

	// The member answers again: the budget resets, the Pod keeps its token.
	h.setMemberReady(cluster, "east-2", true)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	member = h.storedMember(memberByName(t, h.members(cluster), "east-2"))
	if !member.Status.Ready || member.Status.RecreateCount != 0 {
		t.Fatalf("the member that answers again should be Ready with its budget reset, got ready %v count %d",
			member.Status.Ready, member.Status.RecreateCount)
	}
	if memberToken(member) == "" {
		t.Fatal("the member should still carry the token of the last recreate")
	}
	previous := h.pod(member)
	if previous == nil {
		t.Fatal("the Pod should still be there")
	}

	// The member stops answering again: every request recreates the Pod.
	h.setMemberReady(cluster, "east-2", false)
	h.reconcile(cluster) // records the not-ready transition time
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	for attempt := 1; attempt <= 3; attempt++ {
		h.advance(6 * time.Minute)
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		member = h.storedMember(memberByName(t, h.members(cluster), "east-2"))
		if member.Status.RecreateCount != int32(attempt) {
			t.Fatalf("attempt %d: recreateCount should be %d, got %d (phase %q)",
				attempt, attempt, member.Status.RecreateCount, member.Status.Phase)
		}
		if !member.DeletionTimestamp.IsZero() || member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing {
			t.Fatalf("attempt %d: the member should not be replaced before the budget is spent, got phase %q",
				attempt, member.Status.Phase)
		}
		pod = h.pod(member)
		if pod == nil || pod.UID == previous.UID {
			t.Fatalf("attempt %d: the request should recreate the Pod, got %+v", attempt, pod)
		}
		previous = pod
		// The Pod comes back, still without etcd answering.
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		pod = h.pod(memberByName(t, h.members(cluster), "east-2"))
		if pod == nil {
			t.Fatalf("attempt %d: the Pod should be there", attempt)
		}
		pod.Status.Phase = corev1.PodRunning
		if err := h.client.Status().Update(context.Background(), pod); err != nil {
			t.Fatalf("attempt %d: marking the recreated Pod running: %v", attempt, err)
		}
		h.setMemberReady(cluster, "east-2", false)
	}

	// A fourth timeout replaces the member: the budget went to three real
	// recreates.
	h.advance(6 * time.Minute)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	member = h.storedMember(memberByName(t, h.members(cluster), "east-2"))
	if member.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing && member.DeletionTimestamp.IsZero() {
		t.Errorf("the member should be Replacing after three real recreates, got phase %q deleting %v",
			member.Status.Phase, !member.DeletionTimestamp.IsZero())
	}
}

// Two recreate requests in a row each recreate the Pod: the token of a
// recreate never repeats one the running Pod already carries, so no request
// is spent on a Pod that would not be recreated.
func TestConsecutiveRecreateRequestsEachRecreateThePod(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, _ := h.readyCluster("east", 3)
	h.setMemberReady(cluster, "east-2", false)
	h.reconcile(cluster) // records the not-ready transition time
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	previous := h.pod(memberByName(t, h.members(cluster), "east-2"))
	wants := []string{"recreate-1", "recreate-2"}
	for attempt := 1; attempt <= 2; attempt++ {
		h.advance(6 * time.Minute)
		h.counter.deletes = nil
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		member := h.storedMember(memberByName(t, h.members(cluster), "east-2"))
		if member.Status.RecreateCount != int32(attempt) {
			t.Fatalf("attempt %d: recreateCount should be %d, got %d (phase %q)",
				attempt, attempt, member.Status.RecreateCount, member.Status.Phase)
		}
		if got := memberToken(member); got != wants[attempt-1] {
			t.Errorf("attempt %d: the token should be %q, got %q", attempt, wants[attempt-1], got)
		}
		pod := h.pod(member)
		if pod == nil || pod.UID == previous.UID {
			t.Fatalf("attempt %d: the request should have recreated the Pod, got %+v", attempt, pod)
		}
		if pod.Annotations[etcdv1alpha1.EtcdRestartAnnotation] != memberToken(member) {
			t.Errorf("attempt %d: the recreated Pod should carry the token of its member", attempt)
		}
		deleted := 0
		for _, d := range h.counter.deletes {
			if d.kind == "*v1.Pod" {
				deleted++
			}
		}
		if deleted != 1 {
			t.Errorf("attempt %d: the request should delete the Pod once, got %d deletes", attempt, deleted)
		}
		previous = pod
		pod.Status.Phase = corev1.PodRunning
		if err := h.client.Status().Update(ctx, pod); err != nil {
			t.Fatalf("attempt %d: marking the recreated Pod running: %v", attempt, err)
		}
		h.setMemberReady(cluster, "east-2", false)
	}
}

// A recreate never reuses a token the running Pod carries, even when a roll
// replaced the token of the member with a Pod hash since: the request must
// still recreate the Pod, or the budget would be spent on nothing.
func TestRecreateAfterARollTokenDoesNotReuseTheTokenOfTheRunningPod(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, _ := h.readyCluster("east", 3)
	pass := func() {
		t.Helper()
		if _, err := h.reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)}); err != nil {
			t.Fatalf("reconciling EtcdCluster %s: %v", cluster.Name, err)
		}
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	}

	// One recreate: the member stops answering and its Pod comes back
	// carrying recreate-1.
	h.setMemberReady(cluster, "east-2", false)
	h.reconcile(cluster) // records the not-ready transition time
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	h.advance(6 * time.Minute)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	member := h.storedMember(memberByName(t, h.members(cluster), "east-2"))
	pod := h.pod(member)
	if pod == nil || pod.Annotations[etcdv1alpha1.EtcdRestartAnnotation] != "recreate-1" {
		t.Fatalf("the first recreate should leave a Pod carrying recreate-1, got %+v", pod)
	}
	pod.Status.Phase = corev1.PodRunning
	if err := h.client.Status().Update(ctx, pod); err != nil {
		t.Fatalf("marking the recreated Pod running: %v", err)
	}

	// The member answers again: its recreate budget starts over.
	h.setMemberReady(cluster, "east-2", true)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	member = h.storedMember(memberByName(t, h.members(cluster), "east-2"))
	if member.Status.RecreateCount != 0 {
		t.Fatalf("the member that answers again should have its budget reset, got %d", member.Status.RecreateCount)
	}

	// A renewed certificate makes the Pod of the member out of date: the roll
	// writes the Pod hash it wants on the member while its Pod still carries
	// recreate-1, the member controller not having looked yet.
	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: member.Name + peerSuffix}
	if err := h.client.Get(ctx, key, secret); err != nil {
		t.Fatalf("reading the peer Secret of %s: %v", member.Name, err)
	}
	base := secret.DeepCopy()
	secret.Data["tls.crt"] = []byte("a renewed peer certificate of " + member.Name)
	if err := h.client.Patch(ctx, secret, client.MergeFrom(base)); err != nil {
		t.Fatalf("renewing the peer certificate of %s: %v", member.Name, err)
	}
	pass()
	member = h.storedMember(memberByName(t, h.members(cluster), "east-2"))
	if got, want := memberToken(member), h.podTemplateHashOf(cluster, member.Name, member.Spec.PodTemplate); got != want {
		t.Fatalf("the roll should write the Pod hash it wants on the member, got %q want %q", got, want)
	}
	if got := h.pod(member).Annotations[etcdv1alpha1.EtcdRestartAnnotation]; got != "recreate-1" {
		t.Fatalf("the Pod should still carry the token of the recreate, got %q", got)
	}

	// The member stops answering again: the request must not reuse the token
	// the running Pod carries, or the member controller would not recreate it.
	h.setMemberReady(cluster, "east-2", false)
	pass() // records the not-ready transition time
	h.advance(6 * time.Minute)
	pass()
	member = h.storedMember(memberByName(t, h.members(cluster), "east-2"))
	if got := memberToken(member); got != "recreate-2" {
		t.Fatalf("the recreate should not reuse the token of the running Pod, got %q", got)
	}
	if member.Status.RecreateCount != 1 {
		t.Errorf("the request should spend one of the budget, got %d", member.Status.RecreateCount)
	}

	// The member controller recreates the Pod it did not restart for the roll
	// yet: one token, one Pod.
	h.counter.deletes = nil
	for range 10 {
		before := h.counter.writes
		current := h.storedMember(memberByName(t, h.members(cluster), "east-2"))
		if _, err := h.memberReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(current)}); err != nil {
			t.Fatalf("reconciling EtcdMember %s: %v", current.Name, err)
		}
		if h.counter.writes == before {
			break
		}
	}
	pod = h.pod(memberByName(t, h.members(cluster), "east-2"))
	if pod == nil || pod.Annotations[etcdv1alpha1.EtcdRestartAnnotation] != "recreate-2" {
		t.Fatalf("the Pod should have been recreated for the token of its member, got %+v", pod)
	}
	deleted := 0
	for _, d := range h.counter.deletes {
		if d.kind == "*v1.Pod" {
			deleted++
		}
	}
	if deleted != 1 {
		t.Errorf("the token should have deleted the Pod once, got %d deletes", deleted)
	}
}

const snapshotSpec = `{"version": "3.7.0", "replicas": 1,
	"snapshot": {"s3": {"bucket": "backups", "key": "etcd/snap.db", "credentialsSecret": {"name": "s3-creds"}}}}`

func TestSnapshotRestoreIsRenderedOnTheSeedOnly(t *testing.T) {
	h := newHarness(t)
	cluster := h.createCluster("east", snapshotSpec)
	// Create the credentials Secret the Pod mounts.
	creds := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: cluster.Namespace, Name: "s3-creds"}, Data: map[string][]byte{"accessKeyID": []byte("a"), "secretAccessKey": []byte("b")}}
	if err := h.client.Create(context.Background(), creds); err != nil {
		t.Fatalf("creating the credentials Secret: %v", err)
	}
	var pod *corev1.Pod
	for range 20 {
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		members := h.members(cluster)
		if len(members) == 0 {
			continue
		}
		pod = h.pod(&members[0])
		if pod != nil {
			break
		}
	}
	if pod == nil {
		t.Fatal("the seed Pod should have been created")
	}
	if len(pod.Spec.InitContainers) != 2 || pod.Spec.InitContainers[0].Name != "install-tools" || pod.Spec.InitContainers[1].Name != "restore" {
		t.Fatalf("the seed Pod should have the restore init containers, got %+v", pod.Spec.InitContainers)
	}
	args := strings.Join(pod.Spec.InitContainers[1].Args, " ")
	for _, want := range []string{"--bucket=backups", "--key=etcd/snap.db", "--region=us-east-1", "--credentials-dir=/etc/etcd-snapshot"} {
		if !strings.Contains(args, want) {
			t.Errorf("the restore init container should carry %s, got %s", want, args)
		}
	}
	reason := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if reason == nil || reason.Reason != etcdv1alpha1.ReasonEtcdSnapshotRestorePending {
		t.Errorf("the cluster should report SnapshotRestorePending, got %+v", reason)
	}
	// A failed restore surfaces as SnapshotRestoreFailed.
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: "restore", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Message: "boom"}},
	}}
	if err := h.client.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("reporting the failed init container: %v", err)
	}
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
	if condition == nil || condition.Reason != etcdv1alpha1.ReasonEtcdSnapshotRestoreFailed {
		t.Errorf("a failed restore should report SnapshotRestoreFailed, got %+v", condition)
	}
	// Clear the failure and let the restored seed start.
	pod = h.pod(&h.members(cluster)[0])
	pod.Status.InitContainerStatuses = nil
	if err := h.client.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("clearing the init container status: %v", err)
	}
	cluster, _ = h.settle(cluster)
	if cluster.Status.ClusterID == "" {
		t.Fatal("the cluster ID should be latched once the seed answers")
	}
	// After the latch a recreated seed Pod carries no restore init container.
	seed := h.members(cluster)
	member := &seed[0]
	pod = h.pod(member)
	if err := h.client.Delete(context.Background(), pod, client.GracePeriodSeconds(0)); err != nil {
		t.Fatalf("deleting the seed Pod: %v", err)
	}
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	newPod := h.pod(memberByName(t, h.members(cluster), member.Name))
	if newPod == nil {
		t.Fatal("the seed Pod should have been recreated")
	}
	if len(newPod.Spec.InitContainers) != 0 {
		t.Errorf("a recreated Pod after the cluster ID is latched should not restore again, got %+v", newPod.Spec.InitContainers)
	}
}

func TestBootstrapWithoutSnapshotHasNoInitContainers(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 1)
	pod := h.pod(&members[0])
	if pod == nil || len(pod.Spec.InitContainers) != 0 {
		t.Fatalf("a plain bootstrap should have no init containers, got %+v", pod)
	}
	_ = cluster
}
