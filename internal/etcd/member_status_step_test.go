package etcd

import (
	"context"
	"strings"
	"testing"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// statusWritesOf counts the status writes of one member in the log of a step.
func statusWritesOf(writes []fixtureWrite, name string) int {
	count := 0
	for _, write := range writes {
		if write.kind == "*v1alpha1.EtcdMember" && write.name == name && write.status {
			count++
		}
	}
	return count
}

// A member the scale-down removes is not written a status in the pass that
// removes it: it is out of etcd and its EtcdMember is on its way out, so the
// misleading Provisioning / MembershipPending write must not happen. The
// survivors keep their status and the EtcdCluster status drops the removed
// member.
func TestScaleDownStepDoesNotWriteTheRemovedMembersStatus(t *testing.T) {
	f := newStepFixture(t, 3)
	f.setReplicas(1)
	members := f.storedMembers()
	removed := MemberName(f.storedCluster(), 2)
	victimBefore := etcdv1alpha1.EtcdMember{}
	for i := range members {
		if members[i].Name == removed {
			victimBefore = *members[i].DeepCopy()
		}
	}
	if victimBefore.Name == "" {
		t.Fatal("the fixture should hold the member the scale-down removes")
	}

	p := f.newPass()
	s, err := p.scaleDown(context.Background())
	if err != nil {
		t.Fatalf("scaleDown: %v", err)
	}
	if s.passed() {
		t.Fatal("scaleDown should have removed one member and reported progress")
	}
	if _, err := p.finish(context.Background(), s, nil); err != nil {
		t.Fatalf("finish: %v", err)
	}

	if writes := statusWritesOf(f.writes, removed); writes != 0 {
		t.Errorf("the pass that removes %s must not write its status: saw %d status writes in %+v",
			removed, writes, f.writes)
	}
	for _, member := range f.storedMembers() {
		if writes := statusWritesOf(f.writes, member.Name); writes > 1 {
			t.Errorf("member %s status was patched %d times in one pass, want at most once", member.Name, writes)
		}
	}
	stored := f.storedMembers()
	victim := etcdv1alpha1.EtcdMember{}
	for i := range stored {
		if stored[i].Name == removed {
			victim = stored[i]
		}
	}
	if victim.Name == "" {
		t.Fatalf("the fixture member %s should remain until its finalizer is released", removed)
	}
	if victim.DeletionTimestamp.IsZero() {
		t.Errorf("the removed member %s should be on its way out", removed)
	}
	if !apiequality.Semantic.DeepEqual(victim.Status, victimBefore.Status) {
		t.Errorf("the removed member status should be left as it was (-want +got):\n  want %+v\n  got  %+v",
			victimBefore.Status, victim.Status)
	}

	cluster := f.storedCluster()
	wantEndpoints := []string{
		ClientURL(cluster, "events-0"),
		ClientURL(cluster, "events-1"),
	}
	if got := cluster.Status.Endpoints; len(got) != len(wantEndpoints) || got[0] != wantEndpoints[0] || got[1] != wantEndpoints[1] {
		t.Errorf("status.endpoints should drop %s in the same pass: want %v, got %v", removed, wantEndpoints, got)
	}
	if got := statusMemberNames(cluster.Status.Members); len(got) != 2 || got[0] != "events-0" || got[1] != "events-1" {
		t.Errorf("status.members should drop %s in the same pass, got %v", removed, got)
	}
	for _, member := range stored {
		if member.Name == removed {
			continue
		}
		if member.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReady || !member.Status.Ready {
			t.Errorf("survivor %s should stay Ready, got phase %q ready %v", member.Name, member.Status.Phase, member.Status.Ready)
		}
	}
}

// The recreate ladder writes the member status once for the whole pass: the
// count and Recreating phase are persisted before the Pod restart is asked
// for, and the observation of the same pass rides in that one patch instead
// of a second status write at the end of the pass.
func TestRecreateStepWritesTheMemberStatusOnce(t *testing.T) {
	f := newStepFixture(t, 3)
	f.setReplicas(3)
	ctx := context.Background()
	removed := MemberName(f.storedCluster(), 2)
	for i := range f.protocol.members {
		if f.protocol.members[i].Name == removed {
			f.protocol.members[i].Ready = false
		}
	}
	members := f.storedMembers()
	for i := range members {
		if members[i].Name != removed {
			continue
		}
		members[i].Status.Conditions = []metav1.Condition{{
			Type: etcdv1alpha1.ConditionReady, Status: metav1.ConditionFalse,
			Reason: etcdv1alpha1.ReasonMemberNotReady, Message: "the member did not answer",
			ObservedGeneration: members[i].Generation,
			LastTransitionTime: metav1.NewTime(f.now.Add(-6 * time.Minute)),
		}}
		if err := f.client.Status().Update(ctx, &members[i]); err != nil {
			t.Fatalf("recording the not-ready transition time of %s: %v", removed, err)
		}
	}
	f.reset()

	p := f.newPass()
	s, err := p.repairMembers(ctx)
	if err != nil {
		t.Fatalf("repairMembers: %v", err)
	}
	if s.passed() {
		t.Fatal("repairMembers should have recreated the Pod of the unready member")
	}
	if _, err := p.finish(ctx, s, nil); err != nil {
		t.Fatalf("finish: %v", err)
	}

	if writes := statusWritesOf(f.writes, removed); writes != 1 {
		t.Errorf("the recreate pass should write the status of %s once, saw %d writes in %+v",
			removed, writes, f.writes)
	}
	statusAt, restartAt := -1, -1
	for i, write := range f.writes {
		if write.kind != "*v1alpha1.EtcdMember" || write.name != removed {
			continue
		}
		if write.status && statusAt < 0 {
			statusAt = i
		}
		if !write.status && write.op == "patch" && restartAt < 0 {
			restartAt = i
		}
	}
	if statusAt < 0 || restartAt < 0 || statusAt > restartAt {
		t.Errorf("the recreate should persist its status before asking for the Pod restart, writes %+v", f.writes)
	}

	stored := etcdv1alpha1.EtcdMember{}
	for _, member := range f.storedMembers() {
		if member.Name == removed {
			stored = member
		}
	}
	if stored.Name == "" {
		t.Fatal("the recreated member should still exist")
	}
	if stored.Status.RecreateCount != 1 || stored.Status.Phase != etcdv1alpha1.EtcdMemberPhaseRecreating {
		t.Errorf("the one status write should carry recreateCount 1 and phase Recreating, got %d and %q",
			stored.Status.RecreateCount, stored.Status.Phase)
	}
	if stored.Status.Ready {
		t.Error("the recreated member should report Ready=false")
	}
	var ready *metav1.Condition
	for i := range stored.Status.Conditions {
		if stored.Status.Conditions[i].Type == etcdv1alpha1.ConditionReady {
			ready = &stored.Status.Conditions[i]
		}
	}
	if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != etcdv1alpha1.ReasonMemberNotReady {
		t.Errorf("the one status write should carry the Ready=False/%s condition, got %+v",
			etcdv1alpha1.ReasonMemberNotReady, ready)
	}
	if ready != nil && !strings.Contains(ready.Message, "does not answer the etcd protocol") {
		t.Errorf("the Ready condition should say the member does not answer, got %q", ready.Message)
	}
	if got := memberToken(&stored); got != "recreate-1" {
		t.Errorf("the pass should ask the Pod for recreate-1, got %q", got)
	}
	for _, member := range f.storedMembers() {
		if member.Name != removed && statusWritesOf(f.writes, member.Name) != 0 {
			t.Errorf("a settled member %s should not have its status written, saw %+v", member.Name, f.writes)
		}
	}
}
