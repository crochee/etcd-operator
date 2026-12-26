package etcd

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// An unready member is recreated on every timeout until the recreate budget
// is spent, then replaced at the same ordinal: each pass repairs it in one
// Step, and the failed restart leaves the member's status, restart request
// and etcd membership as recorded.
func TestUnreadyMemberIsRecreatedThenReplaced(t *testing.T) {
	f := newStepFixture(t, 3)
	ctx := context.Background()
	const name = "events-2"
	const maxRecreates = 3
	notReadyAt := f.now
	markStepFixtureMemberUnready(t, f, name, notReadyAt)

	// Before the ready timeout the repair step passes and touches nothing.
	f.reset()
	p := f.newPass()
	s, err := p.repairMembers(ctx)
	if err != nil {
		t.Fatalf("repairMembers before the ready timeout: %v", err)
	}
	if !s.passed() {
		t.Fatalf("repairMembers before the ready timeout should pass, got %+v", s)
	}
	if len(f.writes) != 0 {
		t.Errorf("repairMembers before the ready timeout should not write, got %+v", f.writes)
	}
	if calls := stepFixtureProtocolCalls(f); len(calls) != 0 {
		t.Errorf("repairMembers before the ready timeout should not call etcd, got %v", calls)
	}

	for attempt := 1; attempt <= 3; attempt++ {
		f.now = f.now.Add(6 * time.Minute)
		f.reset()
		p := f.newPass()
		s, err := p.repairMembers(ctx)
		if err != nil {
			t.Fatalf("attempt %d: repairMembers: %v", attempt, err)
		}
		checkStepFixtureStage(t, s, stageProgress, etcdv1alpha1.EtcdClusterPhaseProvisioning,
			etcdv1alpha1.ReasonEtcdMemberNotReady,
			fmt.Sprintf("%s did not answer the etcd protocol; its Pod is recreated (%d of %d)",
				name, attempt, maxRecreates),
			memberRequeue)
		if calls := stepFixtureProtocolCalls(f); len(calls) != 0 {
			t.Errorf("attempt %d: a recreate must not call etcd, got %v", attempt, calls)
		}
		if dials := stepFixtureProtocolDials(f); len(dials) != 0 {
			t.Errorf("attempt %d: a recreate must not dial etcd, got %v", attempt, dials)
		}
		checkStepFixtureWrites(t, f.writes, []fixtureWrite{
			{op: "patch", kind: stepFixtureMemberKind, name: name, status: true},
			{op: "patch", kind: stepFixtureMemberKind, name: name, status: false},
		})
		stored := stepFixtureMemberNamed(t, f, name)
		if stored.Status.RecreateCount != int32(attempt) {
			t.Errorf("attempt %d: recreateCount should be %d, got %d (phase %q)",
				attempt, attempt, stored.Status.RecreateCount, stored.Status.Phase)
		}
		if stored.Status.Phase != etcdv1alpha1.EtcdMemberPhaseRecreating {
			t.Errorf("attempt %d: phase should be Recreating, got %q", attempt, stored.Status.Phase)
		}
		if got, want := memberToken(&stored), fmt.Sprintf("recreate-%d", attempt); got != want {
			t.Errorf("attempt %d: the restart token should be %q, got %q", attempt, want, got)
		}
		if got := unreadySince(&stored, f.now); !got.Equal(notReadyAt) {
			t.Errorf("attempt %d: the not-ready transition time should stay %v, got %v", attempt, notReadyAt, got)
		}
	}

	// A fourth timeout replaces the member at the same ordinal.
	f.now = f.now.Add(6 * time.Minute)
	f.reset()
	p = f.newPass()
	s, err = p.repairMembers(ctx)
	if err != nil {
		t.Fatalf("repairMembers after the budget: %v", err)
	}
	message := fmt.Sprintf("%s did not answer after %d Pod recreates; replacing it at the same ordinal",
		name, maxRecreates)
	checkStepFixtureStage(t, s, stageProgress, etcdv1alpha1.EtcdClusterPhaseProvisioning,
		etcdv1alpha1.ReasonEtcdReplacingMember, message, memberRequeue)

	// The protocol removes the member once, without moving the leader (it is
	// not the leader) and closes the connection it dialed.
	if calls := stepFixtureProtocolCalls(f); !slices.Equal(calls, []string{"Remove", "Close"}) {
		t.Errorf("the replacement should only remove the member from etcd, got calls %v", calls)
	}
	cluster := f.storedCluster()
	wantEndpoints := []string{
		ClientURL(cluster, "events-0"),
		ClientURL(cluster, "events-1"),
		ClientURL(cluster, "events-2"),
	}
	dials := stepFixtureProtocolDials(f)
	if len(dials) != 1 {
		t.Fatalf("the replacement should dial the cluster once, got %d dials", len(dials))
	}
	if !slices.Equal(dials[0].Endpoints, wantEndpoints) {
		t.Errorf("the replacement should dial the client endpoints %v, got %v", wantEndpoints, dials[0].Endpoints)
	}
	checkStepFixtureWrites(t, f.writes, []fixtureWrite{
		{op: "patch", kind: stepFixtureMemberKind, name: name, status: true},
		{op: "patch", kind: stepFixtureMemberKind, name: name, status: false},
		{op: "delete", kind: stepFixtureMemberKind, name: name, status: false},
	})

	stored := stepFixtureMemberNamed(t, f, name)
	if stored.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing {
		t.Errorf("the member should be Replacing, got phase %q", stored.Status.Phase)
	}
	if stored.DeletionTimestamp.IsZero() {
		t.Error("the replaced member should be on its way out")
	}
	if !memberRemoved(&stored) {
		t.Error("the replaced member should be marked removed from etcd")
	}
	if got, want := memberToken(&stored), "recreate-3"; got != want {
		t.Errorf("the member should keep the token of its last recreate %q, got %q", want, got)
	}
	f.protocol.mu.Lock()
	listed := slices.Clone(f.protocol.members)
	f.protocol.mu.Unlock()
	if slices.ContainsFunc(listed, func(member Member) bool { return member.Name == name }) {
		t.Errorf("etcd should no longer list the replaced member, got %+v", listed)
	}
	if len(listed) != 2 {
		t.Errorf("etcd should list the two remaining voters, got %d", len(listed))
	}
	events := stepFixtureEvents(f)
	if !slices.ContainsFunc(events, func(event string) bool {
		return strings.Contains(event, eventMemberReplaced) && strings.Contains(event, message)
	}) {
		t.Errorf("the replacement should record a %s event carrying %q, got %v", eventMemberReplaced, message, events)
	}
}

// markStepFixtureMemberUnready scripts the step fixture as the last settled pass
// left a member that stopped answering: etcd lists it unready, the member
// status remembers when, and it last answered on its current template.
func markStepFixtureMemberUnready(t *testing.T, f *stepFixture, name string, at time.Time) {
	t.Helper()
	ctx := context.Background()
	f.protocol.mu.Lock()
	for i := range f.protocol.members {
		if f.protocol.members[i].Name == name {
			f.protocol.members[i].Ready = false
			f.protocol.members[i].Leader = false
		}
	}
	f.protocol.mu.Unlock()
	stored := stepFixtureMemberNamed(t, f, name)
	stored.Status.Ready = false
	stored.Status.Phase = etcdv1alpha1.EtcdMemberPhaseProvisioning
	stored.Status.Conditions = []metav1.Condition{{
		Type:               etcdv1alpha1.ConditionReady,
		Status:             metav1.ConditionFalse,
		Reason:             etcdv1alpha1.ReasonMemberNotReady,
		Message:            fmt.Sprintf("%s does not answer the etcd protocol", name),
		ObservedGeneration: stored.Generation,
		LastTransitionTime: metav1.NewTime(at),
	}}
	if err := f.client.Status().Update(ctx, &stored); err != nil {
		t.Fatalf("recording the not-ready status of %s: %v", name, err)
	}
	f.reset()
}

const stepFixtureMemberKind = "*v1alpha1.EtcdMember"

func stepFixtureMemberNamed(t *testing.T, f *stepFixture, name string) etcdv1alpha1.EtcdMember {
	t.Helper()
	for _, member := range f.storedMembers() {
		if member.Name == name {
			return member
		}
	}
	t.Fatalf("no EtcdMember called %s", name)
	return etcdv1alpha1.EtcdMember{}
}

func checkStepFixtureStage(t *testing.T, s stage, kind stageKind, phase etcdv1alpha1.EtcdClusterPhase,
	reason, message string, requeue time.Duration) {
	t.Helper()
	if s.kind != kind {
		t.Errorf("stage kind should be %d, got %d", kind, s.kind)
	}
	if s.phase != phase {
		t.Errorf("stage phase should be %q, got %q", phase, s.phase)
	}
	if s.reason != reason {
		t.Errorf("stage reason should be %q, got %q", reason, s.reason)
	}
	if s.message != message {
		t.Errorf("stage message should be %q, got %q", message, s.message)
	}
	if s.requeue != requeue {
		t.Errorf("stage requeue should be %v, got %v", requeue, s.requeue)
	}
}

func checkStepFixtureWrites(t *testing.T, got, want []fixtureWrite) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("writes should be %+v, got %+v", want, got)
	}
}

func stepFixtureProtocolCalls(f *stepFixture) []string {
	f.protocol.mu.Lock()
	defer f.protocol.mu.Unlock()
	return slices.Clone(f.protocol.calls)
}

func stepFixtureProtocolDials(f *stepFixture) []dialRecord {
	f.protocol.mu.Lock()
	defer f.protocol.mu.Unlock()
	return slices.Clone(f.protocol.dials)
}

func stepFixtureEvents(f *stepFixture) []string {
	var events []string
	for {
		select {
		case event := <-f.recorder.Events:
			events = append(events, event)
		default:
			return events
		}
	}
}
