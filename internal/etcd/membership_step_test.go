package etcd

import (
	"context"
	"errors"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A member the scale-up creates is an endpoint in the very pass that creates
// it: status.endpoints follows the EtcdMember view, not the status the pass
// started with.
func TestScaleUpStepPublishesTheNewMembersEndpointInTheSamePass(t *testing.T) {
	f := newStepFixture(t, 3)
	f.setReplicas(5)
	p := f.newPass()

	s, err := p.scaleUp(context.Background())
	if err != nil {
		t.Fatalf("scaleUp: %v", err)
	}
	if s.passed() {
		t.Fatal("scaleUp should have created the next member and reported progress")
	}
	if _, err := p.finish(context.Background(), s, nil); err != nil {
		t.Fatalf("finish: %v", err)
	}

	stored := f.storedCluster()
	want := []string{
		ClientURL(stored, "events-0"),
		ClientURL(stored, "events-1"),
		ClientURL(stored, "events-2"),
		ClientURL(stored, "events-3"),
	}
	if !slices.Equal(stored.Status.Endpoints, want) {
		t.Errorf("status.endpoints should carry the new member in the pass that created it: want %v, got %v", want, stored.Status.Endpoints)
	}
	if got := statusMemberNames(stored.Status.Members); len(got) != 3 || slices.Contains(got, "events-3") {
		t.Errorf("the new member is not listed by etcd yet, so status.members should still hold the three old ones, got %v", got)
	}
}

// A member the scale-down removes leaves status.endpoints in the same pass,
// together with status.members.
func TestScaleDownStepDropsTheRemovedMemberEndpointInTheSamePass(t *testing.T) {
	f := newStepFixture(t, 3)
	f.setReplicas(1)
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

	stored := f.storedCluster()
	want := []string{
		ClientURL(stored, "events-0"),
		ClientURL(stored, "events-1"),
	}
	if !slices.Equal(stored.Status.Endpoints, want) {
		t.Errorf("status.endpoints should drop the removed member in the pass that removed it: want %v, got %v", want, stored.Status.Endpoints)
	}
	if got := statusMemberNames(stored.Status.Members); !slices.Equal(got, []string{"events-0", "events-1"}) {
		t.Errorf("status.members should drop the removed member too, got %v", got)
	}
}

// A member marked removed from etcd whose EtcdMember was never deleted — the
// foreground delete failed, or the operator died between mark and delete —
// is deleted again by the next pass: until its EtcdMember goes it holds its
// ordinal, and no new ordinal is created.
func TestRemovedMemberWhoseDeleteFailedIsDeletedByTheNextPass(t *testing.T) {
	ctx := context.Background()
	f := newStepFixture(t, 3)
	removed := "events-2"
	claim := &corev1.PersistentVolumeClaim{}
	if err := f.client.Get(ctx, client.ObjectKey{Namespace: f.cluster.Namespace, Name: ClaimName("data", removed)}, claim); err != nil {
		t.Fatalf("reading the data claim of %s: %v", removed, err)
	}
	if err := f.client.Delete(ctx, claim); err != nil {
		t.Fatalf("deleting the data claim of %s: %v", removed, err)
	}
	f.reset()
	f.failDelete = func(obj client.Object) error {
		if obj.GetName() != removed {
			return nil
		}
		f.failDelete = nil
		return errors.New("the API server refused the delete")
	}
	p := f.newPass()
	if _, err := p.repairMembers(ctx); err == nil {
		t.Fatal("repairMembers should report the refused delete of the replaced member")
	}
	stored := stepFixtureMemberNamed(t, f, removed)
	if !memberRemoved(&stored) {
		t.Fatalf("%s should be marked removed after the removal", removed)
	}
	if !stored.DeletionTimestamp.IsZero() {
		t.Fatalf("%s should not be deleted while the DELETE is refused", removed)
	}

	f.reset()
	p = f.newPass()
	s, err := p.reconcileTerminating(ctx)
	if err != nil {
		t.Fatalf("reconcileTerminating: %v", err)
	}
	if s.passed() {
		t.Fatal("the pass should wait for the marked-removed member to be deleted, not pass over it")
	}
	stored = stepFixtureMemberNamed(t, f, removed)
	if stored.DeletionTimestamp.IsZero() {
		t.Errorf("%s should be deleted again by the next pass", removed)
	}
	for _, member := range f.storedMembers() {
		if member.Name == "events-3" {
			t.Errorf("the pass must not create a new ordinal while %s is still terminating", removed)
		}
	}
	if got := len(f.storedMembers()); got != 3 {
		t.Errorf("the pass should keep the three EtcdMembers until the finalizer releases %s, got %d", removed, got)
	}
	for _, member := range p.membership.active() {
		if member.Name == removed {
			t.Errorf("the removed member %s must not be treated as active", removed)
		}
	}
	for _, endpoint := range p.membership.statusEndpoints() {
		if endpoint == ClientURL(f.storedCluster(), removed) {
			t.Errorf("the removed member %s must not be an endpoint", removed)
		}
	}
}

// The live pass runs the documented Protocol order, one statement of it.
func TestProtocolOrderIsTheDocumentedTwelveSteps(t *testing.T) {
	want := []string{
		"forming",
		"authentication",
		"alarm remediation",
		"ghost removal",
		"learner promotion",
		"learner addition",
		"member repair",
		"readiness gate",
		"retained-data restore",
		"scale-down",
		"scale-up",
		"roll",
	}
	got := make([]string, 0, len(protocolOrder))
	for _, step := range protocolOrder {
		got = append(got, step.name)
	}
	if !slices.Equal(got, want) {
		t.Errorf("Protocol order step names mismatch:\n  want %v\n  got  %v", want, got)
	}
}

// An error returned by a Step ends the pass with that error, not with Ready.
func TestProtocolStepErrorEndsThePassWithAnError(t *testing.T) {
	f := newStepFixture(t, 3)
	f.protocol.failures["AuthEnabled"] = errors.New("the etcd cluster does not answer")
	p := f.newPass()

	s, err := p.protocolActions(context.Background())
	if err == nil {
		t.Fatal("an error from a Step should end the pass with that error")
	}
	if !s.passed() || s.kind == stageReady {
		t.Errorf("an error ends the pass alone, with the zero Stage, got %+v", s)
	}
	if _, finishErr := p.finish(context.Background(), s, err); finishErr == nil {
		t.Fatal("the pass should end with the step error, not as Ready")
	}
	if len(f.writes) != 0 {
		t.Errorf("a pass ended by a step error must not write status, got %+v", f.writes)
	}
}
