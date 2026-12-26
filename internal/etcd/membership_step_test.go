package etcd

import (
	"context"
	"slices"
	"testing"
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
