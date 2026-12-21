package etcd

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// testMembershipMember returns an EtcdMember of cluster that the cluster
// controller owns.
func testMembershipMember(t *testing.T, cluster *etcdv1alpha1.EtcdCluster, ordinal int) *etcdv1alpha1.EtcdMember {
	t.Helper()
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:      MemberName(cluster, ordinal),
			Namespace: cluster.Namespace,
			Labels:    map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
		},
	}
	if err := own(cluster, member, etcdScheme); err != nil {
		t.Fatalf("owning %s: %v", member.Name, err)
	}
	return member
}

// testManualMember returns an EtcdMember a user created by hand: no
// controller owner.
func testManualMember(cluster *etcdv1alpha1.EtcdCluster, name string) *etcdv1alpha1.EtcdMember {
	return &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: cluster.Namespace,
			Labels:    map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
		},
	}
}

// testListingMembers returns the etcd members of the three members of
// cluster, all voters, all answering.
func testListingMembers(cluster *etcdv1alpha1.EtcdCluster, names ...string) []Member {
	members := make([]Member, 0, len(names))
	for i, name := range names {
		members = append(members, Member{
			ID:        uint64(101 + i),
			Name:      name,
			PeerURL:   PeerURL(cluster, name),
			ClientURL: ClientURL(cluster, name),
			Ready:     true,
		})
	}
	return members
}

// A live refresh populates the listed view, names the status view from the
// members and the peer URLs, exposes the live cluster ID, and dials the
// non-terminating members' client URLs.
func TestMembershipRefreshPopulatesViewsAndClusterID(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	members := []*etcdv1alpha1.EtcdMember{testMembershipMember(t, cluster, 0), testMembershipMember(t, cluster, 1)}
	fake := newFakeProtocol()
	fake.members = []Member{
		{ID: 101, PeerURL: PeerURL(cluster, "events-0"), ClientURL: ClientURL(cluster, "events-0"), Ready: true},
		{ID: 102, Name: "events-1", PeerURL: PeerURL(cluster, "events-1"), ClientURL: ClientURL(cluster, "events-1"), Learner: true},
	}
	fake.clusterID = 42
	m := newMembership(cluster, members, nil)
	protocol := m.refresh(ctx, fake.dial, Identity{CA: []byte("ca")})
	if protocol == nil {
		t.Fatal("refresh should return the open protocol")
	}
	// Closing failure leaves nothing a retry fixes.
	_ = protocol.Close()
	if !m.isLive() {
		t.Fatal("refresh against an answering etcd should be live")
	}
	if err := m.liveError(); err != nil {
		t.Errorf("an answering etcd should leave no live error, got %v", err)
	}
	if got := m.observedClusterID(); got != 42 {
		t.Errorf("cluster ID: want 42, got %d", got)
	}
	if got := m.listedMembers(); len(got) != 2 || got[0].ID != 101 || got[1].ID != 102 {
		t.Errorf("listed members: want 101 and 102, got %v", got)
	}
	want := []etcdv1alpha1.EtcdClusterMember{
		{Name: "events-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "events-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberLearner, Ready: false},
	}
	if diff := cmp.Diff(want, m.statusEntries()); diff != "" {
		t.Errorf("status view mismatch (-want +got):\n%s", diff)
	}
	wantEndpoints := []string{ClientURL(cluster, "events-0"), ClientURL(cluster, "events-1")}
	if len(fake.dials) != 1 || !slices.Equal(fake.dials[0].Endpoints, wantEndpoints) {
		t.Errorf("dial endpoints: want %v, got %v", wantEndpoints, fake.dials)
	}
}

// A failed dial leaves the membership unknown: not live, with the dial error,
// the stored status view untouched and no protocol call made.
func TestMembershipRefreshDialFailureIsUnknown(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	members := []*etcdv1alpha1.EtcdMember{testMembershipMember(t, cluster, 0)}
	initial := []etcdv1alpha1.EtcdClusterMember{
		{Name: "events-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
	}
	fake := newFakeProtocol()
	fake.failures["Dial"] = errors.New("etcd is down")
	m := newMembership(cluster, members, initial)
	if protocol := m.refresh(ctx, fake.dial, Identity{}); protocol != nil {
		t.Fatal("a failed dial should return no protocol")
	}
	if m.isLive() {
		t.Fatal("a failed dial should not be live")
	}
	if m.liveError() == nil {
		t.Fatal("a failed dial should record the error")
	}
	if _, state := m.lookup(members[0]); state != listingUnknown {
		t.Errorf("a failed dial should leave the lookup unknown, got %v", state)
	}
	if diff := cmp.Diff(initial, m.statusEntries()); diff != "" {
		t.Errorf("a failed dial must not change the status view (-want +got):\n%s", diff)
	}
	if len(fake.calls) != 0 {
		t.Errorf("a failed dial should make no protocol call, got %v", fake.calls)
	}
}

// When etcd answers the dial but not the member list, the known status
// members are probed on their own and their readiness moves, while the
// membership stays unknown for lookups.
func TestMembershipRefreshMembersFailureProbesKnownMembers(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	members := []*etcdv1alpha1.EtcdMember{testMembershipMember(t, cluster, 0), testMembershipMember(t, cluster, 1)}
	initial := []etcdv1alpha1.EtcdClusterMember{
		{Name: "events-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
		{Name: "events-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter, Ready: false},
	}
	fake := newFakeProtocol()
	fake.failures["Members"] = errors.New("quorum lost")
	fake.members = []Member{{Name: "events-1", Ready: true}}
	m := newMembership(cluster, members, initial)
	protocol := m.refresh(ctx, fake.dial, Identity{})
	if protocol == nil {
		t.Fatal("refresh should return the protocol when the dial succeeded")
	}
	// Closing failure leaves nothing a retry fixes.
	_ = protocol.Close()
	if m.isLive() {
		t.Fatal("an unanswered member list should not be live")
	}
	if m.liveError() == nil {
		t.Fatal("an unanswered member list should record the error")
	}
	if _, state := m.lookup(members[0]); state != listingUnknown {
		t.Errorf("an unanswered member list should leave the lookup unknown, got %v", state)
	}
	want := []etcdv1alpha1.EtcdClusterMember{
		{Name: "events-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter, Ready: false},
		{Name: "events-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter, Ready: true},
	}
	if diff := cmp.Diff(want, m.statusEntries()); diff != "" {
		t.Errorf("status view mismatch (-want +got):\n%s", diff)
	}
}

// A cluster with no non-terminating member has no endpoint to dial: refresh
// does nothing and records no error.
func TestMembershipRefreshWithoutEndpointsDoesNotDial(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := testMembershipMember(t, cluster, 0)
	now := metav1.Now()
	member.DeletionTimestamp = &now
	member.Finalizers = []string{etcdv1alpha1.EtcdMemberFinalizer}
	fake := newFakeProtocol()
	m := newMembership(cluster, []*etcdv1alpha1.EtcdMember{member}, nil)
	if protocol := m.refresh(ctx, fake.dial, Identity{}); protocol != nil {
		t.Fatal("a cluster with nothing to dial should return no protocol")
	}
	if m.isLive() || m.liveError() != nil {
		t.Errorf("a cluster with nothing to dial should stay cleanly unobserved, got live %v error %v", m.isLive(), m.liveError())
	}
	if len(fake.dials) != 0 {
		t.Errorf("a cluster with nothing to dial should not dial, got %v", fake.dials)
	}
}

// The lookup tells the three cases apart: etcd unreachable, etcd answered and
// does not list the member, and etcd lists the member; the returned entry is
// a copy.
func TestMembershipLookupIsTriState(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	members := []*etcdv1alpha1.EtcdMember{testMembershipMember(t, cluster, 0), testMembershipMember(t, cluster, 1)}

	unknown := newMembership(cluster, members, nil)
	if entry, state := unknown.lookup(members[0]); entry != nil || state != listingUnknown {
		t.Errorf("without an observation the lookup should be unknown, got %v %v", entry, state)
	}

	fake := newFakeProtocol()
	fake.members = []Member{{ID: 101, PeerURL: PeerURL(cluster, "events-0"), ClientURL: ClientURL(cluster, "events-0"), Ready: true}}
	listed := newMembership(cluster, members, nil)
	// Closing failure leaves nothing a retry fixes.
	_ = listed.refresh(ctx, fake.dial, Identity{}).Close()
	entry, state := listed.lookup(members[0])
	if state != listingListed || entry == nil || entry.ID != 101 {
		t.Fatalf("a listed member should come back listed, got %v %v", entry, state)
	}
	entry.ID = 999
	if got := listed.listedMembers()[0].ID; got != 101 {
		t.Errorf("the lookup entry must be a copy, mutating it changed the listed view to %d", got)
	}
	if entry, state := listed.lookup(members[1]); entry != nil || state != listingNotListed {
		t.Errorf("a member etcd does not list should be not listed, got %v %v", entry, state)
	}
}

// The filters pick the members each kind of pass action may touch.
func TestMembershipFilters(t *testing.T) {
	cluster := testCluster()
	managed := testMembershipMember(t, cluster, 0)
	manual := testManualMember(cluster, "events-9")
	controller := true
	foreign := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "events-8",
			Namespace: cluster.Namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "other.example.io/v1", Kind: "Other", Name: "other",
				UID: types.UID("22222222-2222-2222-2222-222222222222"), Controller: &controller,
			}},
		},
	}
	terminating := testMembershipMember(t, cluster, 1)
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	terminating.Finalizers = []string{etcdv1alpha1.EtcdMemberFinalizer}
	m := newMembership(cluster, []*etcdv1alpha1.EtcdMember{managed, manual, foreign, terminating}, nil)

	names := func(members []*etcdv1alpha1.EtcdMember) []string {
		out := make([]string, 0, len(members))
		for _, member := range members {
			out = append(out, member.Name)
		}
		return out
	}
	if got := len(m.all()); got != 4 {
		t.Errorf("all: want 4, got %d", got)
	}
	if got, want := names(m.terminating()), []string{"events-1"}; !slices.Equal(got, want) {
		t.Errorf("terminating: want %v, got %v", want, got)
	}
	if got, want := names(m.nonTerminating()), []string{"events-0", "events-9", "events-8"}; !slices.Equal(got, want) {
		t.Errorf("nonTerminating: want %v, got %v", want, got)
	}
	if got, want := names(m.active()), []string{"events-0", "events-9"}; !slices.Equal(got, want) {
		t.Errorf("active: want %v, got %v", want, got)
	}
	if got, want := names(m.managed()), []string{"events-0"}; !slices.Equal(got, want) {
		t.Errorf("managed: want %v, got %v", want, got)
	}
}

// Removing a member drops it from the listed view by member ID and from the
// status view by name or member ID; a member etcd never listed is dropped by
// name only.
func TestMembershipRemoveDropsFromBothViews(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	members := []*etcdv1alpha1.EtcdMember{testMembershipMember(t, cluster, 0), testMembershipMember(t, cluster, 1)}
	fake := newFakeProtocol()
	fake.members = testListingMembers(cluster, "events-0", "events-1")
	m := newMembership(cluster, members, nil)
	// Closing failure leaves nothing a retry fixes.
	_ = m.refresh(ctx, fake.dial, Identity{}).Close()

	snapshot := m.statusEntries()
	m.remove("events-1", 102)
	if got := m.listedMembers(); len(got) != 1 || got[0].ID != 101 {
		t.Errorf("remove by ID should drop events-1 from the listed view, got %v", got)
	}
	if got := m.statusEntries(); len(got) != 1 || got[0].Name != "events-0" {
		t.Errorf("remove by ID should drop events-1 from the status view, got %v", got)
	}
	if len(snapshot) != 2 {
		t.Errorf("a status snapshot must not change after the module moves on, got %v", snapshot)
	}

	m.remove("", 101)
	if got := m.listedMembers(); len(got) != 0 {
		t.Errorf("remove by ID should drop events-0 from the listed view, got %v", got)
	}
	if got := m.statusEntries(); len(got) != 0 {
		t.Errorf("remove by MemberID should drop events-0 from the status view, got %v", got)
	}

	statusOnly := newMembership(cluster, members, []etcdv1alpha1.EtcdClusterMember{
		{Name: "events-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter},
		{Name: "events-1", MemberID: "102", State: etcdv1alpha1.EtcdMemberVoter},
	})
	statusOnly.remove("events-1", 0)
	if got := statusOnly.statusEntries(); len(got) != 1 || got[0].Name != "events-0" {
		t.Errorf("a member etcd does not list should drop from the status view by name, got %v", got)
	}
}

// Creating a member CR through the module owns it, labels it, gives it the
// finalizer and its template, and adds it to the CR view.
func TestMembershipCreateOwnsAndAddsTheMember(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	c := fake.NewClientBuilder().WithScheme(etcdScheme).Build()
	m := newMembership(cluster, nil, nil)
	created, err := m.create(ctx, c, etcdScheme, "events-0", testPodTemplate())
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.Name != "events-0" {
		t.Errorf("created member name: want events-0, got %s", created.Name)
	}
	stored := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: "events-0"}, stored); err != nil {
		t.Fatalf("reading the created member: %v", err)
	}
	if stored.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name {
		t.Errorf("created member labels: %v", stored.Labels)
	}
	if !slices.Contains(stored.Finalizers, etcdv1alpha1.EtcdMemberFinalizer) {
		t.Errorf("created member finalizers: %v", stored.Finalizers)
	}
	owner := metav1.GetControllerOf(stored)
	if owner == nil || owner.UID != cluster.UID {
		t.Errorf("created member should be owned by the cluster, got %v", owner)
	}
	if diff := cmp.Diff(testPodTemplate(), stored.Spec.PodTemplate); diff != "" {
		t.Errorf("created member template mismatch (-want +got):\n%s", diff)
	}
	if got := m.all(); len(got) != 1 || got[0].Name != "events-0" {
		t.Errorf("the created member should be in the CR view, got %v", got)
	}
}

// Recording a learner appends it to the status view, sorted by name.
func TestMembershipRecordLearnerAddsSortedStatusEntry(t *testing.T) {
	cluster := testCluster()
	m := newMembership(cluster, nil, nil)
	m.recordLearner("events-1", 1002)
	m.recordLearner("events-0", 1001)
	want := []etcdv1alpha1.EtcdClusterMember{
		{Name: "events-0", MemberID: "1001", State: etcdv1alpha1.EtcdMemberLearner},
		{Name: "events-1", MemberID: "1002", State: etcdv1alpha1.EtcdMemberLearner},
	}
	if diff := cmp.Diff(want, m.statusEntries()); diff != "" {
		t.Errorf("status view mismatch (-want +got):\n%s", diff)
	}
}

// Clearing the status view leaves it empty and does not alias a snapshot
// taken before.
func TestMembershipClearStatus(t *testing.T) {
	cluster := testCluster()
	m := newMembership(cluster, nil, []etcdv1alpha1.EtcdClusterMember{
		{Name: "events-0", MemberID: "101", State: etcdv1alpha1.EtcdMemberVoter},
	})
	before := m.statusEntries()
	m.clearStatus()
	if got := m.statusEntries(); len(got) != 0 {
		t.Errorf("clearStatus should empty the status view, got %v", got)
	}
	if len(before) != 1 {
		t.Errorf("a snapshot must not change after clearStatus, got %v", before)
	}
}

var _ = corev1.PodTemplateSpec{}
