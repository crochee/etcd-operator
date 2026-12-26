package etcd

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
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
// members and the peer URLs, exposes the live cluster ID, dials the
// non-terminating members' client URLs and probes each listed member on its
// own connection, and returns the alarms the members raised, each once.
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
	// Every member reports the alarms of the cluster: a pass counts each once.
	fake.alarms = []Alarm{{Type: "NOSPACE", MemberID: 101}, {Type: "CORRUPT", MemberID: 102}}
	m := newMembership(cluster, members, nil)
	protocol, alarms := m.refresh(ctx, fake.dial, Identity{CA: []byte("ca")})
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
	if len(fake.dials) != 3 || !slices.Equal(fake.dials[0].Endpoints, wantEndpoints) {
		t.Errorf("dial endpoints: want %v and a probe of each member, got %v", wantEndpoints, fake.dials)
	}
	// Each listed member is probed over a connection dialed to its client
	// URL alone.
	wantProbes := slices.Sorted(slices.Values([]string{ClientURL(cluster, "events-0"), ClientURL(cluster, "events-1")}))
	if got := probedDials(fake.dials[1:]); !slices.Equal(got, wantProbes) {
		t.Errorf("probe dials: want %v, got %v", wantProbes, got)
	}
	// The alarms come from the probes: every member reports those of the
	// cluster, and a pass counts each once. Here one member answers.
	if diff := cmp.Diff([]Alarm{{Type: "NOSPACE", MemberID: 101}, {Type: "CORRUPT", MemberID: 102}}, alarms); diff != "" {
		t.Errorf("the alarms the answering member raised (-want +got):\n%s", diff)
	}
}

// Every member reports the alarms of the cluster: the refresh hands the pass
// each alarm once, however many members answered.
func TestMembershipRefreshCountsEachAlarmOnce(t *testing.T) {
	cluster := testCluster()
	members := []*etcdv1alpha1.EtcdMember{testMembershipMember(t, cluster, 0), testMembershipMember(t, cluster, 1)}
	fake := newFakeProtocol()
	fake.members = testListingMembers(cluster, "events-0", "events-1")
	fake.alarms = []Alarm{{Type: "NOSPACE", MemberID: 101}, {Type: "CORRUPT", MemberID: 102}}
	m := newMembership(cluster, members, nil)

	protocol, alarms := m.refresh(context.Background(), fake.dial, Identity{})
	// Closing failure leaves nothing a retry fixes.
	_ = protocol.Close()

	if diff := cmp.Diff(fake.alarms, alarms); diff != "" {
		t.Errorf("two members answering, the alarms should still come once each (-want +got):\n%s", diff)
	}
}

// probedDials returns the endpoints of the dials that asked for one, sorted.
func probedDials(dials []dialRecord) []string {
	var probed []string
	for _, dial := range dials {
		if len(dial.Endpoints) == 1 {
			probed = append(probed, dial.Endpoints[0])
		}
	}
	return slices.Sorted(slices.Values(probed))
}

// A failed dial leaves the membership unknown: not live, with the dial error,
// the stored status view untouched, no protocol call made, nothing probed.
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
	if protocol, alarms := m.refresh(ctx, fake.dial, Identity{}); protocol != nil || alarms != nil {
		t.Fatalf("a failed dial should return no protocol and no alarms, got %v and %v", protocol, alarms)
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
// membership stays unknown for lookups; no alarms come back, since nothing
// is remediated without a quorum.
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
	protocol, alarms := m.refresh(ctx, fake.dial, Identity{})
	if protocol == nil {
		t.Fatal("refresh should return the protocol when the dial succeeded")
	}
	if alarms != nil {
		t.Errorf("a cluster whose member list does not answer should report no alarms, got %v", alarms)
	}
	// Each known member is probed over a connection dialed to its client
	// URL alone, beside the client that was to list them.
	wantProbes := slices.Sorted(slices.Values([]string{ClientURL(cluster, "events-0"), ClientURL(cluster, "events-1")}))
	if got := probedDials(fake.dials[1:]); len(fake.dials) != 3 || !slices.Equal(got, wantProbes) {
		t.Errorf("the fallback should probe each known member on a connection of its own: %d dials, probes %v, want %v", len(fake.dials), got, wantProbes)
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
// dials nothing, probes nothing and records no error.
func TestMembershipRefreshWithoutEndpointsDoesNotDial(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := testMembershipMember(t, cluster, 0)
	now := metav1.Now()
	member.DeletionTimestamp = &now
	member.Finalizers = []string{etcdv1alpha1.EtcdMemberFinalizer}
	fake := newFakeProtocol()
	m := newMembership(cluster, []*etcdv1alpha1.EtcdMember{member}, nil)
	if protocol, alarms := m.refresh(ctx, fake.dial, Identity{}); protocol != nil || alarms != nil {
		t.Fatalf("a cluster with nothing to dial should return no protocol and no alarms, got %v and %v", protocol, alarms)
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
	protocol, _ := listed.refresh(ctx, fake.dial, Identity{})
	// Closing failure leaves nothing a retry fixes.
	_ = protocol.Close()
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
	protocol, _ := m.refresh(ctx, fake.dial, Identity{})
	// Closing failure leaves nothing a retry fixes.
	_ = protocol.Close()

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

// Removing a member leaves every view a caller took before the removal as it
// was: the listed view is filtered through a copy, and a member etcd lists is
// dropped by name as well as by member ID.
func TestMembershipRemoveIsCopyOnWriteAndMatchesByName(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	members := []*etcdv1alpha1.EtcdMember{testMembershipMember(t, cluster, 0), testMembershipMember(t, cluster, 1)}
	fake := newFakeProtocol()
	fake.members = testListingMembers(cluster, "events-0", "events-1")
	m := newMembership(cluster, members, nil)
	protocol, _ := m.refresh(ctx, fake.dial, Identity{})
	// Closing failure leaves nothing a retry fixes.
	_ = protocol.Close()

	listedBefore := m.listedMembers()
	statusBefore := m.statusEntries()
	m.remove("events-1", 102)
	if len(listedBefore) != 2 || listedBefore[0].ID != 101 || listedBefore[1].ID != 102 {
		t.Errorf("a listed view taken before remove must keep its members, got %v", listedBefore)
	}
	if len(statusBefore) != 2 || statusBefore[1].Name != "events-1" {
		t.Errorf("a status view taken before remove must keep its members, got %v", statusBefore)
	}
	if got := m.listedMembers(); len(got) != 1 || got[0].ID != 101 {
		t.Errorf("remove should drop events-1 from the listed view, got %v", got)
	}

	byName := newMembership(cluster, members, nil)
	protocol, _ = byName.refresh(ctx, fake.dial, Identity{})
	// Closing failure leaves nothing a retry fixes.
	_ = protocol.Close()
	byName.remove("events-1", 0)
	if got := byName.listedMembers(); len(got) != 1 || got[0].ID != 101 {
		t.Errorf("remove by name should drop events-1 from the listed view, got %v", got)
	}
	if got := byName.statusEntries(); len(got) != 1 || got[0].Name != "events-0" {
		t.Errorf("remove by name should drop events-1 from the status view, got %v", got)
	}
}

// Removing a duplicate ghost entry by its member ID keeps the standing entry
// and its member active: the two entries share a name, and only the targeted
// member ID leaves the listed view.
func TestMembershipRemoveGhostByIDKeepsTheStandingMember(t *testing.T) {
	cluster := testCluster()
	standing := testMembershipMember(t, cluster, 0)
	standing.Status.MemberID = "101"
	live := testMembershipMember(t, cluster, 1)
	live.Status.MemberID = "102"
	m := newMembership(cluster, []*etcdv1alpha1.EtcdMember{standing, live}, nil)
	m.live = true
	m.listed = []Member{
		{ID: 101, Name: standing.Name, PeerURL: PeerURL(cluster, standing.Name), ClientURL: ClientURL(cluster, standing.Name), Ready: true, Leader: true},
		{ID: 4242, Name: standing.Name, PeerURL: PeerURL(cluster, "old-member"), ClientURL: ClientURL(cluster, "old-member"), Ready: true},
		{ID: 102, Name: live.Name, PeerURL: PeerURL(cluster, live.Name), ClientURL: ClientURL(cluster, live.Name), Ready: true},
	}
	m.projectStatus()

	m.remove(standing.Name, 4242)

	if got := m.listedMembers(); len(got) != 2 || got[0].ID != 101 || got[1].ID != 102 {
		t.Errorf("removing the ghost entry by its ID should keep the real entries listed, got %+v", got)
	}
	if !slices.ContainsFunc(m.active(), func(member *etcdv1alpha1.EtcdMember) bool { return member.Name == standing.Name }) {
		t.Errorf("the standing member %s should stay active after its duplicate ghost leaves", standing.Name)
	}
	if memberRemoved(standing) {
		t.Errorf("the standing member %s should not be marked removed when its duplicate ghost leaves", standing.Name)
	}
	wantEndpoints := []string{ClientURL(cluster, standing.Name), ClientURL(cluster, live.Name)}
	if got := m.statusEndpoints(); !slices.Equal(got, wantEndpoints) {
		t.Errorf("the standing member %s should stay an endpoint: want %v, got %v", standing.Name, wantEndpoints, got)
	}
}
