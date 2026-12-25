package etcd

import (
	"slices"
	"testing"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The ghosts are the entries etcd lists that no EtcdMember stands for: one at
// a peer URL none has, and one of two entries at one peer URL, which is what
// two passes adding the same member as a learner at once leave behind (the
// handoff window of a sharded operator). Of the entries claiming one
// EtcdMember, the one that answers is its member's and else the first listed;
// every other one is a ghost.
func TestMembershipGhostsAreTheEntriesNoMemberStandsFor(t *testing.T) {
	cluster := testCluster()
	members := []*etcdv1alpha1.EtcdMember{testMembershipMember(t, cluster, 0), testMembershipMember(t, cluster, 1)}
	first, second := PeerURL(cluster, "events-0"), PeerURL(cluster, "events-1")
	cases := []struct {
		name   string
		listed []Member
		want   []uint64
	}{
		{"nothing", []Member{
			{ID: 101, Name: "events-0", PeerURL: first, Ready: true},
			{ID: 102, Name: "events-1", PeerURL: second, Ready: true},
		}, nil},
		{"a member nobody stands for", []Member{
			{ID: 101, Name: "events-0", PeerURL: first, Ready: true},
			{ID: 900, PeerURL: "https://old-member:2380", Ready: true},
		}, []uint64{900}},
		{"a second entry behind the member that answers", []Member{
			{ID: 102, Name: "events-1", PeerURL: second, Ready: true},
			{ID: 103, PeerURL: second, Learner: true},
		}, []uint64{103}},
		{"a second entry ahead of the member that answers", []Member{
			{ID: 103, PeerURL: second, Learner: true},
			{ID: 102, Name: "events-1", PeerURL: second, Ready: true},
		}, []uint64{103}},
		{"two entries neither of which answers", []Member{
			{ID: 102, PeerURL: second, Learner: true},
			{ID: 103, PeerURL: second, Learner: true},
		}, []uint64{103}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMembership(cluster, members, nil)
			m.listed = tc.listed
			var got []uint64
			for _, ghost := range m.ghosts() {
				got = append(got, ghost.ID)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("ghosts: want %v, got %v", tc.want, got)
			}
		})
	}
}

// A ghost learner leaves before the pass waits on it. Two passes over the
// cluster at once may each add the same member as a learner, and etcd then
// lists a second entry at the peer URL of the member that nothing ever
// starts on. A pass that waited for it to catch up would wait for good, and
// the status it built meanwhile names the member twice, which the API server
// refuses: the pass would end in an error before it got to the ghost. The
// pass takes the entry out, wherever etcd lists it, and the member that
// answers keeps its place.
func TestAGhostLearnerLeavesBeforeThePassWaitsOnIt(t *testing.T) {
	for _, ahead := range []bool{false, true} {
		name := "behind the member"
		if ahead {
			name = "ahead of the member"
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			cluster, members := h.readyCluster("ghost", 1)
			ghost := Member{ID: 4242, PeerURL: PeerURL(cluster, members[0].Name), Learner: true}
			h.protocol.mu.Lock()
			member := h.protocol.members[0]
			if ahead {
				h.protocol.members = []Member{ghost, member}
			} else {
				h.protocol.members = []Member{member, ghost}
			}
			h.protocol.mu.Unlock()

			// settle fails the test on a pass that errors: the pass over the
			// duplicate is the one that would.
			stored, settled := h.settle(cluster)
			if len(settled) != 1 || settled[0].Name != members[0].Name {
				t.Errorf("the EtcdMembers should be the one that answers, got %v", settled)
			}
			h.protocol.mu.Lock()
			listed := slices.Clone(h.protocol.members)
			h.protocol.mu.Unlock()
			if len(listed) != 1 || listed[0].ID != member.ID || listed[0].Learner {
				t.Errorf("etcd should list the member that answers alone, got %+v", listed)
			}
			if names := statusMemberNames(stored.Status.Members); len(names) != 1 || names[0] != members[0].Name {
				t.Errorf("status.members should name the member alone, got %v", names)
			}
		})
	}
}

// A second entry for a member is not reported twice while a member is going.
// The pass that takes a terminating member out of etcd ends there and writes
// the status it built from the same live list; naming the member twice is
// refused by the API server, and the pass would end in an error before any
// pass got to the second entry. The status names the member once, the
// member that is going leaves, and the cluster settles without the second
// entry.
func TestASecondEntryForAMemberIsNotReportedTwice(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("dup", 3)
	// Member 2 is going: deleted, its finalizer holding it until it is out
	// of etcd and its Pod and claims are gone.
	if err := h.client.Delete(t.Context(), &members[2]); err != nil {
		t.Fatalf("deleting EtcdMember %s: %v", members[2].Name, err)
	}
	// Meanwhile etcd lists a second entry at the peer URL of member 0.
	h.protocol.mu.Lock()
	h.protocol.members = append(h.protocol.members, Member{ID: 4242, PeerURL: PeerURL(cluster, members[0].Name), Learner: true})
	h.protocol.mu.Unlock()

	stored, settled := h.settle(cluster)

	if len(settled) != 3 {
		t.Errorf("the cluster should settle with its three members, got %v", settled)
	}
	h.protocol.mu.Lock()
	listed := slices.Clone(h.protocol.members)
	h.protocol.mu.Unlock()
	var listedNames []string
	for _, entry := range listed {
		listedNames = append(listedNames, entry.Name)
	}
	if len(listedNames) != 3 || slices.Contains(listedNames, "") {
		t.Errorf("etcd should list the three members by name, got %+v", listed)
	}
	if names := statusMemberNames(stored.Status.Members); len(names) != 3 {
		t.Errorf("status.members should name three members, got %v", names)
	}
}

// statusMemberNames returns the names of the members of a cluster status.
func statusMemberNames(entries []etcdv1alpha1.EtcdClusterMember) []string {
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name)
	}
	return names
}
