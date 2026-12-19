package etcd

import (
	"strconv"
	"strings"
)

// The protocol arithmetic of membership: who a scale-down removes, whether a
// removal or a restart keeps the etcd cluster a quorum, where to move
// leadership, and the order a roll restarts members in. Each is a pure
// function of what etcd lists and nothing else; the controller passes act on
// what they return.

// quorumOf returns the fewest voters that have to answer for the etcd cluster
// to agree on anything: a majority of the voters. A majority of zero voters
// is zero rather than one, so a cluster with no voters listed has no quorum
// to hold and PDB arithmetic over an empty membership stays sane.
func quorumOf(voters int) int {
	if voters <= 0 {
		return 0
	}
	return voters/2 + 1
}

// tally counts the voters etcd lists and how many of them answer. A learner
// has no vote and answers for neither number.
func tally(listed []Member) (voters, answering int) {
	for _, member := range listed {
		if member.Learner {
			continue
		}
		voters++
		if member.Ready {
			answering++
		}
	}
	return voters, answering
}

// lifecycleSameMember reports whether two Member values name the same etcd
// member. etcd assigns a nonzero ID to every started member; a ghost that
// was added but not started has ID zero and is identified by its name or
// peer URL.
func lifecycleSameMember(a, b Member) bool {
	if a.ID != 0 && b.ID != 0 {
		return a.ID == b.ID
	}
	if a.Name != "" && b.Name != "" {
		return a.Name == b.Name
	}
	return a.PeerURL != "" && a.PeerURL == b.PeerURL
}

// afterRemoval returns how many voters the cluster etcd lists as listed has,
// and how many of them answer, once member is out of the configuration: the
// member that leaves counts in neither number. A learner never counts in
// either number, so a learner that answers does not take a voter's answer
// with it; removing a member the cluster does not list changes nothing.
func afterRemoval(listed []Member, member Member) (voters, answering int) {
	for _, listedMember := range listed {
		if listedMember.Learner || lifecycleSameMember(listedMember, member) {
			continue
		}
		voters++
		if listedMember.Ready {
			answering++
		}
	}
	return voters, answering
}

// removalKeepsQuorum reports whether removing member from the cluster etcd
// lists as listed still leaves a majority of the voters that remain
// answering. It is the check both sides of a removal make: the EtcdCluster
// before it scales down or rebuilds a member, and the finalizer of an
// EtcdMember before the member leaves the configuration; etcd itself refuses
// a removal that fails it. The last voter cannot leave: after it leaves there
// are zero voters, and a majority of zero is no quorum at all.
func removalKeepsQuorum(listed []Member, member Member) bool {
	voters, answering := afterRemoval(listed, member)
	return voters >= 1 && answering >= quorumOf(voters)
}

// afterRestart returns how many voters the cluster etcd lists as listed has,
// and how many of them answer, while member is down for a restart: the
// member still counts as a voter but does not answer, and a learner has no
// vote, so its restart changes neither number.
func afterRestart(listed []Member, member Member) (voters, answering int) {
	for _, listedMember := range listed {
		if listedMember.Learner {
			continue
		}
		voters++
		if listedMember.Ready && !lifecycleSameMember(listedMember, member) {
			answering++
		}
	}
	return voters, answering
}

// restartKeepsQuorum reports whether restarting member, its Pod going away
// and coming back on what the operator rendered now, keeps the quorum the
// etcd cluster has: the voters that answer stay a majority while it is down.
// A learner costs the voters nothing, a member that does not answer costs the
// cluster no answer, a cluster already below quorum has nothing a restart
// takes away, and the only voter of a one-member cluster has no majority to
// keep: each is allowed.
func restartKeepsQuorum(listed []Member, member Member) bool {
	voters, before := tally(listed)
	quorum := quorumOf(voters)
	if voters <= 1 || member.Learner || !member.Ready || before < quorum {
		return true
	}
	_, after := afterRestart(listed, member)
	return after >= quorum
}

// ordinalOf parses the suffix after the last '-' of a member name as a
// non-negative integer: "east-0" is ordinal 0 and "east-12" is ordinal 12.
// The second result is false when the name has no such suffix or the suffix
// is not digits fitting in an int.
func ordinalOf(name string) (int, bool) {
	i := strings.LastIndexByte(name, '-')
	if i < 0 || i == len(name)-1 {
		return 0, false
	}
	suffix := name[i+1:]
	for _, r := range suffix {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	ordinal, err := strconv.Atoi(suffix)
	if err != nil {
		return 0, false
	}
	return ordinal, true
}

// lifecycleHigherOrdinal reports whether a should be chosen over b under
// scale-down ordering: the higher ordinal goes first. Unparseable names rank
// below parseable ones; ties, including two unparseable names, break by name
// descending so the choice is deterministic.
func lifecycleHigherOrdinal(a, b Member) bool {
	aOrdinal, aOK := ordinalOf(a.Name)
	bOrdinal, bOK := ordinalOf(b.Name)
	if aOK != bOK {
		return aOK
	}
	if aOK && aOrdinal != bOrdinal {
		return aOrdinal > bOrdinal
	}
	if a.Name != b.Name {
		return a.Name > b.Name
	}
	if a.PeerURL != b.PeerURL {
		return a.PeerURL > b.PeerURL
	}
	return a.ID > b.ID
}

// scaleDownVictim returns the candidate a scale-down removes: the highest
// ordinal whose removal still leaves the cluster etcd lists as listed with a
// quorum of answering voters. Member names carry stable ordinals, so removing
// the highest ordinal shrinks the span of names without disturbing the
// lower ones; when that high ordinal is an answering voter and removing it
// would break quorum, the choice skips down to the next lower ordinal whose
// removal is safe (for example a silent member). Candidates whose removal
// would break quorum are never returned, and the second result is false when
// none is removable.
func scaleDownVictim(candidates []Member, listed []Member) (Member, bool) {
	var best Member
	found := false
	for _, candidate := range candidates {
		if !removalKeepsQuorum(listed, candidate) {
			continue
		}
		if !found || lifecycleHigherOrdinal(candidate, best) {
			best, found = candidate, true
		}
	}
	if !found {
		return Member{}, false
	}
	return best, true
}

// scaleToZeroVictim returns the member a scale-down to zero stops last and
// keeps the data of: the only candidate, the only voter etcd lists, and a
// voter that answers. The quorum arithmetic of removalKeepsQuorum does not
// apply to it: it is the last voter, which etcd refuses to remove by the
// protocol, so the operator stops it without MemberRemove and keeps its data
// claim. With another voter listed (a manual member), or a candidate that is
// not a healthy voter, the ordinary scale-down arithmetic decides and the
// second result is false.
func scaleToZeroVictim(candidates []Member, listed []Member) (Member, bool) {
	if len(candidates) != 1 {
		return Member{}, false
	}
	if voters, _ := tally(listed); voters != 1 {
		return Member{}, false
	}
	candidate := candidates[0]
	for _, member := range listed {
		if !lifecycleSameMember(member, candidate) {
			continue
		}
		if memberReady(member) {
			return member, true
		}
		return Member{}, false
	}
	return Member{}, false
}

// lifecycleOrdinalBefore reports whether a sorts before b by ordinal then
// name ascending. Unparseable names sort after parseable ones; equal
// ordinals break by name, then peer URL, then ID so the order is stable.
func lifecycleOrdinalBefore(a, b Member) bool {
	aOrdinal, aOK := ordinalOf(a.Name)
	bOrdinal, bOK := ordinalOf(b.Name)
	if aOK != bOK {
		return aOK
	}
	if aOK && aOrdinal != bOrdinal {
		return aOrdinal < bOrdinal
	}
	if a.Name != b.Name {
		return a.Name < b.Name
	}
	if a.PeerURL != b.PeerURL {
		return a.PeerURL < b.PeerURL
	}
	return a.ID < b.ID
}

// leaderCandidate returns the healthy voter to move leadership to as a
// best-effort step before removing or restarting a member: it must answer
// and be a voter (memberReady), must not already be the leader, and must not
// be the member being avoided (the victim or the member about to restart).
// Among those, the lowest ordinal wins with ties by name, so the choice is
// deterministic and prefers the original stable names. The second result is
// false when no such voter exists and the caller proceeds anyway.
func leaderCandidate(listed []Member, avoidID uint64) (Member, bool) {
	var best Member
	found := false
	for _, member := range listed {
		if !memberReady(member) || member.Leader || member.ID == avoidID {
			continue
		}
		if !found || lifecycleOrdinalBefore(member, best) {
			best, found = member, true
		}
	}
	if !found {
		return Member{}, false
	}
	return best, true
}

// rollCandidate returns the stale member of listed to restart next: stale
// followers first in ascending ordinal then name order, and the leader only
// when no stale follower remains. Restarting followers first keeps the
// current leader serving reads and writes while the rest of the membership
// changes its Pod template; restarting the leader last means its election
// happens after the followers already run the new template, and a stale
// learner is restarted like a follower because it has no vote or leadership
// to disturb. The second result is false when nothing etcd lists is stale.
func rollCandidate(listed []Member, stale map[uint64]bool) (Member, bool) {
	var follower, leader Member
	haveFollower, haveLeader := false, false
	for _, member := range listed {
		if !stale[member.ID] {
			continue
		}
		if member.Leader {
			if !haveLeader || lifecycleOrdinalBefore(member, leader) {
				leader, haveLeader = member, true
			}
			continue
		}
		if !haveFollower || lifecycleOrdinalBefore(member, follower) {
			follower, haveFollower = member, true
		}
	}
	if haveFollower {
		return follower, true
	}
	if haveLeader {
		return leader, true
	}
	return Member{}, false
}

// listedMember returns the member etcd lists that corresponds to the named
// member, or nil when etcd does not list it. The peer URL is matched first
// because etcd lists a member added but not started with an empty Name; only
// when no peer URL matches does the member's Name identify it. The returned
// pointer points into listed.
func listedMember(memberName string, peerURL string, listed []Member) *Member {
	if peerURL != "" {
		for i := range listed {
			if listed[i].PeerURL == peerURL {
				return &listed[i]
			}
		}
	}
	if memberName != "" {
		for i := range listed {
			if listed[i].Name == memberName {
				return &listed[i]
			}
		}
	}
	return nil
}

// memberReady reports whether a member is a voter that answers the etcd
// protocol. A learner is never ready even when it answers: it has no vote,
// so it cannot serve a quorum.
func memberReady(member Member) bool {
	return !member.Learner && member.Ready
}
