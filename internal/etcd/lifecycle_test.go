package etcd

import "testing"

// The tests in this file pin the protocol arithmetic of membership: who a
// scale-down removes, whether a removal keeps quorum, whether a restart does,
// and in what order a roll restarts members. They are pure functions of what
// etcd lists; the controller passes are judged elsewhere.

// lifecycleVoter builds a member that answers as a voter; leader makes it the
// leader, ready=false one that does not answer.
func lifecycleVoter(id uint64, name string, leader, ready bool) Member {
	return Member{ID: id, Name: name, PeerURL: "https://" + name + ":2380", Leader: leader, Ready: ready}
}

// lifecycleLearner builds a member that has been added as a learner; ready
// says whether it has started and answers.
func lifecycleLearner(id uint64, name string, ready bool) Member {
	return Member{ID: id, Name: name, PeerURL: "https://" + name + ":2380", Learner: true, Ready: ready}
}

// quorumOf is the majority of the voters, and a majority of zero voters is
// zero rather than one.
func TestQuorumMath(t *testing.T) {
	for _, tc := range []struct {
		voters int
		want   int
	}{
		{0, 0},
		{1, 1},
		{2, 2},
		{3, 2},
		{4, 3},
		{5, 3},
		{6, 4},
		{7, 4},
	} {
		if got := quorumOf(tc.voters); got != tc.want {
			t.Errorf("quorumOf(%d) = %d; want %d", tc.voters, got, tc.want)
		}
	}
}

// tally counts voters and the voters that answer; a learner is neither.
func TestQuorumTally(t *testing.T) {
	for _, tc := range []struct {
		name          string
		listed        []Member
		wantVoters    int
		wantAnswering int
	}{
		{"no members", nil, 0, 0},
		{"three answering voters", []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, true),
			lifecycleVoter(3, "east-2", false, true),
		}, 3, 3},
		{"voters answer unevenly", []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, false),
			lifecycleVoter(3, "east-2", false, false),
		}, 3, 1},
		{"learners are not voters", []Member{
			lifecycleLearner(1, "east-0", true),
			lifecycleLearner(2, "east-1", false),
		}, 0, 0},
		{"learners answer for neither number", []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, true),
			lifecycleVoter(3, "east-2", false, false),
			lifecycleLearner(4, "east-3", true),
			{ID: 5, PeerURL: "https://east-4:2380", Learner: true},
		}, 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			voters, answering := tally(tc.listed)
			if voters != tc.wantVoters || answering != tc.wantAnswering {
				t.Errorf("tally(%v) = (%d, %d); want (%d, %d)", tc.listed, voters, answering, tc.wantVoters, tc.wantAnswering)
			}
		})
	}
}

// afterRemoval drops the leaving member from both sides of the tally, even
// when it is a learner that answers, and changing a member the cluster does
// not list changes nothing.
func TestQuorumAfterRemoval(t *testing.T) {
	threeReady := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
	}
	for _, tc := range []struct {
		name          string
		listed        []Member
		member        Member
		wantVoters    int
		wantAnswering int
	}{
		{"a ready voter leaves", threeReady, threeReady[1], 2, 2},
		{"an unready voter leaves", []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, true),
			lifecycleVoter(3, "east-2", false, false),
		}, lifecycleVoter(3, "east-2", false, false), 2, 2},
		{"a ready learner leaves without taking an answer", append(append([]Member{}, threeReady...), lifecycleLearner(4, "east-3", true)), lifecycleLearner(4, "east-3", true), 3, 3},
		{"a member not listed changes nothing", threeReady, lifecycleVoter(99, "east-9", false, true), 3, 3},
		{"an unstarted learner leaves", []Member{
			lifecycleVoter(1, "east-0", true, true),
			{ID: 2, PeerURL: "https://east-1:2380", Learner: true},
		}, Member{ID: 2, PeerURL: "https://east-1:2380", Learner: true}, 1, 1},
		{"no voters", nil, lifecycleVoter(1, "east-0", true, true), 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			voters, answering := afterRemoval(tc.listed, tc.member)
			if voters != tc.wantVoters || answering != tc.wantAnswering {
				t.Errorf("afterRemoval(%v, %+v) = (%d, %d); want (%d, %d)", tc.listed, tc.member, voters, answering, tc.wantVoters, tc.wantAnswering)
			}
		})
	}
}

// A removal keeps quorum when the voters that remain still have a majority
// that answers; the member that leaves stops counting in both numbers. The
// last voter cannot go, and a learner that leaves changes neither number.
func TestQuorumRemovalKeeps(t *testing.T) {
	threeReady := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
	}
	twoOfThree := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, false),
	}
	oneOfThree := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, false),
		lifecycleVoter(3, "east-2", false, false),
	}
	fiveVoters := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
		lifecycleVoter(4, "east-3", false, false),
		lifecycleVoter(5, "east-4", false, false),
	}
	sevenVoters := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
		lifecycleVoter(4, "east-3", false, true),
		lifecycleVoter(5, "east-4", false, false),
		lifecycleVoter(6, "east-5", false, false),
		lifecycleVoter(7, "east-6", false, false),
	}
	for _, tc := range []struct {
		name   string
		listed []Member
		victim Member
		keeps  bool
		why    string
	}{
		{"three answering voters, a voter leaves", threeReady, threeReady[1], true, "two voters, two answering"},
		{"two of three answer, an answering voter leaves", twoOfThree, twoOfThree[1], false, "two voters, one answering"},
		{"two of three answer, the silent voter leaves", twoOfThree, twoOfThree[2], true, "two voters, both answering"},
		{"one of three answers, a silent voter leaves", oneOfThree, oneOfThree[2], false, "two voters, one answering"},
		{"the only voter leaves", []Member{lifecycleVoter(1, "east-0", true, true)},
			lifecycleVoter(1, "east-0", true, true), false, "no voter would remain"},
		{"no voters means nothing remains", nil, lifecycleVoter(1, "east-0", true, true), false, "the remaining voters are zero"},
		{"a ready learner leaves the quorum untouched", append(append([]Member{}, threeReady...), lifecycleLearner(4, "east-3", true)),
			lifecycleLearner(4, "east-3", true), true, "three voters, three answering"},
		{"a learner leaving costs the cluster no answer", []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, false),
			lifecycleVoter(3, "east-2", false, false),
			lifecycleLearner(4, "east-3", true),
		}, lifecycleLearner(4, "east-3", true), false, "three voters, one answering"},
		{"two answering voters, one leaves", []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, true),
		}, lifecycleVoter(1, "east-0", true, true), true, "one voter, one answering"},
		{"five answering voters, one leaves", fiveReadyVoters(), lifecycleVoter(2, "east-1", false, true), true, "four voters, four answering"},
		{"three of five answering, an answering voter leaves", fiveVoters, fiveVoters[1], false, "four voters, two answering"},
		{"four of seven answering, a silent voter leaves", sevenVoters, sevenVoters[4], true, "six voters, four answering"},
		{"four of seven answering, an answering voter leaves", sevenVoters, sevenVoters[1], false, "six voters, three answering"},
		{"a learner leaving a one-voter cluster keeps it", []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleLearner(2, "east-1", true),
		}, lifecycleLearner(2, "east-1", true), true, "one voter, one answering"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := removalKeepsQuorum(tc.listed, tc.victim); got != tc.keeps {
				t.Errorf("removalKeepsQuorum(%v, %s) = %v; want %v (%s)", tc.listed, tc.victim.Name, got, tc.keeps, tc.why)
			}
		})
	}
}

func fiveReadyVoters() []Member {
	return []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
		lifecycleVoter(4, "east-3", false, true),
		lifecycleVoter(5, "east-4", false, true),
	}
}

// afterRestart keeps the member in the voter count but not among the members
// that answer; a learner changes neither number.
func TestQuorumAfterRestart(t *testing.T) {
	threeReady := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
	}
	twoOfThree := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, false),
	}
	for _, tc := range []struct {
		name          string
		listed        []Member
		member        Member
		wantVoters    int
		wantAnswering int
	}{
		{"a ready voter restarts", threeReady, threeReady[1], 3, 2},
		{"a silent voter restarts", twoOfThree, twoOfThree[2], 3, 2},
		{"a ready learner restarts without changing votes or answers", append(append([]Member{}, threeReady...), lifecycleLearner(4, "east-3", true)),
			lifecycleLearner(4, "east-3", true), 3, 3},
		{"an unstarted learner restarts", []Member{
			lifecycleVoter(1, "east-0", true, true),
			{ID: 2, PeerURL: "https://east-1:2380", Learner: true},
		}, Member{ID: 2, PeerURL: "https://east-1:2380", Learner: true}, 1, 1},
		{"the only voter restarts", []Member{lifecycleVoter(1, "east-0", true, true)},
			lifecycleVoter(1, "east-0", true, true), 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			voters, answering := afterRestart(tc.listed, tc.member)
			if voters != tc.wantVoters || answering != tc.wantAnswering {
				t.Errorf("afterRestart(%v, %+v) = (%d, %d); want (%d, %d)", tc.listed, tc.member, voters, answering, tc.wantVoters, tc.wantAnswering)
			}
		})
	}
}

// Restarting a member keeps quorum unless the cluster has a majority
// answering now and the restart would leave fewer than a majority: the rest
// of the voters keep a majority while it is down. A learner costs the voters
// nothing, a member that does not answer cannot cost the cluster an answer,
// a cluster already below quorum has nothing a restart takes away, and the
// only voter has no majority to keep.
func TestQuorumRestartKeeps(t *testing.T) {
	threeReady := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
	}
	twoOfThree := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, false),
	}
	oneOfThree := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, false),
		lifecycleVoter(3, "east-2", false, false),
	}
	fourReadyOfFive := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
		lifecycleVoter(4, "east-3", false, true),
		lifecycleVoter(5, "east-4", false, false),
	}
	threeReadyOfFive := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
		lifecycleVoter(4, "east-3", false, false),
		lifecycleVoter(5, "east-4", false, false),
	}
	fourReadyOfSeven := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
		lifecycleVoter(4, "east-3", false, true),
		lifecycleVoter(5, "east-4", false, false),
		lifecycleVoter(6, "east-5", false, false),
		lifecycleVoter(7, "east-6", false, false),
	}
	fiveReadyOfSeven := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
		lifecycleVoter(4, "east-3", false, true),
		lifecycleVoter(5, "east-4", false, true),
		lifecycleVoter(6, "east-5", false, false),
		lifecycleVoter(7, "east-6", false, false),
	}
	for _, tc := range []struct {
		name   string
		listed []Member
		member Member
		keeps  bool
		why    string
	}{
		{"three answering voters, a voter restarts", threeReady, threeReady[1], true, "two of three still answer"},
		{"two of three answer, the answering voter restarts", twoOfThree, twoOfThree[1], false, "one of three would answer"},
		{"two of three answer, the silent voter restarts", twoOfThree, twoOfThree[2], true, "it answers nobody now"},
		{"the only voter restarts", []Member{lifecycleVoter(1, "east-0", true, true)},
			lifecycleVoter(1, "east-0", true, true), true, "nothing else can keep it up"},
		{"four of five answer, a voter restarts", fourReadyOfFive, fourReadyOfFive[1], true, "three of four still answer"},
		{"three of five answer, the answering voter restarts", threeReadyOfFive, threeReadyOfFive[1], false, "two of four would answer"},
		{"one of three answers, the answering voter restarts", oneOfThree, oneOfThree[0], true, "the cluster has no quorum to lose"},
		{"a ready learner restarts", []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, true),
			lifecycleVoter(3, "east-2", false, false),
			lifecycleLearner(4, "east-3", true),
		}, lifecycleLearner(4, "east-3", true), true, "the voters keep their answers"},
		{"five of seven answer, a voter restarts", fiveReadyOfSeven, fiveReadyOfSeven[1], true, "four of six still answer"},
		{"four of seven answer, an answering voter restarts", fourReadyOfSeven, fourReadyOfSeven[1], false, "three of six would answer"},
		{"four of seven answer, a silent voter restarts", fourReadyOfSeven, fourReadyOfSeven[4], true, "the silent voter already answers nobody"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := restartKeepsQuorum(tc.listed, tc.member); got != tc.keeps {
				t.Errorf("restartKeepsQuorum(%v, %s) = %v; want %v (%s)", tc.listed, tc.member.Name, got, tc.keeps, tc.why)
			}
		})
	}
}

// A scale-down removes the highest ordinal whose removal keeps quorum, skips
// an unremovable high ordinal to the next lower removable one, and breaks
// ties between unparseable names by name descending.
func TestScaleDownVictim(t *testing.T) {
	threeReady := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, true),
	}
	twoReadyOneSilent := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, false),
		lifecycleVoter(3, "east-2", false, true),
	}
	fiveWithHighUnremovable := []Member{
		lifecycleVoter(1, "east-0", true, true),
		lifecycleVoter(2, "east-1", false, true),
		lifecycleVoter(3, "east-2", false, false),
		lifecycleVoter(4, "east-3", false, false),
		lifecycleVoter(5, "east-4", false, true),
	}
	for _, tc := range []struct {
		name       string
		candidates []Member
		listed     []Member
		want       Member
		wantOK     bool
	}{
		{"no candidates", nil, threeReady, Member{}, false},
		{"the highest ordinal goes", threeReady, threeReady, threeReady[2], true},
		{"candidate order does not matter", []Member{threeReady[0], threeReady[2], threeReady[1]}, threeReady, threeReady[2], true},
		{"an unremovable high ordinal is skipped to a lower removable one", twoReadyOneSilent, twoReadyOneSilent, twoReadyOneSilent[1], true},
		{"five voters skip the answering high ordinal for the silent next one", fiveWithHighUnremovable, fiveWithHighUnremovable, fiveWithHighUnremovable[3], true},
		{"a learner at the highest ordinal goes", []Member{
			threeReady[0], threeReady[1], threeReady[2], lifecycleLearner(4, "east-3", true),
		}, []Member{threeReady[0], threeReady[1], threeReady[2], lifecycleLearner(4, "east-3", true)}, lifecycleLearner(4, "east-3", true), true},
		{"the leader is the victim when only it is removable", []Member{threeReady[2]}, threeReady, threeReady[2], true},
		{"the last voter is not a victim", []Member{threeReady[0]}, []Member{threeReady[0]}, Member{}, false},
		{"unremovable candidates have no victim", []Member{twoReadyOneSilent[2]}, twoReadyOneSilent, Member{}, false},
		{"unparseable names break ties by name descending", []Member{
			lifecycleVoter(10, "alpha-x", false, true),
			lifecycleVoter(11, "beta-x", false, true),
		}, []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, true),
			lifecycleVoter(10, "alpha-x", false, true),
			lifecycleVoter(11, "beta-x", false, true),
		}, lifecycleVoter(11, "beta-x", false, true), true},
		{"a parseable ordinal outranks an unparseable name", []Member{
			lifecycleVoter(10, "zzz", false, true),
			lifecycleVoter(11, "east-2", false, true),
		}, []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "east-1", false, true),
			lifecycleVoter(10, "zzz", false, true),
			lifecycleVoter(11, "east-2", false, true),
		}, lifecycleVoter(11, "east-2", false, true), true},
		{"equal ordinals break ties by name descending", []Member{
			lifecycleVoter(2, "a-1", false, true),
			lifecycleVoter(3, "b-1", false, true),
		}, []Member{
			lifecycleVoter(1, "east-0", true, true),
			lifecycleVoter(2, "a-1", false, true),
			lifecycleVoter(3, "b-1", false, true),
		}, lifecycleVoter(3, "b-1", false, true), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := scaleDownVictim(tc.candidates, tc.listed)
			if ok != tc.wantOK {
				t.Fatalf("scaleDownVictim(%v, %v) ok = %v; want %v", tc.candidates, tc.listed, ok, tc.wantOK)
			}
			if ok && got != tc.want {
				t.Errorf("scaleDownVictim(%v, %v) = %+v; want %+v", tc.candidates, tc.listed, got, tc.want)
			}
		})
	}
}

// A scale to zero stops the last voter without the quorum arithmetic: the
// victim is the only candidate, the only voter etcd lists and a healthy
// voter. With another voter listed (a manual member), or an unhealthy or
// unlisted candidate, the ordinary scale-down arithmetic decides.
func TestScaleToZeroVictim(t *testing.T) {
	last := lifecycleVoter(1, "east-0", true, true)
	manual := lifecycleVoter(2, "east-1", false, true)
	for _, tc := range []struct {
		name       string
		candidates []Member
		listed     []Member
		want       Member
		wantOK     bool
	}{
		{"the last healthy voter is the victim", []Member{last}, []Member{last}, last, true},
		{"the candidate is not listed", []Member{last}, nil, Member{}, false},
		{"a learner is not a voter", []Member{lifecycleLearner(1, "east-0", true)},
			[]Member{lifecycleLearner(1, "east-0", true)}, Member{}, false},
		{"a silent voter is not a healthy voter", []Member{lifecycleVoter(1, "east-0", true, false)},
			[]Member{lifecycleVoter(1, "east-0", true, false)}, Member{}, false},
		{"another voter is listed: a manual member", []Member{last}, []Member{last, manual}, Member{}, false},
		{"more than one candidate", []Member{last, manual}, []Member{last, manual}, Member{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := scaleToZeroVictim(tc.candidates, tc.listed)
			if ok != tc.wantOK {
				t.Fatalf("scaleToZeroVictim(%v, %v) ok = %v; want %v", tc.candidates, tc.listed, ok, tc.wantOK)
			}
			if ok && got != tc.want {
				t.Errorf("scaleToZeroVictim(%v, %v) = %+v; want %+v", tc.candidates, tc.listed, got, tc.want)
			}
		})
	}
}

// leaderCandidate offers a healthy voter that is neither the current leader
// nor the member being avoided, lowest ordinal first, ties by name.
func TestLeaderCandidate(t *testing.T) {
	leader := lifecycleVoter(1, "east-0", true, true)
	first := lifecycleVoter(2, "east-1", false, true)
	second := lifecycleVoter(3, "east-2", false, true)
	silent := lifecycleVoter(4, "east-3", false, false)
	learner := lifecycleLearner(5, "east-4", true)
	listed := []Member{leader, second, first, silent, learner}
	for _, tc := range []struct {
		name    string
		listed  []Member
		avoidID uint64
		want    Member
		wantOK  bool
	}{
		{"the lowest ordinal healthy follower wins", listed, 999, first, true},
		{"the avoided member is skipped", listed, first.ID, second, true},
		{"the leader is never a candidate", []Member{leader, second}, 999, second, true},
		{"learners and silent voters are skipped", []Member{leader, learner, silent, second}, 999, second, true},
		{"only the leader leaves no candidate", []Member{leader}, 999, Member{}, false},
		{"avoiding the only follower leaves no candidate", []Member{leader, first}, first.ID, Member{}, false},
		{"no healthy voters leaves no candidate", []Member{leader, silent, learner}, 999, Member{}, false},
		{"equal ordinals break ties by name", []Member{
			leader,
			lifecycleVoter(12, "b-1", false, true),
			lifecycleVoter(11, "a-1", false, true),
		}, 999, lifecycleVoter(11, "a-1", false, true), true},
		{"a healthy voter without a parseable ordinal is used when it is the only one", []Member{
			leader,
			{ID: 20, PeerURL: "https://ghost:2380", Ready: true},
		}, 999, Member{ID: 20, PeerURL: "https://ghost:2380", Ready: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := leaderCandidate(tc.listed, tc.avoidID)
			if ok != tc.wantOK {
				t.Fatalf("leaderCandidate(%v, %d) ok = %v; want %v", tc.listed, tc.avoidID, ok, tc.wantOK)
			}
			if !ok {
				return
			}
			if got != tc.want {
				t.Errorf("leaderCandidate(%v, %d) = %+v; want %+v", tc.listed, tc.avoidID, got, tc.want)
			}
		})
	}
}

// A roll restarts stale followers before the leader, in ordinal then name
// ascending order, and the leader last.
func TestRollCandidate(t *testing.T) {
	leader := lifecycleVoter(1, "east-0", true, true)
	two := lifecycleVoter(2, "east-2", false, true)
	ten := lifecycleVoter(3, "east-10", false, true)
	b := lifecycleVoter(4, "b-1", false, true)
	a := lifecycleVoter(5, "a-1", false, true)
	ghost := Member{ID: 6, PeerURL: "https://dave:2380", Learner: true}
	learner := lifecycleLearner(7, "east-5", true)
	listed := []Member{leader, ten, two}
	for _, tc := range []struct {
		name        string
		listed      []Member
		stale       map[uint64]bool
		wantName    string
		wantPeerURL string
		wantOK      bool
	}{
		{"nothing stale", listed, map[uint64]bool{}, "", "", false},
		{"a follower before the leader", listed, map[uint64]bool{1: true, 2: true}, "east-2", "", true},
		{"followers sort by ordinal, not lexicographically", listed, map[uint64]bool{2: true, 3: true}, "east-2", "", true},
		{"equal ordinals sort by name ascending", []Member{leader, b, a}, map[uint64]bool{4: true, 5: true}, "a-1", "", true},
		{"followers before the leader regardless of ordinal", []Member{leader, two}, map[uint64]bool{1: true, 2: true}, "east-2", "", true},
		{"the leader when it is the only stale one", listed, map[uint64]bool{1: true}, "east-0", "", true},
		{"a learner counts as a follower before the leader", []Member{leader, learner}, map[uint64]bool{1: true, 7: true}, "east-5", "", true},
		{"an unstarted learner is returned with its peer URL", []Member{leader, ghost}, map[uint64]bool{6: true}, "", "https://dave:2380", true},
		{"a stale ID not listed is ignored", listed, map[uint64]bool{99: true}, "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := rollCandidate(tc.listed, tc.stale)
			if ok != tc.wantOK {
				t.Fatalf("rollCandidate(%v, %v) ok = %v; want %v", tc.listed, tc.stale, ok, tc.wantOK)
			}
			if !ok {
				return
			}
			if got.Name != tc.wantName {
				t.Errorf("rollCandidate(%v, %v) = %+v; want name %q", tc.listed, tc.stale, got, tc.wantName)
			}
			if tc.wantPeerURL != "" && got.PeerURL != tc.wantPeerURL {
				t.Errorf("rollCandidate(%v, %v) = %+v; want peer URL %q", tc.listed, tc.stale, got, tc.wantPeerURL)
			}
		})
	}
}

// ordinalOf parses the suffix after the last '-' as a non-negative integer.
func TestOrdinalOf(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   int
		wantOK bool
	}{
		{"east-0", 0, true},
		{"east-1", 1, true},
		{"east-12", 12, true},
		{"cluster-name-7", 7, true},
		{"east-01", 1, true},
		{"east", 0, false},
		{"", 0, false},
		{"east-", 0, false},
		{"east-x", 0, false},
		{"east-1x", 0, false},
		{"east-+1", 0, false},
		{"east- 1", 0, false},
		{"0", 0, false},
		{"east-99999999999999999999999999", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ordinalOf(tc.name)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("ordinalOf(%q) = (%d, %v); want (%d, %v)", tc.name, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

// listedMember matches by peer URL first, because etcd lists a newly added
// member with an empty name until it starts, and falls back to name.
func TestLifecycleListedMember(t *testing.T) {
	for _, tc := range []struct {
		name       string
		listed     []Member
		memberName string
		peerURL    string
		wantIndex  int
	}{
		{"matches an unstarted member by peer URL", []Member{
			{ID: 1, PeerURL: "https://east-1:2380"},
		}, "east-1", "https://east-1:2380", 0},
		{"peer URL wins over name of another member", []Member{
			{ID: 1, Name: "east-1", PeerURL: "https://old:2380"},
			{ID: 2, Name: "", PeerURL: "https://new:2380"},
		}, "east-1", "https://new:2380", 1},
		{"falls back to name when the peer URL does not match", []Member{
			{ID: 1, Name: "east-1", PeerURL: "https://east-1:2380"},
		}, "east-1", "https://other:2380", 0},
		{"falls back to name when no peer URL is given", []Member{
			{ID: 1, Name: "east-1", PeerURL: "https://east-1:2380"},
		}, "east-1", "", 0},
		{"matches by name when the listed peer URL is empty", []Member{
			{ID: 1, Name: "east-2"},
		}, "east-2", "", 0},
		{"no match", []Member{
			{ID: 1, Name: "east-1", PeerURL: "https://east-1:2380"},
		}, "east-9", "https://east-9:2380", -1},
		{"empty name and peer URL match nothing", []Member{
			{ID: 1, PeerURL: "https://east-1:2380"},
		}, "", "", -1},
		{"empty inputs do not match an empty member", []Member{
			{ID: 1},
		}, "", "", -1},
		{"no listed members", nil, "east-0", "https://east-0:2380", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := listedMember(tc.memberName, tc.peerURL, tc.listed)
			if tc.wantIndex < 0 {
				if got != nil {
					t.Errorf("listedMember(%q, %q, %v) = %+v; want nil", tc.memberName, tc.peerURL, tc.listed, got)
				}
				return
			}
			if got == nil {
				t.Fatalf("listedMember(%q, %q, %v) = nil; want member at index %d", tc.memberName, tc.peerURL, tc.listed, tc.wantIndex)
			}
			if got != &tc.listed[tc.wantIndex] {
				t.Errorf("listedMember(%q, %q, %v) = %p; want pointer to listed[%d] (%p)", tc.memberName, tc.peerURL, tc.listed, got, tc.wantIndex, &tc.listed[tc.wantIndex])
			}
		})
	}
}

// memberReady is true only for a voter that answers; a learner is never
// ready even when it answers the etcd protocol.
func TestLifecycleMemberReady(t *testing.T) {
	for _, tc := range []struct {
		name   string
		member Member
		want   bool
	}{
		{"a ready voter", lifecycleVoter(1, "east-0", false, true), true},
		{"a silent voter", lifecycleVoter(1, "east-0", false, false), false},
		{"a ready leader", lifecycleVoter(1, "east-0", true, true), true},
		{"a ready learner", lifecycleLearner(1, "east-0", true), false},
		{"a silent learner", lifecycleLearner(1, "east-0", false), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := memberReady(tc.member); got != tc.want {
				t.Errorf("memberReady(%+v) = %v; want %v", tc.member, got, tc.want)
			}
		})
	}
}
