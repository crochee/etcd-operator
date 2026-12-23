package etcd

import (
	"context"
	"sync"
	"time"
)

// memberStatusTimeout bounds the Status call to one member: a member that is
// restarting cannot spend the budget of the others.
const memberStatusTimeout = 3 * time.Second

// memberAlarmTimeout bounds the Alarms call to one member: a member that
// does not answer cannot hold the probe of the cluster past the others.
const memberAlarmTimeout = 3 * time.Second

// memberProbe is what one member answered when it was probed on its own: the
// member with what its status says, and the alarms it raised.
type memberProbe struct {
	member Member
	alarms []Alarm
}

// probeMembers asks every member that has a client URL for its status and
// then its alarms, each on a connection dialed to that member alone and
// closed here, all at once. At steady state every dial leases the connection
// the last pass left in the protocol client pool, so a probe costs no
// handshake. A member that cannot be dialed or does not answer in time is
// not Ready and contributes no alarms: the probe is an observation, and no
// member fails the pass. A member that does not answer costs the probe the
// timeout of the call it stalled, and no more. The members come back in the order they
// were given, with what they answered; the alarms are those the members
// raised, each counted once (every member reports the alarms of the
// cluster).
func probeMembers(ctx context.Context, dial DialFunc, identity Identity, members []Member) ([]Member, []Alarm) {
	// Each probe writes its own slot; the slots are read once every probe
	// returned, so no probe outlives the caller.
	probed := make([]memberProbe, len(members))
	var wg sync.WaitGroup
	for i := range members {
		// What the list said of the member's readiness counts for nothing:
		// only its probe does.
		probed[i] = memberProbe{member: members[i]}
		probed[i].member.Ready, probed[i].member.Leader = false, false
		if members[i].ClientURL == "" {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			probed[i] = probeMember(ctx, dial, identity, probed[i].member)
		}()
	}
	wg.Wait()
	answered := make([]Member, len(probed))
	var alarms []Alarm
	seen := make(map[Alarm]bool)
	for i, probe := range probed {
		answered[i] = probe.member
		for _, alarm := range probe.alarms {
			if !seen[alarm] {
				seen[alarm] = true
				alarms = append(alarms, alarm)
			}
		}
	}
	return answered, alarms
}

// probeMember asks the member for its status and then for its alarms, on the
// one connection dialed to its client URL and released here.
func probeMember(ctx context.Context, dial DialFunc, identity Identity, member Member) memberProbe {
	protocol, err := dial(ctx, []string{member.ClientURL}, identity)
	if err != nil {
		return memberProbe{member: member}
	}
	// Closing failure leaves nothing a retry fixes.
	defer func() { _ = protocol.Close() }()
	statusCtx, cancel := context.WithTimeout(ctx, memberStatusTimeout)
	state, err := protocol.Status(statusCtx)
	cancel()
	if err != nil {
		return memberProbe{member: member}
	}
	member.Ready = true
	member.Leader = state.Leader
	member.RaftIndex = state.RaftIndex
	member.RaftAppliedIndex = state.RaftAppliedIndex
	member.DbSize = state.DbSize
	member.DbSizeInUse = state.DbSizeInUse
	member.DbSizeQuota = state.DbSizeQuota
	member.Version = state.Version
	alarmCtx, cancel := context.WithTimeout(ctx, memberAlarmTimeout)
	defer cancel()
	alarms, err := protocol.Alarms(alarmCtx)
	if err != nil {
		return memberProbe{member: member}
	}
	return memberProbe{member: member, alarms: alarms}
}
