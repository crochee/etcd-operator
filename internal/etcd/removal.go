package etcd

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// Member removal owns how a member leaves the etcd cluster and the two
// membership views of a pass: the quorum precheck, the best-effort leader
// move, the protocol MemberRemove, the removed-from-etcd mark and the
// foreground deletion of the EtcdMember, in that order. The module holds its
// dependencies and the views it mutates, and is independent of a pass.

// removalOutcome is how a removal ended: the member left etcd and both
// views, or the quorum precheck refused to take it out.
type removalOutcome int

const (
	removalDone removalOutcome = iota
	removalRefused
)

// removalResult is the outcome of a removal. A refusal carries the voter and
// answering counts the precheck left after the removal.
type removalResult struct {
	outcome   removalOutcome
	voters    int
	answering int
}

// refusal is the message a caller reports when the precheck refused to take
// subject out: removing it would leave too few voters answering.
func (r removalResult) refusal(subject string) string {
	return fmt.Sprintf("removing %s would leave %d of %d voters answering: fewer than a majority",
		subject, r.answering, r.voters)
}

// removalTarget names the member a removal takes out of the cluster: the
// EtcdMember when one stands for it, what etcd lists for it when etcd lists
// it, and the name and member ID the two views know it by. A ghost has no
// EtcdMember; an EtcdMember etcd does not list has no entry.
type removalTarget struct {
	member *etcdv1alpha1.EtcdMember
	entry  *Member
	name   string
	id     uint64
}

// removalTargetOfMember names an EtcdMember and what etcd lists for it: nil
// when etcd does not list the member.
func removalTargetOfMember(member *etcdv1alpha1.EtcdMember, entry *Member) removalTarget {
	target := removalTarget{member: member, name: member.Name}
	if entry != nil {
		target.entry = entry
		target.id = entry.ID
		if target.name == "" {
			target.name = entry.Name
		}
	}
	return target
}

// removalTargetOfGhost names an etcd member that no EtcdMember stands for.
func removalTargetOfGhost(entry Member) removalTarget {
	return removalTarget{entry: &entry, name: entry.Name, id: entry.ID}
}

// memberRemoval is the Member removal module over the dependencies and the
// membership views of one pass.
type memberRemoval struct {
	dial      DialFunc
	identity  Identity
	endpoints []string
	client    client.Client
	listed    *[]Member
	status    *[]etcdv1alpha1.EtcdClusterMember
}

// removal returns the Member removal module over this pass's dependencies
// and membership views.
func (p *pass) removal() *memberRemoval {
	return &memberRemoval{
		dial:      p.r.Dial,
		identity:  p.identity,
		endpoints: p.endpoints,
		client:    p.r.Client,
		listed:    &p.listed,
		status:    &p.status.Members,
	}
}

// Remove takes target out of the etcd cluster, marks its EtcdMember removed
// and, unless the EtcdMember is already being deleted, foreground-deletes
// it; both membership views drop it. When etcd lists the target, the quorum
// precheck runs first (a refusal changes nothing), then a best-effort leader
// move when the target is the leader, then the protocol MemberRemove. A
// target etcd does not list skips the protocol.
func (m *memberRemoval) Remove(ctx context.Context, target removalTarget) (removalResult, error) {
	var entry *Member
	if target.entry != nil {
		copied := *target.entry
		entry = &copied
	}
	if entry != nil {
		if !removalKeepsQuorum(*m.listed, *entry) {
			voters, answering := afterRemoval(*m.listed, *entry)
			return removalResult{outcome: removalRefused, voters: voters, answering: answering}, nil
		}
		m.moveLeader(ctx, *m.listed, *entry)
		if err := m.removeFromEtcd(ctx, entry.ID); err != nil {
			return removalResult{}, err
		}
	}
	if target.member != nil {
		if err := m.markAndDelete(ctx, target.member); err != nil {
			return removalResult{}, err
		}
	}
	m.removeFromViews(target)
	return removalResult{outcome: removalDone}, nil
}

// Stop takes target out of the cluster without asking etcd: the EtcdMember is
// marked removed and, unless it is already being deleted, foreground-deleted;
// both membership views drop it when they are supplied. It is the path of a
// cluster scaled to zero, of an accepted empty cluster and of a deleting
// EtcdCluster.
func (m *memberRemoval) Stop(ctx context.Context, target removalTarget) error {
	if target.member != nil {
		if err := m.markAndDelete(ctx, target.member); err != nil {
			return err
		}
	}
	m.removeFromViews(target)
	return nil
}

// markAndDelete marks an EtcdMember removed from etcd and, unless it is
// already being deleted, foreground-deletes it.
func (m *memberRemoval) markAndDelete(ctx context.Context, member *etcdv1alpha1.EtcdMember) error {
	if err := markMemberRemoved(ctx, m.client, member); err != nil {
		return err
	}
	if member.DeletionTimestamp.IsZero() {
		return deleteForeground(ctx, m.client, member)
	}
	return nil
}

// moveLeader transfers leadership away from victim, best-effort, before the
// member is removed or restarted: a failed transfer is left to the Raft
// election that follows.
func moveLeader(ctx context.Context, dial DialFunc, identity Identity, listed []Member, victim Member) {
	if !victim.Leader || victim.ClientURL == "" {
		return
	}
	target, ok := leaderCandidate(listed, victim.ID)
	if !ok {
		return
	}
	protocol, err := dial(ctx, []string{victim.ClientURL}, identity)
	if err != nil {
		ctrl.LoggerFrom(ctx).V(1).Info("could not dial the leader to move leadership", "member", victim.Name, "error", err)
		return
	}
	defer func() {
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
	}()
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	defer cancel()
	if err := protocol.MoveLeader(protocolCtx, target.ID); err != nil {
		ctrl.LoggerFrom(ctx).V(1).Info("moving leadership failed; an election follows", "from", victim.Name, "to", target.Name, "error", err)
	}
}

// moveLeader transfers leadership away from victim, best-effort, before the
// member is removed.
func (m *memberRemoval) moveLeader(ctx context.Context, listed []Member, victim Member) {
	moveLeader(ctx, m.dial, m.identity, listed, victim)
}

// removeFromEtcd takes the member out of the etcd configuration through the
// protocol.
func (m *memberRemoval) removeFromEtcd(ctx context.Context, memberID uint64) error {
	protocol, err := m.dial(ctx, m.endpoints, m.identity)
	if err != nil {
		return fmt.Errorf("dialing the etcd cluster to remove member %d: %w", memberID, err)
	}
	defer func() {
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
	}()
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	defer cancel()
	if err := protocol.Remove(protocolCtx, memberID); err != nil {
		return fmt.Errorf("removing member %d from etcd: %w", memberID, err)
	}
	return nil
}

// removeFromViews drops the target from both membership views: the listed
// etcd members by member ID, and status.members by name or member ID.
func (m *memberRemoval) removeFromViews(target removalTarget) {
	if m.listed != nil && target.id != 0 {
		*m.listed = slices.DeleteFunc(*m.listed, func(member Member) bool { return member.ID == target.id })
	}
	if m.status == nil {
		return
	}
	id := ""
	if target.id != 0 {
		id = strconv.FormatUint(target.id, 10)
	}
	*m.status = slices.DeleteFunc(*m.status, func(member etcdv1alpha1.EtcdClusterMember) bool {
		return target.name != "" && member.Name == target.name || id != "" && member.MemberID == id
	})
}
