package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

const eventPodCreated = "PodCreated"

// observedVersion returns the etcd version the cluster runs: the version the
// leader reports, else the first member that reports one, else spec.version.
func observedVersion(cluster *etcdv1alpha1.EtcdCluster, listed []Member) string {
	for _, member := range listed {
		if member.Leader && member.Version != "" {
			return member.Version
		}
	}
	for _, member := range listed {
		if member.Version != "" {
			return member.Version
		}
	}
	return cluster.Spec.Version
}

// createMember creates the EtcdMember called name and owned by the cluster
// through the membership module.
func (p *pass) createMember(ctx context.Context, name string) (*etcdv1alpha1.EtcdMember, error) {
	return p.membership.create(ctx, p.r.Client, p.r.Scheme, name, p.template)
}

// isSeedBootstrap reports whether the member is the seed forming the cluster
// from nothing: the only member, ordinal 0, and the cluster has not latched a
// cluster ID yet.
func (p *pass) isSeedBootstrap(member *etcdv1alpha1.EtcdMember) bool {
	if len(p.membership.listedMembers()) > 0 || p.status.ClusterID != "" || len(p.membership.all()) != 1 {
		return false
	}
	ordinal, ok := ordinalOf(member.Name)
	return ok && ordinal == 0
}

// reconcileTerminating processes the EtcdMembers that are being deleted
// before anything else: each is taken out of the etcd configuration (after a
// best-effort leader move and a quorum precheck), its Pod and claim are
// deleted, and its finalizer is released once both are gone.
func (p *pass) reconcileTerminating(ctx context.Context) (stage, error) {
	for _, member := range p.membership.terminating() {
		if foreignOwner(member, p.cluster) != nil {
			if _, err := releaseFinalizer(ctx, p.r.Client, member, etcdv1alpha1.EtcdMemberFinalizer); err != nil {
				return stage{}, err
			}
			continue
		}
		if memberRemoved(member) {
			// The member controller deletes the Pod and the claims of the
			// member and releases its finalizer: wait for the object to go.
			return progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
				"waiting for %s to clean up its Pod and claims", member.Name), nil
		}
		if !slices.Contains(member.Finalizers, etcdv1alpha1.EtcdMemberFinalizer) {
			continue
		}
		entry, state := p.membership.lookup(member)
		if state == listingUnknown && p.secrets != nil {
			// etcd is unreachable and the old status claims the member is
			// listed: wait for live state before releasing anything, and
			// report why — the member's removal waits on quorum.
			if _, listedBefore := p.membership.statusEntry(member.Name); listedBefore {
				message := fmt.Sprintf("the etcd cluster does not answer the etcd protocol: %v; %s is not removed from its configuration until it does", p.membership.liveError(), member.Name)
				if err := p.patchTerminatingStatus(ctx, member, nil, etcdv1alpha1.ReasonEtcdQuorumAtRisk, message); err != nil {
					return stage{}, err
				}
				continue
			}
		}
		result, err := p.removal().Remove(ctx, removalTargetOfMember(member, entry))
		if err != nil {
			return stage{}, err
		}
		if result.outcome == removalRefused {
			message := result.refusal(member.Name)
			if err := p.patchTerminatingStatus(ctx, member, entry, etcdv1alpha1.ReasonEtcdQuorumWouldBreak, message); err != nil {
				return stage{}, err
			}
			return refused("%s", message), nil
		}
		if entry != nil {
			p.r.Recorder.Eventf(member, nil, corev1.EventTypeNormal, eventMemberRemoved, actionMember,
				"removed %s, member %d, from the configuration of EtcdCluster %s", member.Name, entry.ID, p.cluster.Name)
		}
		return progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
			"%s is removed from etcd; its Pod and claims are cleaned up", member.Name), nil
	}
	return stage{}, nil
}

// patchTerminatingStatus writes the status of a terminating member that is
// held by the etcd protocol: not listed yet or refused by quorum.
func (p *pass) patchTerminatingStatus(ctx context.Context, member *etcdv1alpha1.EtcdMember, entry *Member,
	quorumReason, message string) error {
	desired := member.Status.DeepCopy()
	desired.ObservedGeneration = member.Generation
	desired.Phase = etcdv1alpha1.EtcdMemberPhaseTerminating
	desired.PeerURL = PeerURL(p.cluster, member.Name)
	desired.Ready = false
	if entry != nil {
		desired.MemberID = strconv.FormatUint(entry.ID, 10)
		desired.State = stateOf(entry.Learner)
	}
	now := metav1.NewTime(p.now)
	desired.Conditions = []metav1.Condition{
		{Type: etcdv1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: etcdv1alpha1.ReasonMemberNotReady,
			Message: message, ObservedGeneration: member.Generation, LastTransitionTime: now},
		{Type: etcdv1alpha1.ConditionQuorumAtRisk, Status: metav1.ConditionTrue, Reason: quorumReason,
			Message: message, ObservedGeneration: member.Generation, LastTransitionTime: now},
	}
	preserveConditionTransitionTimes(desired.Conditions, member.Status.Conditions)
	if apiequality.Semantic.DeepEqual(&member.Status, desired) {
		return nil
	}
	base := member.DeepCopy()
	member.Status = *desired
	if err := p.r.Client.Status().Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("reporting the status of terminating EtcdMember %s: %w", member.Name, err)
	}
	return nil
}

// markMemberRemoved marks an EtcdMember as taken out of the etcd
// configuration, or whose cluster is going: the member controller deletes its
// Pod and claims and releases its finalizer.
func markMemberRemoved(ctx context.Context, c client.Client, member *etcdv1alpha1.EtcdMember) error {
	if memberRemoved(member) {
		return nil
	}
	base := member.DeepCopy()
	markMemberRemovedAnnotation(member)
	if err := c.Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("marking EtcdMember %s removed from etcd: %w", member.Name, err)
	}
	return nil
}

// requestRestart writes the token of the member: the member controller
// deletes the Pod that does not carry it, and starts a new one from the
// template and certificates of the pass. The cluster controller calls it for
// one member at a time, after the quorum precheck, with the Pod hash it wants
// the Pod built from or with the token of a recreate. A member that already
// carries the token is not patched.
func (p *pass) requestRestart(ctx context.Context, member *etcdv1alpha1.EtcdMember, token string) error {
	base := member.DeepCopy()
	if !requestToken(member, token) {
		return nil
	}
	if err := p.r.Client.Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("asking for the Pod of EtcdMember %s to be restarted: %w", member.Name, err)
	}
	return nil
}

// claimsPresent reports whether every claim of the member is there and none
// is on its way out: one claim per claim template of the EtcdCluster.
func (p *pass) claimsPresent(ctx context.Context, member *etcdv1alpha1.EtcdMember) (bool, error) {
	return memberClaimsPresent(ctx, p.r.Client, p.cluster, member)
}

// protocolStep is one Step of Protocol order: its name for reading the table,
// and what it does. A Step returns the zero Stage and nil to pass to the
// next Step, a non-zero Stage to end the pass with that outcome, or an error.
type protocolStep struct {
	name string
	run  func(context.Context) (stage, error)
}

// protocolOrder is the one ordered statement of the live pass's protocol:
// the forming gate and authentication, then Protocol order — alarm
// remediation, ghost removal, learner promotion, learner addition, member
// repair, the readiness gate, retained-data restore, scale-down, scale-up and
// the roll. The driver runs the table in order and stops at the first Stage
// or error.
func (p *pass) protocolOrder() []protocolStep {
	return []protocolStep{
		{"forming", p.formingGate},
		{"authentication", p.ensureAuthentication},
		{"alarm remediation", p.remediateAlarms},
		{"ghost removal", p.removeGhosts},
		{"learner promotion", p.promoteLearner},
		{"learner addition", p.addLearner},
		{"member repair", p.repairMembers},
		{"readiness gate", p.readinessGate},
		{"retained-data restore", p.restoreRetainedData},
		{"scale-down", p.scaleDown},
		{"scale-up", p.scaleUp},
		{"roll", p.roll},
	}
}

// protocolActions runs Protocol order: the first Step that does not pass ends
// the pass with its Stage or error.
func (p *pass) protocolActions(ctx context.Context) (stage, error) {
	for _, step := range p.protocolOrder() {
		s, err := stepOutcome(step.run(ctx))
		if err != nil || !s.passed() {
			return s, err
		}
	}
	return stage{}, nil
}

// formingGate stops the pass while etcd lists no member yet: the seed is
// forming the cluster, or restoring its snapshot.
func (p *pass) formingGate(context.Context) (stage, error) {
	if len(p.membership.listedMembers()) == 0 {
		return p.formingStage(), nil
	}
	return stage{}, nil
}

// ensureAuthentication turns authentication on as soon as a member answers,
// and only once the users it needs exist.
func (p *pass) ensureAuthentication(ctx context.Context) (stage, error) {
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	enabled, err := p.protocol.AuthEnabled(protocolCtx)
	cancel()
	if err != nil {
		return stage{}, fmt.Errorf("asking the etcd cluster whether authentication is on: %w", err)
	}
	if enabled {
		return stage{}, nil
	}
	if err := enableAuth(ctx, p.protocol); err != nil {
		return progressing(etcdv1alpha1.ReasonEtcdAuthNotEnabled,
			"authentication is off, and the operator could not turn it on: %v", err), nil
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventAuthEnabled, actionAuth,
		"turned authentication on: %s is the user of the admin certificate", etcdv1alpha1.EtcdAdminUser)
	return progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
		"authentication is turned on; waiting for the etcd cluster to confirm"), nil
}

// enableAuth makes sure the users etcd insists on exist and turns
// authentication on.
func enableAuth(ctx context.Context, protocol Authentication) error {
	for _, user := range []string{etcdRootUser, etcdv1alpha1.EtcdAdminUser} {
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		err := protocol.EnsureRootUser(protocolCtx, user)
		cancel()
		if err != nil {
			return fmt.Errorf("making sure the user %s exists with the root role: %w", user, err)
		}
	}
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	defer cancel()
	if err := protocol.EnableAuth(protocolCtx); err != nil {
		return fmt.Errorf("turning authentication on: %w", err)
	}
	return nil
}

// promoteLearner promotes the (at most one) learner once etcd's own check
// accepts it.
func (p *pass) promoteLearner(ctx context.Context) (stage, error) {
	for _, member := range p.membership.listedMembers() {
		if !member.Learner {
			continue
		}
		name := p.membership.nameOf(member)
		if !member.Ready {
			return progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is catching up as a learner", name), nil
		}
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		err := p.protocol.Promote(protocolCtx, member.ID)
		cancel()
		if err != nil {
			if errors.Is(err, ErrLearnerNotReady) {
				return progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is a learner not in sync with the leader yet", name), nil
			}
			return stage{}, fmt.Errorf("promoting %s: %w", name, err)
		}
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberPromoted, actionMember, "promoted %s to a voter", name)
		return progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is promoted to a voter", name), nil
	}
	return stage{}, nil
}

// addLearner adds the lowest-ordinal member etcd does not list yet as a
// learner, once every listed voter answers and no learner is in flight.
func (p *pass) addLearner(ctx context.Context) (stage, error) {
	for _, member := range p.membership.listedMembers() {
		if member.Learner {
			return stage{}, nil
		}
		if !member.Ready {
			return stage{}, nil
		}
	}
	var candidate *etcdv1alpha1.EtcdMember
	for _, member := range p.membership.active() {
		if _, state := p.membership.lookup(member); state == listingListed ||
			member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing {
			continue
		}
		candidate = member
		break
	}
	if candidate == nil {
		return stage{}, nil
	}
	if p.block != nil {
		return progressing(etcdv1alpha1.ReasonVersionIncompatible,
			"not adding %s as a learner: %s", candidate.Name, p.block.message()), nil
	}
	if p.isSeedBootstrap(candidate) {
		return p.formingStage(), nil
	}
	if !anyReady(p.membership.listedMembers()) {
		return progressing(etcdv1alpha1.ReasonEtcdMemberNotReady,
			"no member answers the etcd protocol to add %s as a learner", candidate.Name), nil
	}
	present, err := p.claimsPresent(ctx, candidate)
	if err != nil {
		return stage{}, err
	}
	if !present {
		return progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "waiting for the claims of %s before adding it as a learner", candidate.Name), nil
	}
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	id, err := p.protocol.AddLearner(protocolCtx, PeerURL(p.cluster, candidate.Name))
	cancel()
	if err != nil {
		return stage{}, fmt.Errorf("adding %s as a learner: %w", candidate.Name, err)
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberAdded, actionMember, "added %s as a learner, member %d", candidate.Name, id)
	p.membership.recordLearner(candidate.Name, id)
	return progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is added as a learner; it starts and catches up", candidate.Name), nil
}

// repairMembers removes members that lost their data or were flagged for
// replacement, and runs the recreate ladder of members that stay unanswered
// past the ready timeout.
func (p *pass) repairMembers(ctx context.Context) (stage, error) {
	// A member marked Replacing whose EtcdMember still exists gets its
	// removal finished.
	for _, member := range p.membership.active() {
		if member.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing {
			continue
		}
		entry, _ := p.membership.lookup(member)
		return stepOutcome(p.replaceMember(ctx, member, entry, etcdv1alpha1.ReasonEtcdReplacingMember, etcdv1alpha1.ReasonMemberNotReady,
			fmt.Sprintf("removing %s from etcd to replace it at the same ordinal", member.Name)))
	}
	// Data loss: a listed member whose claim is gone or going.
	for _, member := range p.membership.active() {
		entry, listing := p.membership.lookup(member)
		if listing != listingListed {
			continue
		}
		present, terminating, err := p.claimState(ctx, member)
		if err != nil {
			return stage{}, err
		}
		if present && !terminating {
			continue
		}
		state := "gone"
		if terminating {
			state = "being deleted"
		}
		return stepOutcome(p.replaceMember(ctx, member, entry, etcdv1alpha1.ReasonEtcdReplacingMember, etcdv1alpha1.ReasonMemberDataLost,
			fmt.Sprintf("removed %s, whose claim is %s, from the etcd cluster; a new member takes its place", member.Name, state)))
	}
	// Recreate ladder: a member whose etcd does not answer past the timeout
	// has its Pod recreated; at MaxRecreates it is replaced. A member that
	// has not answered once since the Pod template in its spec was last set
	// never enters the ladder: its Pod does not come up on the template it
	// was given, so recreating it cannot help and replacing it would delete
	// its data. It is handed another template when the cluster asks for one,
	// and reported otherwise.
	for _, member := range p.membership.active() {
		entry, state := p.membership.lookup(member)
		unready := false
		switch {
		case state == listingListed:
			unready = !entry.Ready
		case p.isSeedBootstrap(member):
			pod := p.pods[member.Name]
			unready = pod != nil && pod.Status.Phase == corev1.PodRunning && !podReady(pod)
		}
		if !unready {
			continue
		}
		if neverReadyOnTemplate(p.cluster, member) {
			if s, err := stepOutcome(p.neverReadyMemberCheck(ctx, member)); err != nil || !s.passed() {
				return s, err
			}
			continue
		}
		if p.now.Sub(unreadySince(member, p.now)) < p.r.memberReadyTimeout() {
			continue
		}
		if !p.hasPodToRun(member) {
			// Nothing runs for the member, so the ladder has nothing to
			// recreate: past the ready timeout an issued Secret the scoped
			// cache does not hold is confirmed, and one in the way is why the
			// member does not answer.
			s, err := stepOutcome(p.r.confirmMemberSecrets(ctx, p.cluster, member))
			if err != nil || !s.passed() {
				return s, err
			}
			continue
		}
		pod := p.pods[member.Name]
		if pod.Status.Phase != corev1.PodRunning {
			continue
		}
		if member.Status.RecreateCount >= p.r.maxRecreates() {
			return stepOutcome(p.replaceMember(ctx, member, entry, etcdv1alpha1.ReasonEtcdReplacingMember, etcdv1alpha1.ReasonMemberNotReady,
				fmt.Sprintf("%s did not answer after %d Pod recreates; replacing it at the same ordinal", member.Name, member.Status.RecreateCount)))
		}
		// Write the count before deleting the Pod: a crash in between must
		// not restart the ladder from zero.
		desired := member.Status.DeepCopy()
		desired.ObservedGeneration = member.Generation
		desired.RecreateCount = member.Status.RecreateCount + 1
		desired.Phase = etcdv1alpha1.EtcdMemberPhaseRecreating
		if err := p.patchMemberStatus(ctx, member, *desired); err != nil {
			return stage{}, err
		}
		if err := p.requestRestart(ctx, member, nextRecreateToken(member, pod, desired.RecreateCount)); err != nil {
			return stage{}, err
		}
		delete(p.pods, member.Name)
		return progressing(etcdv1alpha1.ReasonEtcdMemberNotReady,
			"%s did not answer the etcd protocol; its Pod is recreated (%d of %d)", member.Name, desired.RecreateCount, p.r.maxRecreates()), nil
	}
	return stage{}, nil
}

// replaceMember takes a member out of etcd (after a best-effort leader move
// and a quorum precheck) and deletes its EtcdMember: the finalizer cleans up
// its Pod and claim, and the scale-up creates a new member at the same
// ordinal.
func (p *pass) replaceMember(ctx context.Context, member *etcdv1alpha1.EtcdMember, entry *Member,
	reason, memberReason, message string) (stage, error) {
	if member.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing {
		desired := member.Status.DeepCopy()
		desired.ObservedGeneration = member.Generation
		desired.Phase = etcdv1alpha1.EtcdMemberPhaseReplacing
		desired.Conditions = []metav1.Condition{{
			Type: etcdv1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: memberReason,
			Message: message, ObservedGeneration: member.Generation, LastTransitionTime: metav1.NewTime(p.now),
		}}
		preserveConditionTransitionTimes(desired.Conditions, member.Status.Conditions)
		if err := p.patchMemberStatus(ctx, member, *desired); err != nil {
			return stage{}, err
		}
	}
	result, err := p.removal().Remove(ctx, removalTargetOfMember(member, entry))
	if err != nil {
		return stage{}, err
	}
	if result.outcome == removalRefused {
		return refused("%s", result.refusal(member.Name)), nil
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberReplaced, actionMember, "%s", message)
	return progressing(reason, "%s", message), nil
}

// removeGhosts removes one member per pass that etcd lists and no EtcdMember
// stands for: one no EtcdMember claims, and one a second entry was added for
// while the first stands — two passes adding one member as a learner at
// once. Such a member never starts, so the pass takes it out before it waits
// on it as a learner that has to catch up. The event says which kind left,
// and names the member a second entry duplicated.
func (p *pass) removeGhosts(ctx context.Context) (stage, error) {
	ghosts := p.membership.ghosts()
	if len(ghosts) == 0 {
		return stage{}, nil
	}
	entry := ghosts[0]
	result, err := p.removal().Remove(ctx, removalTargetOfGhost(entry))
	if err != nil {
		return stage{}, err
	}
	if result.outcome == removalRefused {
		return refused("%s", result.refusal("the ghost member "+entry.Name)), nil
	}
	id := strconv.FormatUint(entry.ID, 10)
	name := entry.Name
	if name == "" {
		name = id
	}
	why := "no EtcdMember stands for it"
	if member := p.membership.memberFor(entry); member != nil {
		why = "a second entry for EtcdMember " + member.Name
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberRemoved, actionMember,
		"removed %s from the etcd configuration: %s", name, why)
	return progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
		"removed %s from the etcd configuration: %s", name, why), nil
}

// readinessGate stops every strategic change while any existing member is not
// a listed Ready voter.
func (p *pass) readinessGate(context.Context) (stage, error) {
	for _, member := range p.membership.active() {
		entry, state := p.membership.lookup(member)
		switch {
		case state != listingListed:
			return progressing(etcdv1alpha1.ReasonEtcdMemberNotReady, "etcd does not list %s yet", member.Name), nil
		case entry.Learner:
			return progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is catching up as a learner", member.Name), nil
		case !entry.Ready:
			return progressing(etcdv1alpha1.ReasonEtcdMemberNotReady, "%s does not answer the etcd protocol", member.Name), nil
		}
	}
	return stage{}, nil
}

// scaleDown removes one member per pass when more members the operator
// manages exist than spec.replicas asks for: the highest ordinal whose
// removal keeps quorum, after a best-effort leader move. A member a user
// created by hand is not counted and never removed. Scaling to zero stops
// the last member without a protocol MemberRemove: etcd refuses to remove
// its last voter, so the member's data claim is retained first and the
// member is stopped in the next pass.
func (p *pass) scaleDown(ctx context.Context) (stage, error) {
	managed := p.membership.managed()
	active := len(managed)
	listed := p.membership.listedMembers()
	candidates := make([]Member, 0, len(listed))
	for _, member := range managed {
		if entry, state := p.membership.lookup(member); state == listingListed {
			candidates = append(candidates, *entry)
		}
	}
	if active <= int(p.cluster.Spec.Replicas) {
		return stage{}, nil
	}
	if p.cluster.Spec.Replicas == 0 && active == 1 && canStopLastMember(candidates, listed) {
		return stepOutcome(p.retainLastMember(ctx, managed[0]))
	}
	victim, ok := scaleDownVictim(candidates, listed)
	if !ok {
		return refused("removing a member to scale down to %d would leave fewer than a majority of voters answering", p.cluster.Spec.Replicas), nil
	}
	member := p.membership.memberFor(victim)
	if member == nil {
		return stage{}, nil
	}
	result, err := p.removal().Remove(ctx, removalTargetOfMember(member, &victim))
	if err != nil {
		return stage{}, err
	}
	if result.outcome == removalRefused {
		return refused("%s", result.refusal(member.Name)), nil
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberRemoved, actionMember,
		"removed %s to scale down to %d members", member.Name, p.cluster.Spec.Replicas)
	return progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
		"%s is removed to scale down to %d members", member.Name, p.cluster.Spec.Replicas), nil
}

// scaleUp creates the EtcdMember of the lowest ordinal that is missing, once
// every existing member is a Ready voter. Only the members the operator
// creates count against spec.replicas; a member a user created by hand holds
// its ordinal, so the new one takes the lowest ordinal nobody holds. A scale
// up under an etcd version the members cannot be rolled to waits: a new
// member joining an incompatible cluster catches up as a stuck learner.
func (p *pass) scaleUp(ctx context.Context) (stage, error) {
	taken := map[int]string{}
	terminating := map[int]string{}
	for _, member := range p.membership.all() {
		if ordinal, ok := ordinalOf(member.Name); ok {
			if member.DeletionTimestamp.IsZero() {
				taken[ordinal] = member.Name
			} else {
				// A terminating member still holds its name, not its ordinal:
				// the replacement takes the same ordinal, and waits for the
				// old member to go rather than jumping to a higher one.
				terminating[ordinal] = member.Name
			}
		}
	}
	active := len(p.membership.managed())
	if active >= int(p.cluster.Spec.Replicas) {
		return stage{}, nil
	}
	if p.block != nil {
		return progressing(etcdv1alpha1.ReasonVersionIncompatible,
			"not scaling to %d members: %s", p.cluster.Spec.Replicas, p.block.message()), nil
	}
	next := 0
	for ; ; next++ {
		if _, exists := taken[next]; !exists {
			break
		}
	}
	if old, busy := terminating[next]; busy {
		return progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
			"waiting for %s to finish terminating before %s replaces it", old, MemberName(p.cluster, next)), nil
	}
	member, err := p.createMember(ctx, MemberName(p.cluster, next))
	if err != nil {
		return stage{}, err
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberCreated, actionMember,
		"created %s, member %d of %d", member.Name, active+1, p.cluster.Spec.Replicas)
	return progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is created; it joins as a learner", member.Name), nil
}

// roll restarts members whose Pod is out of date, followers first and the
// leader last, one per pass, with a quorum precheck and then a best-effort
// leader move before the restart. A member the operator manages is out of date
// when its spec does not carry the template the cluster renders now, or when
// its Pod was made from anything else than what its template, the Secrets
// and the trust bundle hash to; the member's spec takes the desired template
// first and its Pod is restarted from it, unless the desired etcd version is
// one the member cannot be rolled to (a downgrade or a jump of more than one
// minor, reported as UpgradeBlocked). A member a user created by hand keeps
// the template its user gave it and is restarted only when its own template,
// the Secrets and the trust bundle no longer hash to what its Pod carries.
func (p *pass) roll(ctx context.Context) (stage, error) {
	stale := map[uint64]bool{}
	inFlight := ""
	for _, entry := range p.membership.listedMembers() {
		member := p.membership.memberFor(entry)
		if member == nil || !member.DeletionTimestamp.IsZero() {
			continue
		}
		pod := p.pods[member.Name]
		if pod == nil || !pod.DeletionTimestamp.IsZero() {
			if inFlight == "" {
				inFlight = member.Name
			}
			continue
		}
		if owner := metav1.GetControllerOf(pod); owner == nil || owner.UID != member.UID {
			continue
		}
		state, stateErr := p.podStateOf(ctx, member, member.Spec.PodTemplate)
		if isManualMember(member) {
			// A manual member keeps the template its user gave it: its Pod is
			// restarted when that template with the protocol overlaid, the
			// Secrets and the trust bundle no longer hash to what the Pod
			// carries.
			if stateErr != nil || member.Spec.PodTemplate == nil ||
				!podBuiltFrom(pod, state.PodHash) {
				stale[entry.ID] = true
			}
			continue
		}
		if member.Spec.PodTemplate == nil || !apiequality.Semantic.DeepEqual(member.Spec.PodTemplate, p.template) ||
			stateErr != nil || !podBuiltFrom(pod, state.PodHash) {
			// The desired etcd version may be one this member cannot be rolled
			// to; the UpgradeBlocked condition says so and the member stays as
			// it is, Pod included.
			if memberVersion(p.cluster, member, p.template).compatible {
				stale[entry.ID] = true
			}
		}
	}
	if len(stale) == 0 {
		return stage{}, nil
	}
	if inFlight != "" {
		return progressing(etcdv1alpha1.ReasonEtcdMemberRolling,
			"waiting for the Pod of %s before restarting the next member", inFlight), nil
	}
	listed := p.membership.listedMembers()
	victim, ok := rollCandidate(listed, stale)
	if !ok {
		return stage{}, nil
	}
	member := p.membership.memberFor(victim)
	if member == nil {
		return stage{}, nil
	}
	if !restartKeepsQuorum(listed, victim) {
		voters, answering := afterRestart(listed, victim)
		return refused("restarting %s would leave %d of %d voters answering: fewer than a majority",
			member.Name, answering, voters), nil
	}
	p.moveLeader(ctx, listed, victim)
	if !isManualMember(member) {
		if err := p.patchMemberTemplate(ctx, member, p.template); err != nil {
			return stage{}, err
		}
	}
	state, err := p.podStateOf(ctx, member, member.Spec.PodTemplate)
	if err != nil {
		return stage{}, err
	}
	if err := p.requestRestart(ctx, member, state.PodHash); err != nil {
		return stage{}, err
	}
	return progressing(etcdv1alpha1.ReasonEtcdMemberRolling,
		"%s is restarted on the Pod template and the certificates the operator overlays now", member.Name), nil
}

// remediateAlarms handles the active etcd alarms ahead of everything else:
// CORRUPT takes the corrupt member out and disarms, NOSPACE compacts,
// defragments each member once (leader last) and disarms, with progress in
// status.maintenance.
func (p *pass) remediateAlarms(ctx context.Context) (stage, error) {
	if p.hasAlarm("CORRUPT") {
		return stepOutcome(p.remediateCorrupt(ctx))
	}
	if p.hasAlarm("NOSPACE") {
		return stepOutcome(p.remediateNoSpace(ctx))
	}
	if p.status.Maintenance != nil {
		p.status.Maintenance = nil
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventAlarmRemediated, actionAlarm,
			"the etcd alarms are clear")
	}
	return stage{}, nil
}

func (p *pass) hasAlarm(alarmType string) bool {
	for _, alarm := range p.alarms {
		if alarm.Type == alarmType {
			return true
		}
	}
	return false
}

// remediateCorrupt removes the member the CORRUPT alarm names, then disarms
// the alarm on every member that answers.
func (p *pass) remediateCorrupt(ctx context.Context) (stage, error) {
	for _, alarm := range p.alarms {
		if alarm.Type != "CORRUPT" {
			continue
		}
		for _, entry := range p.membership.listedMembers() {
			if entry.ID != alarm.MemberID {
				continue
			}
			member := p.membership.memberFor(entry)
			if member == nil || !member.DeletionTimestamp.IsZero() {
				continue
			}
			return stepOutcome(p.replaceMember(ctx, member, &entry, etcdv1alpha1.ReasonEtcdAlarm, etcdv1alpha1.ReasonMemberNotReady,
				fmt.Sprintf("removed the corrupt member %s from the etcd cluster; a new member takes its place", member.Name)))
		}
	}
	// No EtcdMember is left for the corrupt member: disarm the alarm on every
	// member that answers.
	for _, entry := range p.membership.listedMembers() {
		if entry.ClientURL == "" {
			continue
		}
		protocol, err := p.r.Dial(ctx, []string{entry.ClientURL}, p.identity)
		if err != nil {
			continue
		}
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		err = protocol.Disarm(protocolCtx, "CORRUPT")
		cancel()
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
		if err != nil {
			return stage{}, fmt.Errorf("disarming the CORRUPT alarm on %s: %w", entry.Name, err)
		}
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventAlarmRemediated, actionAlarm,
		"disarmed the CORRUPT alarm")
	return progressing(etcdv1alpha1.ReasonEtcdAlarm, "disarmed the CORRUPT alarm; waiting for the cluster to confirm"), nil
}

// remediateNoSpace runs the NOSPACE remediation: compact to the current
// revision, defragment every member once with the leader last, then disarm.
// The progress lives in status.maintenance, so an interrupted pass resumes
// where it stopped.
func (p *pass) remediateNoSpace(ctx context.Context) (stage, error) {
	if p.status.Maintenance == nil || p.status.Maintenance.Alarm != "NOSPACE" {
		p.status.Maintenance = &etcdv1alpha1.EtcdMaintenanceStatus{Alarm: "NOSPACE"}
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventAlarmDetected, actionAlarm,
			"the etcd cluster reports a NOSPACE alarm; compacting and defragmenting")
		p.status.Phase = etcdv1alpha1.EtcdClusterPhaseProvisioning
		return progressing(etcdv1alpha1.ReasonEtcdAlarm, "the etcd cluster reports a NOSPACE alarm; compacting and defragmenting"), nil
	}
	maintenance := p.status.Maintenance
	if maintenance.CompactedRevision == 0 {
		leader := leaderMember(p.membership.listedMembers())
		if leader == nil || leader.ClientURL == "" {
			return progressing(etcdv1alpha1.ReasonEtcdAlarm, "waiting for a leader to compact for the NOSPACE alarm"), nil
		}
		protocol, err := p.r.Dial(ctx, []string{leader.ClientURL}, p.identity)
		if err != nil {
			return stage{}, fmt.Errorf("dialing the leader %s to compact: %w", leader.Name, err)
		}
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		revision, err := protocol.Revision(protocolCtx)
		cancel()
		if err != nil {
			// Closing failure leaves nothing a retry fixes.
			_ = protocol.Close()
			return stage{}, fmt.Errorf("reading the revision of the leader %s: %w", leader.Name, err)
		}
		protocolCtx, cancel = context.WithTimeout(ctx, protocolTimeout)
		err = protocol.Compact(protocolCtx, revision)
		cancel()
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
		if err != nil {
			return stage{}, fmt.Errorf("compacting the etcd cluster to revision %d: %w", revision, err)
		}
		maintenance.CompactedRevision = revision
		return progressing(etcdv1alpha1.ReasonEtcdAlarm, "compacted the etcd cluster to revision %d for the NOSPACE alarm", revision), nil
	}
	// Defragment each member once, the leader last.
	order := defragmentOrder(p.membership.listedMembers())
	for _, entry := range order {
		if slices.Contains(maintenance.Defragmented, entry.Name) || entry.ClientURL == "" {
			continue
		}
		protocol, err := p.r.Dial(ctx, []string{entry.ClientURL}, p.identity)
		if err != nil {
			continue
		}
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		err = protocol.Defragment(protocolCtx)
		cancel()
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
		if err != nil {
			return stage{}, fmt.Errorf("defragmenting %s: %w", entry.Name, err)
		}
		maintenance.Defragmented = append(maintenance.Defragmented, entry.Name)
		return progressing(etcdv1alpha1.ReasonEtcdAlarm, "defragmented %s for the NOSPACE alarm", entry.Name), nil
	}
	// Everything compacted and defragmented: disarm on every member.
	for _, entry := range p.membership.listedMembers() {
		if entry.ClientURL == "" {
			continue
		}
		protocol, err := p.r.Dial(ctx, []string{entry.ClientURL}, p.identity)
		if err != nil {
			continue
		}
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		err = protocol.Disarm(protocolCtx, "NOSPACE")
		cancel()
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
		if err != nil {
			return stage{}, fmt.Errorf("disarming the NOSPACE alarm on %s: %w", entry.Name, err)
		}
	}
	return progressing(etcdv1alpha1.ReasonEtcdAlarm, "disarmed the NOSPACE alarm; waiting for it to clear"), nil
}

// leaderMember returns the member etcd lists as leader, or nil.
func leaderMember(listed []Member) *Member {
	for i := range listed {
		if listed[i].Leader {
			return &listed[i]
		}
	}
	return nil
}

// defragmentOrder returns the listed members ordered for defragmentation:
// followers by ordinal first, the leader last.
func defragmentOrder(listed []Member) []Member {
	ordered := slices.Clone(listed)
	slices.SortStableFunc(ordered, func(a, b Member) int {
		if a.Leader != b.Leader {
			if a.Leader {
				return 1
			}
			return -1
		}
		return 0
	})
	return ordered
}

// syncMembers writes the observed status of every non-terminating member
// when it differs: the observed fields, the Ready condition, and the hash of
// the Pod template a member answered under when this pass observed it answer
// on the template its spec names. In a paused pass only the observed fields
// and the Ready condition move; the phase and recreate count stay as they are.
func (p *pass) syncMembers(ctx context.Context, observeOnly bool) error {
	for _, member := range p.membership.nonTerminating() {
		if owner := foreignOwner(member, p.cluster); owner != nil {
			desired := member.Status.DeepCopy()
			desired.ObservedGeneration = member.Generation
			desired.Ready = false
			now := metav1.NewTime(p.now)
			desired.Conditions = []metav1.Condition{{
				Type: etcdv1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: etcdv1alpha1.ReasonEtcdObjectConflict,
				Message: fmt.Sprintf("EtcdMember %s is owned by %s %s, not by EtcdCluster %s: the operator neither adopts it nor starts its Pod",
					member.Name, owner.Kind, owner.Name, p.cluster.Name),
				ObservedGeneration: member.Generation, LastTransitionTime: now,
			}}
			preserveConditionTransitionTimes(desired.Conditions, member.Status.Conditions)
			if err := p.patchMemberStatus(ctx, member, *desired); err != nil {
				return err
			}
			continue
		}
		desired := member.Status.DeepCopy()
		desired.ObservedGeneration = member.Generation
		desired.PeerURL = PeerURL(p.cluster, member.Name)
		entry, listed := p.membership.statusEntry(member.Name)
		if p.membership.isLive() {
			if listed {
				desired.MemberID = entry.MemberID
				desired.State = entry.State
				desired.Ready = entry.Ready && entry.State == etcdv1alpha1.EtcdMemberVoter
			} else {
				desired.MemberID = ""
				desired.State = ""
				desired.Ready = false
			}
		} else {
			desired.Ready = false
		}
		reason, message := p.memberCondition(member)
		readyStatus := metav1.ConditionFalse
		if reason == etcdv1alpha1.ReasonMemberReady {
			readyStatus = metav1.ConditionTrue
		}
		now := metav1.NewTime(p.now)
		desired.Conditions = []metav1.Condition{{
			Type: etcdv1alpha1.ConditionReady, Status: readyStatus, Reason: reason, Message: message,
			ObservedGeneration: member.Generation, LastTransitionTime: now,
		}}
		if !observeOnly {
			if desired.Ready {
				desired.Phase = etcdv1alpha1.EtcdMemberPhaseReady
				desired.RecreateCount = 0
			} else if desired.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing {
				switch {
				case desired.RecreateCount > 0:
					desired.Phase = etcdv1alpha1.EtcdMemberPhaseRecreating
				case listed || p.pods[member.Name] != nil:
					desired.Phase = etcdv1alpha1.EtcdMemberPhaseProvisioning
				case desired.Phase == "":
					desired.Phase = etcdv1alpha1.EtcdMemberPhasePending
				}
			}
		}
		if p.membership.isLive() && listed && entry.Ready {
			// The member answers from a Pod built from the template its spec
			// names now: it answered under that template, and the memory of it
			// goes with this status write.
			if hash, answered := p.answeredOnTemplate(ctx, member); answered {
				desired.ReadyTemplateHash = hash
			}
		}
		preserveConditionTransitionTimes(desired.Conditions, member.Status.Conditions)
		if err := p.patchMemberStatus(ctx, member, *desired); err != nil {
			return err
		}
	}
	return nil
}

// ensureMemberTemplates hands an EtcdMember with no template in its spec the
// Pod template the cluster needs: one created before the template lived in
// the spec, or one a user created by hand without a template. A member the
// operator manages keeps its Pod when that Pod is the one the template
// hashes to; one that is not is left to the roll, which sets the template
// and restarts the Pod. The template of a manual member is its user's from
// this initialisation on.
func (p *pass) ensureMemberTemplates(ctx context.Context) (stage, error) {
	for _, member := range p.membership.active() {
		if member.Spec.PodTemplate != nil {
			continue
		}
		if !isManualMember(member) {
			pod := &corev1.Pod{}
			switch err := p.r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: member.Name}, pod); {
			case err == nil:
				state, stateErr := p.podStateOf(ctx, member, p.template)
				if stateErr != nil {
					return stage{}, stateErr
				}
				if !pod.DeletionTimestamp.IsZero() || !podBuiltFrom(pod, state.PodHash) {
					continue
				}
			case !apierrors.IsNotFound(err):
				return stage{}, fmt.Errorf("reading the Pod of EtcdMember %s: %w", member.Name, err)
			}
		}
		if err := p.patchMemberTemplate(ctx, member, p.template); err != nil {
			return stage{}, err
		}
		return progressing(etcdv1alpha1.ReasonEtcdMemberRolling,
			"%s takes the Pod template the operator renders now", member.Name), nil
	}
	return stage{}, nil
}

// patchMemberTemplate writes template into the spec of the member under the
// resourceVersion it was read at: a member that changed in between fails the
// patch rather than being overwritten. A member whose spec already carries
// the template, by the comparison the stale check of the roll makes, is left
// as it is: a roll in flight does not patch the spec of the member it asks
// to restart again on every pass.
func (p *pass) patchMemberTemplate(ctx context.Context, member *etcdv1alpha1.EtcdMember, template *corev1.PodTemplateSpec) error {
	if apiequality.Semantic.DeepEqual(member.Spec.PodTemplate, template) {
		return nil
	}
	base := member.DeepCopy()
	member.Spec.PodTemplate = template.DeepCopy()
	if err := p.r.Client.Patch(ctx, member,
		client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("setting the Pod template of EtcdMember %s: %w", member.Name, err)
	}
	return nil
}

// memberCondition returns the Ready condition reason and message of a member
// from what etcd lists.
func (p *pass) memberCondition(member *etcdv1alpha1.EtcdMember) (reason, message string) {
	entry, ok := p.membership.statusEntry(member.Name)
	if p.membership.isLive() && ok {
		switch {
		case entry.State == etcdv1alpha1.EtcdMemberLearner:
			return etcdv1alpha1.ReasonMemberNotReady, fmt.Sprintf("%s is a learner, catching up with the leader", member.Name)
		case !entry.Ready:
			return etcdv1alpha1.ReasonMemberNotReady, fmt.Sprintf("%s does not answer the etcd protocol", member.Name)
		default:
			return etcdv1alpha1.ReasonMemberReady, fmt.Sprintf("%s answers the etcd protocol as a voter", member.Name)
		}
	}
	if p.status.ClusterID == "" && len(p.membership.listedMembers()) == 0 && len(p.membership.all()) == 1 {
		return etcdv1alpha1.ReasonMemberNotReady, fmt.Sprintf("%s forms the cluster; no member answers yet", member.Name)
	}
	if p.memberReplacing(member) {
		return etcdv1alpha1.ReasonMemberNotReady, fmt.Sprintf("%s is being replaced at the same ordinal", member.Name)
	}
	return etcdv1alpha1.ReasonMemberMembershipPending, fmt.Sprintf("etcd does not list %s yet", member.Name)
}

func (p *pass) memberReplacing(member *etcdv1alpha1.EtcdMember) bool {
	return member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing
}

// patchMemberStatus writes the status of a member when it differs.
func (p *pass) patchMemberStatus(ctx context.Context, member *etcdv1alpha1.EtcdMember, desired etcdv1alpha1.EtcdMemberStatus) error {
	if apiequality.Semantic.DeepEqual(&member.Status, &desired) {
		return nil
	}
	base := member.DeepCopy()
	member.Status = desired
	if err := p.r.Client.Status().Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("reporting the status of EtcdMember %s: %w", member.Name, err)
	}
	return nil
}

// claimState reports whether the claims of member are there and whether any
// is on its way out.
func (p *pass) claimState(ctx context.Context, member *etcdv1alpha1.EtcdMember) (present, terminating bool, err error) {
	present = true
	for _, template := range p.cluster.Spec.VolumeClaimTemplates {
		claim := &corev1.PersistentVolumeClaim{}
		switch err := p.r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: ClaimName(template.Name, member.Name)}, claim); {
		case apierrors.IsNotFound(err):
			present = false
		case err != nil:
			return false, false, fmt.Errorf("reading the claim of EtcdMember %s: %w", member.Name, err)
		case !claim.DeletionTimestamp.IsZero():
			terminating = true
		}
	}
	return present, terminating, nil
}

// readyCount returns how many members answer.
func readyCount(members []etcdv1alpha1.EtcdClusterMember) int {
	ready := 0
	for _, member := range members {
		if member.Ready {
			ready++
		}
	}
	return ready
}

// anyReady reports whether at least one member answers.
func anyReady(members []Member) bool {
	for _, member := range members {
		if member.Ready {
			return true
		}
	}
	return false
}

// podReady reports whether the Pod's Ready condition is True.
func podReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

// unreadySince returns when the member was last observed not Ready: the
// transition time of its Ready condition while False, else now.
func unreadySince(member *etcdv1alpha1.EtcdMember, now time.Time) time.Time {
	if condition := meta.FindStatusCondition(member.Status.Conditions, etcdv1alpha1.ConditionReady); condition != nil {
		if condition.Status == metav1.ConditionFalse {
			return condition.LastTransitionTime.Time
		}
		return now
	}
	return now
}
