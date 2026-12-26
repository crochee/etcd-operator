package etcd

import (
	"context"
	"fmt"
	"strconv"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// Member Phase is written here and nowhere else: each method states one
// intent for a member (Ready, in progress, failed, replacing, recreating,
// terminating) or the observation-only intent of a paused pass, and the
// writer is the one place that patches the status subresource of an
// EtcdMember. A member is patched at most once per pass, and not at all when
// the status it would write is the one stored.

// memberObservation is what one pass read of an EtcdMember's status: the
// observed fields of its status, the entry etcd's status view holds for it,
// and whether etcd lists it.
type memberObservation struct {
	status etcdv1alpha1.EtcdMemberStatus
	entry  etcdv1alpha1.EtcdClusterMember
	listed bool
}

// memberStatusWriter is the one writer of EtcdMember status of one pass.
type memberStatusWriter struct {
	p       *pass
	written map[string]bool
}

// memberStatusWriter returns the writer of EtcdMember status of the pass,
// creating it on first use.
func (p *pass) memberStatusWriter() *memberStatusWriter {
	if p.memberStatuses == nil {
		p.memberStatuses = &memberStatusWriter{p: p, written: map[string]bool{}}
	}
	return p.memberStatuses
}

// done reports whether the pass already patched the status of member.
func (w *memberStatusWriter) done(member *etcdv1alpha1.EtcdMember) bool {
	return w.written[member.Name]
}

// write patches the status of member to desired when it differs, once per
// pass: a member already patched in this pass is left as it is.
func (w *memberStatusWriter) write(ctx context.Context, member *etcdv1alpha1.EtcdMember, desired etcdv1alpha1.EtcdMemberStatus) error {
	if w.written[member.Name] {
		return nil
	}
	if apiequality.Semantic.DeepEqual(&member.Status, &desired) {
		return nil
	}
	base := member.DeepCopy()
	member.Status = desired
	if err := w.p.r.Client.Status().Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("reporting the status of EtcdMember %s: %w", member.Name, err)
	}
	w.written[member.Name] = true
	return nil
}

// observe returns the status of member with what the pass read of it filled
// in: the observed fields of the member status, and the entry of the status
// view etcd lists (when live). It returns the desired status, the entry, and
// whether etcd lists the member.
func (w *memberStatusWriter) observe(member *etcdv1alpha1.EtcdMember) memberObservation {
	desired := *member.Status.DeepCopy()
	desired.ObservedGeneration = member.Generation
	desired.PeerURL = PeerURL(w.p.cluster, member.Name)
	entry, listed := w.p.membership.statusEntry(member.Name)
	if w.p.membership.isLive() {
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
	return memberObservation{status: desired, entry: entry, listed: listed}
}

// condition builds one condition of a member status with the one shape every
// member condition is written in.
func (w *memberStatusWriter) condition(member *etcdv1alpha1.EtcdMember, conditionType string,
	status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{
		Type: conditionType, Status: status, Reason: reason, Message: message,
		ObservedGeneration: member.Generation, LastTransitionTime: metav1.NewTime(w.p.now),
	}
}

// conditions returns conditions ready to store on member, keeping the
// transition time of each condition whose status is unchanged from the
// stored status.
func (w *memberStatusWriter) conditions(member *etcdv1alpha1.EtcdMember, conditions ...metav1.Condition) []metav1.Condition {
	preserveConditionTransitionTimes(conditions, member.Status.Conditions)
	return conditions
}

// observedCondition returns the Ready condition of member from what the pass
// observed: its condition status, reason and message.
func (w *memberStatusWriter) observedCondition(member *etcdv1alpha1.EtcdMember) (metav1.ConditionStatus, string, string) {
	reason, message := w.p.memberCondition(member)
	status := metav1.ConditionFalse
	if reason == etcdv1alpha1.ReasonMemberReady {
		status = metav1.ConditionTrue
	}
	return status, reason, message
}

// rememberTemplateHash writes into desired the hash of the Pod template a
// member answered under when this pass observed it answer as a voter on the
// template its spec names.
func (w *memberStatusWriter) rememberTemplateHash(ctx context.Context, member *etcdv1alpha1.EtcdMember,
	desired *etcdv1alpha1.EtcdMemberStatus, obs memberObservation) {
	if w.p.membership.isLive() && obs.listed && obs.entry.Ready {
		if hash, answered := w.p.answeredOnTemplate(ctx, member); answered {
			desired.ReadyTemplateHash = hash
		}
	}
}

// ready states that the member answers the etcd protocol as a voter: it is
// Ready, its recreate budget is reset, and its Ready condition is true.
func (w *memberStatusWriter) ready(ctx context.Context, member *etcdv1alpha1.EtcdMember, obs memberObservation) error {
	desired := obs.status
	status, reason, message := w.observedCondition(member)
	desired.Conditions = w.conditions(member,
		w.condition(member, etcdv1alpha1.ConditionReady, status, reason, message))
	desired.Phase = etcdv1alpha1.EtcdMemberPhaseReady
	desired.RecreateCount = 0
	w.rememberTemplateHash(ctx, member, &desired, obs)
	return w.write(ctx, member, desired)
}

// progressing states that the member is on its way to Ready: its observed
// fields and Ready condition move, and its phase follows the lifecycle the
// pass saw.
func (w *memberStatusWriter) progressing(ctx context.Context, member *etcdv1alpha1.EtcdMember, obs memberObservation) error {
	desired := obs.status
	status, reason, message := w.observedCondition(member)
	desired.Conditions = w.conditions(member,
		w.condition(member, etcdv1alpha1.ConditionReady, status, reason, message))
	if desired.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing {
		switch {
		case desired.RecreateCount > 0:
			desired.Phase = etcdv1alpha1.EtcdMemberPhaseRecreating
		case obs.listed || w.p.pods[member.Name] != nil:
			desired.Phase = etcdv1alpha1.EtcdMemberPhaseProvisioning
		case desired.Phase == "":
			desired.Phase = etcdv1alpha1.EtcdMemberPhasePending
		}
	}
	w.rememberTemplateHash(ctx, member, &desired, obs)
	return w.write(ctx, member, desired)
}

// observing states the intent of a paused pass: the observed fields and the
// Ready condition move, while the phase and the recreate count stay as they
// are.
func (w *memberStatusWriter) observing(ctx context.Context, member *etcdv1alpha1.EtcdMember, obs memberObservation) error {
	desired := obs.status
	status, reason, message := w.observedCondition(member)
	desired.Conditions = w.conditions(member,
		w.condition(member, etcdv1alpha1.ConditionReady, status, reason, message))
	w.rememberTemplateHash(ctx, member, &desired, obs)
	return w.write(ctx, member, desired)
}

// failed states that another controller owns the member: the operator neither
// adopts it nor starts its Pod, and the Ready condition says why.
func (w *memberStatusWriter) failed(ctx context.Context, member *etcdv1alpha1.EtcdMember, reason, message string) error {
	desired := *member.Status.DeepCopy()
	desired.ObservedGeneration = member.Generation
	desired.Ready = false
	desired.Conditions = w.conditions(member,
		w.condition(member, etcdv1alpha1.ConditionReady, metav1.ConditionFalse, reason, message))
	return w.write(ctx, member, desired)
}

// replacing states that the member is being taken out of etcd to be replaced
// at its ordinal.
func (w *memberStatusWriter) replacing(ctx context.Context, member *etcdv1alpha1.EtcdMember, memberReason, message string) error {
	obs := w.observe(member)
	desired := obs.status
	desired.Phase = etcdv1alpha1.EtcdMemberPhaseReplacing
	desired.Conditions = w.conditions(member,
		w.condition(member, etcdv1alpha1.ConditionReady, metav1.ConditionFalse, memberReason, message))
	return w.write(ctx, member, desired)
}

// recreating states that the member's Pod is being recreated on the same
// identity, with count spent of the recreate budget. The status is written
// before the Pod restart is asked for, so a crash in between does not restart
// the ladder from zero.
func (w *memberStatusWriter) recreating(ctx context.Context, member *etcdv1alpha1.EtcdMember, count int32) error {
	obs := w.observe(member)
	desired := obs.status
	desired.RecreateCount = count
	desired.Phase = etcdv1alpha1.EtcdMemberPhaseRecreating
	status, reason, message := w.observedCondition(member)
	desired.Conditions = w.conditions(member,
		w.condition(member, etcdv1alpha1.ConditionReady, status, reason, message))
	w.rememberTemplateHash(ctx, member, &desired, obs)
	return w.write(ctx, member, desired)
}

// terminating states that the member is being deleted and held back by the
// etcd protocol: it reports Terminating, not Ready, and why it is held.
func (w *memberStatusWriter) terminating(ctx context.Context, member *etcdv1alpha1.EtcdMember, entry *Member,
	quorumReason, message string) error {
	desired := *member.Status.DeepCopy()
	desired.ObservedGeneration = member.Generation
	desired.Phase = etcdv1alpha1.EtcdMemberPhaseTerminating
	desired.PeerURL = PeerURL(w.p.cluster, member.Name)
	desired.Ready = false
	if entry != nil {
		desired.MemberID = strconv.FormatUint(entry.ID, 10)
		desired.State = stateOf(entry.Learner)
	}
	desired.Conditions = w.conditions(member,
		w.condition(member, etcdv1alpha1.ConditionReady, metav1.ConditionFalse, etcdv1alpha1.ReasonMemberNotReady, message),
		w.condition(member, etcdv1alpha1.ConditionQuorumAtRisk, metav1.ConditionTrue, quorumReason, message))
	return w.write(ctx, member, desired)
}

// syncAll writes the observed status of every writable member when it
// differs: the observed fields, the Ready condition, and the hash of the Pod
// template a member answered under when this pass observed it answer on the
// template its spec names. In a paused pass (observeOnly) only the observed
// fields and the Ready condition move; the phase and recreate count stay as
// they are. A member already written by an intent of this pass, a
// terminating member, and a member marked removed from etcd are left alone.
func (w *memberStatusWriter) syncAll(ctx context.Context, observeOnly bool) error {
	for _, member := range w.p.membership.nonTerminating() {
		if w.done(member) {
			continue
		}
		if owner := foreignOwner(member, w.p.cluster); owner != nil {
			message := fmt.Sprintf("EtcdMember %s is owned by %s %s, not by EtcdCluster %s: the operator neither adopts it nor starts its Pod",
				member.Name, owner.Kind, owner.Name, w.p.cluster.Name)
			if err := w.failed(ctx, member, etcdv1alpha1.ReasonEtcdObjectConflict, message); err != nil {
				return err
			}
			continue
		}
		obs := w.observe(member)
		var err error
		switch {
		case observeOnly:
			err = w.observing(ctx, member, obs)
		case obs.status.Ready:
			err = w.ready(ctx, member, obs)
		default:
			err = w.progressing(ctx, member, obs)
		}
		if err != nil {
			return err
		}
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
