package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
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

// createMember creates the EtcdMember called name and owned by the cluster.
func (p *pass) createMember(ctx context.Context, name string) (*etcdv1alpha1.EtcdMember, error) {
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  p.cluster.Namespace,
			Labels:     map[string]string{etcdv1alpha1.EtcdClusterLabel: p.cluster.Name},
			Finalizers: []string{etcdv1alpha1.EtcdMemberFinalizer},
		},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: p.template.DeepCopy()},
	}
	if err := own(p.cluster, member, p.r.Scheme); err != nil {
		return nil, &permanentError{err: err}
	}
	if err := p.r.Client.Create(ctx, member); err != nil {
		return nil, fmt.Errorf("creating EtcdMember %s: %w", name, err)
	}
	return member, nil
}

// entry returns what etcd lists for the member, nil when etcd does not list
// it (or occluded it this pass).
func (p *pass) entry(member *etcdv1alpha1.EtcdMember) *Member {
	if !p.live {
		return nil
	}
	return listedMember(member.Name, PeerURL(p.cluster, member.Name), p.listed)
}

// isSeedBootstrap reports whether the member is the seed forming the cluster
// from nothing: the only member, ordinal 0, and the cluster has not latched a
// cluster ID yet.
func (p *pass) isSeedBootstrap(member *etcdv1alpha1.EtcdMember) bool {
	if len(p.listed) > 0 || p.status.ClusterID != "" || len(p.members) != 1 {
		return false
	}
	ordinal, ok := ordinalOf(member.Name)
	return ok && ordinal == 0
}

// isManualMember reports whether a user wrote the member by hand: it has no
// controller owner, so no EtcdCluster owns it. The operator adopts a manual
// member into the cluster its label names — it starts its Pod from
// the template its spec carries, adds it as a learner and promotes it, and
// repairs it — but never rewrites its template and never removes it to scale
// down.
func isManualMember(member *etcdv1alpha1.EtcdMember) bool {
	return metav1.GetControllerOf(member) == nil
}

// foreignOwner returns the controller owner reference of the member when it
// is not the EtcdCluster, and nil when it is nobody's or its EtcdCluster's.
func foreignOwner(member *etcdv1alpha1.EtcdMember, cluster *etcdv1alpha1.EtcdCluster) *metav1.OwnerReference {
	owner := metav1.GetControllerOf(member)
	if owner == nil || (owner.Kind == "EtcdCluster" && owner.APIVersion == etcdv1alpha1.GroupVersion.String() &&
		owner.Name == cluster.Name) {
		return nil
	}
	return owner
}

// reconcileTerminating processes the EtcdMembers that are being deleted
// before anything else: each is taken out of the etcd configuration (after a
// best-effort leader move and a quorum precheck), its Pod and claim are
// deleted, and its finalizer is released once both are gone.
func (p *pass) reconcileTerminating(ctx context.Context) (bool, stage, error) {
	for _, member := range p.members {
		if member.DeletionTimestamp.IsZero() {
			continue
		}
		if foreignOwner(member, p.cluster) != nil {
			if _, err := releaseFinalizer(ctx, p.r.Client, member, etcdv1alpha1.EtcdMemberFinalizer); err != nil {
				return true, stage{}, err
			}
			continue
		}
		if member.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] == "true" {
			// The member controller deletes the Pod and the claims of the
			// member and releases its finalizer: wait for the object to go.
			return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
				"waiting for %s to clean up its Pod and claims", member.Name), nil
		}
		if !slices.Contains(member.Finalizers, etcdv1alpha1.EtcdMemberFinalizer) {
			continue
		}
		entry := p.entry(member)
		if p.live && entry != nil && p.secrets != nil {
			if !removalKeepsQuorum(p.listed, *entry) {
				voters, answering := afterRemoval(p.listed, *entry)
				message := fmt.Sprintf("removing %s would leave %d of %d voters answering: fewer than a majority", member.Name, answering, voters)
				if err := p.patchTerminatingStatus(ctx, member, entry, etcdv1alpha1.ReasonEtcdQuorumWouldBreak, message); err != nil {
					return true, stage{}, err
				}
				return true, refused("%s", message), nil
			}
			p.moveLeader(ctx, p.listed, *entry)
			protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
			err := p.protocol.Remove(protocolCtx, entry.ID)
			cancel()
			if err != nil {
				return true, stage{}, fmt.Errorf("removing terminating member %s from etcd: %w", member.Name, err)
			}
			p.r.Recorder.Eventf(member, nil, corev1.EventTypeNormal, eventMemberRemoved, actionMember,
				"removed %s, member %d, from the configuration of EtcdCluster %s", member.Name, entry.ID, p.cluster.Name)
			p.listed = slices.DeleteFunc(p.listed, func(listed Member) bool { return listed.ID == entry.ID })
			p.status.Members = statusMembers(p.cluster, p.members, p.listed)
			entry = nil
		}
		if !p.live && p.secrets != nil && entry == nil {
			// etcd is unreachable and the old status claims the member is
			// listed: wait for live state before releasing anything, and
			// report why — the member's removal waits on quorum.
			if _, listedBefore := memberOf(p.cluster.Status.Members, member.Name); listedBefore {
				message := fmt.Sprintf("the etcd cluster does not answer the etcd protocol: %v; %s is not removed from its configuration until it does", p.liveErr, member.Name)
				if err := p.patchTerminatingStatus(ctx, member, nil, etcdv1alpha1.ReasonEtcdQuorumAtRisk, message); err != nil {
					return true, stage{}, err
				}
				continue
			}
		}
		if err := markMemberRemoved(ctx, p.r.Client, member); err != nil {
			return true, stage{}, err
		}
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
			"%s is removed from etcd; its Pod and claims are cleaned up", member.Name), nil
	}
	return false, stage{}, nil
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
	if member.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] == "true" {
		return nil
	}
	base := member.DeepCopy()
	if member.Annotations == nil {
		member.Annotations = map[string]string{}
	}
	member.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] = "true"
	if err := c.Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("marking EtcdMember %s removed from etcd: %w", member.Name, err)
	}
	return nil
}

// bumpRestart advances the recreate token of the member: the member
// controller deletes the Pod that carries the older token, and starts a new
// one from the template and certificates of the pass.
func (p *pass) bumpRestart(ctx context.Context, member *etcdv1alpha1.EtcdMember, token string) error {
	base := member.DeepCopy()
	if member.Annotations == nil {
		member.Annotations = map[string]string{}
	}
	member.Annotations[etcdv1alpha1.EtcdMemberRestartAnnotation] = token
	if err := p.r.Client.Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("asking for the Pod of EtcdMember %s to be recreated: %w", member.Name, err)
	}
	return nil
}

// authorizeRestart lets the member controller restart the Pod of the member
// to reach hash: the cluster controller calls it for one member at a time,
// after the quorum precheck.
func (p *pass) authorizeRestart(ctx context.Context, member *etcdv1alpha1.EtcdMember, hash string) error {
	if member.Annotations[etcdv1alpha1.EtcdMemberRestartHashAnnotation] == hash {
		return nil
	}
	base := member.DeepCopy()
	if member.Annotations == nil {
		member.Annotations = map[string]string{}
	}
	member.Annotations[etcdv1alpha1.EtcdMemberRestartHashAnnotation] = hash
	if err := p.r.Client.Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("letting EtcdMember %s restart to the new template hash: %w", member.Name, err)
	}
	return nil
}

// dataClaimName returns the name of the claim of a member that etcd keeps
// its data on: the template named data, claimed by the member.
func dataClaimName(member *etcdv1alpha1.EtcdMember) string {
	return ClaimName(dataVolume, member.Name)
}

// memberNameOfDataClaim returns the member a data claim names: the claim is
// data-<member>.
func memberNameOfDataClaim(claim string) (string, bool) {
	name, ok := strings.CutPrefix(claim, dataVolume+"-")
	if !ok || name == "" {
		return "", false
	}
	return name, true
}

// retainedMemberName returns the member that status.retainedDataClaim names,
// when a data claim is retained.
func retainedMemberName(cluster *etcdv1alpha1.EtcdCluster) (string, bool) {
	if cluster.Status.RetainedDataClaim == "" {
		return "", false
	}
	return memberNameOfDataClaim(cluster.Status.RetainedDataClaim)
}

// resumingRetainedData reports whether the member is the one whose retained
// data claim the cluster kept to scale back up from zero.
func resumingRetainedData(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember) bool {
	return cluster.Status.RetainedDataClaim == dataClaimName(member)
}

// acceptsEmptyCluster reports whether the user explicitly accepted an empty
// cluster with the annotation that discards unusable retained data.
func acceptsEmptyCluster(cluster *etcdv1alpha1.EtcdCluster) bool {
	return cluster.Annotations[etcdv1alpha1.EtcdClusterAcceptEmptyAnnotation] == "true"
}

// retainedDataRefused reports whether the cluster reported that its retained
// data is unavailable: no controller starts or changes anything until the
// user fixes the claim or accepts an empty cluster.
func retainedDataRefused(cluster *etcdv1alpha1.EtcdCluster) bool {
	condition := meta.FindStatusCondition(cluster.Status.Conditions, etcdv1alpha1.ConditionReady)
	return condition != nil && condition.Reason == etcdv1alpha1.ReasonEtcdRetainedDataUnavailable
}

// retainedClaimUnavailable reports why the data claim recorded in
// status.retainedDataClaim cannot be resumed: the claim is gone or on its way
// out. It returns the empty string when the claim is there and usable.
func (p *pass) retainedClaimUnavailable(ctx context.Context) (string, error) {
	name := p.cluster.Status.RetainedDataClaim
	if name == "" {
		return "", nil
	}
	claim := &corev1.PersistentVolumeClaim{}
	switch err := p.r.Client.Get(ctx, client.ObjectKey{Namespace: p.cluster.Namespace, Name: name}, claim); {
	case apierrors.IsNotFound(err):
		return fmt.Sprintf("the retained data claim %s is gone: refusing to resume the cluster without its data; set %s=true on the EtcdCluster to accept an empty cluster",
			name, etcdv1alpha1.EtcdClusterAcceptEmptyAnnotation), nil
	case err != nil:
		return "", fmt.Errorf("reading the retained data claim %s of EtcdCluster %s: %w", name, p.cluster.Name, err)
	case !claim.DeletionTimestamp.IsZero():
		return fmt.Sprintf("the retained data claim %s is being deleted: refusing to resume the cluster without its data; set %s=true on the EtcdCluster to accept an empty cluster",
			name, etcdv1alpha1.EtcdClusterAcceptEmptyAnnotation), nil
	default:
		return "", nil
	}
}

// retainedClusterIDMismatch reports why the live etcd cluster cannot be the
// one the retained data belongs to: the member resuming it answers with a
// different cluster ID than the one latched in status.clusterID. It returns
// the empty string when no member has answered or the IDs agree.
func (p *pass) retainedClusterIDMismatch() string {
	latched := p.cluster.Status.ClusterID
	if p.cluster.Spec.Replicas == 0 || p.cluster.Status.RetainedDataClaim == "" ||
		!p.live || p.liveClusterID == 0 || latched == "" {
		return ""
	}
	live := strconv.FormatUint(p.liveClusterID, 10)
	if live == latched {
		return ""
	}
	return fmt.Sprintf("the member resuming the retained data reports etcd cluster ID %s, not the latched %s: the retained data does not hold the cluster; set %s=true on the EtcdCluster to accept an empty cluster",
		live, latched, etcdv1alpha1.EtcdClusterAcceptEmptyAnnotation)
}

// acceptEmptyCluster discards unusable retained data once the user accepted
// an empty cluster: the retained data claim is released for deletion, the
// operator-managed members resuming it are stopped without etcd calls, and
// the retained record and latched cluster ID are cleared so that the next
// pass seeds a new empty cluster and latches its own ID.
func (p *pass) acceptEmptyCluster(ctx context.Context) (ctrl.Result, error) {
	claimName := p.cluster.Status.RetainedDataClaim
	if claimName != "" {
		claim := &corev1.PersistentVolumeClaim{}
		switch err := p.r.Client.Get(ctx, client.ObjectKey{Namespace: p.cluster.Namespace, Name: claimName}, claim); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return ctrl.Result{}, fmt.Errorf("reading the retained data claim %s of EtcdCluster %s: %w", claimName, p.cluster.Name, err)
		default:
			if _, marked := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; marked {
				base := claim.DeepCopy()
				delete(claim.Labels, etcdv1alpha1.EtcdRetainedDataLabel)
				if err := p.r.Client.Patch(ctx, claim, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
					return ctrl.Result{}, fmt.Errorf("clearing the retained marker on the data claim %s: %w", claimName, err)
				}
			}
			if !claim.DeletionTimestamp.IsZero() {
				return p.r.report(ctx, p.cluster, *p.status, p.block, progressing(
					etcdv1alpha1.ReasonEtcdMemberNotReady,
					"accepted an empty cluster: waiting for the retained data claim %s to finish deleting before seeding", claimName))
			}
			if err := p.r.Client.Delete(ctx, claim); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, fmt.Errorf("deleting the retained data claim %s: %w", claimName, err)
			}
		}
	}
	for _, member := range p.members {
		if isManualMember(member) || foreignOwner(member, p.cluster) != nil {
			continue
		}
		if member.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] != "true" {
			if err := markMemberRemoved(ctx, p.r.Client, member); err != nil {
				return ctrl.Result{}, err
			}
		}
		if member.DeletionTimestamp.IsZero() {
			if err := deleteForeground(ctx, p.r.Client, member); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	p.status.RetainedDataClaim = ""
	p.status.ClusterID = ""
	p.status.Members = nil
	p.status.Endpoints = nil
	return p.r.report(ctx, p.cluster, *p.status, p.block, progressing(etcdv1alpha1.ReasonEtcdMemberNotReady,
		"accepted an empty cluster: the retained data %s is discarded; a new seed forms the cluster", claimName))
}

// retainedDataClaim reports whether claim is the retained data claim of
// cluster: owned by the EtcdCluster and marked with EtcdRetainedDataLabel.
func retainedDataClaim(cluster *etcdv1alpha1.EtcdCluster, claim *corev1.PersistentVolumeClaim) bool {
	return metav1.IsControlledBy(claim, cluster) &&
		claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] == "true"
}

// retainDataClaim makes claim the retained data claim of cluster: the
// EtcdMember stops owning it and the EtcdCluster takes over, the claim is
// marked with EtcdRetainedDataLabel, and the rest of its labels stay as they
// are. It reports whether it changed anything; a claim already retained is
// left as it is.
func retainDataClaim(cluster *etcdv1alpha1.EtcdCluster, claim *corev1.PersistentVolumeClaim,
	scheme *runtime.Scheme) (bool, error) {
	if retainedDataClaim(cluster, claim) {
		return false, nil
	}
	claim.OwnerReferences = slices.DeleteFunc(claim.OwnerReferences, func(ref metav1.OwnerReference) bool {
		return ref.Controller != nil && *ref.Controller
	})
	if err := own(cluster, claim, scheme); err != nil {
		return false, fmt.Errorf("re-parenting the claim %s to EtcdCluster %s: %w", claim.Name, cluster.Name, err)
	}
	if claim.Labels == nil {
		claim.Labels = map[string]string{}
	}
	claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] = "true"
	return true, nil
}

// restoreDataClaim returns a retained data claim to member: the claim's
// controller owner becomes member again and the retention marker is removed,
// while its other labels stay as they are. It reports whether it changed
// anything; a claim already owned by the member and unmarked is left as it
// is.
func restoreDataClaim(member *etcdv1alpha1.EtcdMember, claim *corev1.PersistentVolumeClaim,
	scheme *runtime.Scheme) (bool, error) {
	_, marked := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]
	if metav1.IsControlledBy(claim, member) && !marked {
		return false, nil
	}
	claim.OwnerReferences = slices.DeleteFunc(claim.OwnerReferences, func(ref metav1.OwnerReference) bool {
		return ref.Controller != nil && *ref.Controller
	})
	if err := own(member, claim, scheme); err != nil {
		return false, fmt.Errorf("returning the claim %s to EtcdMember %s: %w", claim.Name, member.Name, err)
	}
	delete(claim.Labels, etcdv1alpha1.EtcdRetainedDataLabel)
	return true, nil
}

// claimsPresent reports whether every claim of the member is there and none
// is on its way out: one claim per claim template of the EtcdCluster.
func (p *pass) claimsPresent(ctx context.Context, member *etcdv1alpha1.EtcdMember) (bool, error) {
	return memberClaimsPresent(ctx, p.r.Client, p.cluster, member)
}

func membersFromStatus(cluster *etcdv1alpha1.EtcdCluster, entries []etcdv1alpha1.EtcdClusterMember) []Member {
	members := make([]Member, 0, len(entries))
	for _, entry := range entries {
		if entry.MemberID == "" {
			continue
		}
		members = append(members, Member{
			Name: entry.Name, PeerURL: PeerURL(cluster, entry.Name),
			Learner: entry.State == etcdv1alpha1.EtcdMemberLearner, Ready: entry.Ready,
		})
	}
	return members
}

// protocolActions runs the etcd protocol steps of a pass in priority order:
// authentication, alarms, learner promotion, adding a learner, repairs, the
// readiness gate, scale-down, scale-up and rolls. Each step that acts returns
// done with its stage.
func (p *pass) protocolActions(ctx context.Context) (bool, stage, error) {
	if len(p.listed) == 0 {
		return true, p.formingStage(), nil
	}
	// Authentication goes on as soon as a member answers, and only once the
	// users it needs exist.
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	enabled, err := p.protocol.AuthEnabled(protocolCtx)
	cancel()
	if err != nil {
		return true, stage{}, fmt.Errorf("asking the etcd cluster whether authentication is on: %w", err)
	}
	if !enabled {
		if err := enableAuth(ctx, p.protocol); err != nil {
			return true, stage{phase: etcdv1alpha1.EtcdClusterPhaseProvisioning, reason: etcdv1alpha1.ReasonEtcdAuthNotEnabled,
				message: fmt.Sprintf("authentication is off, and the operator could not turn it on: %v", err), requeue: memberRequeue}, nil
		}
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventAuthEnabled, actionAuth,
			"turned authentication on: %s is the user of the admin certificate", etcdv1alpha1.EtcdAdminUser)
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "authentication is turned on; waiting for the etcd cluster to confirm"), nil
	}
	if done, s, err := p.remediateAlarms(ctx); done || err != nil {
		return done, s, err
	}
	if done, s, err := p.promoteLearner(ctx); done || err != nil {
		return done, s, err
	}
	if done, s, err := p.addLearner(ctx); done || err != nil {
		return done, s, err
	}
	if done, s, err := p.repairMembers(ctx); done || err != nil {
		return done, s, err
	}
	if done, s, err := p.removeGhosts(ctx); done || err != nil {
		return done, s, err
	}
	if done, s := p.readinessGate(); done {
		return true, s, nil
	}
	if done, s, err := p.restoreRetainedData(ctx); done || err != nil {
		return true, s, err
	}
	if done, s, err := p.scaleDown(ctx); done || err != nil {
		return done, s, err
	}
	if done, s, err := p.scaleUp(ctx); done || err != nil {
		return done, s, err
	}
	if done, s, err := p.roll(ctx); done || err != nil {
		return done, s, err
	}
	return false, stage{}, nil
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
func (p *pass) promoteLearner(ctx context.Context) (bool, stage, error) {
	for _, member := range p.listed {
		if !member.Learner {
			continue
		}
		name := p.nameOf(member)
		if !member.Ready {
			return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is catching up as a learner", name), nil
		}
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		err := p.protocol.Promote(protocolCtx, member.ID)
		cancel()
		if err != nil {
			if errors.Is(err, ErrLearnerNotReady) {
				return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is a learner not in sync with the leader yet", name), nil
			}
			return true, stage{}, fmt.Errorf("promoting %s: %w", name, err)
		}
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberPromoted, actionMember, "promoted %s to a voter", name)
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is promoted to a voter", name), nil
	}
	return false, stage{}, nil
}

// addLearner adds the lowest-ordinal member etcd does not list yet as a
// learner, once every listed voter answers and no learner is in flight.
func (p *pass) addLearner(ctx context.Context) (bool, stage, error) {
	for _, member := range p.listed {
		if member.Learner {
			return false, stage{}, nil
		}
		if !member.Ready {
			return false, stage{}, nil
		}
	}
	var candidate *etcdv1alpha1.EtcdMember
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil ||
			member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing || p.entry(member) != nil {
			continue
		}
		candidate = member
		break
	}
	if candidate == nil {
		return false, stage{}, nil
	}
	if p.block != nil {
		return true, progressing(etcdv1alpha1.ReasonVersionIncompatible,
			"not adding %s as a learner: %s", candidate.Name, p.block.message()), nil
	}
	if p.isSeedBootstrap(candidate) {
		return true, p.formingStage(), nil
	}
	if !anyReady(p.listed) {
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberNotReady,
			"no member answers the etcd protocol to add %s as a learner", candidate.Name), nil
	}
	present, err := p.claimsPresent(ctx, candidate)
	if err != nil {
		return true, stage{}, err
	}
	if !present {
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "waiting for the claims of %s before adding it as a learner", candidate.Name), nil
	}
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	id, err := p.protocol.AddLearner(protocolCtx, PeerURL(p.cluster, candidate.Name))
	cancel()
	if err != nil {
		return true, stage{}, fmt.Errorf("adding %s as a learner: %w", candidate.Name, err)
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberAdded, actionMember, "added %s as a learner, member %d", candidate.Name, id)
	p.status.Members = append(p.status.Members, etcdv1alpha1.EtcdClusterMember{
		Name: candidate.Name, MemberID: strconv.FormatUint(id, 10), State: etcdv1alpha1.EtcdMemberLearner,
	})
	slices.SortFunc(p.status.Members, func(a, b etcdv1alpha1.EtcdClusterMember) int { return strings.Compare(a.Name, b.Name) })
	return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is added as a learner; it starts and catches up", candidate.Name), nil
}

// repairMembers removes members that lost their data or were flagged for
// replacement, and runs the recreate ladder of members that stay unanswered
// past the ready timeout.
func (p *pass) repairMembers(ctx context.Context) (bool, stage, error) {
	// A member marked Replacing whose EtcdMember still exists gets its
	// removal finished.
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil ||
			member.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReplacing {
			continue
		}
		return p.replaceMember(ctx, member, p.entry(member), etcdv1alpha1.ReasonEtcdReplacingMember, etcdv1alpha1.ReasonMemberNotReady,
			fmt.Sprintf("removing %s from etcd to replace it at the same ordinal", member.Name))
	}
	// Data loss: a listed member whose claim is gone or going.
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil {
			continue
		}
		entry := p.entry(member)
		if entry == nil {
			continue
		}
		present, terminating, err := p.claimState(ctx, member)
		if err != nil {
			return true, stage{}, err
		}
		if present && !terminating {
			continue
		}
		state := "gone"
		if terminating {
			state = "being deleted"
		}
		return p.replaceMember(ctx, member, entry, etcdv1alpha1.ReasonEtcdReplacingMember, etcdv1alpha1.ReasonMemberDataLost,
			fmt.Sprintf("removed %s, whose claim is %s, from the etcd cluster; a new member takes its place", member.Name, state))
	}
	// Recreate ladder: a member whose etcd does not answer past the timeout
	// has its Pod recreated; at MaxRecreates it is replaced. A member that
	// has not answered once since the Pod template in its spec was last set
	// never enters the ladder: its Pod does not come up on the template it
	// was given, so recreating it cannot help and replacing it would delete
	// its data. It is handed another template when the cluster asks for one,
	// and reported otherwise.
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil {
			continue
		}
		entry := p.entry(member)
		unready := false
		switch {
		case entry != nil:
			unready = !entry.Ready
		case p.isSeedBootstrap(member):
			pod := p.pods[member.Name]
			unready = pod != nil && pod.Status.Phase == corev1.PodRunning && !podReady(pod)
		}
		if !unready {
			continue
		}
		timeout := p.now.Sub(unreadySince(member, p.now)) >= p.r.memberReadyTimeout()
		if neverReadyOnTemplate(p.cluster, member) {
			if done, s, err := p.rollNeverReady(ctx, member); done || err != nil {
				return done, s, err
			}
			if !timeout {
				continue
			}
			return true, failed(etcdv1alpha1.ReasonEtcdMemberNeverReady,
				"%s has not been Ready once on the Pod template it was given; it is neither recreated nor replaced", member.Name), nil
		}
		if !timeout {
			continue
		}
		pod := p.pods[member.Name]
		if pod == nil || !pod.DeletionTimestamp.IsZero() || pod.Status.Phase != corev1.PodRunning {
			continue
		}
		if member.Status.RecreateCount >= p.r.maxRecreates() {
			return p.replaceMember(ctx, member, entry, etcdv1alpha1.ReasonEtcdReplacingMember, etcdv1alpha1.ReasonMemberNotReady,
				fmt.Sprintf("%s did not answer after %d Pod recreates; replacing it at the same ordinal", member.Name, member.Status.RecreateCount))
		}
		// Write the count before deleting the Pod: a crash in between must
		// not restart the ladder from zero.
		desired := member.Status.DeepCopy()
		desired.ObservedGeneration = member.Generation
		desired.RecreateCount = member.Status.RecreateCount + 1
		desired.Phase = etcdv1alpha1.EtcdMemberPhaseRecreating
		if err := p.patchMemberStatus(ctx, member, *desired); err != nil {
			return true, stage{}, err
		}
		if err := p.bumpRestart(ctx, member, fmt.Sprintf("recreate-%d", desired.RecreateCount)); err != nil {
			return true, stage{}, err
		}
		delete(p.pods, member.Name)
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberNotReady,
			"%s did not answer the etcd protocol; its Pod is recreated (%d of %d)", member.Name, desired.RecreateCount, p.r.maxRecreates()), nil
	}
	return false, stage{}, nil
}

// replaceMember takes a member out of etcd (after a best-effort leader move
// and a quorum precheck) and deletes its EtcdMember: the finalizer cleans up
// its Pod and claim, and the scale-up creates a new member at the same
// ordinal.
func (p *pass) replaceMember(ctx context.Context, member *etcdv1alpha1.EtcdMember, entry *Member,
	reason, memberReason, message string) (bool, stage, error) {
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
			return true, stage{}, err
		}
	}
	if p.live && entry != nil {
		if !removalKeepsQuorum(p.listed, *entry) {
			voters, answering := afterRemoval(p.listed, *entry)
			return true, refused("removing %s would leave %d of %d voters answering: fewer than a majority", member.Name, answering, voters), nil
		}
		p.moveLeader(ctx, p.listed, *entry)
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		err := p.protocol.Remove(protocolCtx, entry.ID)
		cancel()
		if err != nil {
			return true, stage{}, fmt.Errorf("removing %s from etcd: %w", member.Name, err)
		}
	}
	if err := markMemberRemoved(ctx, p.r.Client, member); err != nil {
		return true, stage{}, err
	}
	if err := deleteForeground(ctx, p.r.Client, member); err != nil {
		return true, stage{}, err
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberReplaced, actionMember, "%s", message)
	p.status.Members = slices.DeleteFunc(p.status.Members, func(item etcdv1alpha1.EtcdClusterMember) bool { return item.Name == member.Name })
	return true, progressing(reason, "%s", message), nil
}

// removeGhosts removes a member etcd lists that no EtcdMember stands for.
func (p *pass) removeGhosts(ctx context.Context) (bool, stage, error) {
	for _, entry := range p.listed {
		if etcdMemberOf(p.cluster, p.members, entry) != nil {
			continue
		}
		if !removalKeepsQuorum(p.listed, entry) {
			voters, answering := afterRemoval(p.listed, entry)
			return true, refused("removing the ghost member %s would leave %d of %d voters answering: fewer than a majority",
				entry.Name, answering, voters), nil
		}
		p.moveLeader(ctx, p.listed, entry)
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		err := p.protocol.Remove(protocolCtx, entry.ID)
		cancel()
		if err != nil {
			return true, stage{}, fmt.Errorf("removing ghost member %s from etcd: %w", entry.Name, err)
		}
		id := strconv.FormatUint(entry.ID, 10)
		p.status.Members = slices.DeleteFunc(p.status.Members, func(item etcdv1alpha1.EtcdClusterMember) bool { return item.MemberID == id })
		p.listed = slices.DeleteFunc(p.listed, func(listed Member) bool { return listed.ID == entry.ID })
		name := entry.Name
		if name == "" {
			name = id
		}
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberRemoved, actionMember,
			"removed %s from the etcd configuration: no EtcdMember stands for it", name)
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
			"removed %s from the etcd configuration: no EtcdMember stands for it", name), nil
	}
	return false, stage{}, nil
}

// readinessGate stops every strategic change while any existing member is not
// a listed Ready voter.
func (p *pass) readinessGate() (bool, stage) {
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil {
			continue
		}
		entry := p.entry(member)
		switch {
		case entry == nil:
			return true, progressing(etcdv1alpha1.ReasonEtcdMemberNotReady, "etcd does not list %s yet", member.Name)
		case entry.Learner:
			return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is catching up as a learner", member.Name)
		case !entry.Ready:
			return true, progressing(etcdv1alpha1.ReasonEtcdMemberNotReady, "%s does not answer the etcd protocol", member.Name)
		}
	}
	return false, stage{}
}

// scaleDown removes one member per pass when more members the operator
// manages exist than spec.replicas asks for: the highest ordinal whose
// removal keeps quorum, after a best-effort leader move. A member a user
// created by hand is not counted and never removed. Scaling to zero stops
// the last member without a protocol MemberRemove: etcd refuses to remove
// its last voter, so the member's data claim is retained first and the
// member is stopped in the next pass.
func (p *pass) scaleDown(ctx context.Context) (bool, stage, error) {
	active := 0
	var managed []*etcdv1alpha1.EtcdMember
	candidates := make([]Member, 0, len(p.listed))
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil || isManualMember(member) {
			continue
		}
		active++
		managed = append(managed, member)
		if entry := p.entry(member); entry != nil {
			candidates = append(candidates, *entry)
		}
	}
	if active <= int(p.cluster.Spec.Replicas) {
		return false, stage{}, nil
	}
	if p.cluster.Spec.Replicas == 0 && active == 1 {
		if _, ok := scaleToZeroVictim(candidates, p.listed); ok {
			return p.retainLastMember(ctx, managed[0])
		}
	}
	victim, ok := scaleDownVictim(candidates, p.listed)
	if !ok {
		return true, refused("removing a member to scale down to %d would leave fewer than a majority of voters answering", p.cluster.Spec.Replicas), nil
	}
	member := etcdMemberOf(p.cluster, p.members, victim)
	if member == nil {
		return false, stage{}, nil
	}
	p.moveLeader(ctx, p.listed, victim)
	protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
	err := p.protocol.Remove(protocolCtx, victim.ID)
	cancel()
	if err != nil {
		return true, stage{}, fmt.Errorf("removing %s from etcd to scale down: %w", member.Name, err)
	}
	if err := markMemberRemoved(ctx, p.r.Client, member); err != nil {
		return true, stage{}, err
	}
	if err := deleteForeground(ctx, p.r.Client, member); err != nil {
		return true, stage{}, err
	}
	p.status.Members = slices.DeleteFunc(p.status.Members, func(item etcdv1alpha1.EtcdClusterMember) bool {
		return item.Name == member.Name || item.MemberID == strconv.FormatUint(victim.ID, 10)
	})
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberRemoved, actionMember,
		"removed %s to scale down to %d members", member.Name, p.cluster.Spec.Replicas)
	return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
		"%s is removed to scale down to %d members", member.Name, p.cluster.Spec.Replicas), nil
}

// retainLastMember stops the last operator-managed member of a cluster scaled
// to zero and keeps its data claim. It does one action per pass: first the
// data claim moves from the EtcdMember to the EtcdCluster and is marked
// retained, and the pass stops there; the next pass marks the member removed
// and deletes its EtcdMember with foreground propagation, without a protocol
// MemberRemove: etcd refuses to remove its last voter, and the retained
// claim holds the data.
func (p *pass) retainLastMember(ctx context.Context, member *etcdv1alpha1.EtcdMember) (bool, stage, error) {
	claimName := dataClaimName(member)
	claim := &corev1.PersistentVolumeClaim{}
	err := p.r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: claimName}, claim)
	switch {
	case err == nil:
		if !retainedDataClaim(p.cluster, claim) {
			base := claim.DeepCopy()
			if _, err := retainDataClaim(p.cluster, claim, p.r.Scheme); err != nil {
				return true, stage{}, &permanentError{err: err}
			}
			if err := p.r.Client.Patch(ctx, claim, client.MergeFrom(base)); err != nil {
				return true, stage{}, fmt.Errorf("retaining the data claim %s of %s: %w", claimName, member.Name, err)
			}
			p.status.RetainedDataClaim = claimName
			p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventDataRetained, actionMember,
				"retained the data claim %s of %s to scale down to 0 members", claimName, member.Name)
			return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
				"retained the data claim %s of %s; the member is stopped next", claimName, member.Name), nil
		}
	case apierrors.IsNotFound(err):
		if p.status.RetainedDataClaim != claimName {
			return true, refused("the data claim %s of %s is gone: refusing to stop the last member to scale down to 0", claimName, member.Name), nil
		}
	default:
		return true, stage{}, fmt.Errorf("reading the data claim %s of %s: %w", claimName, member.Name, err)
	}
	p.status.RetainedDataClaim = claimName
	if err := markMemberRemoved(ctx, p.r.Client, member); err != nil {
		return true, stage{}, err
	}
	if err := deleteForeground(ctx, p.r.Client, member); err != nil {
		return true, stage{}, err
	}
	p.status.Members = slices.DeleteFunc(p.status.Members, func(item etcdv1alpha1.EtcdClusterMember) bool {
		return item.Name == member.Name
	})
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberRemoved, actionMember,
		"stopped %s to scale down to 0 members; its data is kept on claim %s", member.Name, claimName)
	return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
		"%s is stopped to scale down to 0 members; its data is kept on claim %s", member.Name, claimName), nil
}

// restoreRetainedData returns the retained data claim to its member and
// clears status.retainedDataClaim once that member answers as a healthy
// voter. It waits while the member is not a listed Ready voter or the claim
// is not there: the cluster is only restored once etcd itself is back.
func (p *pass) restoreRetainedData(ctx context.Context) (bool, stage, error) {
	if p.cluster.Spec.Replicas == 0 {
		return false, stage{}, nil
	}
	name, ok := retainedMemberName(p.cluster)
	if !ok {
		return false, stage{}, nil
	}
	var member *etcdv1alpha1.EtcdMember
	for _, candidate := range p.members {
		if candidate.Name == name && candidate.DeletionTimestamp.IsZero() &&
			foreignOwner(candidate, p.cluster) == nil {
			member = candidate
			break
		}
	}
	if member == nil {
		return false, stage{}, nil
	}
	entry := p.entry(member)
	if entry == nil || !memberReady(*entry) {
		return false, stage{}, nil
	}
	claim := &corev1.PersistentVolumeClaim{}
	switch err := p.r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: dataClaimName(member)}, claim); {
	case apierrors.IsNotFound(err):
		return false, stage{}, nil
	case err != nil:
		return true, stage{}, fmt.Errorf("reading the retained data claim of %s: %w", member.Name, err)
	case !claim.DeletionTimestamp.IsZero():
		return false, stage{}, nil
	}
	base := claim.DeepCopy()
	changed, err := restoreDataClaim(member, claim, p.r.Scheme)
	if err != nil {
		return true, stage{}, &permanentError{err: err}
	}
	if changed {
		if err := p.r.Client.Patch(ctx, claim, client.MergeFrom(base)); err != nil {
			return true, stage{}, fmt.Errorf("returning the data claim %s to %s: %w", claim.Name, member.Name, err)
		}
	}
	p.status.RetainedDataClaim = ""
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventDataRestored, actionMember,
		"%s resumed on its retained data; the claim %s is owned by the member again", member.Name, claim.Name)
	return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
		"%s resumed on its retained data; the claim %s is owned by the member again", member.Name, claim.Name), nil
}

// scaleUp creates the EtcdMember of the lowest ordinal that is missing, once
// every existing member is a Ready voter. Only the members the operator
// creates count against spec.replicas; a member a user created by hand holds
// its ordinal, so the new one takes the lowest ordinal nobody holds. A scale
// up under an etcd version the members cannot be rolled to waits: a new
// member joining an incompatible cluster catches up as a stuck learner.
func (p *pass) scaleUp(ctx context.Context) (bool, stage, error) {
	active := 0
	taken := map[int]string{}
	terminating := map[int]string{}
	for _, member := range p.members {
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
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil || isManualMember(member) {
			continue
		}
		active++
	}
	if active >= int(p.cluster.Spec.Replicas) {
		return false, stage{}, nil
	}
	if p.block != nil {
		return true, progressing(etcdv1alpha1.ReasonVersionIncompatible,
			"not scaling to %d members: %s", p.cluster.Spec.Replicas, p.block.message()), nil
	}
	next := 0
	for ; ; next++ {
		if _, exists := taken[next]; !exists {
			break
		}
	}
	if old, busy := terminating[next]; busy {
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining,
			"waiting for %s to finish terminating before %s replaces it", old, MemberName(p.cluster, next)), nil
	}
	member, err := p.createMember(ctx, MemberName(p.cluster, next))
	if err != nil {
		return true, stage{}, err
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventMemberCreated, actionMember,
		"created %s, member %d of %d", member.Name, active+1, p.cluster.Spec.Replicas)
	return true, progressing(etcdv1alpha1.ReasonEtcdMemberJoining, "%s is created; it joins as a learner", member.Name), nil
}

// roll restarts members whose Pod is out of date, followers first and the
// leader last, one per pass, with a best-effort leader move and a quorum
// precheck before the restart. A member the operator manages is out of date
// when its spec does not carry the template the cluster renders now, or when
// its Pod was made from anything else than what its template, the Secrets
// and the trust bundle hash to; the member's spec takes the desired template
// first and its Pod is restarted from it, unless the desired etcd version is
// one the member cannot be rolled to (a downgrade or a jump of more than one
// minor, reported as UpgradeBlocked). A member a user created by hand keeps
// the template its user gave it and is restarted only when its own template,
// the Secrets and the trust bundle no longer hash to what its Pod carries.
func (p *pass) roll(ctx context.Context) (bool, stage, error) {
	desired := templateVersion(p.template, p.cluster.Spec.Version)
	stale := map[uint64]bool{}
	inFlight := ""
	for _, entry := range p.listed {
		member := etcdMemberOf(p.cluster, p.members, entry)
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
		hash, hashErr := p.memberHash(ctx, member)
		if isManualMember(member) {
			// A manual member keeps the template its user gave it: its Pod is
			// restarted when that template with the protocol overlaid, the
			// Secrets and the trust bundle no longer hash to what the Pod
			// carries.
			if hashErr != nil || member.Spec.PodTemplate == nil ||
				pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != hash {
				stale[entry.ID] = true
			}
			continue
		}
		if member.Spec.PodTemplate == nil || !apiequality.Semantic.DeepEqual(member.Spec.PodTemplate, p.template) ||
			hashErr != nil || pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != hash {
			// The desired etcd version may be one this member cannot be rolled
			// to; the UpgradeBlocked condition says so and the member stays as
			// it is, Pod included.
			if upgradeCompatible(desired, templateVersion(member.Spec.PodTemplate, p.cluster.Spec.Version)) {
				stale[entry.ID] = true
			}
		}
	}
	if len(stale) == 0 {
		return false, stage{}, nil
	}
	if inFlight != "" {
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberRolling,
			"waiting for the Pod of %s before restarting the next member", inFlight), nil
	}
	victim, ok := rollCandidate(p.listed, stale)
	if !ok {
		return false, stage{}, nil
	}
	member := etcdMemberOf(p.cluster, p.members, victim)
	if member == nil {
		return false, stage{}, nil
	}
	p.moveLeader(ctx, p.listed, victim)
	if !restartKeepsQuorum(p.listed, victim) {
		voters, answering := afterRestart(p.listed, victim)
		return true, refused("restarting %s would leave %d of %d voters answering: fewer than a majority",
			member.Name, answering, voters), nil
	}
	if !isManualMember(member) {
		if err := p.patchMemberTemplate(ctx, member, p.template); err != nil {
			return true, stage{}, err
		}
	}
	hash, err := p.memberHash(ctx, member)
	if err != nil {
		return true, stage{}, err
	}
	if err := p.authorizeRestart(ctx, member, hash); err != nil {
		return true, stage{}, err
	}
	return true, progressing(etcdv1alpha1.ReasonEtcdMemberRolling,
		"%s is restarted on the Pod template and the certificates the operator overlays now", member.Name), nil
}

// remediateAlarms handles the active etcd alarms ahead of everything else:
// CORRUPT takes the corrupt member out and disarms, NOSPACE compacts,
// defragments each member once (leader last) and disarms, with progress in
// status.maintenance.
func (p *pass) remediateAlarms(ctx context.Context) (bool, stage, error) {
	if p.hasAlarm("CORRUPT") {
		return p.remediateCorrupt(ctx)
	}
	if p.hasAlarm("NOSPACE") {
		return p.remediateNoSpace(ctx)
	}
	if p.status.Maintenance != nil {
		p.status.Maintenance = nil
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventAlarmRemediated, actionAlarm,
			"the etcd alarms are clear")
	}
	return false, stage{}, nil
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
func (p *pass) remediateCorrupt(ctx context.Context) (bool, stage, error) {
	for _, alarm := range p.alarms {
		if alarm.Type != "CORRUPT" {
			continue
		}
		for _, entry := range p.listed {
			if entry.ID != alarm.MemberID {
				continue
			}
			member := etcdMemberOf(p.cluster, p.members, entry)
			if member == nil || !member.DeletionTimestamp.IsZero() {
				continue
			}
			return p.replaceMember(ctx, member, &entry, etcdv1alpha1.ReasonEtcdAlarm, etcdv1alpha1.ReasonMemberNotReady,
				fmt.Sprintf("removed the corrupt member %s from the etcd cluster; a new member takes its place", member.Name))
		}
	}
	// No EtcdMember is left for the corrupt member: disarm the alarm on every
	// member that answers.
	for _, entry := range p.listed {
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
			return true, stage{}, fmt.Errorf("disarming the CORRUPT alarm on %s: %w", entry.Name, err)
		}
	}
	p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventAlarmRemediated, actionAlarm,
		"disarmed the CORRUPT alarm")
	return true, progressing(etcdv1alpha1.ReasonEtcdAlarm, "disarmed the CORRUPT alarm; waiting for the cluster to confirm"), nil
}

// remediateNoSpace runs the NOSPACE remediation: compact to the current
// revision, defragment every member once with the leader last, then disarm.
// The progress lives in status.maintenance, so an interrupted pass resumes
// where it stopped.
func (p *pass) remediateNoSpace(ctx context.Context) (bool, stage, error) {
	if p.status.Maintenance == nil || p.status.Maintenance.Alarm != "NOSPACE" {
		p.status.Maintenance = &etcdv1alpha1.EtcdMaintenanceStatus{Alarm: "NOSPACE"}
		p.r.Recorder.Eventf(p.cluster, nil, corev1.EventTypeNormal, eventAlarmDetected, actionAlarm,
			"the etcd cluster reports a NOSPACE alarm; compacting and defragmenting")
		p.status.Phase = etcdv1alpha1.EtcdClusterPhaseProvisioning
		return true, progressing(etcdv1alpha1.ReasonEtcdAlarm, "the etcd cluster reports a NOSPACE alarm; compacting and defragmenting"), nil
	}
	maintenance := p.status.Maintenance
	if maintenance.CompactedRevision == 0 {
		leader := leaderMember(p.listed)
		if leader == nil || leader.ClientURL == "" {
			return true, progressing(etcdv1alpha1.ReasonEtcdAlarm, "waiting for a leader to compact for the NOSPACE alarm"), nil
		}
		protocol, err := p.r.Dial(ctx, []string{leader.ClientURL}, p.identity)
		if err != nil {
			return true, stage{}, fmt.Errorf("dialing the leader %s to compact: %w", leader.Name, err)
		}
		protocolCtx, cancel := context.WithTimeout(ctx, protocolTimeout)
		revision, err := protocol.Revision(protocolCtx)
		cancel()
		if err != nil {
			// Closing failure leaves nothing a retry fixes.
			_ = protocol.Close()
			return true, stage{}, fmt.Errorf("reading the revision of the leader %s: %w", leader.Name, err)
		}
		protocolCtx, cancel = context.WithTimeout(ctx, protocolTimeout)
		err = protocol.Compact(protocolCtx, revision)
		cancel()
		// Closing failure leaves nothing a retry fixes.
		_ = protocol.Close()
		if err != nil {
			return true, stage{}, fmt.Errorf("compacting the etcd cluster to revision %d: %w", revision, err)
		}
		maintenance.CompactedRevision = revision
		return true, progressing(etcdv1alpha1.ReasonEtcdAlarm, "compacted the etcd cluster to revision %d for the NOSPACE alarm", revision), nil
	}
	// Defragment each member once, the leader last.
	order := defragmentOrder(p.listed)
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
			return true, stage{}, fmt.Errorf("defragmenting %s: %w", entry.Name, err)
		}
		maintenance.Defragmented = append(maintenance.Defragmented, entry.Name)
		return true, progressing(etcdv1alpha1.ReasonEtcdAlarm, "defragmented %s for the NOSPACE alarm", entry.Name), nil
	}
	// Everything compacted and defragmented: disarm on every member.
	for _, entry := range p.listed {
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
			return true, stage{}, fmt.Errorf("disarming the NOSPACE alarm on %s: %w", entry.Name, err)
		}
	}
	return true, progressing(etcdv1alpha1.ReasonEtcdAlarm, "disarmed the NOSPACE alarm; waiting for it to clear"), nil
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
// when it differs. In a paused pass only the observed fields and the Ready
// condition move; the phase and recreate count stay as they are.
func (p *pass) syncMembers(ctx context.Context, observeOnly bool) error {
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() {
			continue
		}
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
		entry, listed := memberOf(p.status.Members, member.Name)
		if p.live {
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
		reason, message := p.memberCondition(member, listed)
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
		preserveConditionTransitionTimes(desired.Conditions, member.Status.Conditions)
		if err := p.patchMemberStatus(ctx, member, *desired); err != nil {
			return err
		}
		if p.live && listed && entry.Ready {
			if err := p.recordReadyTemplate(ctx, member); err != nil {
				return err
			}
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
func (p *pass) ensureMemberTemplates(ctx context.Context) (bool, stage, error) {
	for _, member := range p.members {
		if !member.DeletionTimestamp.IsZero() || foreignOwner(member, p.cluster) != nil || member.Spec.PodTemplate != nil {
			continue
		}
		if !isManualMember(member) {
			pod := &corev1.Pod{}
			switch err := p.r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: member.Name}, pod); {
			case err == nil:
				hash, hashErr := p.templateHash(ctx, member, p.template)
				if hashErr != nil {
					return true, stage{}, hashErr
				}
				if !pod.DeletionTimestamp.IsZero() || pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != hash {
					continue
				}
			case !apierrors.IsNotFound(err):
				return true, stage{}, fmt.Errorf("reading the Pod of EtcdMember %s: %w", member.Name, err)
			}
		}
		if err := p.patchMemberTemplate(ctx, member, p.template); err != nil {
			return true, stage{}, err
		}
		return true, progressing(etcdv1alpha1.ReasonEtcdMemberRolling,
			"%s takes the Pod template the operator renders now", member.Name), nil
	}
	return false, stage{}, nil
}

// patchMemberTemplate writes template into the spec of the member under the
// resourceVersion it was read at: a member that changed in between fails the
// patch rather than being overwritten.
func (p *pass) patchMemberTemplate(ctx context.Context, member *etcdv1alpha1.EtcdMember, template *corev1.PodTemplateSpec) error {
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
func (p *pass) memberCondition(member *etcdv1alpha1.EtcdMember, listed bool) (reason, message string) {
	entry, ok := memberOf(p.status.Members, member.Name)
	if p.live && listed && ok {
		switch {
		case entry.State == etcdv1alpha1.EtcdMemberLearner:
			return etcdv1alpha1.ReasonMemberNotReady, fmt.Sprintf("%s is a learner, catching up with the leader", member.Name)
		case !entry.Ready:
			return etcdv1alpha1.ReasonMemberNotReady, fmt.Sprintf("%s does not answer the etcd protocol", member.Name)
		default:
			return etcdv1alpha1.ReasonMemberReady, fmt.Sprintf("%s answers the etcd protocol as a voter", member.Name)
		}
	}
	if p.status.ClusterID == "" && len(p.listed) == 0 && len(p.members) == 1 {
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

// patchTerminatingStatus is defined above; the helpers below keep the status
// mapping in one place.

// statusMembers reports what etcd lists as the members of the status, named
// by the EtcdMember whose peer URL matches.
func statusMembers(cluster *etcdv1alpha1.EtcdCluster, members []*etcdv1alpha1.EtcdMember, listed []Member) []etcdv1alpha1.EtcdClusterMember {
	if len(listed) == 0 {
		return nil
	}
	names := make(map[string]string, len(members))
	for _, member := range members {
		names[PeerURL(cluster, member.Name)] = member.Name
	}
	status := make([]etcdv1alpha1.EtcdClusterMember, 0, len(listed))
	for _, member := range listed {
		status = append(status, etcdv1alpha1.EtcdClusterMember{
			Name:     listedName(names, member),
			MemberID: strconv.FormatUint(member.ID, 10),
			State:    stateOf(member.Learner),
			Ready:    member.Ready,
		})
	}
	slices.SortFunc(status, func(a, b etcdv1alpha1.EtcdClusterMember) int { return strings.Compare(a.Name, b.Name) })
	return status
}

func stateOf(learner bool) etcdv1alpha1.EtcdMemberState {
	if learner {
		return etcdv1alpha1.EtcdMemberLearner
	}
	return etcdv1alpha1.EtcdMemberVoter
}

// listedName returns what a member etcd lists is called in the status: the
// name of its EtcdMember by its peer URL, else the name etcd knows it by,
// else the host label of its peer URL.
func listedName(names map[string]string, member Member) string {
	if named, ok := names[member.PeerURL]; ok {
		return named
	}
	if member.Name != "" {
		return member.Name
	}
	host, _, _ := strings.Cut(strings.TrimPrefix(member.PeerURL, "https://"), ":")
	name, _, _ := strings.Cut(host, ".")
	return name
}

// etcdMemberOf returns the EtcdMember etcd lists as member: the one whose
// peer URL matches, else the one whose name matches.
func etcdMemberOf(cluster *etcdv1alpha1.EtcdCluster, members []*etcdv1alpha1.EtcdMember, member Member) *etcdv1alpha1.EtcdMember {
	for _, candidate := range members {
		if PeerURL(cluster, candidate.Name) == member.PeerURL {
			return candidate
		}
	}
	if member.Name != "" {
		for _, candidate := range members {
			if candidate.Name == member.Name {
				return candidate
			}
		}
	}
	return nil
}

// nameOf returns the EtcdMember name of a listed member.
func (p *pass) nameOf(member Member) string {
	if found := etcdMemberOf(p.cluster, p.members, member); found != nil {
		return found.Name
	}
	if member.Name != "" {
		return member.Name
	}
	return strconv.FormatUint(member.ID, 10)
}

// memberOf returns what the status reports of the member called name.
func memberOf(members []etcdv1alpha1.EtcdClusterMember, name string) (etcdv1alpha1.EtcdClusterMember, bool) {
	for _, member := range members {
		if member.Name == name {
			return member, true
		}
	}
	return etcdv1alpha1.EtcdClusterMember{}, false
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
