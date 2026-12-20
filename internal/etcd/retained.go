package etcd

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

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

// retainedDataUnavailableReported reports whether the cluster's stored Ready
// condition says its retained data is unavailable: no controller starts or
// changes anything until the user fixes the claim or accepts an empty cluster.
func retainedDataUnavailableReported(cluster *etcdv1alpha1.EtcdCluster) bool {
	condition := meta.FindStatusCondition(cluster.Status.Conditions, etcdv1alpha1.ConditionReady)
	return condition != nil && condition.Reason == etcdv1alpha1.ReasonEtcdRetainedDataUnavailable
}

// lookupClaim reads the claim called name in namespace: the stored claim (nil
// when it is gone) and whether it is usable (present and not being deleted).
func lookupClaim(ctx context.Context, c client.Client, namespace, name string) (*corev1.PersistentVolumeClaim, bool, error) {
	claim := &corev1.PersistentVolumeClaim{}
	switch err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, claim); {
	case apierrors.IsNotFound(err):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	case !claim.DeletionTimestamp.IsZero():
		return claim, false, nil
	default:
		return claim, true, nil
	}
}

// retainedClaimUnavailable reports why the data claim recorded in
// status.retainedDataClaim cannot be resumed: the claim is gone or on its way
// out. It returns the empty string when the claim is there and usable.
func (p *pass) retainedClaimUnavailable(ctx context.Context) (string, error) {
	name := p.cluster.Status.RetainedDataClaim
	if name == "" {
		return "", nil
	}
	claim, usable, err := lookupClaim(ctx, p.r.Client, p.cluster.Namespace, name)
	switch {
	case err != nil:
		return "", fmt.Errorf("reading the retained data claim %s of EtcdCluster %s: %w", name, p.cluster.Name, err)
	case claim == nil:
		return fmt.Sprintf("the retained data claim %s is gone: refusing to resume the cluster without its data; set %s=true on the EtcdCluster to accept an empty cluster",
			name, etcdv1alpha1.EtcdClusterAcceptEmptyAnnotation), nil
	case !usable:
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
		claim, usable, err := lookupClaim(ctx, p.r.Client, p.cluster.Namespace, claimName)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("reading the retained data claim %s of EtcdCluster %s: %w", claimName, p.cluster.Name, err)
		}
		if claim != nil {
			if _, marked := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]; marked {
				base := claim.DeepCopy()
				delete(claim.Labels, etcdv1alpha1.EtcdRetainedDataLabel)
				if err := p.r.Client.Patch(ctx, claim, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
					return ctrl.Result{}, fmt.Errorf("clearing the retained marker on the data claim %s: %w", claimName, err)
				}
			}
			if !usable {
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

// transferDataClaim moves claim to owner as its controller owner, dropping
// the previous controller owner reference and keeping the rest.
func transferDataClaim(owner client.Object, claim *corev1.PersistentVolumeClaim, scheme *runtime.Scheme) error {
	claim.OwnerReferences = slices.DeleteFunc(claim.OwnerReferences, func(ref metav1.OwnerReference) bool {
		return ref.Controller != nil && *ref.Controller
	})
	return own(owner, claim, scheme)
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
	if err := transferDataClaim(cluster, claim, scheme); err != nil {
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
	if err := transferDataClaim(member, claim, scheme); err != nil {
		return false, fmt.Errorf("returning the claim %s to EtcdMember %s: %w", claim.Name, member.Name, err)
	}
	delete(claim.Labels, etcdv1alpha1.EtcdRetainedDataLabel)
	return true, nil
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
	claim, usable, err := lookupClaim(ctx, p.r.Client, member.Namespace, dataClaimName(member))
	switch {
	case err != nil:
		return true, stage{}, fmt.Errorf("reading the retained data claim of %s: %w", member.Name, err)
	case !usable:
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
