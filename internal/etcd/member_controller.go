package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	"github.com/crochee/etcd-operator/internal/sharding"
)

// eventMemberTemplateInvalid reports why the member controller cannot build
// the Pod of a member: its Pod template cannot be rendered.
const eventMemberTemplateInvalid = "MemberTemplateInvalid"

// EtcdMemberReconciler reconciles one EtcdMember: the claims it keeps its
// data on and the Pod it runs in. The etcd protocol, the membership, the
// certificates and the objects of the cluster belong to
// EtcdClusterReconciler. The two controllers coordinate through the
// annotations of the member: the cluster controller writes the restart token
// of one member at a time (EtcdRestartAnnotation) and marks a member it took
// out of etcd (EtcdMemberRemovedAnnotation).
type EtcdMemberReconciler struct {
	Options
}

// SetupWithManager registers the member reconciler: each EtcdMember, the Pod
// and the claims it owns, and the PKI objects of the member (mapped by the
// member label), so that a pass waiting for cert-manager to issue the
// certificates of its Pod is woken by them instead of by its requeue.
// Sharded (Options.Sharding), every source is filtered besides: the event of
// a member of a shard another replica owns enqueues nothing, and the members
// that come to be this replica's when the ring changes are enqueued.
// Members reconcile in parallel, Options.MaxConcurrentReconciles at a time,
// one pass per member at a time, each pass bounded by
// Options.ReconciliationTimeout.
func (r *EtcdMemberReconciler) SetupWithManager(mgr ctrl.Manager) error {
	controllers := ctrl.NewControllerManagedBy(mgr).
		For(&etcdv1alpha1.EtcdMember{}, builder.WithPredicates(memberUpdates())).
		Owns(&corev1.Pod{}, builder.WithPredicates(statusOnlyUpdatesIgnored())).
		Owns(&corev1.PersistentVolumeClaim{}, builder.WithPredicates(statusOnlyUpdatesIgnored())).
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(memberOfLabel),
			builder.WithPredicates(memberPKIUpdates())).
		Watches(&certmanagerv1.Certificate{}, handler.EnqueueRequestsFromMapFunc(memberOfLabel),
			builder.WithPredicates(memberPKIUpdates())).
		WithOptions(r.controllerOptions())
	if r.shard != nil {
		// A member is placed with the cluster its label names, and so is
		// everything of it these sources carry, its Pod, claims and PKI
		// objects, all labelled with the cluster: the shard key of the
		// object is that of the member it maps to. The filter is one for all
		// the sources, and each keeps its own.
		controllers = controllers.WithEventFilter(r.shard.Predicate(sharding.Key))
		controllers = controllers.WatchesRawSource(r.takeover.source(r.takeover.members, sharding.Key))
	}
	return controllers.Complete(r)
}

// memberOfLabel maps a PKI object to the EtcdMember its label names.
func memberOfLabel(_ context.Context, object client.Object) []ctrl.Request {
	name := object.GetLabels()[etcdv1alpha1.EtcdMemberLabel]
	if name == "" {
		return nil
	}
	return []ctrl.Request{{NamespacedName: client.ObjectKey{Namespace: object.GetNamespace(), Name: name}}}
}

// Reconcile converges the EtcdMember named in req: its claims from the claim
// templates of its EtcdCluster and its Pod from the template its spec
// carries, restarted when its Pod does not carry the token the EtcdCluster
// controller wrote on the member. A member the EtcdCluster controller took
// out of etcd has its Pod and claims deleted and its finalizer released.
func (r *EtcdMemberReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if result, waiting := r.awaitsRing(); waiting {
		return result, nil
	}
	var member etcdv1alpha1.EtcdMember
	if err := r.Client.Get(ctx, req.NamespacedName, &member); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reading EtcdMember %s: %w", req.NamespacedName, err)
	}
	// A member is placed with the cluster its label names: that shard key
	// decides here, read from the member.
	if result, admitted := r.admits(sharding.Key(&member)); !admitted {
		return result, nil
	}
	// The label names the cluster a member belongs to, the way every pass
	// lists it. The controller owner reference of a member the operator
	// created is the stronger statement of the same: a label that is gone or
	// names another cluster is put back here, or no pass lists the member
	// again and its ordinal cannot be recreated.
	if owner := clusterOwnerOf(&member); owner != nil && member.Labels[etcdv1alpha1.EtcdClusterLabel] != owner.Name {
		if err := r.restoreClusterLabel(ctx, &member, owner.Name); err != nil {
			return ctrl.Result{}, err
		}
		// The member is its cluster's again, and that shard may be another
		// replica's: the event of the patch takes the member there.
		if result, admitted := r.admits(sharding.Key(&member)); !admitted {
			return result, nil
		}
	}
	clusterName := member.Labels[etcdv1alpha1.EtcdClusterLabel]
	if clusterName == "" {
		return ctrl.Result{}, nil
	}
	var cluster etcdv1alpha1.EtcdCluster
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: clusterName}, &cluster); err != nil {
		if apierrors.IsNotFound(err) {
			// The cluster is gone: the cluster controller releases the member.
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reading EtcdCluster %s of EtcdMember %s: %w", clusterName, member.Name, err)
	}
	if !member.DeletionTimestamp.IsZero() || memberRemoved(&member) {
		return r.cleanUp(ctx, &member)
	}
	return r.converge(ctx, &cluster, &member)
}

// restoreClusterLabel puts the cluster label of a member the operator created
// back: the cluster controller lists a member by that label alone.
func (r *EtcdMemberReconciler) restoreClusterLabel(ctx context.Context, member *etcdv1alpha1.EtcdMember, cluster string) error {
	base := member.DeepCopy()
	if member.Labels == nil {
		member.Labels = map[string]string{}
	}
	member.Labels[etcdv1alpha1.EtcdClusterLabel] = cluster
	if err := r.Client.Patch(ctx, member, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("restoring the cluster label of EtcdMember %s: %w", member.Name, err)
	}
	return nil
}

// cleanUp deletes the Pod and the claims of a member that is going and
// releases its finalizer once both are gone. A member the cluster controller
// has not marked removed yet waits: the cluster controller takes it out of
// etcd before its data goes.
func (r *EtcdMemberReconciler) cleanUp(ctx context.Context, member *etcdv1alpha1.EtcdMember) (ctrl.Result, error) {
	if member.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if !memberRemoved(member) {
		// The cluster controller takes the member out of etcd first and marks
		// it removed: the data of a member that is still in etcd does not go.
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}
	if !slices.Contains(member.Finalizers, etcdv1alpha1.EtcdMemberFinalizer) {
		return ctrl.Result{}, nil
	}
	gone, err := deleteMemberData(ctx, r.Client, r.PKI, r.directReader(), member)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !gone {
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}
	if _, err := releaseFinalizer(ctx, r.Client, member, etcdv1alpha1.EtcdMemberFinalizer); err != nil {
		return ctrl.Result{}, fmt.Errorf("removing the finalizer of EtcdMember %s: %w", member.Name, err)
	}
	return ctrl.Result{}, nil
}

// converge ensures the certificates, the claims and the Pod of the member.
func (r *EtcdMemberReconciler) converge(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember) (ctrl.Result, error) {
	if cluster.Spec.Paused {
		return ctrl.Result{}, nil
	}
	if retainedDataUnavailableReported(cluster) {
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}
	// The peer and server certificates of the member are its own: issued by
	// the Issuer of the cluster into Secrets named after the member, owned by
	// it, so that they go with the member.
	certificates, err := MemberCertificates(cluster, member, r.Scheme)
	if err != nil {
		return ctrl.Result{}, &permanentError{err: err}
	}
	for _, certificate := range certificates {
		if _, err := converge(ctx, r.PKI, r.directReader(), &certmanagerv1.Certificate{}, certificate,
			adoptObject(member, etcdv1alpha1.EtcdMemberLabel, "Certificate", replaceField(certificateSpec))); err != nil {
			return ctrl.Result{}, err
		}
	}
	if member.Spec.PodTemplate == nil {
		// The cluster controller backfills the template of a member that
		// carries none; writing it brings this member back here.
		return ctrl.Result{}, nil
	}
	// The Pod of the member is read once, here: the state a Pod is built from
	// (the certificate Secrets, the trust bundle, the rendered template and
	// its two hashes) is computed only when there is no Pod to leave alone.
	pod := &corev1.Pod{}
	podErr := r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: member.Name}, pod)
	if podErr != nil && !apierrors.IsNotFound(podErr) {
		return ctrl.Result{}, fmt.Errorf("reading the Pod of EtcdMember %s: %w", member.Name, podErr)
	}
	var state memberPodState
	if podErr != nil {
		// No Pod to leave alone: the state the member starts one from is what
		// its spec, its certificate Secrets and the trust bundle give now. A
		// member that runs a Pod reads none of it, so a template in its spec
		// that cannot be rendered is reported by the cluster controller on
		// the cluster, not here.
		state, err = desiredMemberPodState(ctx, r.Client, r.PKI, cluster, member, member.Spec.PodTemplate)
		if err != nil {
			var notReady *notReadyError
			if errors.As(err, &notReady) {
				return ctrl.Result{RequeueAfter: memberRequeue}, nil
			}
			var invalid *invalidTemplateError
			if errors.As(err, &invalid) {
				// Nothing else wakes this member while the template that breaks
				// it stays, and a Pod it lost in the meantime comes back only by
				// looking again: the cluster controller reports the invalid
				// template on the cluster, and the recorder folds the repeated
				// event into one.
				r.Recorder.Eventf(member, nil, corev1.EventTypeWarning, eventMemberTemplateInvalid, actionMember,
					"the Pod template of %s is invalid: %v", member.Name, err)
				return ctrl.Result{RequeueAfter: r.settledRequeue()}, nil
			}
			return ctrl.Result{}, err
		}
	}

	// The claims first, one per claim template. A member etcd listed before
	// (its status carries the member ID) that lost a claim lost its data: the
	// cluster controller replaces it, never a fresh claim under the old
	// identity.
	if member.Status.MemberID == "" {
		if resumingRetainedData(cluster, member) {
			_, usable, err := lookupClaim(ctx, r.Client, member.Namespace, dataClaimName(member))
			switch {
			case err != nil:
				return ctrl.Result{}, fmt.Errorf("reading the retained data claim of EtcdMember %s: %w", member.Name, err)
			case !usable:
				return ctrl.Result{RequeueAfter: memberRequeue}, nil
			}
		}
		for _, claimTemplate := range cluster.Spec.VolumeClaimTemplates {
			name := ClaimName(claimTemplate.Name, member.Name)
			claim := &corev1.PersistentVolumeClaim{}
			err := r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: name}, claim)
			switch {
			case err == nil:
				continue
			case !apierrors.IsNotFound(err):
				return ctrl.Result{}, fmt.Errorf("reading the claim %s of EtcdMember %s: %w", name, member.Name, err)
			}
			// The member resuming the retained data must use that claim: an
			// empty data directory never starts under its old identity.
			if claimTemplate.Name == dataVolume && resumingRetainedData(cluster, member) {
				return ctrl.Result{RequeueAfter: memberRequeue}, nil
			}
			desired, err := MemberClaim(cluster, member, claimTemplate, r.Scheme)
			if err != nil {
				return ctrl.Result{}, &permanentError{err: err}
			}
			if _, err := converge(ctx, r.Client, r.directReader(), &corev1.PersistentVolumeClaim{}, desired,
				adoptObject(member, etcdv1alpha1.EtcdMemberLabel, "PersistentVolumeClaim", overlaySpec(claimSpec))); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: memberRequeue}, nil
		}
	}
	present, err := memberClaimsPresent(ctx, r.Client, cluster, member)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !present {
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}

	if podErr == nil {
		// The Pod the member runs, read above: none of it is rebuilt here.
		if !pod.DeletionTimestamp.IsZero() {
			return ctrl.Result{RequeueAfter: memberRequeue}, nil
		}
		owner := metav1.GetControllerOf(pod)
		if pod.Labels[etcdv1alpha1.EtcdMemberLabel] != member.Name || (owner != nil && owner.UID != member.UID) {
			return ctrl.Result{}, &foreignError{kind: "Pod", object: member.Name, owner: owner}
		}
		role := memberRole(cluster, member)
		if pod.Labels[etcdv1alpha1.EtcdMemberRoleLabel] != role {
			base := pod.DeepCopy()
			if pod.Labels == nil {
				pod.Labels = map[string]string{}
			}
			pod.Labels[etcdv1alpha1.EtcdMemberRoleLabel] = role
			if err := r.Client.Patch(ctx, pod, client.MergeFrom(base)); err != nil {
				return ctrl.Result{}, fmt.Errorf("labelling the Pod of %s as %s: %w", member.Name, role, err)
			}
			return ctrl.Result{RequeueAfter: memberRequeue}, nil
		}
		// One rule: a Pod that does not carry the token of its member is
		// deleted, and the next pass starts it from the template and the
		// certificates the member runs now. A member the cluster controller
		// did not choose to move keeps the token its Pod carries.
		if restartRequested(member, pod) {
			if err := r.restartPod(ctx, member, pod); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: memberRequeue}, nil
		}
		return ctrl.Result{}, nil
	}

	// No Pod: start it from the template the member's spec carries. A member
	// etcd does not list yet waits — only the seed of a forming cluster and
	// the member resuming its retained data claim run before etcd lists it.
	bootstrap := memberIsSeed(cluster, member)
	if !bootstrap && !resumingRetainedData(cluster, member) && member.Status.MemberID == "" {
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}
	podSpec := PodSpec{
		Bootstrap: bootstrap,
		Members:   membersFromStatus(cluster, cluster.Status.Members),
		Role:      memberRole(cluster, member),
	}
	if bootstrap && cluster.Spec.Snapshot != nil && cluster.Status.ClusterID == "" {
		if r.SnapshotAgentImage == "" {
			// The cluster controller reports the missing agent image.
			return ctrl.Result{}, nil
		}
		snapshot := cluster.Spec.Snapshot.S3
		restore := &SeedRestore{
			AgentImage: r.SnapshotAgentImage,
			SecretName: snapshot.CredentialsSecret.Name,
			Bucket:     snapshot.Bucket,
			Key:        snapshot.Key,
			Endpoint:   snapshot.Endpoint,
			Region:     snapshot.Region,
			Token:      MemberToken(cluster),
		}
		if snapshot.CACertSecret != nil {
			restore.CASecretName = snapshot.CACertSecret.Name
		}
		podSpec.Restore = restore
	}
	created, err := MemberPod(cluster, member, state, podSpec, r.Scheme)
	if err != nil {
		return ctrl.Result{}, &permanentError{err: err}
	}
	stampPodToken(created, member)
	if err := r.Client.Create(ctx, created); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, fmt.Errorf("creating the Pod of member %s: %w", member.Name, err)
		}
		// The cache scopes Pods to the operator's labels: a Pod that owns the
		// member's name outside the cache is a collision to report, not one to
		// retry Create on. Read it straight from the API server and apply the
		// same ownership gate.
		stored := &corev1.Pod{}
		if getErr := r.directReader().Get(ctx, client.ObjectKeyFromObject(created), stored); getErr != nil {
			return ctrl.Result{}, fmt.Errorf("reading the Pod of EtcdMember %s after a create conflict: %w", member.Name, getErr)
		}
		owner := metav1.GetControllerOf(stored)
		if stored.Labels[etcdv1alpha1.EtcdMemberLabel] != member.Name || (owner != nil && owner.UID != member.UID) {
			return ctrl.Result{}, &foreignError{kind: "Pod", object: member.Name, owner: owner}
		}
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}
	r.Recorder.Eventf(member, nil, corev1.EventTypeNormal, eventPodCreated, actionMember, "started the Pod of %s", member.Name)
	return ctrl.Result{RequeueAfter: memberRequeue}, nil
}

// restartPod deletes the Pod of the member so that the next pass starts it
// from the template and the certificates it runs now.
func (r *EtcdMemberReconciler) restartPod(ctx context.Context, member *etcdv1alpha1.EtcdMember,
	pod *corev1.Pod) error {
	if err := r.Client.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting the Pod of EtcdMember %s to restart it: %w", member.Name, err)
	}
	r.Recorder.Eventf(member, nil, corev1.EventTypeNormal, eventMemberRestarted, actionMember,
		"restarted the Pod of %s on the template and the certificates it runs now", member.Name)
	return nil
}

// memberRole returns the role label of the Pod of a member: what etcd last
// reported of it, the seed of the forming cluster and the member resuming its
// retained data as a voter, and anyone else not listed yet as a learner.
func memberRole(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember) string {
	switch {
	case member.Status.State == etcdv1alpha1.EtcdMemberVoter:
		return etcdv1alpha1.EtcdRoleVoter
	case member.Status.State == etcdv1alpha1.EtcdMemberLearner:
		return etcdv1alpha1.EtcdRoleLearner
	case memberIsSeed(cluster, member), resumingRetainedData(cluster, member):
		return etcdv1alpha1.EtcdRoleVoter
	default:
		return etcdv1alpha1.EtcdRoleLearner
	}
}

// memberIsSeed reports whether the member is the seed forming the cluster
// from nothing: ordinal 0, the cluster has not latched a cluster ID yet and
// nothing is listed in it.
func memberIsSeed(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember) bool {
	if cluster.Status.ClusterID != "" || len(cluster.Status.Members) > 0 {
		return false
	}
	ordinal, ok := ordinalOf(member.Name)
	return ok && ordinal == 0
}

// deleteMemberData deletes the Pod, the claims, the Certificates and the
// Secrets of a member whose identity is gone, and reports whether everything
// is gone. The PKI objects are read through direct, straight from the API
// server, as nothing irreversible may rely on what a cache holds, and deleted
// through pki.
func deleteMemberData(ctx context.Context, c, pki client.Client, direct client.Reader,
	member *etcdv1alpha1.EtcdMember) (bool, error) {
	gone := true
	pod := &corev1.Pod{}
	switch err := c.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: member.Name}, pod); {
	case apierrors.IsNotFound(err):
	case err != nil:
		return false, fmt.Errorf("reading the Pod of EtcdMember %s: %w", member.Name, err)
	default:
		if pod.DeletionTimestamp.IsZero() {
			if err := c.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("deleting the Pod of EtcdMember %s: %w", member.Name, err)
			}
		}
		gone = false
	}
	var claims corev1.PersistentVolumeClaimList
	if err := c.List(ctx, &claims, client.InNamespace(member.Namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdMemberLabel: member.Name}); err != nil {
		return false, fmt.Errorf("listing the claims of EtcdMember %s: %w", member.Name, err)
	}
	for i := range claims.Items {
		claim := &claims.Items[i]
		// The data claim of a member stopped to scale to zero carries the
		// retention marker: it is owned by the EtcdCluster and holds the
		// data across the stop.
		if claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] == "true" {
			continue
		}
		// Only the member's own claims go with it: a snapshot's claim carries
		// the member label too but no owner, and its data outlives the member.
		if !metav1.IsControlledBy(claim, member) {
			continue
		}
		if claim.DeletionTimestamp.IsZero() {
			if err := c.Delete(ctx, claim); err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("deleting the claim of EtcdMember %s: %w", member.Name, err)
			}
		}
		gone = false
	}
	// The certificates and Secrets of the member go with it: a member
	// replaced at the same ordinal must not find a Certificate owned by the
	// member it replaces.
	for _, name := range []string{member.Name + peerSuffix, member.Name + serverSuffix} {
		certificate := &certmanagerv1.Certificate{}
		switch err := direct.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: name}, certificate); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return false, fmt.Errorf("reading the Certificate %s of EtcdMember %s: %w", name, member.Name, err)
		default:
			if certificate.DeletionTimestamp.IsZero() {
				if err := pki.Delete(ctx, certificate); err != nil && !apierrors.IsNotFound(err) {
					return false, fmt.Errorf("deleting the Certificate %s of EtcdMember %s: %w", name, member.Name, err)
				}
			}
			gone = false
		}
		secret := &corev1.Secret{}
		switch err := direct.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: name}, secret); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return false, fmt.Errorf("reading the Secret %s of EtcdMember %s: %w", name, member.Name, err)
		default:
			if secret.DeletionTimestamp.IsZero() {
				if err := pki.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
					return false, fmt.Errorf("deleting the Secret %s of EtcdMember %s: %w", name, member.Name, err)
				}
			}
			gone = false
		}
	}
	return gone, nil
}

// memberClaimsPresent reports whether every claim of the member is there and
// none is on its way out: one claim per claim template of the cluster.
func memberClaimsPresent(ctx context.Context, c client.Client, cluster *etcdv1alpha1.EtcdCluster,
	member *etcdv1alpha1.EtcdMember) (bool, error) {
	for _, claimTemplate := range cluster.Spec.VolumeClaimTemplates {
		claim := &corev1.PersistentVolumeClaim{}
		err := c.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: ClaimName(claimTemplate.Name, member.Name)}, claim)
		switch {
		case apierrors.IsNotFound(err):
			return false, nil
		case err != nil:
			return false, fmt.Errorf("reading the claim of EtcdMember %s: %w", member.Name, err)
		case !claim.DeletionTimestamp.IsZero():
			return false, nil
		}
	}
	return true, nil
}
