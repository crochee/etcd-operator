package etcd

import (
	"context"
	"fmt"
	"slices"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// EtcdMemberReconciler reconciles one EtcdMember: the claims it keeps its
// data on and the Pod it runs in. The etcd protocol, the membership, the
// certificates and the objects of the cluster belong to
// EtcdClusterReconciler. The two controllers coordinate through the
// annotations of the member: the cluster controller lets one member at a
// time restart to a new template hash (EtcdMemberRestartHashAnnotation),
// advances the recreate token (EtcdMemberRestartAnnotation), and marks a
// member it took out of etcd (EtcdMemberRemovedAnnotation).
type EtcdMemberReconciler struct {
	Options
}

// SetupWithManager registers the member reconciler: each EtcdMember, and the
// Pod and the claims it owns.
func (r *EtcdMemberReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&etcdv1alpha1.EtcdMember{}, builder.WithPredicates(memberUpdates())).
		Owns(&corev1.Pod{}, builder.WithPredicates(statusOnlyUpdatesIgnored())).
		Owns(&corev1.PersistentVolumeClaim{}, builder.WithPredicates(statusOnlyUpdatesIgnored())).
		Complete(r)
}

// Reconcile converges the EtcdMember named in req: its claims from the claim
// templates of its EtcdCluster and its Pod from the template its spec
// carries, restarted when the template or the certificates changed and the
// EtcdCluster controller let it reach them. A member the EtcdCluster
// controller took out of etcd has its Pod and claims deleted and its
// finalizer released.
func (r *EtcdMemberReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var member etcdv1alpha1.EtcdMember
	if err := r.Client.Get(ctx, req.NamespacedName, &member); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("reading EtcdMember %s: %w", req.NamespacedName, err)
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
	if !member.DeletionTimestamp.IsZero() || member.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] == "true" {
		return r.cleanUp(ctx, &member)
	}
	return r.converge(ctx, &cluster, &member)
}

// cleanUp deletes the Pod and the claims of a member that is going and
// releases its finalizer once both are gone. A member the cluster controller
// has not marked removed yet waits: the cluster controller takes it out of
// etcd before its data goes.
func (r *EtcdMemberReconciler) cleanUp(ctx context.Context, member *etcdv1alpha1.EtcdMember) (ctrl.Result, error) {
	if member.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if member.Annotations[etcdv1alpha1.EtcdMemberRemovedAnnotation] != "true" {
		// The cluster controller takes the member out of etcd first and marks
		// it removed: the data of a member that is still in etcd does not go.
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}
	if !slices.Contains(member.Finalizers, etcdv1alpha1.EtcdMemberFinalizer) {
		return ctrl.Result{}, nil
	}
	gone, err := deleteMemberData(ctx, r.Client, r.PKI, member)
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
		if _, err := converge(ctx, r.PKI, r.PKI, &certmanagerv1.Certificate{}, certificate,
			adoptObject(member, etcdv1alpha1.EtcdMemberLabel, "Certificate", replaceField(certificateSpec))); err != nil {
			return ctrl.Result{}, err
		}
	}
	secrets, ok, err := readMemberSecrets(ctx, r.PKI, cluster, member)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ok {
		return ctrl.Result{RequeueAfter: memberRequeue}, nil
	}
	bundle, err := readTrustBundle(ctx, r.Client, cluster)
	if err != nil {
		return ctrl.Result{}, err
	}
	state, err := memberPodStateOf(cluster, member, member.Spec.PodTemplate, secrets, bundle)
	if err != nil {
		// The cluster controller reports an invalid template on the cluster.
		return ctrl.Result{}, nil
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

	pod := &corev1.Pod{}
	switch err := r.Client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: member.Name}, pod); {
	case err == nil:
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
		if pod.Annotations[etcdv1alpha1.EtcdPodRestartTokenAnnotation] != member.Annotations[etcdv1alpha1.EtcdMemberRestartAnnotation] {
			if err := r.restartPod(ctx, member, pod, eventMemberRecreated,
				fmt.Sprintf("recreated the Pod of %s", member.Name)); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: memberRequeue}, nil
		}
		if pod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation] != state.PodHash {
			// A stale Pod is restarted only when the cluster controller let
			// this member reach the hash: a roll moves one member at a time.
			if member.Annotations[etcdv1alpha1.EtcdMemberRestartHashAnnotation] != state.PodHash {
				return ctrl.Result{RequeueAfter: memberRequeue}, nil
			}
			if err := r.restartPod(ctx, member, pod, eventMemberRestarted,
				fmt.Sprintf("restarted %s on the template and the certificates it runs now", member.Name)); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: memberRequeue}, nil
		}
		return ctrl.Result{}, nil
	case !apierrors.IsNotFound(err):
		return ctrl.Result{}, fmt.Errorf("reading the Pod of EtcdMember %s: %w", member.Name, err)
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
	if created.Annotations == nil {
		created.Annotations = map[string]string{}
	}
	created.Annotations[etcdv1alpha1.EtcdPodRestartTokenAnnotation] = member.Annotations[etcdv1alpha1.EtcdMemberRestartAnnotation]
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
	pod *corev1.Pod, event, message string) error {
	if err := r.Client.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting the Pod of EtcdMember %s to restart it: %w", member.Name, err)
	}
	r.Recorder.Eventf(member, nil, corev1.EventTypeNormal, event, actionMember, "%s", message)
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

// deleteMemberData deletes the Pod and the claims of a member whose identity
// is gone, and reports whether both are gone.
func deleteMemberData(ctx context.Context, c, pki client.Client, member *etcdv1alpha1.EtcdMember) (bool, error) {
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
	// member it replaces. They are read through the direct client: the cache
	// of the manager does not watch the PKI types.
	for _, name := range []string{member.Name + peerSuffix, member.Name + serverSuffix} {
		certificate := &certmanagerv1.Certificate{}
		switch err := pki.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: name}, certificate); {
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
		switch err := pki.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: name}, secret); {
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

// readMemberSecrets reads the peer and server Secrets of the member and the
// admin Secret of the cluster: false when one of them is not there yet.
func readMemberSecrets(ctx context.Context, c client.Client, cluster *etcdv1alpha1.EtcdCluster,
	member *etcdv1alpha1.EtcdMember) (map[string]*corev1.Secret, bool, error) {
	secrets := make(map[string]*corev1.Secret, 3)
	for _, name := range []string{member.Name + peerSuffix, member.Name + serverSuffix, cluster.Name + adminSuffix} {
		secret := &corev1.Secret{}
		err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: name}, secret)
		switch {
		case apierrors.IsNotFound(err):
			return nil, false, nil
		case err != nil:
			return nil, false, fmt.Errorf("reading the Secret %s/%s: %w", cluster.Namespace, name, err)
		}
		if len(secret.Data["ca.crt"]) == 0 || len(secret.Data["tls.crt"]) == 0 || len(secret.Data["tls.key"]) == 0 {
			return nil, false, nil
		}
		secrets[name] = secret
	}
	return secrets, true, nil
}

// readTrustBundle reads the data of the trust bundle ConfigMap of the
// cluster, empty when it is not there yet.
func readTrustBundle(ctx context.Context, c client.Client, cluster *etcdv1alpha1.EtcdCluster) (map[string]string, error) {
	bundle := &corev1.ConfigMap{}
	switch err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: trustedCAName(cluster)}, bundle); {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("reading the trust bundle of EtcdCluster %s: %w", cluster.Name, err)
	default:
		return bundle.Data, nil
	}
}
