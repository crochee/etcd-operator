package etcd

import (
	"context"
	"fmt"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	certstate "github.com/crochee/etcd-operator/certificate"
)

// defaultEtcdCARotateBefore is how long before the CA of a self-CA
// EtcdCluster expires it is rotated when spec.ca.rotateBefore leaves it out:
// a year, of the ten the CA is issued for.
const defaultEtcdCARotateBefore = 365 * 24 * time.Hour

// etcdCARotateBefore returns how long before its expiry an EtcdCluster
// rotates its own CA.
func etcdCARotateBefore(cluster *etcdv1alpha1.EtcdCluster) time.Duration {
	if cluster.Spec.CA != nil && cluster.Spec.CA.RotateBefore != nil && cluster.Spec.CA.RotateBefore.Duration > 0 {
		return cluster.Spec.CA.RotateBefore.Duration
	}
	return defaultEtcdCARotateBefore
}

// selfCA reports whether the EtcdCluster builds and owns its CA, rather than
// signing with Issuer spec.ca.issuerRef.
func selfCA(cluster *etcdv1alpha1.EtcdCluster) bool {
	return cluster.Spec.CA == nil || cluster.Spec.CA.IssuerRef == nil
}

// etcdCARotation is what a pass decides of the rotation of an EtcdCluster's
// own CA: the phase to report, whether the trust bundle keeps the old CA,
// and which Certificates cert-manager is asked to re-issue.
type etcdCARotation struct {
	phase           etcdv1alpha1.CARotationPhase
	startedAt       *metav1.Time
	hasRotation     bool
	rotating        bool
	keepOld         bool
	active          []byte
	activeChain     []byte
	newIssued       bool
	triggerRoot     bool
	triggerLeaves   []string
	clearAnnotation bool
}

// applyEtcdCARotation puts the rotation state on status.
func applyEtcdCARotation(status *etcdv1alpha1.EtcdClusterStatus, cluster *etcdv1alpha1.EtcdCluster, s etcdCARotation) {
	if s.hasRotation {
		if status.CA == nil {
			status.CA = &etcdv1alpha1.EtcdCAStatus{}
		}
		if status.CA.IssuerRef.Name == "" {
			issuerName := cluster.Name + caSuffix
			if !selfCA(cluster) {
				issuerName = cluster.Spec.CA.IssuerRef.Name
			}
			status.CA.IssuerRef = etcdv1alpha1.EtcdIssuerRef{Name: issuerName}
		}
		status.CA.Rotation = &etcdv1alpha1.CARotationStatus{
			Phase:     s.phase,
			StartedAt: s.startedAt,
		}
	} else if status.CA != nil {
		status.CA.Rotation = nil
	}
}

// etcdCARotatedCondition returns the CARotated condition of an EtcdCluster
// from the rotation status it reports.
func etcdCARotatedCondition(status etcdv1alpha1.EtcdClusterStatus,
	generation int64, now metav1.Time) metav1.Condition {
	condition := metav1.Condition{
		Type:               etcdv1alpha1.ConditionCARotated,
		Status:             metav1.ConditionTrue,
		Reason:             etcdv1alpha1.ReasonCARotated,
		Message:            "the EtcdCluster CA is the CA every trust point holds",
		ObservedGeneration: generation,
		LastTransitionTime: now,
	}
	if status.CA == nil || status.CA.Rotation == nil {
		return condition
	}
	switch status.CA.Rotation.Phase {
	case etcdv1alpha1.CARotationPhaseOverlap:
		condition.Status = metav1.ConditionFalse
		condition.Reason = etcdv1alpha1.ReasonCAOverlap
		condition.Message = "the EtcdCluster CA is in Overlap: the new CA is issued and every trust point holds the old CA and the new one"
	case etcdv1alpha1.CARotationPhaseWaiting:
		condition.Status = metav1.ConditionFalse
		condition.Reason = etcdv1alpha1.ReasonCAWaiting
		condition.Message = "the EtcdCluster CA is in Waiting for every member to run the new certificates and the old-and-new trust bundle"
	case etcdv1alpha1.CARotationPhaseComplete:
		condition.Message = "the EtcdCluster CA was rotated and the old root is retired"
	}
	return condition
}

// etcdCARotationState decides the rotation of a self-CA EtcdCluster from its
// stored status, its CA Secret, its trust ConfigMap and its certificate
// Secrets. An EtcdCluster that signs with an issued CA has no rotation of its
// own: the annotation is cleared, and its Certificates follow the Issuer.
func (r *EtcdClusterReconciler) etcdCARotationState(ctx context.Context,
	cluster *etcdv1alpha1.EtcdCluster, now time.Time) (etcdCARotation, error) {
	now = now.UTC().Truncate(time.Second)
	var state etcdCARotation
	if !selfCA(cluster) {
		state.clearAnnotation = cluster.Annotations[etcdv1alpha1.RotateCAAnnotation] != ""
		return state, nil
	}
	var stored *etcdv1alpha1.CARotationStatus
	if cluster.Status.CA != nil {
		stored = cluster.Status.CA.Rotation
	}
	phase := etcdv1alpha1.CARotationPhase("")
	if stored != nil {
		phase = stored.Phase
	}
	annotation := cluster.Annotations[etcdv1alpha1.RotateCAAnnotation] != ""
	root, err := r.pkiGetSecret(ctx, cluster.Namespace, cluster.Name+caSuffix)
	if err != nil {
		return state, err
	}
	if root == nil || len(root.Data["tls.crt"]) == 0 {
		if stored != nil {
			state.phase, state.startedAt, state.hasRotation, state.rotating = stored.Phase, stored.StartedAt, true, true
			state.keepOld = phase == etcdv1alpha1.CARotationPhaseOverlap || phase == etcdv1alpha1.CARotationPhaseWaiting
		}
		return state, nil
	}
	activeChain, err := certstate.ParseCertificates(root.Data["tls.crt"])
	if err != nil || len(activeChain) == 0 {
		if err == nil {
			err = fmt.Errorf("the data holds no certificate")
		}
		if phase != "" || annotation {
			return state, fmt.Errorf("reading the CA of EtcdCluster %s/%s: %w", cluster.Namespace, cluster.Name, err)
		}
		return state, nil
	}
	activeCert := activeChain[0]
	active := certstate.EncodeCertificate(activeCert)
	state.active = active
	state.activeChain = certstate.EncodeCertificates(activeChain)

	existingOwn, ok, err := r.existingOwnCA(ctx, cluster)
	if err != nil {
		return state, err
	}
	var newIssued bool
	if ok && len(existingOwn) > 0 {
		if _, issued, err := certstate.PreviousCA(existingOwn, state.activeChain); err != nil {
			if phase != "" || annotation {
				return state, fmt.Errorf("reading the trusted CA bundle of EtcdCluster %s/%s: %w", cluster.Namespace, cluster.Name, err)
			}
		} else {
			newIssued = issued
		}
	}
	state.newIssued = newIssued
	rootUnderRotating, err := r.etcdRootUnderRotatingIssuer(ctx, cluster)
	if err != nil {
		return state, err
	}
	start := func() {
		state.phase = etcdv1alpha1.CARotationPhaseOverlap
		state.startedAt = &metav1.Time{Time: now}
		state.hasRotation, state.rotating, state.keepOld, state.triggerRoot = true, true, true, rootUnderRotating
	}
	setPhase := func(p etcdv1alpha1.CARotationPhase, startedAt *metav1.Time) {
		state.phase = p
		state.startedAt = startedAt
		if state.startedAt == nil {
			state.startedAt = &metav1.Time{Time: now}
		}
		state.hasRotation, state.rotating = true, true
	}
	keep := func(p etcdv1alpha1.CARotationPhase) {
		setPhase(p, stored.StartedAt)
	}

	switch phase {
	case "":
		if annotation || certstate.RotationDue(activeCert.NotAfter, etcdCARotateBefore(cluster), now) {
			start()
			return state, nil
		}
		state.hasRotation, state.rotating, state.keepOld = false, false, false
		return state, nil
	case etcdv1alpha1.CARotationPhaseComplete:
		if annotation || certstate.RotationDue(activeCert.NotAfter, etcdCARotateBefore(cluster), now) {
			start()
			return state, nil
		}
		setPhase(etcdv1alpha1.CARotationPhaseComplete, stored.StartedAt)
		state.keepOld = false
		return state, nil
	case etcdv1alpha1.CARotationPhaseOverlap:
		keep(etcdv1alpha1.CARotationPhaseOverlap)
		state.keepOld = true
		state.clearAnnotation = annotation
		if !newIssued {
			state.triggerRoot = rootUnderRotating
			return state, nil
		}
		trustStaged := certstate.Contains(existingOwn, activeCert)
		ready := etcdReady(cluster)
		unsigned, err := r.etcdLeavesNotIssuedBy(ctx, cluster, active)
		if err != nil {
			return state, err
		}
		if trustStaged && ready {
			state.triggerLeaves = unsigned
		}
		if trustStaged && len(unsigned) == 0 {
			setPhase(etcdv1alpha1.CARotationPhaseWaiting, stored.StartedAt)
			state.keepOld = true
		}
		return state, nil
	case etcdv1alpha1.CARotationPhaseWaiting:
		keep(etcdv1alpha1.CARotationPhaseWaiting)
		state.clearAnnotation = annotation
		unsigned, err := r.etcdLeavesNotIssuedBy(ctx, cluster, active)
		if err != nil {
			return state, err
		}
		trustStaged := certstate.Contains(existingOwn, activeCert)
		ready := etcdReady(cluster)
		if trustStaged && ready {
			state.triggerLeaves = unsigned
		}
		if len(unsigned) > 0 {
			state.keepOld = true
			return state, nil
		}
		if newIssued {
			// The stored trust still holds the old CA and the new one: once
			// every member runs it, retire the old CA and roll once more.
			state.keepOld = !ready
			return state, nil
		}
		state.keepOld = false
		if ready && certstate.Contains(existingOwn, activeCert) {
			setPhase(etcdv1alpha1.CARotationPhaseComplete, stored.StartedAt)
		}
		return state, nil
	}
	state.phase = phase
	state.hasRotation = phase != ""
	state.rotating = state.hasRotation
	return state, nil
}

// etcdReady reports whether the EtcdCluster carries Ready True.
func etcdReady(cluster *etcdv1alpha1.EtcdCluster) bool {
	condition := meta.FindStatusCondition(cluster.Status.Conditions, etcdv1alpha1.ConditionReady)
	return condition != nil && condition.Status == metav1.ConditionTrue
}

// existingOwnCA reads the own-CA part of the EtcdCluster's trusted CA
// ConfigMap, falling back to the whole bundle for an old ConfigMap that has
// no own.crt yet.
func (r *EtcdClusterReconciler) existingOwnCA(ctx context.Context,
	cluster *etcdv1alpha1.EtcdCluster) ([]byte, bool, error) {
	configMap := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: trustedCAName(cluster)}
	switch err := r.Client.Get(ctx, key, configMap); {
	case apierrors.IsNotFound(err):
		return nil, false, nil
	case err != nil:
		return nil, false, fmt.Errorf("reading ConfigMap %s: %w", key, err)
	}
	if own := configMap.Data[etcdv1alpha1.EtcdOwnCAKey]; len(own) > 0 {
		return []byte(own), true, nil
	}
	if bundle := configMap.Data["ca.crt"]; len(bundle) > 0 {
		return []byte(bundle), true, nil
	}
	return nil, false, nil
}

// etcdLeavesNotIssuedBy returns the admin Certificate of the EtcdCluster and
// the peer and server Certificates of every member whose certificate has not
// been issued by the active CA.
func (r *EtcdClusterReconciler) etcdLeavesNotIssuedBy(ctx context.Context,
	cluster *etcdv1alpha1.EtcdCluster, active []byte) ([]string, error) {
	members, err := r.etcdMembers(ctx, cluster)
	if err != nil {
		return nil, err
	}
	names := []string{cluster.Name + adminSuffix}
	for _, member := range members {
		names = append(names, member.Name+peerSuffix, member.Name+serverSuffix)
	}
	var unsigned []string
	for _, name := range names {
		secret, err := r.pkiGetSecret(ctx, cluster.Namespace, name)
		if err != nil {
			return nil, err
		}
		if secret == nil || len(secret.Data["tls.crt"]) == 0 || len(secret.Data["tls.key"]) == 0 {
			unsigned = append(unsigned, name)
			continue
		}
		issued, err := certstate.IssuedBy(secret.Data["tls.crt"], active)
		if err != nil || !issued {
			unsigned = append(unsigned, name)
		}
	}
	return unsigned, nil
}

// activeCA returns the CA certificate the EtcdCluster signs with now, and
// whether it is known: the root Secret for a self-CA EtcdCluster, the Secret
// of the CA Issuer spec.ca.issuerRef names for one that signs with an Issuer.
func (r *EtcdClusterReconciler) activeCA(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	state etcdCARotation) (active, chain []byte, ok bool, err error) {
	if selfCA(cluster) {
		if len(state.active) > 0 {
			activeChain := state.activeChain
			if len(activeChain) == 0 {
				activeChain = state.active
			}
			return state.active, activeChain, true, nil
		}
		root, err := r.pkiGetSecret(ctx, cluster.Namespace, cluster.Name+caSuffix)
		if err != nil || root == nil {
			return nil, nil, false, err
		}
		certificates, err := certstate.ParseCertificates(root.Data["tls.crt"])
		if err != nil || len(certificates) == 0 {
			return nil, nil, false, nil
		}
		return certstate.EncodeCertificate(certificates[0]), certstate.EncodeCertificates(certificates), true, nil
	}
	// The Issuer of the user and the Secret it signs with carry no cluster
	// label: they are in no cache scoped by it, and are read straight from
	// the API server.
	issuer := &certmanagerv1.Issuer{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Spec.CA.IssuerRef.Name}
	switch err := r.directReader().Get(ctx, key, issuer); {
	case apierrors.IsNotFound(err):
		return nil, nil, false, nil
	case err != nil:
		return nil, nil, false, fmt.Errorf("reading Issuer %s: %w", key, err)
	}
	if issuer.Spec.CA == nil || issuer.Spec.CA.SecretName == "" {
		return nil, nil, false, nil
	}
	secret, err := getSecret(ctx, r.directReader(), cluster.Namespace, issuer.Spec.CA.SecretName)
	if err != nil || secret == nil {
		return nil, nil, false, err
	}
	certificates, err := certstate.ParseCertificates(secret.Data["tls.crt"])
	if err != nil || len(certificates) == 0 {
		return nil, nil, false, nil
	}
	return certstate.EncodeCertificate(certificates[0]), certstate.EncodeCertificates(certificates), true, nil
}

// etcdRootUnderRotatingIssuer reports whether the root Certificate already
// names the rotating CA Issuer; the first rotation changes the issuerRef and
// cert-manager triggers on that itself.
func (r *EtcdClusterReconciler) etcdRootUnderRotatingIssuer(ctx context.Context,
	cluster *etcdv1alpha1.EtcdCluster) (bool, error) {
	root := &certmanagerv1.Certificate{}
	key := types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name + caSuffix}
	switch err := r.PKI.Get(ctx, key, root); {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("reading Certificate %s: %w", key, err)
	default:
		return root.Spec.IssuerRef.Name == cluster.Name+caRotatingSuffix, nil
	}
}

// ensureCARotationSigner freezes the old CA into the rotating CA Issuer's
// own Secret before a new root is issued and replaces it with the new CA at
// Complete, retiring the old private key.
func (r *EtcdClusterReconciler) ensureCARotationSigner(ctx context.Context,
	cluster *etcdv1alpha1.EtcdCluster, state etcdCARotation) error {
	if !selfCA(cluster) || !state.rotating {
		return nil
	}
	root, err := r.pkiGetSecret(ctx, cluster.Namespace, cluster.Name+caSuffix)
	if err != nil || root == nil || len(root.Data["tls.crt"]) == 0 {
		return err
	}
	signerName := cluster.Name + caRotatingSuffix
	signer, err := r.pkiGetSecret(ctx, cluster.Namespace, signerName)
	if err != nil {
		return err
	}
	same := false
	if signer != nil && len(signer.Data["tls.crt"]) > 0 {
		rootCert, rootErr := certstate.FirstCertificate(root.Data["tls.crt"])
		signerCert, signerErr := certstate.FirstCertificate(signer.Data["tls.crt"])
		same = rootErr == nil && signerErr == nil && certstate.SameCertificate(rootCert, signerCert)
	}
	write := false
	switch state.phase {
	case etcdv1alpha1.CARotationPhaseOverlap:
		if !state.newIssued && !same {
			write = true
		}
	case etcdv1alpha1.CARotationPhaseComplete:
		if !same {
			write = true
		}
	}
	if !write {
		return nil
	}
	desired, err := caSignerSecret(cluster, r.Scheme, root.Data)
	if err != nil {
		return &permanentError{err: err}
	}
	if _, err := converge(ctx, r.PKI, r.directReader(), &corev1.Secret{}, desired,
		adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "Secret",
			replaceField(func(secret *corev1.Secret) *map[string][]byte { return &secret.Data }))); err != nil {
		return err
	}
	return nil
}

// pkiGetSecret reads one of the Secrets of the cluster's own PKI through
// PKI: the root, the signer of a rotation, the admin certificate and the
// certificates of the members, all labelled for their cluster and read from
// the cache of the manager when the host merged CacheOptions into it. nil
// means the Secret is not there.
func (r *EtcdClusterReconciler) pkiGetSecret(ctx context.Context, namespace, name string) (*corev1.Secret, error) {
	return getSecret(ctx, r.PKI, namespace, name)
}

// getSecret reads the Secret called name in namespace through reader; nil
// means it is not there.
func getSecret(ctx context.Context, reader client.Reader, namespace, name string) (*corev1.Secret, error) {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: namespace, Name: name}
	switch err := reader.Get(ctx, key, secret); {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("reading Secret %s: %w", key, err)
	default:
		return secret, nil
	}
}

// triggerEtcdCARotation asks cert-manager to re-issue the Certificates named
// by the rotation state.
func (r *EtcdClusterReconciler) triggerEtcdCARotation(ctx context.Context,
	cluster *etcdv1alpha1.EtcdCluster, names []string) error {
	for _, name := range names {
		if err := r.requestCertificateIssuance(ctx, cluster.Namespace, name); err != nil {
			return err
		}
	}
	return nil
}

// requestCertificateIssuance sets the Issuing condition cert-manager reacts
// to on the Certificate called name, when it is not issuing already. The
// Certificate is read straight from the API server: asking cert-manager to
// re-issue is not repeated, and a cache could still hold the condition as it
// was before an earlier request.
func (r *EtcdClusterReconciler) requestCertificateIssuance(ctx context.Context, namespace, name string) error {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		certificate := &certmanagerv1.Certificate{}
		switch err := r.directReader().Get(ctx, key, certificate); {
		case apierrors.IsNotFound(err):
			return nil
		case err != nil:
			return err
		}
		if !certstate.NeedsIssuance(certificate) {
			return nil
		}
		base := certificate.DeepCopy()
		if !certstate.MarkIssuing(certificate, r.now()) {
			return nil
		}
		return r.PKI.Status().Patch(ctx, certificate, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
	if err != nil {
		return fmt.Errorf("asking cert-manager to re-issue Certificate %s/%s: %w", namespace, name, err)
	}
	return nil
}

// clearEtcdRotateCAAnnotation takes the one-shot etcd.crochee.io/rotate-ca annotation
// off an EtcdCluster whose rotation has been recorded.
func (r *EtcdClusterReconciler) clearEtcdRotateCAAnnotation(ctx context.Context,
	cluster *etcdv1alpha1.EtcdCluster) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &etcdv1alpha1.EtcdCluster{}
		key := types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}
		if err := r.Client.Get(ctx, key, current); err != nil {
			return err
		}
		if _, ok := current.Annotations[etcdv1alpha1.RotateCAAnnotation]; !ok {
			return nil
		}
		base := current.DeepCopy()
		delete(current.Annotations, etcdv1alpha1.RotateCAAnnotation)
		return r.Client.Patch(ctx, current, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
	})
	if err != nil {
		return client.IgnoreNotFound(fmt.Errorf("taking the rotate-ca annotation off EtcdCluster %s/%s: %w", cluster.Namespace, cluster.Name, err))
	}
	return nil
}

// ensureTrustBundle updates the trusted CA ConfigMap of the EtcdCluster from
// its own CA (old and new while keepOld) and the client CAs declared by
// labelled Secrets, and returns the ConfigMap data. The own part is the
// active CA alone once no leaf waits for the old one, so that a consumer
// stops trusting the old root together with the EtcdCluster.
func (r *EtcdClusterReconciler) ensureTrustBundle(ctx context.Context,
	cluster *etcdv1alpha1.EtcdCluster, clientCAs [][]byte,
	activeChain []byte, keepOld bool, fallback []byte) (map[string]string, error) {
	existingOwn, _, err := r.existingOwnCA(ctx, cluster)
	if err != nil {
		return nil, err
	}
	own := fallback
	if len(activeChain) > 0 {
		built, _, err := certstate.TrustBundle(existingOwn, activeChain, keepOld)
		if err != nil {
			return nil, fmt.Errorf("building the own CA bundle of EtcdCluster %s/%s: %w", cluster.Namespace, cluster.Name, err)
		}
		own = built
	}
	bundle := TrustedCABundle(own, clientCAs)
	configMap, err := TrustedCAConfigMapWithOwn(cluster, r.Scheme, bundle, own)
	if err != nil {
		return nil, &permanentError{err: err}
	}
	if _, err := converge(ctx, r.Client, r.directReader(), &corev1.ConfigMap{}, configMap,
		adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "ConfigMap", replaceField(configMapData))); err != nil {
		return nil, err
	}
	return configMap.Data, nil
}
