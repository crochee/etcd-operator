package etcd

import (
	"context"
	"fmt"
	"sync"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	certstate "github.com/crochee/etcd-operator/certificate"
)

// ensureObjects makes sure the Services and the Issuers and Certificates of
// the EtcdCluster are what the operator defines, and that the ConfigMap an
// earlier version of the operator wrote the Pod template into is gone.
func (r *EtcdClusterReconciler) ensureObjects(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	rotating bool) error {
	peer, err := HeadlessService(cluster, r.Scheme)
	if err != nil {
		return &permanentError{err: err}
	}
	if _, err := converge(ctx, r.Client, r.directReader(), &corev1.Service{}, peer,
		adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "Service", overlaySpec(serviceSpec))); err != nil {
		return fmt.Errorf("the Service %s/%s: %w", cluster.Namespace, peer.Name, err)
	}
	if err := r.deletePodTemplateConfigMap(ctx, cluster); err != nil {
		return err
	}
	issuers, err := IssuersForRotation(cluster, r.Scheme, rotating)
	if err != nil {
		return &permanentError{err: err}
	}
	for _, issuer := range issuers {
		if _, err := converge(ctx, r.PKI, r.directReader(), &certmanagerv1.Issuer{}, issuer,
			adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "Issuer", replaceField(issuerSpec))); err != nil {
			return fmt.Errorf("the Issuer %s/%s: %w", cluster.Namespace, issuer.Name, err)
		}
	}
	// The Certificate of the root CA goes first: the CA Issuer signs with what
	// it is issued into.
	certificates, err := CertificatesForRotation(cluster, r.Scheme, rotating)
	if err != nil {
		return &permanentError{err: err}
	}
	for _, certificate := range certificates {
		if _, err := converge(ctx, r.PKI, r.directReader(), &certmanagerv1.Certificate{}, certificate,
			adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "Certificate", replaceField(certificateSpec))); err != nil {
			return fmt.Errorf("the Certificate %s/%s: %w", cluster.Namespace, certificate.Name, err)
		}
	}
	return nil
}

// legacyPodTemplateSuffix is what an earlier version of the operator
// appended to the name of an EtcdCluster in the name of the ConfigMap it
// wrote the Pod template into. The template lives in the spec of the
// EtcdCluster now; the ConfigMap is deleted.
const legacyPodTemplateSuffix = "-pod-template"

// deletePodTemplateConfigMap deletes the ConfigMap an earlier version of the
// operator wrote the Pod template into, when it is the cluster's own.
func (r *EtcdClusterReconciler) deletePodTemplateConfigMap(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster) error {
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + legacyPodTemplateSuffix}
	stored := &corev1.ConfigMap{}
	// Read from the cache, as every object of the cluster is: the earlier
	// version labelled the ConfigMap for the cluster too, so the scoped cache
	// holds it, and the pass asks the API server for nothing on its account.
	// A leftover whose label was taken off is not seen, and stays.
	switch err := r.Client.Get(ctx, key, stored); {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return fmt.Errorf("reading the Pod template ConfigMap %s: %w", key, err)
	}
	if owner := metav1.GetControllerOf(stored); owner == nil || owner.UID != cluster.UID {
		return nil
	}
	if err := r.Client.Delete(ctx, stored); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting the Pod template ConfigMap %s: %w", key, err)
	}
	return nil
}

// issued returns the Secrets the cluster-level certificates of the EtcdCluster
// (the admin certificate, and the root CA of a self-CA cluster) are issued
// into, once cert-manager has written them all; until then it returns nil and
// the stage the pass reports. The Issuer the spec names has to exist, and a
// Certificate cert-manager failed to issue is reported as such rather than
// waited for. A Secret the scoped cache does not hold although its Certificate
// is issued is confirmed straight from the API server, by confirmMiss: one
// that exists without the label of the cluster is reported as the object in
// the way. The peer and server certificates are the members' own: their
// Secrets are confirmed by confirmMemberSecrets.
func (r *EtcdClusterReconciler) issued(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	status *etcdv1alpha1.EtcdClusterStatus, rotating bool) (map[string]*corev1.Secret, stage, error) {
	issuerName := cluster.Name + caSuffix
	if cluster.Spec.CA != nil && cluster.Spec.CA.IssuerRef != nil {
		issuerName = cluster.Spec.CA.IssuerRef.Name
		// The Issuer of the user carries no cluster label: it is in no cache
		// scoped by it, and is read straight from the API server.
		named := &certmanagerv1.Issuer{}
		err := r.directReader().Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: issuerName}, named)
		switch {
		case apierrors.IsNotFound(err):
			return nil, failed(etcdv1alpha1.ReasonEtcdIssuerMissing, "Issuer %s does not exist in namespace %s; create it, or leave spec.ca.issuerRef out to have the operator build a CA",
				issuerName, cluster.Namespace), nil
		case err != nil:
			return nil, stage{}, fmt.Errorf("reading the Issuer %s/%s: %w", cluster.Namespace, issuerName, err)
		}
	}
	if status.CA == nil {
		status.CA = &etcdv1alpha1.EtcdCAStatus{}
	}
	status.CA.IssuerRef = etcdv1alpha1.EtcdIssuerRef{Name: issuerName}
	certificates, err := CertificatesForRotation(cluster, r.Scheme, rotating)
	if err != nil {
		return nil, stage{}, &permanentError{err: err}
	}
	names := make([]string, 0, len(certificates))
	issued := make(map[string]bool, len(certificates))
	for _, certificate := range certificates {
		stored := &certmanagerv1.Certificate{}
		err := r.PKI.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: certificate.Name}, stored)
		switch {
		case apierrors.IsNotFound(err):
			return nil, progressing(etcdv1alpha1.ReasonEtcdCertificatesPending, "Certificate %s is not there yet", certificate.Name), nil
		case err != nil:
			return nil, stage{}, fmt.Errorf("reading the Certificate %s/%s: %w", cluster.Namespace, certificate.Name, err)
		}
		state, message := certstate.StateOf(stored)
		if state == certstate.Failed {
			return nil, failed(etcdv1alpha1.ReasonEtcdCertificatesFailed, "cert-manager failed to issue Certificate %s: %s", certificate.Name, message), nil
		}
		issued[certificate.Name] = state == certstate.Issued
		if certificate.Name != cluster.Name+caSuffix {
			names = append(names, certificate.Name)
		}
	}
	secrets := make(map[string]*corev1.Secret, len(names))
	for _, name := range names {
		secret := &corev1.Secret{}
		key := client.ObjectKey{Namespace: cluster.Namespace, Name: name}
		err := r.PKI.Get(ctx, key, secret)
		if apierrors.IsNotFound(err) {
			if issued[name] {
				confirmed, confirmErr := r.confirmMiss(ctx, cluster, key, failed(etcdv1alpha1.ReasonEtcdObjectConflict,
					"Secret %s exists in namespace %s but does not carry the label %s=%s, so the operator does not use it: put the label back, or delete the Secret for cert-manager to issue it again",
					name, cluster.Namespace, etcdv1alpha1.EtcdClusterLabel, cluster.Name))
				if s, err := stepOutcome(confirmed, confirmErr); err != nil {
					return nil, stage{}, err
				} else if !s.passed() {
					return nil, s, nil
				}
			}
			return nil, progressing(etcdv1alpha1.ReasonEtcdCertificatesPending, "cert-manager has not issued every certificate yet: Secret %s is missing", name), nil
		}
		if err != nil {
			return nil, stage{}, fmt.Errorf("reading the Secret %s/%s: %w", cluster.Namespace, name, err)
		}
		if len(secret.Data["ca.crt"]) == 0 || len(secret.Data["tls.crt"]) == 0 || len(secret.Data["tls.key"]) == 0 {
			return nil, progressing(etcdv1alpha1.ReasonEtcdCertificatesPending, "cert-manager has not issued every certificate yet: Secret %s is incomplete", name), nil
		}
		secrets[name] = secret
	}
	return secrets, stage{}, nil
}

// The confirmed misses of the process: a Secret read straight from the API
// server because the label-scoped cache does not hold it although its
// Certificate says cert-manager issued it. Registered on the
// controller-runtime registry once per process by SetupWithManager; what
// that one registration returned is what every setup answers, so a metric of
// the same name registered by the host is an error the setup ends with.
var (
	confirmedMisses = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "etcd_operator_confirmed_misses_total",
		Help: "Secrets read straight from the API server to confirm a miss of the label-scoped cache: their Certificate says cert-manager issued them and the cache does not hold them.",
	})
	registerConfirmedMissMetrics = sync.OnceValue(func() error { return registerConfirmedMissMetricsOn(metrics.Registry) })
)

// registerConfirmedMissMetricsOn registers the confirmed-miss counter on reg,
// and answers the first registration it refuses.
func registerConfirmedMissMetricsOn(reg prometheus.Registerer) error {
	return reg.Register(confirmedMisses)
}

// confirmMiss is the confirmed miss of the cache scoped to the cluster label
// for the Secret at key, which the cache does not hold although cert-manager
// issued the Certificate it belongs to: since cert-manager wrote the Secret,
// the cache not holding it means it is not the cluster's rather than not
// there, so it is read straight from the API server once. The Secret exists
// without the label of the cluster, and conflict is returned, the object in
// the way. It is not there yet, or it carries the label and the cache has not
// caught up, and nothing is returned: the Secret is waited for as before.
func (r *EtcdClusterReconciler) confirmMiss(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	key client.ObjectKey, conflict stage) (stage, error) {
	confirmedMisses.Inc()
	secret := &corev1.Secret{}
	switch err := r.directReader().Get(ctx, key, secret); {
	case apierrors.IsNotFound(err):
		return stage{}, nil
	case err != nil:
		return stage{}, fmt.Errorf("confirming the Secret %s/%s: %w", key.Namespace, key.Name, err)
	}
	if secret.Labels[etcdv1alpha1.EtcdClusterLabel] != cluster.Name {
		return conflict, nil
	}
	return stage{}, nil
}

// confirmMemberSecrets is the confirmed miss of the scoped cache for a
// member with no Pod to run: the peer and server Secrets its Certificates
// say cert-manager issued, which the cache does not hold, go through
// confirmMiss. A Secret that exists without the label of the cluster is not
// the cluster's and is reported as the object in the way; the pass stops
// with the stage returned. Nil when nothing is: a Secret the cache holds, a
// Certificate that is not issued (its Secret is rightly not there, and
// nothing is confirmed), and a Secret cert-manager has not written or wrote
// with the label, which are waited for as before.
func (r *EtcdClusterReconciler) confirmMemberSecrets(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	member *etcdv1alpha1.EtcdMember) (stage, error) {
	for _, suffix := range []string{peerSuffix, serverSuffix} {
		name := member.Name + suffix
		key := client.ObjectKey{Namespace: cluster.Namespace, Name: name}
		certificate := &certmanagerv1.Certificate{}
		err := r.PKI.Get(ctx, key, certificate)
		switch {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			return stage{}, fmt.Errorf("reading the Certificate %s/%s: %w", cluster.Namespace, name, err)
		}
		if state, _ := certstate.StateOf(certificate); state != certstate.Issued {
			continue
		}
		secret := &corev1.Secret{}
		switch err := r.PKI.Get(ctx, key, secret); {
		case err == nil:
			continue
		case !apierrors.IsNotFound(err):
			return stage{}, fmt.Errorf("reading the Secret %s/%s: %w", cluster.Namespace, name, err)
		}
		confirmed, confirmErr := stepOutcome(r.confirmMiss(ctx, cluster, key, failed(etcdv1alpha1.ReasonEtcdObjectConflict,
			"Secret %s of EtcdMember %s exists in namespace %s but does not carry the label %s=%s, so the operator does not use it and the member has no Pod to run: put the label back, or delete the Secret for cert-manager to issue it again",
			name, member.Name, cluster.Namespace, etcdv1alpha1.EtcdClusterLabel, cluster.Name)))
		if confirmErr != nil || !confirmed.passed() {
			return confirmed, confirmErr
		}
	}
	return stage{}, nil
}

// readSecrets reads the admin Secret of the cluster through PKI, without
// writing anything: what a paused pass refreshes from. The second result is
// false while it is missing or incomplete.
func (r *EtcdClusterReconciler) readSecrets(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster) (map[string]*corev1.Secret, bool, error) {
	secret := &corev1.Secret{}
	name := cluster.Name + adminSuffix
	err := r.PKI.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: name}, secret)
	switch {
	case apierrors.IsNotFound(err):
		return nil, false, nil
	case err != nil:
		return nil, false, fmt.Errorf("reading the Secret %s/%s: %w", cluster.Namespace, name, err)
	}
	if len(secret.Data["ca.crt"]) == 0 || len(secret.Data["tls.crt"]) == 0 || len(secret.Data["tls.key"]) == 0 {
		return nil, false, nil
	}
	return map[string]*corev1.Secret{name: secret}, true, nil
}

// clientCAs returns the client CA PEMs declared by Secrets in the namespace
// of the EtcdCluster labelled with EtcdClientCALabel, in the order of their
// names. A consumer outside the operator declares its CA this way and keeps
// its own users and roles. The Secrets carry no cluster label, so no cache of
// the manager holds them: they are read straight from the API server, through
// the store of the reconciler when it has one, which lists them again at most
// once per settled requeue instead of once per pass. The namespace alone is
// listed: an operator scoped to namespaces holds a Role in each of them,
// and a List across every namespace is refused.
func (r *EtcdClusterReconciler) clientCAs(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster) ([][]byte, error) {
	var cas [][]byte
	var err error
	if store := r.ClientCAs; store != nil {
		cas, err = store.list(ctx, r.directReader(), cluster.Namespace)
	} else {
		cas, err = listClientCAs(ctx, r.directReader(), cluster.Namespace)
	}
	if err != nil {
		return nil, fmt.Errorf("listing the client CA Secrets of EtcdCluster %s: %w", cluster.Name, err)
	}
	return cas, nil
}
