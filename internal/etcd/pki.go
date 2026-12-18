package etcd

import (
	"context"
	"fmt"
	"slices"
	"strings"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	certstate "github.com/crochee/etcd-operator/certificate"
)

// ensureObjects makes sure the Services, the Pod template ConfigMap and the
// Issuers and Certificates of the EtcdCluster are what the operator defines.
func (r *EtcdClusterReconciler) ensureObjects(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	rotating bool) error {
	peer, err := PeerService(cluster, r.Scheme)
	if err != nil {
		return &permanentError{err: err}
	}
	clientService, err := ClientService(cluster, r.Scheme)
	if err != nil {
		return &permanentError{err: err}
	}
	template, err := PodTemplateConfigMap(cluster, r.Scheme)
	if err != nil {
		return &permanentError{err: err}
	}
	for _, service := range []*corev1.Service{peer, clientService} {
		if _, err := converge(ctx, r.Client, &corev1.Service{}, service,
			adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "Service", overlaySpec(serviceSpec))); err != nil {
			return fmt.Errorf("the Service %s/%s: %w", cluster.Namespace, service.Name, err)
		}
	}
	if _, err := converge(ctx, r.Client, &corev1.ConfigMap{}, template,
		adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "ConfigMap", replaceField(configMapData))); err != nil {
		return fmt.Errorf("the Pod template ConfigMap %s/%s: %w", cluster.Namespace, template.Name, err)
	}
	issuers, err := IssuersForRotation(cluster, r.Scheme, rotating)
	if err != nil {
		return &permanentError{err: err}
	}
	for _, issuer := range issuers {
		if _, err := converge(ctx, r.PKI, &certmanagerv1.Issuer{}, issuer,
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
		if _, err := converge(ctx, r.PKI, &certmanagerv1.Certificate{}, certificate,
			adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "Certificate", replaceField(certificateSpec))); err != nil {
			return fmt.Errorf("the Certificate %s/%s: %w", cluster.Namespace, certificate.Name, err)
		}
	}
	return nil
}

// issued returns the Secrets the peer, the server and the admin certificates
// of the EtcdCluster are issued into, once cert-manager has written them all;
// until then it returns nil and the stage the pass reports. The Issuer the
// spec names has to exist, and a Certificate cert-manager failed to issue is
// reported as such rather than waited for.
func (r *EtcdClusterReconciler) issued(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster,
	status *etcdv1alpha1.EtcdClusterStatus, rotating bool) (map[string]*corev1.Secret, stage) {
	issuerName := cluster.Name + caSuffix
	if cluster.Spec.CA != nil && cluster.Spec.CA.IssuerRef != nil {
		issuerName = cluster.Spec.CA.IssuerRef.Name
		named := &certmanagerv1.Issuer{}
		err := r.PKI.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: issuerName}, named)
		switch {
		case apierrors.IsNotFound(err):
			return nil, failed(etcdv1alpha1.ReasonEtcdIssuerMissing, "Issuer %s does not exist in namespace %s; create it, or leave spec.ca.issuerRef out to have the operator build a CA",
				issuerName, cluster.Namespace)
		case err != nil:
			return nil, stage{err: fmt.Errorf("reading the Issuer %s/%s: %w", cluster.Namespace, issuerName, err)}
		}
	}
	if status.CA == nil {
		status.CA = &etcdv1alpha1.EtcdCAStatus{}
	}
	status.CA.IssuerRef = etcdv1alpha1.EtcdIssuerRef{Name: issuerName}
	certificates, err := CertificatesForRotation(cluster, r.Scheme, rotating)
	if err != nil {
		return nil, stage{err: &permanentError{err: err}}
	}
	names := make([]string, 0, len(certificates))
	for _, certificate := range certificates {
		stored := &certmanagerv1.Certificate{}
		err := r.PKI.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: certificate.Name}, stored)
		switch {
		case apierrors.IsNotFound(err):
			return nil, progressing(etcdv1alpha1.ReasonEtcdCertificatesPending, "Certificate %s is not there yet", certificate.Name)
		case err != nil:
			return nil, stage{err: fmt.Errorf("reading the Certificate %s/%s: %w", cluster.Namespace, certificate.Name, err)}
		}
		if state, message := certstate.StateOf(stored); state == certstate.Failed {
			return nil, failed(etcdv1alpha1.ReasonEtcdCertificatesFailed, "cert-manager failed to issue Certificate %s: %s", certificate.Name, message)
		}
		if certificate.Name != cluster.Name+caSuffix {
			names = append(names, certificate.Name)
		}
	}
	secrets := make(map[string]*corev1.Secret, len(names))
	for _, name := range names {
		secret := &corev1.Secret{}
		err := r.PKI.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: name}, secret)
		if apierrors.IsNotFound(err) {
			return nil, progressing(etcdv1alpha1.ReasonEtcdCertificatesPending, "cert-manager has not issued every certificate yet: Secret %s is missing", name)
		}
		if err != nil {
			return nil, stage{err: fmt.Errorf("reading the Secret %s/%s: %w", cluster.Namespace, name, err)}
		}
		if len(secret.Data["ca.crt"]) == 0 || len(secret.Data["tls.crt"]) == 0 || len(secret.Data["tls.key"]) == 0 {
			return nil, progressing(etcdv1alpha1.ReasonEtcdCertificatesPending, "cert-manager has not issued every certificate yet: Secret %s is incomplete", name)
		}
		secrets[name] = secret
	}
	return secrets, stage{}
}

// readSecrets reads the Secrets of the member certificates straight from the
// API server, without writing anything: what a paused pass refreshes from.
// The second result is false while any of them is missing or incomplete.
func (r *EtcdClusterReconciler) readSecrets(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster) (map[string]*corev1.Secret, bool, error) {
	secrets := make(map[string]*corev1.Secret, 3)
	for _, role := range []string{peerSuffix, serverSuffix, adminSuffix} {
		secret := &corev1.Secret{}
		name := cluster.Name + role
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
		secrets[name] = secret
	}
	return secrets, true, nil
}

// clientCAs returns the client CA PEMs declared by Secrets in the namespace
// of the EtcdCluster labelled with EtcdClientCALabel, in the order of their
// names. A consumer outside the operator declares its CA this way and keeps
// its own users and roles.
func (r *EtcdClusterReconciler) clientCAs(ctx context.Context, cluster *etcdv1alpha1.EtcdCluster) ([][]byte, error) {
	var list corev1.SecretList
	if err := r.PKI.List(ctx, &list, client.InNamespace(cluster.Namespace), client.HasLabels{etcdv1alpha1.EtcdClientCALabel}); err != nil {
		return nil, fmt.Errorf("listing the client CA Secrets of EtcdCluster %s: %w", cluster.Name, err)
	}
	secrets := make([]*corev1.Secret, 0, len(list.Items))
	for i := range list.Items {
		secrets = append(secrets, &list.Items[i])
	}
	slices.SortFunc(secrets, func(a, b *corev1.Secret) int { return strings.Compare(a.Name, b.Name) })
	cas := make([][]byte, 0, len(secrets))
	for _, secret := range secrets {
		if pem := secret.Data[etcdv1alpha1.EtcdClientCAKey]; len(pem) > 0 {
			cas = append(cas, pem)
		}
	}
	return cas, nil
}
