package etcd

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The kind and group of the namespaced cert-manager Issuer, as the
// Certificates of an EtcdCluster name them.
const (
	issuerKind  = "Issuer"
	issuerGroup = "cert-manager.io"
)

// clusterCADuration is how long the certificate of the CA of an EtcdCluster
// is good for: ten years, since everything issued underneath it is checked
// against it.
const clusterCADuration = 87600 * time.Hour

// PeerService returns the headless Service of the EtcdCluster. It gives every
// member a stable name, <member>.<name>-peers.<ns>.svc, that the members know
// each other by and that the operator reaches them on. It publishes the
// addresses of members that are not Ready, because a member is Ready only
// once the cluster has a leader, and a leader is elected only once the
// members have found each other.
func PeerService(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme) (*corev1.Service, error) {
	service := &corev1.Service{
		ObjectMeta: objectMeta(cluster, peerServiceName(cluster)),
		Spec: corev1.ServiceSpec{
			Type:                     corev1.ServiceTypeClusterIP,
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector:                 selector(cluster),
			Ports: []corev1.ServicePort{
				{Name: "peer", Protocol: corev1.ProtocolTCP, Port: peerPort, TargetPort: intstr.FromInt32(peerPort)},
				{Name: "client", Protocol: corev1.ProtocolTCP, Port: clientPort, TargetPort: intstr.FromInt32(clientPort)},
			},
		},
	}
	if err := own(cluster, service, scheme); err != nil {
		return nil, fmt.Errorf("the peer Service %s: %w", service.Name, err)
	}
	return service, nil
}

// ClientService returns the headless Service the clients of the EtcdCluster
// are pointed at: its name resolves to every member that is Ready, so a
// client that dials it reaches a member that answers. It publishes the
// addresses of Ready members only.
func ClientService(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme) (*corev1.Service, error) {
	service := &corev1.Service{
		ObjectMeta: objectMeta(cluster, clientServiceName(cluster)),
		Spec: corev1.ServiceSpec{
			Type:      corev1.ServiceTypeClusterIP,
			ClusterIP: corev1.ClusterIPNone,
			Selector:  selector(cluster),
			Ports: []corev1.ServicePort{
				{Name: "client", Protocol: corev1.ProtocolTCP, Port: clientPort, TargetPort: intstr.FromInt32(clientPort)},
			},
		},
	}
	if err := own(cluster, service, scheme); err != nil {
		return nil, fmt.Errorf("the client Service %s: %w", service.Name, err)
	}
	return service, nil
}

// selector is what selects the members of an EtcdCluster: the label the
// operator puts on every member Pod.
func selector(cluster *etcdv1alpha1.EtcdCluster) map[string]string {
	return map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}
}

// TrustedCABundle returns what every member and client of the EtcdCluster
// trusts: the EtcdCluster's own CA followed by the extra client CA
// certificates the controller collected, each distinct certificate once and
// the clients' CAs in sorted order, so that the bundle changes only when a CA
// is added or removed.
func TrustedCABundle(own []byte, clientCAs [][]byte) []byte {
	certs := make([]string, 0, len(clientCAs)+1)
	seen := map[string]bool{}
	add := func(cert []byte) {
		value := strings.TrimSpace(string(cert))
		if value == "" || seen[value] {
			return
		}
		seen[value] = true
		certs = append(certs, value)
	}
	add(own)
	consumer := make([]string, 0, len(clientCAs))
	for _, ca := range clientCAs {
		value := strings.TrimSpace(string(ca))
		if value != "" && !seen[value] {
			seen[value] = true
			consumer = append(consumer, value)
		}
	}
	slices.Sort(consumer)
	certs = append(certs, consumer...)
	if len(certs) == 0 {
		return nil
	}
	return []byte(strings.Join(certs, "\n") + "\n")
}

// TrustedCAConfigMap returns the ConfigMap every member and client of the
// EtcdCluster trusts: the bundle under ca.crt.
func TrustedCAConfigMap(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme, ca []byte) (*corev1.ConfigMap, error) {
	return trustedCAConfigMap(cluster, scheme, map[string]string{"ca.crt": string(ca)})
}

// TrustedCAConfigMapWithOwn returns the ConfigMap every member and client of
// the EtcdCluster trusts: the bundle under ca.crt, and the part of it that is
// the EtcdCluster's own CA under own.crt, which a consumer reads to verify
// the EtcdCluster's servers while that CA rotates.
func TrustedCAConfigMapWithOwn(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme,
	ca, ownCA []byte) (*corev1.ConfigMap, error) {
	return trustedCAConfigMap(cluster, scheme, map[string]string{
		"ca.crt":                  string(ca),
		etcdv1alpha1.EtcdOwnCAKey: string(ownCA),
	})
}

// caSignerSecret returns the operator-owned Secret that freezes the old CA
// cert and key of a self-CA EtcdCluster while its CA rotates.
func caSignerSecret(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme,
	data map[string][]byte) (*corev1.Secret, error) {
	copied := make(map[string][]byte, len(data))
	for key, value := range data {
		copied[key] = append([]byte(nil), value...)
	}
	secret := &corev1.Secret{
		ObjectMeta: objectMeta(cluster, cluster.Name+caRotatingSuffix),
		Type:       corev1.SecretTypeOpaque,
		Data:       copied,
	}
	if err := own(cluster, secret, scheme); err != nil {
		return nil, fmt.Errorf("the rotating CA signer Secret %s: %w", secret.Name, err)
	}
	return secret, nil
}

func trustedCAConfigMap(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme, data map[string]string) (*corev1.ConfigMap, error) {
	configMap := &corev1.ConfigMap{
		ObjectMeta: objectMeta(cluster, trustedCAName(cluster)),
		Data:       data,
	}
	if err := own(cluster, configMap, scheme); err != nil {
		return nil, fmt.Errorf("the trusted CA ConfigMap %s: %w", configMap.Name, err)
	}
	return configMap, nil
}

// Issuers returns the Issuers of the CA of the EtcdCluster, where its spec
// names none: the selfsigned Issuer that signs the certificate of the root,
// and the CA Issuer that signs with what the root is issued into. Where the
// spec names an Issuer, there is nothing to build.
func Issuers(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme) ([]*certmanagerv1.Issuer, error) {
	return IssuersForRotation(cluster, scheme, false)
}

// IssuersForRotation is Issuers with the rotating CA Issuer of a self-CA
// EtcdCluster added while rotating. That Issuer signs with its own frozen old
// CA Secret, never with the Secret the root Certificate writes.
func IssuersForRotation(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme,
	rotating bool) ([]*certmanagerv1.Issuer, error) {
	if cluster.Spec.CA != nil && cluster.Spec.CA.IssuerRef != nil {
		return nil, nil
	}
	issuers := []*certmanagerv1.Issuer{
		{ObjectMeta: objectMeta(cluster, cluster.Name+bootstrapSuffix),
			Spec: certmanagerv1.IssuerSpec{IssuerConfig: certmanagerv1.IssuerConfig{SelfSigned: &certmanagerv1.SelfSignedIssuer{}}}},
		{ObjectMeta: objectMeta(cluster, cluster.Name+caSuffix),
			Spec: certmanagerv1.IssuerSpec{IssuerConfig: certmanagerv1.IssuerConfig{CA: &certmanagerv1.CAIssuer{SecretName: cluster.Name + caSuffix}}}},
	}
	if rotating {
		issuers = append(issuers, &certmanagerv1.Issuer{
			ObjectMeta: objectMeta(cluster, cluster.Name+caRotatingSuffix),
			Spec: certmanagerv1.IssuerSpec{IssuerConfig: certmanagerv1.IssuerConfig{
				CA: &certmanagerv1.CAIssuer{SecretName: cluster.Name + caRotatingSuffix}}},
		})
	}
	for _, issuer := range issuers {
		if err := own(cluster, issuer, scheme); err != nil {
			return nil, fmt.Errorf("the Issuer %s: %w", issuer.Name, err)
		}
	}
	return issuers, nil
}

// Certificates returns the Certificates of the EtcdCluster, each issued into
// a Secret of its name: the peer certificate a member shows the other
// members, the server certificate it serves with, and the client certificate
// the operator administers the cluster with. Where the spec names no Issuer,
// the Certificate of the root CA comes first, signed by the bootstrap Issuer.
func Certificates(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme) ([]*certmanagerv1.Certificate, error) {
	return CertificatesForRotation(cluster, scheme, false)
}

// CertificatesForRotation is Certificates with the root Certificate of a
// self-CA EtcdCluster signed by the bootstrap Issuer while rotating is false
// and by the EtcdCluster's own CA Issuer while rotating is true: a new CA is
// signed by the old one, chained under it. The root always rotates its
// private key on re-issuance.
func CertificatesForRotation(cluster *etcdv1alpha1.EtcdCluster, scheme *runtime.Scheme,
	rotating bool) ([]*certmanagerv1.Certificate, error) {
	issuer := clusterIssuerRef(cluster)
	var certificates []*certmanagerv1.Certificate
	if cluster.Spec.CA == nil || cluster.Spec.CA.IssuerRef == nil {
		rootIssuer := cmmeta.IssuerReference{Name: cluster.Name + bootstrapSuffix, Kind: issuerKind, Group: issuerGroup}
		if rotating {
			rootIssuer = cmmeta.IssuerReference{Name: cluster.Name + caRotatingSuffix, Kind: issuerKind, Group: issuerGroup}
		}
		certificates = append(certificates, newCertificate(cluster, cluster.Name+caSuffix, rootIssuer, certmanagerv1.CertificateSpec{
			IsCA:       true,
			CommonName: "etcd:" + cluster.Name + ":ca",
			Duration:   &metav1.Duration{Duration: clusterCADuration},
			Usages: []certmanagerv1.KeyUsage{
				certmanagerv1.UsageServerAuth, certmanagerv1.UsageClientAuth, certmanagerv1.UsageCertSign, certmanagerv1.UsageCRLSign,
			},
			PrivateKey: &certmanagerv1.CertificatePrivateKey{RotationPolicy: certmanagerv1.RotationPolicyAlways},
		}))
	}
	certificates = append(certificates,
		newCertificate(cluster, cluster.Name+adminSuffix, issuer, certmanagerv1.CertificateSpec{
			CommonName: etcdv1alpha1.EtcdAdminUser, Usages: []certmanagerv1.KeyUsage{certmanagerv1.UsageClientAuth}}))
	for _, certificate := range certificates {
		if err := own(cluster, certificate, scheme); err != nil {
			return nil, fmt.Errorf("the Certificate %s: %w", certificate.Name, err)
		}
	}
	return certificates, nil
}

// clusterIssuerRef returns the Issuer that signs the certificates of the
// cluster and of its members: the one spec.ca.issuerRef names, or the CA
// Issuer the operator built from its own root.
func clusterIssuerRef(cluster *etcdv1alpha1.EtcdCluster) cmmeta.IssuerReference {
	if cluster.Spec.CA != nil && cluster.Spec.CA.IssuerRef != nil {
		return cmmeta.IssuerReference{Name: cluster.Spec.CA.IssuerRef.Name, Kind: issuerKind, Group: issuerGroup}
	}
	return cmmeta.IssuerReference{Name: cluster.Name + caSuffix, Kind: issuerKind, Group: issuerGroup}
}

// MemberCertificates returns the Certificates of a member: the peer
// certificate it shows the other members and the server certificate it
// serves with. Both are issued by the Issuer of the cluster into Secrets
// named after the member and owned by it: they go with the member.
func MemberCertificates(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	scheme *runtime.Scheme) ([]*certmanagerv1.Certificate, error) {
	issuer := clusterIssuerRef(cluster)
	domain := peerDomain(cluster)
	// A member is reached by the other members and by the operator on its
	// name under the peer Service; clients reach it by its name too.
	memberDNS := []string{
		member.Name, member.Name + "." + peerServiceName(cluster),
		member.Name + "." + domain, member.Name + "." + domain + ".cluster.local",
	}
	peerAndServer := []certmanagerv1.KeyUsage{certmanagerv1.UsageServerAuth, certmanagerv1.UsageClientAuth}
	clientDomain := clientServiceName(cluster) + "." + cluster.Namespace + ".svc"
	certificates := []*certmanagerv1.Certificate{
		newMemberCertificate(cluster, member, member.Name+peerSuffix, issuer, certmanagerv1.CertificateSpec{
			CommonName: member.Name, DNSNames: append(slices.Clone(memberDNS), "localhost"),
			IPAddresses: []string{"127.0.0.1"}, Usages: peerAndServer}),
		newMemberCertificate(cluster, member, member.Name+serverSuffix, issuer, certmanagerv1.CertificateSpec{
			CommonName: member.Name,
			DNSNames: append(slices.Clone(memberDNS),
				clientServiceName(cluster), clientDomain, clientDomain+".cluster.local", "localhost"),
			IPAddresses: []string{"127.0.0.1"}, Usages: peerAndServer}),
	}
	for _, certificate := range certificates {
		if err := own(member, certificate, scheme); err != nil {
			return nil, fmt.Errorf("the Certificate %s: %w", certificate.Name, err)
		}
	}
	return certificates, nil
}

// newMemberCertificate returns the Certificate of a member called name,
// issued by issuer into the Secret of the same name, labelled for the member.
func newMemberCertificate(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember,
	name string, issuer cmmeta.IssuerReference, spec certmanagerv1.CertificateSpec) *certmanagerv1.Certificate {
	spec.SecretName, spec.IssuerRef = name, issuer
	labels := map[string]string{
		etcdv1alpha1.EtcdClusterLabel: cluster.Name,
		etcdv1alpha1.EtcdMemberLabel:  member.Name,
	}
	spec.SecretTemplate = &certmanagerv1.CertificateSecretTemplate{Labels: maps.Clone(labels)}
	return &certmanagerv1.Certificate{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace, Labels: labels},
		Spec:       spec,
	}
}

// newCertificate returns the Certificate called name, issued by issuer into
// the Secret of the same name. The Secret carries the label of the
// EtcdCluster as well: cert-manager copies the template onto the Secret, and
// nothing else of the Certificate.
func newCertificate(cluster *etcdv1alpha1.EtcdCluster, name string, issuer cmmeta.IssuerReference,
	spec certmanagerv1.CertificateSpec) *certmanagerv1.Certificate {
	spec.SecretName, spec.IssuerRef = name, issuer
	spec.SecretTemplate = &certmanagerv1.CertificateSecretTemplate{
		Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
	}
	return &certmanagerv1.Certificate{ObjectMeta: objectMeta(cluster, name), Spec: spec}
}
