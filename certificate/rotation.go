package certificate

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"slices"
	"strings"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	certificatesv1 "k8s.io/api/certificates/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// The decisions a CA rotation makes, as pure functions of certificates and
// time: which CAs a trust point holds, whether a certificate was issued by a
// CA, when a CA is due for rotation, which Nodes have had a kubelet
// certificate issued since the rotation started, and how cert-manager is
// asked to re-issue a Certificate.

// ParseCertificates returns the X.509 certificates in pem, in the order they
// are written. Bytes that hold no certificate are an error: a trust point
// must never be built from something that is not a certificate.
func ParseCertificates(data []byte) ([]*x509.Certificate, error) {
	var certificates []*x509.Certificate
	for len(data) > 0 {
		block, rest := pem.Decode(data)
		if block == nil {
			if len(bytes.TrimSpace(data)) == 0 {
				break
			}
			return nil, fmt.Errorf("the data holds no PEM block")
		}
		data = rest
		if block.Type != "CERTIFICATE" {
			continue
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parsing a certificate: %w", err)
		}
		certificates = append(certificates, certificate)
	}
	return certificates, nil
}

// EncodeCertificate returns cert as PEM, in the one form every bundle this
// package builds uses.
func EncodeCertificate(cert *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
}

// EncodeCertificates returns certs as PEM, in order.
func EncodeCertificates(certs []*x509.Certificate) []byte {
	var out []byte
	for _, cert := range certs {
		out = append(out, EncodeCertificate(cert)...)
	}
	return out
}

// FirstCertificate returns the first certificate in data, which is the leaf
// of a chain and the certificate a Secret's tls.crt is about.
func FirstCertificate(data []byte) (*x509.Certificate, error) {
	certificates, err := ParseCertificates(data)
	if err != nil {
		return nil, err
	}
	if len(certificates) == 0 {
		return nil, fmt.Errorf("the data holds no certificate")
	}
	return certificates[0], nil
}

// SameCertificate reports whether a and b are the same certificate.
func SameCertificate(a, b *x509.Certificate) bool {
	return a != nil && b != nil && bytes.Equal(a.Raw, b.Raw)
}

// SignedBy reports whether child carries a signature parent made: the direct
// issuer of a certificate, not a certificate further up its chain.
func SignedBy(child, parent *x509.Certificate) bool {
	return child != nil && parent != nil && !SameCertificate(child, parent) && child.CheckSignatureFrom(parent) == nil
}

// PreviousCA returns a CA in existing that signed the active CA, or one of
// the CAs in the active CA's chain, and whether there is one. The active bytes
// may hold a chain: the first certificate is the active CA and the rest are
// the ancestors cert-manager wrote with it. A CA that the trust point already
// holds is the old CA of a rotation in progress; none means the active CA is
// what the trust point was built from, or that no CA it trusts signed it.
func PreviousCA(existing, activeChain []byte) (*x509.Certificate, bool, error) {
	active, err := ParseCertificates(activeChain)
	if err != nil {
		return nil, false, fmt.Errorf("reading the active CA: %w", err)
	}
	if len(active) == 0 {
		return nil, false, fmt.Errorf("the data holds no certificate")
	}
	trusted, err := ParseCertificates(existing)
	if err != nil {
		return nil, false, fmt.Errorf("reading the trusted CAs: %w", err)
	}
	for _, candidate := range trusted {
		for _, certificate := range active {
			if SignedBy(certificate, candidate) {
				return candidate, true, nil
			}
		}
	}
	return nil, false, nil
}

// TrustBundle returns the trust anchors of a CA that is rotating, from the
// anchors the trust point holds now (existing) and the active CA chain
// (active; its first certificate is the active CA).
//
// While keepPrevious is true and the active CA is a new one signed by a CA
// the trust point holds (directly or through the active chain), the result
// holds every CA already in existing plus the whole active chain, so a leaf
// signed by any earlier CA and one signed by the newest CA both verify. Once
// keepPrevious is false, the active CA alone is the trust anchor. When the
// active CA is not signed by anything existing (no rotation observed), the
// active CA alone is returned as before.
func TrustBundle(existing, active []byte, keepPrevious bool) (bundle []byte, issued bool, err error) {
	_, issued, err = PreviousCA(existing, active)
	if err != nil {
		return nil, false, err
	}
	activeChain, err := ParseCertificates(active)
	if err != nil {
		return nil, false, fmt.Errorf("reading the active CA: %w", err)
	}
	if len(activeChain) == 0 {
		return nil, false, fmt.Errorf("the data holds no certificate")
	}
	if !keepPrevious || !issued {
		return EncodeCertificate(activeChain[0]), issued, nil
	}
	trusted, err := ParseCertificates(existing)
	if err != nil {
		return nil, false, fmt.Errorf("reading the trusted CAs: %w", err)
	}
	kept := make([]*x509.Certificate, 0, len(trusted)+len(activeChain))
	for _, candidate := range trusted {
		kept = appendUniqueCertificate(kept, candidate)
	}
	for _, candidate := range activeChain {
		kept = appendUniqueCertificate(kept, candidate)
	}
	return EncodeCertificates(kept), true, nil
}

func appendUniqueCertificate(certificates []*x509.Certificate, candidate *x509.Certificate) []*x509.Certificate {
	if slices.ContainsFunc(certificates, func(existing *x509.Certificate) bool { return SameCertificate(existing, candidate) }) {
		return certificates
	}
	return append(certificates, candidate)
}

// Contains reports whether data holds cert.
func Contains(data []byte, cert *x509.Certificate) bool {
	certificates, err := ParseCertificates(data)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(certificates, func(candidate *x509.Certificate) bool { return SameCertificate(candidate, cert) })
}

// IssuedBy reports whether the first certificate in certificate is signed by
// the first certificate in ca.
func IssuedBy(certificate, ca []byte) (bool, error) {
	leaf, err := FirstCertificate(certificate)
	if err != nil {
		return false, fmt.Errorf("reading the certificate: %w", err)
	}
	issuer, err := FirstCertificate(ca)
	if err != nil {
		return false, fmt.Errorf("reading the CA: %w", err)
	}
	return SignedBy(leaf, issuer), nil
}

// RotationDue reports whether a CA that expires at notAfter has to be rotated
// at now, rotateBefore before its expiry.
func RotationDue(notAfter time.Time, rotateBefore time.Duration, now time.Time) bool {
	return !now.Before(notAfter.Add(-rotateBefore))
}

// KubeletNode returns the name of the Node a kubelet client certificate
// signing request belongs to, when it is one this rotation may count: its
// signer is the kubelet client signer, it carries a certificate issued at or
// after startedAt, and, when ca is given, that certificate is signed by the
// CA the rotation moved to. The kubelet CSR signer backdates a certificate's
// NotBefore (by five minutes in Kubernetes) and sets its NotAfter to the
// signing time plus the signing duration, so the certificate was issued at
// NotAfter less lifetime - NotBefore would mark a certificate signed right
// after startedAt as older than the rotation. A zero lifetime falls back to
// NotBefore.
func KubeletNode(csr *certificatesv1.CertificateSigningRequest, startedAt time.Time, ca []byte, lifetime time.Duration) (string, bool) {
	if csr == nil || csr.Spec.SignerName != certificatesv1.KubeAPIServerClientKubeletSignerName || len(csr.Status.Certificate) == 0 {
		return "", false
	}
	certificate, err := FirstCertificate(csr.Status.Certificate)
	if err != nil {
		return "", false
	}
	issuedAt := certificate.NotBefore
	if lifetime > 0 {
		issuedAt = certificate.NotAfter.Add(-lifetime)
	}
	if issuedAt.Before(startedAt) {
		return "", false
	}
	if len(ca) > 0 {
		issuer, err := FirstCertificate(ca)
		if err != nil || !SignedBy(certificate, issuer) {
			return "", false
		}
	}
	name := strings.TrimPrefix(csr.Spec.Username, "system:node:")
	if name == csr.Spec.Username {
		name = strings.TrimPrefix(certificate.Subject.CommonName, "system:node:")
		if name == certificate.Subject.CommonName {
			return "", false
		}
	}
	if name == "" {
		return "", false
	}
	return name, true
}

// PendingNodes returns the Nodes that have not had a kubelet client
// certificate issued since startedAt, in the order of their names. ca, when
// given, is the CA the rotation moved to: only certificates it signed count.
// lifetime is the signing duration the kubelet certificates were issued with.
func PendingNodes(nodes []string, csrs []certificatesv1.CertificateSigningRequest, startedAt time.Time, ca []byte, lifetime time.Duration) []string {
	if len(nodes) == 0 {
		return nil
	}
	done := map[string]bool{}
	for i := range csrs {
		if name, ok := KubeletNode(&csrs[i], startedAt, ca, lifetime); ok {
			done[name] = true
		}
	}
	pending := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if !done[node] {
			pending = append(pending, node)
		}
	}
	slices.Sort(pending)
	if len(pending) == 0 {
		return nil
	}
	return pending
}

// MarkIssuing sets the Issuing condition cert-manager reacts to on
// certificate, as `kubectl cert-manager renew` does, and reports whether it
// changed anything. A Certificate that is already issuing is left alone.
func MarkIssuing(certificate *certmanagerv1.Certificate, now time.Time) bool {
	for _, condition := range certificate.Status.Conditions {
		if condition.Type == certmanagerv1.CertificateConditionIssuing && condition.Status == cmmeta.ConditionTrue {
			return false
		}
	}
	issuing := certmanagerv1.CertificateCondition{
		Type:               certmanagerv1.CertificateConditionIssuing,
		Status:             cmmeta.ConditionTrue,
		Reason:             "ManuallyTriggered",
		Message:            "Certificate re-issuance manually triggered",
		ObservedGeneration: certificate.Generation,
		LastTransitionTime: ptr.To(metav1.NewTime(now.UTC())),
	}
	replaced := false
	for i := range certificate.Status.Conditions {
		if certificate.Status.Conditions[i].Type == issuing.Type {
			certificate.Status.Conditions[i] = issuing
			replaced = true
			break
		}
	}
	if !replaced {
		certificate.Status.Conditions = append(certificate.Status.Conditions, issuing)
	}
	return true
}

// NeedsIssuance reports whether a Certificate may be asked to re-issue now:
// it is not issuing, and its last issuance did not fail. A failed issuance is
// left to cert-manager's own backoff.
func NeedsIssuance(certificate *certmanagerv1.Certificate) bool {
	if state, _ := StateOf(certificate); state == Failed {
		return false
	}
	for _, condition := range certificate.Status.Conditions {
		if condition.Type == certmanagerv1.CertificateConditionIssuing && condition.Status == cmmeta.ConditionTrue {
			return false
		}
	}
	return true
}
