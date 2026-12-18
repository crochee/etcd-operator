package certificate

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	certificatesv1 "k8s.io/api/certificates/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The CA rotation decisions are pure: what a trust bundle holds, whether a
// certificate was issued by a CA, when a CA is due for rotation, and which
// Nodes have had a kubelet certificate issued since a rotation started.

type testKey struct{ *ecdsa.PrivateKey }

func newTestKey(t *testing.T) testKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), crand.Reader)
	if err != nil {
		t.Fatalf("generating a key: %v", err)
	}
	return testKey{key}
}

func (k testKey) ca(t *testing.T, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, serial int64, notBefore time.Time) *x509.Certificate {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "kcm:test:ca"},
		NotBefore:             notBefore,
		NotAfter:              notBefore.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	signer, signerKey := template, k.PrivateKey
	if parent != nil {
		signer, signerKey = parent, parentKey
	}
	der, err := x509.CreateCertificate(crand.Reader, template, signer, &k.PublicKey, signerKey)
	if err != nil {
		t.Fatalf("signing a CA: %v", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing a CA: %v", err)
	}
	return certificate
}

func (k testKey) leaf(t *testing.T, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, serial int64, notBefore time.Time, commonName string) *x509.Certificate {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    notBefore,
		NotAfter:     notBefore.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(crand.Reader, template, parent, &k.PublicKey, parentKey)
	if err != nil {
		t.Fatalf("signing a leaf: %v", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing a leaf: %v", err)
	}
	return certificate
}

// leafBetween signs a leaf that lives from notBefore to notAfter: a kubelet
// certificate, whose signer backdates NotBefore and sets NotAfter to the
// signing time plus the signing duration.
func (k testKey) leafBetween(t *testing.T, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, serial int64, notBefore, notAfter time.Time, commonName string) *x509.Certificate {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(crand.Reader, template, parent, &k.PublicKey, parentKey)
	if err != nil {
		t.Fatalf("signing a leaf: %v", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing a leaf: %v", err)
	}
	return certificate
}

func pemOf(t *testing.T, certificates ...*x509.Certificate) []byte {
	t.Helper()
	var out strings.Builder
	for _, certificate := range certificates {
		if err := pem.Encode(&out, &pem.Block{Type: "CERTIFICATE", Bytes: certificate.Raw}); err != nil {
			t.Fatalf("encoding a certificate: %v", err)
		}
	}
	return []byte(out.String())
}

func TestTrustBundleKeepsTheOldCAWhileOverlapping(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	oldKey, newKey := newTestKey(t), newTestKey(t)
	old := oldKey.ca(t, nil, nil, 1, now)
	fresh := newKey.ca(t, old, oldKey.PrivateKey, 2, now.Add(time.Minute))

	// The Secret of the Cluster CA still holds the old CA and the CA it was
	// replaced by: the new CA is signed by the old one.
	bundle, issued, err := TrustBundle(pemOf(t, old), pemOf(t, fresh), true)
	if err != nil {
		t.Fatalf("building the overlapping trust bundle: %v", err)
	}
	if !issued {
		t.Fatal("a CA signed by the trusted CA must be reported as a new CA")
	}
	certificates, err := ParseCertificates(bundle)
	if err != nil {
		t.Fatalf("parsing the bundle: %v", err)
	}
	if len(certificates) != 2 || !SameCertificate(certificates[0], old) || !SameCertificate(certificates[1], fresh) {
		t.Fatalf("the overlapping bundle should hold the old CA and then the new one, it holds %d certificates", len(certificates))
	}

	// Complete: the old root is retired and the new CA is the only trust anchor.
	bundle, _, err = TrustBundle(pemOf(t, old), pemOf(t, fresh), false)
	if err != nil {
		t.Fatalf("building the new-only trust bundle: %v", err)
	}
	certificates, err = ParseCertificates(bundle)
	if err != nil {
		t.Fatalf("parsing the new-only bundle: %v", err)
	}
	if len(certificates) != 1 || !SameCertificate(certificates[0], fresh) {
		t.Fatalf("the new-only bundle should hold the new CA alone, it holds %d certificates", len(certificates))
	}
}

func TestTrustBundleKeepsEveryOldCAAndTheWholeNewChain(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	oldKey, midKey, newKey := newTestKey(t), newTestKey(t), newTestKey(t)
	old := oldKey.ca(t, nil, nil, 1, now)
	mid := midKey.ca(t, old, oldKey.PrivateKey, 2, now.Add(time.Minute))
	fresh := newKey.ca(t, mid, midKey.PrivateKey, 3, now.Add(2*time.Minute))
	leafKey := newTestKey(t)
	oldLeaf := leafKey.leaf(t, old, oldKey.PrivateKey, 4, now, "system:node:worker-0")
	newLeaf := leafKey.leaf(t, fresh, newKey.PrivateKey, 5, now, "system:node:worker-1")

	// The stored bundle has only CA1; the active Secret holds the chain
	// CA3+CA2 (CA3 signed by CA2 signed by CA1).
	bundle, issued, err := TrustBundle(pemOf(t, old), pemOf(t, fresh, mid), true)
	if err != nil {
		t.Fatalf("building the rotated trust bundle: %v", err)
	}
	if !issued {
		t.Fatal("a CA chained to an existing trust anchor must be reported as a new CA")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(bundle) {
		t.Fatalf("the trust bundle is not PEM: %s", bundle)
	}
	for name, leaf := range map[string]*x509.Certificate{"CA1-signed": oldLeaf, "CA3-signed": newLeaf} {
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, CurrentTime: now.Add(3 * time.Minute), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}}); err != nil {
			t.Errorf("the overlap trust bundle should verify a %s leaf, got %v", name, err)
		}
	}

	newOnly, _, err := TrustBundle(pemOf(t, old), pemOf(t, fresh, mid), false)
	if err != nil {
		t.Fatalf("building the new-only bundle: %v", err)
	}
	certificates, err := ParseCertificates(newOnly)
	if err != nil || len(certificates) != 1 || !SameCertificate(certificates[0], fresh) {
		t.Fatalf("the new-only bundle should hold CA3 alone, got %d certificates (%v)", len(certificates), err)
	}
}

func TestTrustBundleDoesNotSeeARotationInACASignedByNobodyItTrusts(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	oldKey, otherKey := newTestKey(t), newTestKey(t)
	old := oldKey.ca(t, nil, nil, 1, now)
	other := otherKey.ca(t, nil, nil, 2, now)

	bundle, issued, err := TrustBundle(pemOf(t, old), pemOf(t, other), true)
	if err != nil {
		t.Fatalf("building the trust bundle: %v", err)
	}
	if issued {
		t.Fatal("a CA nobody in the bundle signed must not be reported as a new CA")
	}
	certificates, err := ParseCertificates(bundle)
	if err != nil || len(certificates) != 1 || !SameCertificate(certificates[0], other) {
		t.Fatalf("the bundle should hold the active CA alone, got %d certificates (%v)", len(certificates), err)
	}
}

func TestIssuedByAndRotationDue(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	caKey, leafKey, otherKey := newTestKey(t), newTestKey(t), newTestKey(t)
	ca := caKey.ca(t, nil, nil, 1, now)
	other := otherKey.ca(t, nil, nil, 2, now)
	leaf := leafKey.leaf(t, ca, caKey.PrivateKey, 3, now, "system:node:worker-0")
	foreign := leafKey.leaf(t, other, otherKey.PrivateKey, 4, now, "system:node:worker-1")

	issued, err := IssuedBy(pemOf(t, leaf), pemOf(t, ca))
	if err != nil || !issued {
		t.Fatalf("a leaf signed by the CA should be issued by it, got %v (%v)", issued, err)
	}
	issued, err = IssuedBy(pemOf(t, foreign), pemOf(t, ca))
	if err != nil || issued {
		t.Fatalf("a leaf signed by another CA must not be issued by it, got %v (%v)", issued, err)
	}

	if RotationDue(ca.NotAfter, 365*24*time.Hour, now) {
		t.Error("a CA issued today is not due for rotation a year before its expiry")
	}
	if !RotationDue(ca.NotAfter, 365*24*time.Hour, ca.NotAfter.Add(-365*24*time.Hour)) {
		t.Error("a CA is due for rotation at rotateBefore before its expiry")
	}
	if !RotationDue(ca.NotAfter, 365*24*time.Hour, ca.NotAfter.Add(time.Second)) {
		t.Error("an expired CA is due for rotation")
	}
}

func csrFor(t *testing.T, node string, signer string, certificate []byte, username string) certificatesv1.CertificateSigningRequest {
	t.Helper()
	return certificatesv1.CertificateSigningRequest{
		Spec: certificatesv1.CertificateSigningRequestSpec{
			SignerName: signer,
			Username:   username,
		},
		Status: certificatesv1.CertificateSigningRequestStatus{Certificate: certificate},
	}
}

func TestPendingNodesCountsOnlyKubeletCertificatesIssuedAfterTheRotationStarted(t *testing.T) {
	started := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	lifetime := 10 * time.Minute
	caKey, leafKey, otherKey := newTestKey(t), newTestKey(t), newTestKey(t)
	ca := caKey.ca(t, nil, nil, 1, started.Add(-time.Hour))
	other := otherKey.ca(t, nil, nil, 2, started.Add(-time.Hour))
	// Signed a minute after the rotation started, with the five-minute
	// NotBefore backdate the kube-controller-manager applies: its NotBefore is
	// older than startedAt, its issuance is not.
	issuedAt := started.Add(time.Minute)
	fresh := leafKey.leafBetween(t, ca, caKey.PrivateKey, 3,
		issuedAt.Add(-5*time.Minute), issuedAt.Add(lifetime), "system:node:worker-0")
	// Signed a minute before the rotation started.
	before := started.Add(-time.Minute)
	stale := leafKey.leafBetween(t, ca, caKey.PrivateKey, 4,
		before.Add(-5*time.Minute), before.Add(lifetime), "system:node:worker-1")
	foreign := leafKey.leafBetween(t, other, otherKey.PrivateKey, 5,
		issuedAt.Add(-5*time.Minute), issuedAt.Add(lifetime), "system:node:worker-1")
	csrs := []certificatesv1.CertificateSigningRequest{
		csrFor(t, "worker-0", certificatesv1.KubeAPIServerClientKubeletSignerName, pemOf(t, fresh), "system:node:worker-0"),
		// Signed before the rotation started: the node has not renewed yet.
		csrFor(t, "worker-1", certificatesv1.KubeAPIServerClientKubeletSignerName, pemOf(t, stale), "system:node:worker-1"),
		// A certificate of another signer never counts.
		csrFor(t, "worker-1", certificatesv1.KubeAPIServerClientSignerName, pemOf(t, fresh), "system:node:worker-1"),
		// A certificate of another CA never counts.
		csrFor(t, "worker-1", certificatesv1.KubeAPIServerClientKubeletSignerName, pemOf(t, foreign), "system:node:worker-1"),
	}
	pending := PendingNodes([]string{"worker-1", "worker-0"}, csrs, started, pemOf(t, ca), lifetime)
	if len(pending) != 1 || pending[0] != "worker-1" {
		t.Fatalf("only worker-1 should still wait, got %v", pending)
	}
	if pending := PendingNodes(nil, csrs, started, nil, lifetime); pending != nil {
		t.Fatalf("a Cluster without Nodes waits for none, got %v", pending)
	}
}

func TestMarkIssuingAsksCertManagerOnce(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	certificate := &certmanagerv1.Certificate{ObjectMeta: metav1.ObjectMeta{Generation: 3}}
	if !MarkIssuing(certificate, now) {
		t.Fatal("a Certificate that is not issuing should be asked to issue")
	}
	condition := certificate.Status.Conditions[0]
	if condition.Type != certmanagerv1.CertificateConditionIssuing || condition.Status != cmmeta.ConditionTrue ||
		condition.Reason != "ManuallyTriggered" || condition.ObservedGeneration != 3 || condition.LastTransitionTime == nil {
		t.Fatalf("the Issuing condition cert-manager reacts to is %+v", condition)
	}
	if MarkIssuing(certificate, now) {
		t.Fatal("a Certificate that is already issuing must not be asked again")
	}
	if !NeedsIssuance(&certmanagerv1.Certificate{}) {
		t.Fatal("a Certificate with no Issuing condition should be asked to issue")
	}
	if NeedsIssuance(certificate) {
		t.Fatal("a Certificate whose issuance is under way must not be asked again")
	}
	failed := &certmanagerv1.Certificate{Status: certmanagerv1.CertificateStatus{Conditions: []certmanagerv1.CertificateCondition{{
		Type: certmanagerv1.CertificateConditionIssuing, Status: cmmeta.ConditionFalse, Reason: "Failed",
	}}}}
	if NeedsIssuance(failed) {
		t.Fatal("a Certificate whose issuance failed must be left to cert-manager's own backoff")
	}
}
