package etcd

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	certstate "github.com/crochee/etcd-operator/certificate"
)

func mustEtcdFirst(t *testing.T, data []byte) *x509.Certificate {
	t.Helper()
	certificate, err := certstate.FirstCertificate(data)
	if err != nil {
		t.Fatalf("reading the first certificate: %v", err)
	}
	return certificate
}

// The CA rotation of a self-CA EtcdCluster is judged from its state machine:
// Overlap (the new CA issued, old and new trusted, leaves re-issued), Waiting
// (every member runs the overlap bundle), Complete (the new CA alone, old
// root retired).

type etcdTestKey struct{ *ecdsa.PrivateKey }

func newEtcdTestKey(t *testing.T) etcdTestKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), crand.Reader)
	if err != nil {
		t.Fatalf("generating a key: %v", err)
	}
	return etcdTestKey{key}
}

func (k etcdTestKey) keyPEM(t *testing.T) []byte {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(k.PrivateKey)
	if err != nil {
		t.Fatalf("encoding a key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})
}

func (k etcdTestKey) ca(t *testing.T, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, serial int64, notBefore time.Time) *x509.Certificate {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "etcd:events:ca"},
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
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing a CA: %v", err)
	}
	return cert
}

func (k etcdTestKey) leaf(t *testing.T, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, serial int64, notBefore time.Time, commonName string) *x509.Certificate {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    notBefore,
		NotAfter:     notBefore.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(crand.Reader, template, parent, &k.PublicKey, parentKey)
	if err != nil {
		t.Fatalf("signing a leaf: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing a leaf: %v", err)
	}
	return cert
}

func etcdCertPEM(cert *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
}

func (h *harness) etcdSecret(cluster *etcdv1alpha1.EtcdCluster, name string, data map[string][]byte) {
	h.t.Helper()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Data: data,
	}
	if err := h.client.Create(context.Background(), secret); err != nil {
		h.t.Fatalf("creating Secret %s/%s: %v", cluster.Namespace, name, err)
	}
}

func (h *harness) replaceEtcdSecret(cluster *etcdv1alpha1.EtcdCluster, name string, data map[string][]byte) {
	h.t.Helper()
	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: name}
	if err := h.client.Get(context.Background(), key, secret); err != nil {
		h.t.Fatalf("reading Secret %s: %v", key, err)
	}
	secret.Data = data
	if err := h.client.Update(context.Background(), secret); err != nil {
		h.t.Fatalf("updating Secret %s: %v", key, err)
	}
}

func (h *harness) etcdStatus(cluster *etcdv1alpha1.EtcdCluster, mutate func(*etcdv1alpha1.EtcdClusterStatus)) {
	h.t.Helper()
	current := h.storedCluster(cluster.Namespace, cluster.Name)
	mutate(&current.Status)
	if err := h.client.Status().Update(context.Background(), current); err != nil {
		h.t.Fatalf("updating the status of EtcdCluster %s: %v", cluster.Name, err)
	}
}

func etcdConditionTrue(cluster *etcdv1alpha1.EtcdCluster, conditionType, reason string) metav1.Condition {
	return metav1.Condition{
		Type: conditionType, Status: metav1.ConditionTrue, Reason: reason, Message: "ready",
		ObservedGeneration: cluster.Generation, LastTransitionTime: metav1.Now(),
	}
}

func TestEtcdClusterCARotationPhasesAndTrustBundle(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	h.reconciler.Now = func() time.Time { return now }
	cluster := h.createRotationCluster()

	oldKey, newKey := newEtcdTestKey(t), newEtcdTestKey(t)
	oldCA := oldKey.ca(t, nil, nil, 1, now.Add(-time.Hour))
	newCA := newKey.ca(t, oldCA, oldKey.PrivateKey, 2, now)
	oldPEM := etcdCertPEM(oldCA)
	newPEM := etcdCertPEM(newCA)
	h.etcdSecret(cluster, cluster.Name+caSuffix, map[string][]byte{
		"tls.crt": oldPEM, "tls.key": oldKey.keyPEM(t), "ca.crt": oldPEM,
	})
	leafSecrets := map[string]string{
		peerSuffix:   cluster.Name + "-0" + peerSuffix,
		serverSuffix: cluster.Name + "-0" + serverSuffix,
		adminSuffix:  cluster.Name + adminSuffix,
	}
	leafPEM := map[string][]byte{}
	for i, role := range []string{peerSuffix, serverSuffix, adminSuffix} {
		name := leafSecrets[role]
		leaf := oldKey.leaf(t, oldCA, oldKey.PrivateKey, int64(10+i), now.Add(-time.Hour), name)
		data := map[string][]byte{"tls.crt": etcdCertPEM(leaf), "tls.key": []byte("leaf-key"), "ca.crt": oldPEM}
		leafPEM[role] = data["tls.crt"]
		h.etcdSecret(cluster, name, data)
	}
	initialBundle, err := TrustedCAConfigMapWithOwn(cluster, etcdScheme, []byte(string(oldPEM)+"\n"), oldPEM)
	if err != nil {
		t.Fatalf("building the trusted CA ConfigMap: %v", err)
	}
	if err := h.client.Create(ctx, initialBundle); err != nil {
		t.Fatalf("creating the trusted CA ConfigMap: %v", err)
	}
	h.etcdStatus(cluster, func(status *etcdv1alpha1.EtcdClusterStatus) {
		status.CA = &etcdv1alpha1.EtcdCAStatus{IssuerRef: etcdv1alpha1.EtcdIssuerRef{Name: cluster.Name + caSuffix}}
		status.Conditions = []metav1.Condition{etcdConditionTrue(cluster, etcdv1alpha1.ConditionReady, etcdv1alpha1.ReasonEtcdMembersReady)}
	})

	// Start the rotation with the one-shot annotation.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Annotations = map[string]string{etcdv1alpha1.RotateCAAnnotation: "true"}
	if err := h.client.Update(ctx, cluster); err != nil {
		t.Fatalf("annotating the EtcdCluster: %v", err)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	state, err := h.reconciler.etcdCARotationState(ctx, cluster, now)
	if err != nil {
		t.Fatalf("deciding the rotation: %v", err)
	}
	if state.phase != etcdv1alpha1.CARotationPhaseOverlap || state.triggerRoot || !state.keepOld || !state.rotating {
		t.Fatalf("the annotation should start Overlap and let the issuerRef change trigger the root, got %+v", state)
	}
	if err := h.reconciler.ensureCARotationSigner(ctx, cluster, state); err != nil {
		t.Fatalf("freezing the old CA for the rotating issuer: %v", err)
	}
	signer, err := h.reconciler.pkiGetSecret(ctx, cluster.Namespace, cluster.Name+caRotatingSuffix)
	if err != nil || signer == nil || !certstate.SameCertificate(mustEtcdFirst(t, signer.Data["tls.crt"]), oldCA) {
		t.Fatalf("the rotating signer Secret should hold the frozen old CA, signer %v, err %v", signer, err)
	}
	applyEtcdCARotation(&cluster.Status, cluster, state)
	if err := h.client.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("recording Overlap: %v", err)
	}

	// The next pass clears the annotation.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	state, err = h.reconciler.etcdCARotationState(ctx, cluster, now)
	if err != nil {
		t.Fatalf("deciding the rotation: %v", err)
	}
	if !state.clearAnnotation {
		t.Error("the rotate-ca annotation should be cleared once the rotation is recorded")
	}
	if err := h.reconciler.clearEtcdRotateCAAnnotation(ctx, cluster); err != nil {
		t.Fatalf("clearing the annotation: %v", err)
	}
	if _, ok := h.storedCluster(cluster.Namespace, cluster.Name).Annotations[etcdv1alpha1.RotateCAAnnotation]; ok {
		t.Error("the rotate-ca annotation should be gone")
	}

	// The new CA is issued signed by the old one: tls.crt is the new CA,
	// ca.crt the old root.
	h.replaceEtcdSecret(cluster, cluster.Name+caSuffix, map[string][]byte{
		"tls.crt": newPEM, "tls.key": newKey.keyPEM(t), "ca.crt": oldPEM,
	})
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	state, err = h.reconciler.etcdCARotationState(ctx, cluster, now)
	if err != nil {
		t.Fatalf("deciding the rotation after the new CA: %v", err)
	}
	if state.phase != etcdv1alpha1.CARotationPhaseOverlap || state.triggerRoot || len(state.triggerLeaves) != 0 || !state.keepOld {
		t.Fatalf("with the new CA issued Overlap should wait for the trust bundle before triggering leaves, got %+v", state)
	}
	if err := h.reconciler.ensureCARotationSigner(ctx, cluster, state); err != nil {
		t.Fatalf("keeping the frozen signer while the new CA is issued: %v", err)
	}
	signer, err = h.reconciler.pkiGetSecret(ctx, cluster.Namespace, cluster.Name+caRotatingSuffix)
	if err != nil || signer == nil || !certstate.SameCertificate(mustEtcdFirst(t, signer.Data["tls.crt"]), oldCA) {
		t.Fatalf("the rotating signer Secret must stay frozen at the old CA, signer %v, err %v", signer, err)
	}
	data, err := h.reconciler.ensureTrustBundle(ctx, cluster, nil, state.activeChain, state.keepOld, leafPEM[serverSuffix])
	if err != nil {
		t.Fatalf("writing the overlapping trust bundle: %v", err)
	}
	own, _ := certstate.ParseCertificates([]byte(data[etcdv1alpha1.EtcdOwnCAKey]))
	if len(own) != 2 || !certstate.SameCertificate(own[0], oldCA) || !certstate.SameCertificate(own[1], newCA) {
		t.Fatalf("the overlapping own CA should hold old then new, got %d certificates", len(own))
	}
	// The trust ConfigMap changed, so the members must roll it before leaves
	// are re-issued.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Status.Conditions = []metav1.Condition{etcdConditionTrue(cluster, etcdv1alpha1.ConditionReady, etcdv1alpha1.ReasonEtcdMemberRolling)}
	cluster.Status.Conditions[0].Status = metav1.ConditionFalse
	if err := h.client.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("recording the trust roll: %v", err)
	}
	state, err = h.reconciler.etcdCARotationState(ctx, h.storedCluster(cluster.Namespace, cluster.Name), now)
	if err != nil {
		t.Fatalf("deciding the rotation during the trust roll: %v", err)
	}
	if len(state.triggerLeaves) != 0 {
		t.Fatalf("leaves must not be re-issued while the trust bundle is rolling, got %v", state.triggerLeaves)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Status.Conditions = []metav1.Condition{etcdConditionTrue(cluster, etcdv1alpha1.ConditionReady, etcdv1alpha1.ReasonEtcdMembersReady)}
	if err := h.client.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("recording the trust roll ready: %v", err)
	}
	state, err = h.reconciler.etcdCARotationState(ctx, h.storedCluster(cluster.Namespace, cluster.Name), now)
	if err != nil {
		t.Fatalf("deciding the rotation after the trust roll: %v", err)
	}
	if state.phase != etcdv1alpha1.CARotationPhaseOverlap || len(state.triggerLeaves) != 3 {
		t.Fatalf("once the old+new trust rolled, the three leaf Certificates should be triggered, got %+v", state)
	}

	// The three leaves are re-issued by the new CA; Overlap moves to Waiting.
	for i, role := range []string{peerSuffix, serverSuffix, adminSuffix} {
		name := leafSecrets[role]
		leaf := newKey.leaf(t, newCA, newKey.PrivateKey, int64(20+i), now, name)
		data := map[string][]byte{"tls.crt": etcdCertPEM(leaf), "tls.key": []byte("leaf-key"), "ca.crt": oldPEM}
		leafPEM[role] = data["tls.crt"]
		h.replaceEtcdSecret(cluster, name, data)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	state, err = h.reconciler.etcdCARotationState(ctx, cluster, now)
	if err != nil {
		t.Fatalf("deciding the rotation with the leaves re-issued: %v", err)
	}
	if state.phase != etcdv1alpha1.CARotationPhaseWaiting || state.triggerRoot || len(state.triggerLeaves) > 0 || !state.keepOld {
		t.Fatalf("re-issued leaves should move Overlap to Waiting keeping the old CA, got %+v", state)
	}
	applyEtcdCARotation(&cluster.Status, cluster, state)
	if err := h.client.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("recording Waiting: %v", err)
	}

	// The overlap bundle rolls every member: once the members run it (Ready
	// True in the stored status), the trust switches to the new CA alone.
	state, err = h.reconciler.etcdCARotationState(ctx, h.storedCluster(cluster.Namespace, cluster.Name), now)
	if err != nil {
		t.Fatalf("deciding the rotation while Waiting: %v", err)
	}
	if state.phase != etcdv1alpha1.CARotationPhaseWaiting || state.keepOld {
		t.Fatalf("a Ready cluster waiting with the old CA still trusted should retire it now, got %+v", state)
	}
	data, err = h.reconciler.ensureTrustBundle(ctx, cluster, nil, state.activeChain, state.keepOld, leafPEM[serverSuffix])
	if err != nil {
		t.Fatalf("writing the new-only trust bundle: %v", err)
	}
	own, _ = certstate.ParseCertificates([]byte(data[etcdv1alpha1.EtcdOwnCAKey]))
	if len(own) != 1 || !certstate.SameCertificate(own[0], newCA) {
		t.Fatalf("the new-only own CA should hold the new CA alone, got %d certificates", len(own))
	}
	// The new-only bundle did not roll the members yet.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Status.Conditions = []metav1.Condition{etcdConditionTrue(cluster, etcdv1alpha1.ConditionReady, etcdv1alpha1.ReasonEtcdMemberRolling)}
	cluster.Status.Conditions[0].Status = metav1.ConditionFalse
	if err := h.client.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("recording the member roll: %v", err)
	}
	state, err = h.reconciler.etcdCARotationState(ctx, h.storedCluster(cluster.Namespace, cluster.Name), now)
	if err != nil {
		t.Fatalf("deciding the rotation during the new-only roll: %v", err)
	}
	if state.phase != etcdv1alpha1.CARotationPhaseWaiting || state.keepOld {
		t.Fatalf("the rotation should wait for the new-only roll, got %+v", state)
	}
	// The members run the new-only bundle now: Complete.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Status.Conditions = []metav1.Condition{etcdConditionTrue(cluster, etcdv1alpha1.ConditionReady, etcdv1alpha1.ReasonEtcdMembersReady)}
	if err := h.client.Status().Update(ctx, cluster); err != nil {
		t.Fatalf("recording the Ready members: %v", err)
	}
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	state, err = h.reconciler.etcdCARotationState(ctx, cluster, now)
	if err != nil {
		t.Fatalf("deciding the Complete rotation: %v", err)
	}
	if state.phase != etcdv1alpha1.CARotationPhaseComplete || !state.hasRotation || state.keepOld || state.triggerRoot || len(state.triggerLeaves) > 0 {
		t.Fatalf("the rolled new-only bundle should Complete the rotation, got %+v", state)
	}
	if err := h.reconciler.ensureCARotationSigner(ctx, cluster, state); err != nil {
		t.Fatalf("retiring the old CA key at Complete: %v", err)
	}
	signer, err = h.reconciler.pkiGetSecret(ctx, cluster.Namespace, cluster.Name+caRotatingSuffix)
	if err != nil || signer == nil || !certstate.SameCertificate(mustEtcdFirst(t, signer.Data["tls.crt"]), newCA) {
		t.Fatalf("the rotating signer Secret should move to the new CA at Complete, signer %v, err %v", signer, err)
	}
	applyEtcdCARotation(&cluster.Status, cluster, state)
	condition := etcdCARotatedCondition(cluster.Status, cluster.Generation, metav1.NewTime(now))
	if condition.Status != metav1.ConditionTrue || condition.Reason != etcdv1alpha1.ReasonCARotated {
		t.Fatalf("CARotated after Complete is %+v", condition)
	}
	// A settled Complete rotation triggers nothing.
	state, err = h.reconciler.etcdCARotationState(ctx, cluster, now)
	if err != nil {
		t.Fatalf("deciding the settled rotation: %v", err)
	}
	if state.phase != etcdv1alpha1.CARotationPhaseComplete || state.triggerRoot || len(state.triggerLeaves) > 0 || state.clearAnnotation {
		t.Fatalf("a Complete rotation should be settled, got %+v", state)
	}
}

// createRotationCluster creates a namespace and an EtcdCluster without
// issuing its certificates: the rotation test writes the CA Secrets itself.
func (h *harness) createRotationCluster() *etcdv1alpha1.EtcdCluster {
	h.t.Helper()
	namespace := newNamespace(h.t, h.client)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: objectName(h.t), Namespace: namespace},
		Spec:       testClusterSpec(),
	}
	cluster.Spec.Version = "3.7.0"
	if err := h.client.Create(context.Background(), cluster); err != nil {
		h.t.Fatalf("creating EtcdCluster %s/%s: %v", namespace, cluster.Name, err)
	}
	// One member stands for the leaves: the rotation checks the peer and
	// server certificates of every member.
	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: cluster.Name + "-0", Namespace: namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: mustTemplate(h.t, cluster)},
	}
	if err := h.client.Create(context.Background(), member); err != nil {
		h.t.Fatalf("creating EtcdMember %s/%s: %v", namespace, member.Name, err)
	}
	return h.storedCluster(namespace, cluster.Name)
}
