package etcd

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// An EtcdCluster that signs with an Issuer of its user converges to Ready with
// the client of the manager as its PKI client: the Issuer spec.ca.issuerRef
// names and the CA Secret that Issuer signs with are the user's own, carry no
// cluster label and sit in no cache scoped by CacheOptions, so the operator
// reads them through the API reader of the manager, while the Certificates it
// creates and the Secrets cert-manager issues for them (secretTemplate carries
// the cluster label) are read from the cache. cert-manager, kubelet and etcd
// stand in here as they do in the harness, on a real manager.
func TestAClusterSigningWithAnIssuerOfItsUserConvergesFromTheCache(t *testing.T) {
	const issuerName = "user-issuer"
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	ctx := t.Context()
	now := time.Now().Add(-time.Hour)

	// The CA of the user: a Secret and a CA Issuer over it, labelled by
	// nobody but their author.
	userCA := newEtcdTestKey(t)
	userRoot := userCA.ca(t, nil, nil, 1, now)
	if err := c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "user-ca", Namespace: namespace},
		Data: map[string][]byte{"tls.crt": etcdCertPEM(userRoot), "tls.key": userCA.keyPEM(t)}}); err != nil {
		t.Fatalf("creating the CA Secret of the user: %v", err)
	}
	if err := c.Create(ctx, &certmanagerv1.Issuer{
		ObjectMeta: metav1.ObjectMeta{Name: issuerName, Namespace: namespace},
		Spec:       certmanagerv1.IssuerSpec{IssuerConfig: certmanagerv1.IssuerConfig{CA: &certmanagerv1.CAIssuer{SecretName: "user-ca"}}},
	}); err != nil {
		t.Fatalf("creating the Issuer of the user: %v", err)
	}
	// A cluster of one member, signing with that Issuer.
	cluster := newClusterUnstructured(t, namespace, "east", fmt.Sprintf(
		`{"version": %q, "replicas": 1, "ca": {"issuerRef": {"name": %q}}}`, fleetEtcdVersion, issuerName))
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating EtcdCluster %s/%s: %v", namespace, cluster.GetName(), err)
	}
	protocol := newFakeProtocol()
	var serial int64
	// standIn plays cert-manager, kubelet and etcd between the passes of the
	// manager, and reports whether the cluster is Ready.
	standIn := func(ctx context.Context) (bool, error) {
		var certificates certmanagerv1.CertificateList
		if err := c.List(ctx, &certificates, client.InNamespace(namespace)); err != nil {
			return false, fmt.Errorf("listing the Certificates: %w", err)
		}
		for i := range certificates.Items {
			certificate := &certificates.Items[i]
			key := client.ObjectKey{Namespace: namespace, Name: certificate.Spec.SecretName}
			switch err := c.Get(ctx, key, &corev1.Secret{}); {
			case err == nil:
				continue
			case !apierrors.IsNotFound(err):
				return false, fmt.Errorf("reading the Secret %s: %w", key, err)
			}
			// As cert-manager does: the Secret named by the Certificate,
			// labelled by its secretTemplate, signed by the Issuer.
			serial++
			leafKey := newEtcdTestKey(t)
			leaf := leafKey.leaf(t, userRoot, userCA.PrivateKey, serial, now, certificate.Spec.CommonName)
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
				Name: key.Name, Namespace: namespace, Labels: maps.Clone(certificate.Spec.SecretTemplate.Labels),
			}, Data: map[string][]byte{"ca.crt": etcdCertPEM(userRoot), "tls.crt": etcdCertPEM(leaf), "tls.key": leafKey.keyPEM(t)}}
			if err := c.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
				return false, fmt.Errorf("issuing the Secret %s: %w", key, err)
			}
		}
		stored := &etcdv1alpha1.EtcdCluster{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
			return false, fmt.Errorf("reading the EtcdCluster: %w", err)
		}
		var pods corev1.PodList
		if err := c.List(ctx, &pods, client.InNamespace(namespace)); err != nil {
			return false, fmt.Errorf("listing the Pods: %w", err)
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			if !pod.DeletionTimestamp.IsZero() {
				continue
			}
			if pod.Status.Phase != corev1.PodRunning {
				pod.Status.Phase = corev1.PodRunning
				if err := c.Status().Update(ctx, pod); err != nil {
					return false, fmt.Errorf("starting the Pod %s: %w", pod.Name, err)
				}
			}
			// A member with a running Pod answers as a Ready voter.
			protocol.mu.Lock()
			if !containsMember(protocol.members, pod.Name) {
				protocol.members = append(protocol.members, Member{
					ID: uint64(2000 + len(protocol.members)), Name: pod.Name,
					PeerURL: PeerURL(stored, pod.Name), ClientURL: ClientURL(stored, pod.Name),
					Ready: true, Version: fleetEtcdVersion, Leader: len(protocol.members) == 0,
				})
				protocol.clusterID = 1
			}
			protocol.mu.Unlock()
		}
		condition := meta.FindStatusCondition(stored.Status.Conditions, etcdv1alpha1.ConditionReady)
		return condition != nil && condition.Status == metav1.ConditionTrue, nil
	}
	startManagerWithCache(t, testCfg, fleetCacheOptions(t, namespace), func(mgr ctrl.Manager) error {
		return SetupWithManager(mgr, Options{Client: mgr.GetClient(), Dial: protocol.dial,
			Recorder: events.NewFakeRecorder(128), SnapshotAgentImage: testSnapshotAgentImage})
	})
	// The passes come back every 5 seconds while certificates are issued
	// and the Pod comes up: nothing watches a Secret for them.
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 6*barrierTimeout, true, standIn); err != nil {
		stored := &etcdv1alpha1.EtcdCluster{}
		_ = c.Get(ctx, client.ObjectKeyFromObject(cluster), stored)
		t.Fatalf("the cluster signing with the Issuer of its user never became Ready: %v; status %+v", err, stored.Status)
	}
}

// containsMember reports whether the members list the one called name.
func containsMember(members []Member, name string) bool {
	for _, member := range members {
		if member.Name == name {
			return true
		}
	}
	return false
}
