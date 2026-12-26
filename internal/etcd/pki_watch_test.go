package etcd

import (
	"context"
	"crypto/ecdsa"
	"crypto/x509"
	"fmt"
	"maps"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The PKI objects of a cluster and of its members are what a forming cluster
// waits for: cert-manager issues the Secrets of the Certificates the
// operator writes, and until they are there the cluster pass and the member
// pass come back every five seconds for another look. These tests are the
// rules by which the watches of those objects wake a pass, and the two
// passes that must not wait for their next look.

// TestClusterPKIUpdates is the rule of the cluster controller: an event of a
// PKI object of the cluster itself (the cluster label and no member label)
// wakes it; an update that changed nothing a pass reads does not, and neither
// does the PKI of a member.
func TestClusterPKIUpdates(t *testing.T) {
	clusterLabels := map[string]string{etcdv1alpha1.EtcdClusterLabel: "east"}
	memberLabels := map[string]string{etcdv1alpha1.EtcdClusterLabel: "east", etcdv1alpha1.EtcdMemberLabel: "east-0"}
	secret := func(labels map[string]string, data string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "east-admin", Namespace: "ns", Labels: labels},
			Data: map[string][]byte{"tls.crt": []byte(data)}}
	}
	certificate := func(labels map[string]string) *certmanagerv1.Certificate {
		return &certmanagerv1.Certificate{ObjectMeta: metav1.ObjectMeta{Name: "east-admin", Namespace: "ns",
			Labels: labels, Generation: 1}}
	}
	issued := certificate(clusterLabels)
	issued.Status.Conditions = []certmanagerv1.CertificateCondition{{Type: certmanagerv1.CertificateConditionReady,
		Status: cmmeta.ConditionTrue}}
	renewed := issued.DeepCopy()
	revision := 2
	renewed.Status.Revision = &revision
	renewed.Status.NotAfter = &metav1.Time{Time: time.Now().Add(time.Hour)}
	failed := issued.DeepCopy()
	failed.Status.Conditions = []certmanagerv1.CertificateCondition{{Type: certmanagerv1.CertificateConditionIssuing,
		Status: cmmeta.ConditionFalse, Reason: "Failed", Message: "the request was denied"}}
	changed := certificate(clusterLabels)
	changed.Generation = 2

	for _, tc := range []struct {
		name   string
		kind   string
		old    client.Object
		object client.Object
		want   bool
	}{
		{"a Secret of the cluster is issued", "create", nil, secret(clusterLabels, "one"), true},
		{"a Certificate of the cluster is created", "create", nil, certificate(clusterLabels), true},
		{"a Secret of a member is issued", "create", nil, secret(memberLabels, "one"), false},
		{"a Secret of a user is created", "create", nil, secret(nil, "one"), false},
		{"a Secret of the cluster is deleted", "delete", nil, secret(clusterLabels, "one"), true},
		{"a Secret of a member is deleted", "delete", nil, secret(memberLabels, "one"), false},
		{"a Secret of the cluster is listed again", "generic", nil, secret(clusterLabels, "one"), true},
		{"a Secret of a member is listed again", "generic", nil, secret(memberLabels, "one"), false},
		{"a Secret is rewritten with the same data", "update", secret(clusterLabels, "one"), secret(clusterLabels, "one"), false},
		{"a Secret is renewed", "update", secret(clusterLabels, "one"), secret(clusterLabels, "two"), true},
		{"a Secret is relabelled", "update", secret(clusterLabels, "one"),
			secret(map[string]string{etcdv1alpha1.EtcdClusterLabel: "east", "extra": "x"}, "one"), true},
		{"a Secret of the cluster becomes a member's", "update", secret(clusterLabels, "one"), secret(memberLabels, "one"), false},
		{"a Certificate is renewed", "update", issued, renewed, false},
		{"a Certificate fails", "update", issued, failed, true},
		{"a Certificate is rewritten", "update", certificate(clusterLabels), changed, true},
		{"a Certificate of a member is created", "create", nil, certificate(memberLabels), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got bool
			switch tc.kind {
			case "create":
				got = clusterPKIUpdates().Create(event.CreateEvent{Object: tc.object})
			case "delete":
				got = clusterPKIUpdates().Delete(event.DeleteEvent{Object: tc.object})
			case "generic":
				got = clusterPKIUpdates().Generic(event.GenericEvent{Object: tc.object})
			case "update":
				got = clusterPKIUpdates().Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.object})
			}
			if got != tc.want {
				t.Errorf("the cluster controller %s: got %v, want %v", wakeWord(got), got, tc.want)
			}
		})
	}
}

// TestMemberPKIUpdates is the rule of the member controller: an event of a
// PKI object that carries the label of its member wakes it, an update that
// changed nothing a pass reads does not, and the PKI of the cluster alone
// is not a member's.
func TestMemberPKIUpdates(t *testing.T) {
	clusterLabels := map[string]string{etcdv1alpha1.EtcdClusterLabel: "east"}
	memberLabels := map[string]string{etcdv1alpha1.EtcdClusterLabel: "east", etcdv1alpha1.EtcdMemberLabel: "east-0"}
	secret := func(labels map[string]string, data string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "east-0-peer", Namespace: "ns", Labels: labels},
			Data: map[string][]byte{"tls.crt": []byte(data)}}
	}
	certificate := func(labels map[string]string) *certmanagerv1.Certificate {
		return &certmanagerv1.Certificate{ObjectMeta: metav1.ObjectMeta{Name: "east-0-peer", Namespace: "ns",
			Labels: labels, Generation: 1}}
	}
	for _, tc := range []struct {
		name   string
		kind   string
		old    client.Object
		object client.Object
		want   bool
	}{
		{"a Secret of the member is issued", "create", nil, secret(memberLabels, "one"), true},
		{"a Certificate of the member is created", "create", nil, certificate(memberLabels), true},
		{"a Secret of the cluster is issued", "create", nil, secret(clusterLabels, "one"), false},
		{"a Secret of a user is created", "create", nil, secret(nil, "one"), false},
		{"a Secret of the member is deleted", "delete", nil, secret(memberLabels, "one"), true},
		{"a Secret of the member is listed again", "generic", nil, secret(memberLabels, "one"), true},
		{"a Secret is rewritten with the same data", "update", secret(memberLabels, "one"), secret(memberLabels, "one"), false},
		{"a Secret is renewed", "update", secret(memberLabels, "one"), secret(memberLabels, "two"), true},
		{"a Certificate is rewritten", "update", certificate(memberLabels), certificate(memberLabels), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got bool
			switch tc.kind {
			case "create":
				got = memberPKIUpdates().Create(event.CreateEvent{Object: tc.object})
			case "delete":
				got = memberPKIUpdates().Delete(event.DeleteEvent{Object: tc.object})
			case "generic":
				got = memberPKIUpdates().Generic(event.GenericEvent{Object: tc.object})
			case "update":
				got = memberPKIUpdates().Update(event.UpdateEvent{ObjectOld: tc.old, ObjectNew: tc.object})
			}
			if got != tc.want {
				t.Errorf("the member controller %s: got %v, want %v", wakeWord(got), got, tc.want)
			}
		})
	}
}

// wakeWord says what a predicate answered, for a failure message.
func wakeWord(woken bool) string {
	if woken {
		return "is woken"
	}
	return "is left alone"
}

// TestMemberOfLabel maps the PKI objects of a member to the member their
// label names, and nothing else.
func TestMemberOfLabel(t *testing.T) {
	labelled := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "east-0-peer", Namespace: "ns",
		Labels: map[string]string{etcdv1alpha1.EtcdMemberLabel: "east-0"}}}
	want := []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "east-0"}}}
	if got := memberOfLabel(context.Background(), labelled); len(got) != 1 || got[0] != want[0] {
		t.Errorf("the Secret of east-0 maps to %v, want %v", got, want)
	}
	clusterOnly := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "east-admin", Namespace: "ns",
		Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "east"}}}
	if got := memberOfLabel(context.Background(), clusterOnly); got != nil {
		t.Errorf("a Secret of the cluster alone maps to %v, want nothing", got)
	}
}

// TestAClusterWaitingForItsCertificatesIsWokenByTheSecret: a cluster whose
// pass reported that cert-manager has not issued its certificates comes back
// in five seconds. The Secret of a member is not its business, and the
// Secret of its own admin certificate wakes it: the seed member is created
// at once.
func TestAClusterWaitingForItsCertificatesIsWokenByTheSecret(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	ctx := t.Context()
	ca := newTestCA(t)
	const name = "woken"
	cluster := newClusterUnstructured(t, namespace, name, fmt.Sprintf(`{"version": %q, "replicas": 1}`, fleetEtcdVersion))
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating EtcdCluster %s: %v", name, err)
	}
	startWatches(t, namespace)

	// The pass has run and come back: it reported that it waits for the
	// certificates, and its next look is five seconds away.
	admin := waitForCertificate(t, c, namespace, name+adminSuffix)
	waitForCertificatesPending(t, c, namespace, name)
	// The events of the Certificates that pass wrote have reached the
	// cluster controller, which is quiet again.
	awaitQuietCluster(t, 300*time.Millisecond)

	// A Secret of a member carries the cluster label too, and is not the
	// cluster's: no pass of the cluster comes of it in the second that
	// follows.
	before := readReconcileCounts(t)["etcdcluster"]
	memberSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name + "-0" + peerSuffix, Namespace: namespace,
		Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: name, etcdv1alpha1.EtcdMemberLabel: name + "-0"}},
		Data: ca.data()}
	if err := c.Create(ctx, memberSecret); err != nil {
		t.Fatalf("issuing the Secret of a member: %v", err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, time.Second, true,
		func(context.Context) (bool, error) {
			return readReconcileCounts(t)["etcdcluster"] != before, nil
		}); err == nil {
		t.Errorf("the Secret of a member woke the cluster controller")
	}

	// cert-manager issues the Secret of the cluster's own certificate.
	ca.issue(ctx, c, admin)
	// The seed member is created by the pass the Secret wakes; without the
	// watch that pass comes with the requeue, five seconds after the last.
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 2500*time.Millisecond, true,
		func(ctx context.Context) (bool, error) {
			err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name + "-0"}, &etcdv1alpha1.EtcdMember{})
			return err == nil, client.IgnoreNotFound(err)
		}); err != nil {
		t.Fatalf("the cluster was not woken by the Secret of its admin certificate: %v", err)
	}
}

// TestAMemberWaitingForItsCertificatesIsWokenByTheSecret: a member whose
// pass found no certificate Secret comes back in five seconds. The Secrets
// cert-manager issues for its peer and server certificates wake it: the Pod
// of the seed starts at once.
func TestAMemberWaitingForItsCertificatesIsWokenByTheSecret(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	ctx := t.Context()
	ca := newTestCA(t)
	const name = "woken-member"
	cluster := newClusterUnstructured(t, namespace, name, fmt.Sprintf(`{"version": %q, "replicas": 1}`, fleetEtcdVersion))
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating EtcdCluster %s: %v", name, err)
	}
	startWatches(t, namespace)

	// cert-manager issues the Secrets of the cluster's own certificates as
	// they appear, until the member waits for its own: its pass created the
	// two Certificates and came back for another look in five seconds.
	var peer, server *certmanagerv1.Certificate
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			var list certmanagerv1.CertificateList
			if err := c.List(ctx, &list, client.InNamespace(namespace)); err != nil {
				return false, err
			}
			for i := range list.Items {
				certificate := &list.Items[i]
				if certificate.Spec.SecretTemplate == nil ||
					certificate.Spec.SecretTemplate.Labels[etcdv1alpha1.EtcdMemberLabel] == "" {
					ca.issue(ctx, c, certificate)
					continue
				}
				switch certificate.Name {
				case name + "-0" + peerSuffix:
					peer = certificate.DeepCopy()
				case name + "-0" + serverSuffix:
					server = certificate.DeepCopy()
				}
			}
			return peer != nil && server != nil, nil
		}); err != nil {
		t.Fatalf("the member never waited for its certificates: %v", err)
	}

	ca.issue(ctx, c, peer)
	ca.issue(ctx, c, server)
	// The Pod of the seed starts in the pass the Secrets wake; without the
	// watch that pass comes with the requeue, five seconds after the last.
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 2500*time.Millisecond, true,
		func(ctx context.Context) (bool, error) {
			err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name + "-0"}, &corev1.Pod{})
			return err == nil, client.IgnoreNotFound(err)
		}); err != nil {
		t.Fatalf("the member was not woken by the Secrets of its certificates: %v", err)
	}
}

// startWatches runs the three controllers of a manager over namespace, each
// answering etcd from a protocol of its own, until the test ends.
func startWatches(t *testing.T, namespace string) {
	t.Helper()
	protocol := newFakeProtocol()
	startManagerWithCache(t, controlPlane(t), fleetCacheOptions(t, namespace), func(mgr ctrl.Manager) error {
		return SetupWithManager(mgr, Options{Client: mgr.GetClient(), Dial: protocol.dial,
			Recorder: events.NewFakeRecorder(128), SnapshotAgentImage: testSnapshotAgentImage})
	})
}

// waitForCertificate returns the Certificate called name once a pass of the
// cluster created it.
func waitForCertificate(t *testing.T, c client.Client, namespace, name string) *certmanagerv1.Certificate {
	t.Helper()
	var certificate certmanagerv1.Certificate
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &certificate)
			return err == nil, client.IgnoreNotFound(err)
		}); err != nil {
		t.Fatalf("the Certificate %s was never created: %v", name, err)
	}
	return &certificate
}

// awaitQuietCluster waits until no pass of the cluster controller has run
// for quiet: what the last pass wrote has reached it, and nothing else wakes
// it.
func awaitQuietCluster(t *testing.T, quiet time.Duration) {
	t.Helper()
	var passes float64 = -1
	since := time.Now()
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 10*time.Second, true,
		func(context.Context) (bool, error) {
			if now := readReconcileCounts(t)["etcdcluster"]; now != passes {
				passes, since = now, time.Now()
				return false, nil
			}
			return time.Since(since) >= quiet, nil
		}); err != nil {
		t.Fatalf("the cluster controller never went quiet: %v", err)
	}
}

// waitForCertificatesPending waits for the pass that found the certificates
// of the cluster unissued to have reported it: the pass is over, and its
// next one is a requeue away.
func waitForCertificatesPending(t *testing.T, c client.Client, namespace, name string) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(t.Context(), 20*time.Millisecond, 30*time.Second, true,
		func(ctx context.Context) (bool, error) {
			var cluster etcdv1alpha1.EtcdCluster
			if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &cluster); err != nil {
				return false, err
			}
			condition := meta.FindStatusCondition(cluster.Status.Conditions, etcdv1alpha1.ConditionReady)
			return condition != nil && condition.Reason == etcdv1alpha1.ReasonEtcdCertificatesPending, nil
		}); err != nil {
		t.Fatalf("the cluster never reported that it waits for its certificates: %v", err)
	}
}

// testCA signs what cert-manager issues in these tests: a Secret for every
// Certificate, named by its spec.secretName and labelled by its
// secretTemplate, the way cert-manager writes it.
type testCA struct {
	t      *testing.T
	root   *x509.Certificate
	key    *ecdsa.PrivateKey
	serial int64
	now    time.Time
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	now := time.Now().Add(-time.Hour)
	key := newEtcdTestKey(t)
	return &testCA{t: t, root: key.ca(t, nil, nil, 1, now), key: key.PrivateKey, now: now}
}

// data returns the data of a Secret cert-manager issues: the CA, and a leaf
// it signed.
func (ca *testCA) data() map[string][]byte {
	ca.t.Helper()
	ca.serial++
	leafKey := newEtcdTestKey(ca.t)
	leaf := leafKey.leaf(ca.t, ca.root, ca.key, ca.serial, ca.now, "etcd")
	return map[string][]byte{"ca.crt": etcdCertPEM(ca.root), "tls.crt": etcdCertPEM(leaf), "tls.key": leafKey.keyPEM(ca.t)}
}

// issue writes the Secret of certificate, unless it is there already.
func (ca *testCA) issue(ctx context.Context, c client.Client, certificate *certmanagerv1.Certificate) {
	ca.t.Helper()
	key := client.ObjectKey{Namespace: certificate.Namespace, Name: certificate.Spec.SecretName}
	if err := c.Get(ctx, key, &corev1.Secret{}); err == nil {
		return
	} else if !apierrors.IsNotFound(err) {
		ca.t.Fatalf("reading the Secret %s: %v", key, err)
	}
	var labels map[string]string
	if certificate.Spec.SecretTemplate != nil {
		labels = maps.Clone(certificate.Spec.SecretTemplate.Labels)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: labels},
		Data: ca.data()}
	if err := c.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
		ca.t.Fatalf("issuing the Secret %s: %v", key, err)
	}
}
