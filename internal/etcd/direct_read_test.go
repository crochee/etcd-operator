package etcd

import (
	"context"
	"slices"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The tests of this file stand where the harness cannot: it gives its
// reconcilers one direct client as Client, PKI and APIReader, so a read
// moved from the API reader back to PKI passes the whole suite. Here PKI
// does not see the object an irreversible decision is about, as the cache of
// a host may not, while the API reader does: the decision must still be
// taken on what the API server holds.

// A delete is not undone: the Secrets of an EtcdCluster going are read
// straight from the API server before they go. A PKI client that holds
// none of them, a cache scoped by a label the Secrets lost or behind on
// them, must not keep the private keys of the cluster behind.
func TestClusterDeletionReadsItsSecretsStraightFromTheAPIServer(t *testing.T) {
	ctx := context.Background()
	real := newDirectClient(t, interceptor.Funcs{})
	namespace := newNamespace(t, real)

	// An EtcdCluster on its way out, held by the finalizer of the operator
	// alone.
	if err := real.Create(ctx, newClusterUnstructured(t, namespace, "east", `{"version": "3.7.0", "replicas": 0}`)); err != nil {
		t.Fatalf("creating EtcdCluster east: %v", err)
	}
	cluster := &etcdv1alpha1.EtcdCluster{}
	key := client.ObjectKey{Namespace: namespace, Name: "east"}
	if err := real.Get(ctx, key, cluster); err != nil {
		t.Fatalf("reading EtcdCluster east: %v", err)
	}
	if _, err := ensureFinalizer(ctx, real, cluster, etcdv1alpha1.EtcdClusterFinalizer); err != nil {
		t.Fatalf("adding the finalizer: %v", err)
	}
	if err := real.Delete(ctx, cluster); err != nil {
		t.Fatalf("deleting EtcdCluster east: %v", err)
	}
	if err := real.Get(ctx, key, cluster); err != nil {
		t.Fatalf("reading EtcdCluster east back: %v", err)
	}
	if cluster.DeletionTimestamp.IsZero() {
		t.Fatal("the EtcdCluster should be on its way out, held by its finalizer")
	}

	// The Secrets of the cluster's PKI, as the operator and cert-manager
	// leave them: carrying the private keys, labelled for the cluster.
	secrets := make([]client.Object, 0, 2)
	for _, suffix := range []string{caSuffix, adminSuffix} {
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name: "east" + suffix, Namespace: namespace, Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: "east"},
		}, Data: map[string][]byte{"tls.key": []byte("the private key")}}
		if err := real.Create(ctx, secret); err != nil {
			t.Fatalf("creating Secret %s: %v", secret.Name, err)
		}
		secrets = append(secrets, secret)
	}
	// The PKI client holds none of them; its writes reach the API server.
	pki := interceptor.NewClient(real, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok {
				return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	reconciler := &EtcdClusterReconciler{Options: Options{Client: real, PKI: pki, APIReader: real, Scheme: etcdScheme}}

	if _, err := reconciler.reconcileDeletion(ctx, cluster, nil); err != nil {
		t.Fatalf("reconciling the deletion of EtcdCluster east: %v", err)
	}
	for _, object := range secrets {
		stored := object.DeepCopyObject().(client.Object)
		if err := real.Get(ctx, client.ObjectKeyFromObject(object), stored); !apierrors.IsNotFound(err) {
			t.Errorf("Secret %s should be deleted on what the API server holds of it, got %v", object.GetName(), err)
		}
	}
	if err := real.Get(ctx, key, &etcdv1alpha1.EtcdCluster{}); !apierrors.IsNotFound(err) {
		t.Errorf("the finalizer of EtcdCluster east should be released once its Secrets are gone, got %v", err)
	}
}

// The Certificates and Secrets of a member going are read the same way
// before they go: a member replaced at the same ordinal must not find a
// Certificate owned by the member it replaces, whatever the PKI client
// holds.
func TestMemberCleanupReadsItsPKIStraightFromTheAPIServer(t *testing.T) {
	ctx := context.Background()
	real := newDirectClient(t, interceptor.Funcs{})
	namespace := newNamespace(t, real)
	member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
		Name: "east-0", Namespace: namespace, UID: types.UID("member-uid"),
	}}

	objects := make([]client.Object, 0, 4)
	for _, suffix := range []string{peerSuffix, serverSuffix} {
		name := member.Name + suffix
		objects = append(objects,
			&certmanagerv1.Certificate{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
				Spec: certmanagerv1.CertificateSpec{SecretName: name,
					IssuerRef: cmmeta.IssuerReference{Name: "east-ca", Kind: "Issuer", Group: "cert-manager.io"}}},
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
				Data: map[string][]byte{"tls.key": []byte("the private key")}})
	}
	for _, object := range objects {
		if err := real.Create(ctx, object); err != nil {
			t.Fatalf("creating %T %s: %v", object, object.GetName(), err)
		}
	}
	// The PKI client holds none of them; its deletes reach the API server.
	pki := interceptor.NewClient(real, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			switch obj.(type) {
			case *corev1.Secret, *certmanagerv1.Certificate:
				return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	gone, err := deleteMemberData(ctx, real, pki, real, member)
	if err != nil {
		t.Fatalf("deleting the data of EtcdMember %s: %v", member.Name, err)
	}
	if gone {
		t.Fatal("the Certificates and the Secrets were there to delete: the member should not be gone yet")
	}
	for _, object := range objects {
		stored := object.DeepCopyObject().(client.Object)
		if err := real.Get(ctx, client.ObjectKeyFromObject(object), stored); !apierrors.IsNotFound(err) {
			t.Errorf("%T %s should be deleted on what the API server holds of it, got %v", object, object.GetName(), err)
		}
	}
	if gone, err = deleteMemberData(ctx, real, pki, real, member); err != nil || !gone {
		t.Errorf("with nothing left the member should be gone, got %t, %v", gone, err)
	}
}

// Asking cert-manager to re-issue is asked once, on the Certificate as the
// API server holds it: the patch carries the resourceVersion cert-manager
// left, and takes. A PKI client holding the Certificate as it was before
// cert-manager answered would patch against a resourceVersion the API server
// no longer knows, and conflict until it gives up.
func TestCertificateIssuanceIsAskedOnTheCertificateTheAPIServerHolds(t *testing.T) {
	ctx := context.Background()
	real := newDirectClient(t, interceptor.Funcs{})
	namespace := newNamespace(t, real)
	const name = "east-admin"
	key := client.ObjectKey{Namespace: namespace, Name: name}

	// The Certificate as the operator last saw it before it asked.
	stale := &certmanagerv1.Certificate{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: certmanagerv1.CertificateSpec{SecretName: name,
			IssuerRef: cmmeta.IssuerReference{Name: "east-ca", Kind: "Issuer", Group: "cert-manager.io"}}}
	if err := real.Create(ctx, stale); err != nil {
		t.Fatalf("creating Certificate %s: %v", name, err)
	}
	stale = stale.DeepCopy()
	// cert-manager answered: the Certificate is issued, at a resourceVersion
	// of its own.
	answered := &certmanagerv1.Certificate{}
	if err := real.Get(ctx, key, answered); err != nil {
		t.Fatalf("reading Certificate %s: %v", name, err)
	}
	answered.Status.Conditions = []certmanagerv1.CertificateCondition{{
		Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue, Reason: "Issued", Message: "Certificate is up to date",
	}}
	if err := real.Status().Update(ctx, answered); err != nil {
		t.Fatalf("cert-manager answering the issuance: %v", err)
	}
	if fresh := answered.ResourceVersion; fresh == stale.ResourceVersion {
		t.Fatal("test bug: the answer of cert-manager should have moved the resourceVersion")
	}

	// The resourceVersion of every patch the PKI client is asked for.
	var patched []string
	pki := interceptor.NewClient(real, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if certificate, ok := obj.(*certmanagerv1.Certificate); ok {
				*certificate = *stale.DeepCopy()
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			patched = append(patched, obj.GetResourceVersion())
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	reconciler := &EtcdClusterReconciler{Options: Options{
		Client: real, PKI: pki, APIReader: real, Scheme: etcdScheme,
		Now: func() time.Time { return time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC) },
	}}

	if err := reconciler.requestCertificateIssuance(ctx, namespace, name); err != nil {
		t.Fatalf("asking cert-manager to re-issue Certificate %s: %v", name, err)
	}
	if want := []string{answered.ResourceVersion}; !slices.Equal(patched, want) {
		t.Errorf("the re-issue should be asked once, at the resourceVersion the API server holds (%s): patched at %v",
			answered.ResourceVersion, patched)
	}
	stored := &certmanagerv1.Certificate{}
	if err := real.Get(ctx, key, stored); err != nil {
		t.Fatalf("reading Certificate %s: %v", name, err)
	}
	issuing := false
	for _, condition := range stored.Status.Conditions {
		issuing = issuing || (condition.Type == certmanagerv1.CertificateConditionIssuing && condition.Status == cmmeta.ConditionTrue)
	}
	if !issuing {
		t.Errorf("the Certificate the API server holds should be asked to re-issue, conditions %+v", stored.Status.Conditions)
	}

	// Asked again before cert-manager answered: the Certificate is issuing,
	// and nothing is patched.
	patched = nil
	if err := reconciler.requestCertificateIssuance(ctx, namespace, name); err != nil {
		t.Fatalf("asking cert-manager to re-issue again: %v", err)
	}
	if len(patched) != 0 {
		t.Errorf("a Certificate already asked should not be patched again, patched at %v", patched)
	}
}
