package etcd

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// confirmedMissCount reads etcd_operator_confirmed_misses_total off a
// registry the confirmed-miss metric is registered on: the counter is the
// process's, so a test reads how much it moved.
func confirmedMissCount(t *testing.T) float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	if err := registerConfirmedMissMetricsOn(reg); err != nil {
		t.Fatalf("registering the confirmed-miss metric: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gathering the registry: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "etcd_operator_confirmed_misses_total" {
			continue
		}
		total := 0.0
		for _, metric := range family.GetMetric() {
			total += metric.GetCounter().GetValue()
		}
		return total
	}
	return 0
}

// The Secrets cert-manager issues are read through the cache scoped to the
// cluster label, which cannot tell a Secret that is not there from one that
// is not the cluster's. Once cert-manager has issued the Certificate the
// Secret is there, so a pass that does not find it in the cache confirms
// straight from the API server, and says what is in the way instead of
// waiting for a Secret that will never come. Before the Certificate is
// issued there is nothing to confirm: the wait is cert-manager's.
func TestAMissOfTheScopedCacheIsConfirmedOnceTheCertificateIsIssued(t *testing.T) {
	const clusterName = "east"
	admin := clusterName + adminSuffix
	unlabelled := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: admin}}
	labelled := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: admin,
		Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: clusterName}}}
	for _, tc := range []struct {
		name        string
		issued      bool
		secret      *corev1.Secret // nil: cert-manager's Secret is not there
		wantPhase   etcdv1alpha1.EtcdClusterPhase
		wantReason  string
		wantMessage string
		wantSecrets int
		wantReads   int64
	}{
		{
			name: "a Secret in the cache is read from it", issued: true, secret: labelled,
			wantSecrets: 1, wantReads: 0,
		},
		{
			name: "a Secret without the cluster label is in the way", issued: true, secret: unlabelled,
			wantPhase: etcdv1alpha1.EtcdClusterPhaseFailed, wantReason: etcdv1alpha1.ReasonEtcdObjectConflict,
			wantMessage: admin, wantReads: 1,
		},
		{
			name: "a Secret cert-manager has not written is waited for", issued: true, secret: nil,
			wantPhase: etcdv1alpha1.EtcdClusterPhaseProvisioning, wantReason: etcdv1alpha1.ReasonEtcdCertificatesPending,
			wantMessage: admin, wantReads: 1,
		},
		{
			name: "a Secret in the way of a Certificate that is not issued is not looked for", issued: false, secret: unlabelled,
			wantPhase: etcdv1alpha1.EtcdClusterPhaseProvisioning, wantReason: etcdv1alpha1.ReasonEtcdCertificatesPending,
			wantMessage: admin, wantReads: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			real, err := client.NewWithWatch(controlPlane(t), client.Options{Scheme: etcdScheme})
			if err != nil {
				t.Fatalf("creating the client: %v", err)
			}
			namespace := newNamespace(t, real)
			// The API reader of the manager, and what it is asked for.
			var directReads atomic.Int64
			direct := interceptor.NewClient(real, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
					opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Secret); ok {
						directReads.Add(1)
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			// The cache scoped by CacheOptions: it holds the Secrets that carry
			// the cluster label, whatever its value, and none of the others.
			scoped := interceptor.NewClient(real, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object,
					opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Secret); !ok {
						return c.Get(ctx, key, obj, opts...)
					}
					probe := &corev1.Secret{}
					if err := c.Get(ctx, key, probe, opts...); err != nil {
						return err
					}
					if probe.Labels[etcdv1alpha1.EtcdClusterLabel] == "" {
						return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, key.Name)
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})

			cluster := &etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{
				Name: clusterName, Namespace: namespace, UID: types.UID("cluster-uid"),
			}}
			certificates, err := CertificatesForRotation(cluster, etcdScheme, false)
			if err != nil {
				t.Fatalf("the Certificates of the cluster: %v", err)
			}
			for _, certificate := range certificates {
				if err := real.Create(ctx, certificate); err != nil {
					t.Fatalf("creating the Certificate %s: %v", certificate.Name, err)
				}
				if !tc.issued {
					continue
				}
				certificate.Status.Conditions = []certmanagerv1.CertificateCondition{{
					Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue}}
				if err := real.Status().Update(ctx, certificate); err != nil {
					t.Fatalf("cert-manager issuing the Certificate %s: %v", certificate.Name, err)
				}
			}
			if tc.secret != nil {
				secret := tc.secret.DeepCopy()
				secret.Namespace = namespace
				secret.Data = newTestCA(t).data()
				if err := real.Create(ctx, secret); err != nil {
					t.Fatalf("creating the Secret %s: %v", secret.Name, err)
				}
			}

			r := &EtcdClusterReconciler{Options: Options{
				Client: scoped, PKI: scoped, APIReader: direct, Scheme: etcdScheme}}
			missesBefore := confirmedMissCount(t)
			secrets, s, err := r.issued(ctx, cluster, &etcdv1alpha1.EtcdClusterStatus{}, false)
			if err != nil {
				t.Fatalf("the pass ended over an error: %v", err)
			}
			if len(secrets) != tc.wantSecrets {
				t.Errorf("the pass returns %d Secrets, want %d", len(secrets), tc.wantSecrets)
			}
			if s.phase != tc.wantPhase || s.reason != tc.wantReason {
				t.Errorf("the pass reports phase %q reason %q (%s), want phase %q reason %q",
					s.phase, s.reason, s.message, tc.wantPhase, tc.wantReason)
			}
			if !strings.Contains(s.message, tc.wantMessage) {
				t.Errorf("the message %q does not name %s", s.message, tc.wantMessage)
			}
			if got := directReads.Load(); got != tc.wantReads {
				t.Errorf("the pass read %d Secrets straight from the API server, want %d", got, tc.wantReads)
			}
			if got := confirmedMissCount(t) - missesBefore; got != float64(tc.wantReads) {
				t.Errorf("the pass counted %v confirmed misses, want %d", got, tc.wantReads)
			}
		})
	}
}
