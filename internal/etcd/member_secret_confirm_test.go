package etcd

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The peer and server Secrets of a member are read through the same cache
// scoped to the cluster label as the Secrets of the cluster: it cannot tell a
// Secret that is not there from one that is not the cluster's. A member with
// no Pod to run whose Certificate cert-manager issued, and whose Secret the
// cache does not hold, has that confirmed straight from the API server once,
// before the cluster blames the member for not coming up. Before the
// Certificate is issued there is nothing to confirm.
func TestAMemberSecretMissingFromTheScopedCacheIsConfirmedOnceTheCertificateIsIssued(t *testing.T) {
	const clusterName = "east"
	const memberName = clusterName + "-1"
	peer := memberName + peerSuffix
	server := memberName + serverSuffix
	// The server Secret is the cluster's in every case: the peer Secret is
	// the one each case puts somewhere else, so the count of direct reads
	// is the peer's alone.
	inTheCache := func(name string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: clusterName}}}
	}
	inTheWay := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: peer}}
	for _, tc := range []struct {
		name        string
		issued      bool
		secret      *corev1.Secret // nil: cert-manager's Secret is not there
		wantPhase   etcdv1alpha1.EtcdClusterPhase
		wantReason  string
		wantMessage []string
		wantReads   int64
	}{
		{
			name: "a Secret in the cache is read from it", issued: true, secret: inTheCache(peer),
			wantReads: 0,
		},
		{
			name: "a Secret without the cluster label is in the way", issued: true, secret: inTheWay,
			wantPhase: etcdv1alpha1.EtcdClusterPhaseFailed, wantReason: etcdv1alpha1.ReasonEtcdObjectConflict,
			wantMessage: []string{peer, memberName, etcdv1alpha1.EtcdClusterLabel, clusterName}, wantReads: 1,
		},
		{
			name: "a Secret cert-manager has not written is waited for", issued: true, secret: nil,
			wantReads: 1,
		},
		{
			name: "a Secret in the way of a Certificate that is not issued is not looked for", issued: false, secret: inTheWay,
			wantReads: 0,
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
			member := &etcdv1alpha1.EtcdMember{ObjectMeta: metav1.ObjectMeta{
				Name: memberName, Namespace: namespace, UID: types.UID("member-uid"),
			}}
			certificates, err := MemberCertificates(cluster, member, etcdScheme)
			if err != nil {
				t.Fatalf("the Certificates of the member: %v", err)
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
			ca := newTestCA(t)
			serverSecret := inTheCache(server)
			serverSecret.Namespace = namespace
			serverSecret.Data = ca.data()
			if err := real.Create(ctx, serverSecret); err != nil {
				t.Fatalf("creating the Secret %s: %v", server, err)
			}
			if tc.secret != nil {
				secret := tc.secret.DeepCopy()
				secret.Namespace = namespace
				secret.Data = ca.data()
				if err := real.Create(ctx, secret); err != nil {
					t.Fatalf("creating the Secret %s: %v", secret.Name, err)
				}
			}

			r := &EtcdClusterReconciler{Options: Options{
				Client: scoped, PKI: scoped, APIReader: direct, Scheme: etcdScheme}}
			s, err := r.confirmMemberSecrets(ctx, cluster, member)
			if err != nil {
				t.Fatalf("the pass ended over an error: %v", err)
			}
			switch {
			case tc.wantPhase == "" && !s.passed():
				t.Errorf("the pass carries on, it reports phase %q reason %q (%s)", s.phase, s.reason, s.message)
			case tc.wantPhase != "" && s.passed():
				t.Errorf("the pass reports phase %q reason %q, it carries on", tc.wantPhase, tc.wantReason)
			case !s.passed():
				if s.phase != tc.wantPhase || s.reason != tc.wantReason {
					t.Errorf("the pass reports phase %q reason %q (%s), want phase %q reason %q",
						s.phase, s.reason, s.message, tc.wantPhase, tc.wantReason)
				}
				for _, want := range tc.wantMessage {
					if !strings.Contains(s.message, want) {
						t.Errorf("the message %q does not name %s", s.message, want)
					}
				}
			}
			if got := directReads.Load(); got != tc.wantReads {
				t.Errorf("the pass read %d Secrets straight from the API server, want %d", got, tc.wantReads)
			}
		})
	}
}

// A member whose Pod is gone, whose Certificates cert-manager issued and whose
// Secret lost the cluster label has nothing to run and nothing the operator
// waits for: the cluster reports ObjectConflict, naming the Secret, the member
// and the label, instead of saying the member does not answer. A member that
// never answered on the Pod template it was given is told so at once, before
// it is reported MemberNeverReady or rolled to another template; a member
// that answered before is told so past the ready timeout only, so a Pod that
// is merely being recreated costs no request. The cache of the manager is
// scoped by CacheOptions here: neither controller sees the Secret, and the
// member controller starts no Pod from it.
func TestAMemberWhoseIssuedSecretLostTheClusterLabelReportsObjectConflict(t *testing.T) {
	for _, tc := range []struct {
		name string
		// neverAnswered: the member has not answered on the Pod template its
		// spec carries, and the cluster renders another one.
		neverAnswered bool
		// wantBefore is what the cluster reports on the pass after the loss,
		// and readsBefore how many Secrets that pass read straight from the
		// API server.
		wantBefore  string
		readsBefore int64
	}{
		{
			name:          "a member that never answered on its template is told at once",
			neverAnswered: true, wantBefore: etcdv1alpha1.ReasonEtcdObjectConflict, readsBefore: 1,
		},
		{
			name:       "a member that answered before is told past the ready timeout",
			wantBefore: etcdv1alpha1.ReasonEtcdMemberNotReady, readsBefore: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			cluster, members := h.readyCluster("east", 3)
			member := memberByName(t, members, "east-1")
			given := member.Spec.PodTemplate.DeepCopy()
			if tc.neverAnswered {
				stored := h.storedMember(member)
				stored.Status.ReadyTemplateHash = ""
				if err := h.client.Status().Update(ctx, stored); err != nil {
					t.Fatalf("forgetting that %s answered on its template: %v", member.Name, err)
				}
				cluster = h.storedCluster(cluster.Namespace, cluster.Name)
				cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{"--log-level=debug"}
				cluster = h.reupdate(cluster)
			}

			// cert-manager issued the certificates of the member, and the
			// cluster label was taken off the Secret it issued for the peer
			// certificate: the cache scoped by CacheOptions holds it no more.
			for _, suffix := range []string{peerSuffix, serverSuffix} {
				key := client.ObjectKey{Namespace: cluster.Namespace, Name: member.Name + suffix}
				certificate := &certmanagerv1.Certificate{}
				if err := h.client.Get(ctx, key, certificate); err != nil {
					t.Fatalf("reading the Certificate %s: %v", key, err)
				}
				certificate.Status.Conditions = []certmanagerv1.CertificateCondition{{
					Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue}}
				if err := h.client.Status().Update(ctx, certificate); err != nil {
					t.Fatalf("cert-manager issuing the Certificate %s: %v", key, err)
				}
			}
			secretKey := client.ObjectKey{Namespace: cluster.Namespace, Name: member.Name + peerSuffix}
			secret := &corev1.Secret{}
			if err := h.client.Get(ctx, secretKey, secret); err != nil {
				t.Fatalf("reading the Secret %s: %v", secretKey, err)
			}
			base := secret.DeepCopy()
			delete(secret.Labels, etcdv1alpha1.EtcdClusterLabel)
			if err := h.client.Patch(ctx, secret, client.MergeFrom(base)); err != nil {
				t.Fatalf("taking the cluster label off the Secret %s: %v", secretKey, err)
			}

			// The member has no Pod to run and does not answer etcd.
			if err := h.client.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: member.Namespace, Name: member.Name}}); err != nil && !apierrors.IsNotFound(err) {
				t.Fatalf("deleting the Pod of %s: %v", member.Name, err)
			}
			h.setMemberReady(cluster, member.Name, false)

			// Both controllers read their PKI through the cache scoped by
			// CacheOptions, and what the API reader is asked for is counted.
			reader := &secretReads{Client: h.client}
			for _, options := range []*Options{&h.reconciler.Options, &h.memberReconciler.Options} {
				options.PKI = &labelScopedPKI{Client: h.client}
				options.APIReader = reader
			}

			h.reconcile(cluster) // the pass after the loss
			cluster = h.storedCluster(cluster.Namespace, cluster.Name)
			condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
			if condition == nil || condition.Reason != tc.wantBefore {
				t.Fatalf("after the loss the cluster should report %s, got %+v", tc.wantBefore, condition)
			}
			if got := reader.gets.Load(); got != tc.readsBefore {
				t.Errorf("after the loss the pass read %d Secrets straight from the API server, want %d", got, tc.readsBefore)
			}
			if tc.neverAnswered {
				if stored := h.storedMember(member); !apiequality.Semantic.DeepEqual(stored.Spec.PodTemplate, given) {
					t.Errorf("a Secret in the way is reported before the member is rolled, but its template became %+v", stored.Spec.PodTemplate)
				}
			}

			h.advance(6 * time.Minute)
			h.reconcile(cluster)
			cluster = h.storedCluster(cluster.Namespace, cluster.Name)
			condition = h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
			if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdObjectConflict {
				t.Fatalf("past the ready timeout the cluster should report %s, got %+v", etcdv1alpha1.ReasonEtcdObjectConflict, condition)
			}
			if cluster.Status.Phase != etcdv1alpha1.EtcdClusterPhaseFailed {
				t.Errorf("the cluster should be Failed, got phase %q", cluster.Status.Phase)
			}
			for _, want := range []string{secretKey.Name, member.Name, etcdv1alpha1.EtcdClusterLabel, cluster.Name} {
				if !strings.Contains(condition.Message, want) {
					t.Errorf("the message %q does not name %s", condition.Message, want)
				}
			}
			if pod := h.pod(member); pod != nil {
				t.Errorf("no Pod should be started from a Secret that is not the cluster's, got %s", pod.Name)
			}
		})
	}
}

// labelScopedPKI is a client that holds the Secrets carrying the cluster
// label, whatever its value, and none of the others, as the cache scoped by
// CacheOptions does.
type labelScopedPKI struct {
	client.Client
}

func (c *labelScopedPKI) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Secret); !ok {
		return c.Client.Get(ctx, key, obj, opts...)
	}
	probe := &corev1.Secret{}
	if err := c.Client.Get(ctx, key, probe, opts...); err != nil {
		return err
	}
	if probe.Labels[etcdv1alpha1.EtcdClusterLabel] == "" {
		return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, key.Name)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// secretReads is the API reader of the manager with the Secrets it is asked
// for counted.
type secretReads struct {
	client.Client
	gets atomic.Int64
}

func (c *secretReads) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		c.gets.Add(1)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}
