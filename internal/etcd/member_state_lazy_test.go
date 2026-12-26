package etcd

import (
	"context"
	"maps"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The tests in this file judge when the member controller computes the state
// its Pod is built from: only when there is no Pod to leave alone. A member
// that already runs a Pod is not read for its certificate Secrets or its
// trust bundle, renders no template and hashes nothing; a member without a
// Pod is treated exactly as before.

// lazyToken is the restart token the member and its Pod of these tests
// carry.
const lazyToken = "pod-hash-of-the-running-pod"

// lazyMember returns a member etcd lists as an answering voter, carrying the
// restart token its Pod carries, with template in its spec.
func lazyMember(cluster *etcdv1alpha1.EtcdCluster, template *corev1.PodTemplateSpec) *etcdv1alpha1.EtcdMember {
	return &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name:        MemberName(cluster, 0),
			Namespace:   cluster.Namespace,
			UID:         types.UID("55555555-5555-5555-5555-555555555555"),
			Labels:      map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
			Annotations: map[string]string{etcdv1alpha1.EtcdRestartAnnotation: lazyToken},
		},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: template},
		Status: etcdv1alpha1.EtcdMemberStatus{
			Phase:    etcdv1alpha1.EtcdMemberPhaseReady,
			MemberID: "1",
			State:    etcdv1alpha1.EtcdMemberVoter,
			Ready:    true,
		},
	}
}

// lazyPod returns the Pod of member as the member controller started it: the
// member's name, labels and token, owned by the member.
func lazyPod(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      member.Name,
			Namespace: member.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel:    cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:     member.Name,
				etcdv1alpha1.EtcdMemberRoleLabel: etcdv1alpha1.EtcdRoleVoter,
			},
			Annotations: map[string]string{
				etcdv1alpha1.EtcdRestartAnnotation:         lazyToken,
				etcdv1alpha1.EtcdPodTemplateHashAnnotation: "the-hash-the-pod-was-built-from",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: etcdv1alpha1.GroupVersion.String(),
				Kind:       "EtcdMember",
				Name:       member.Name,
				UID:        member.UID,
				Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:  etcdContainerName,
			Image: Image(cluster.Spec.Repository, cluster.Spec.Version),
		}}},
	}
}

// lazyClaim returns the data claim of member.
func lazyClaim(member *etcdv1alpha1.EtcdMember) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name:      ClaimName(dataVolume, member.Name),
		Namespace: member.Namespace,
		Labels:    map[string]string{etcdv1alpha1.EtcdMemberLabel: member.Name},
	}}
}

// lazyCertificates returns what cert-manager issues for member and its
// cluster: the peer, server and admin Secrets and the trust bundle.
func lazyCertificates(cluster *etcdv1alpha1.EtcdCluster, member *etcdv1alpha1.EtcdMember) []client.Object {
	objects := make([]client.Object, 0, 4)
	for _, name := range []string{member.Name + peerSuffix, member.Name + serverSuffix, cluster.Name + adminSuffix} {
		objects = append(objects, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace},
			Data: map[string][]byte{
				"ca.crt":  []byte("the-ca"),
				"tls.crt": []byte("the certificate of " + name),
				"tls.key": []byte("the key of " + name),
			},
		})
	}
	return append(objects, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: trustedCAName(cluster), Namespace: cluster.Namespace},
		Data:       map[string]string{"ca.crt": "the-ca"},
	})
}

// lazyReconciler returns the member reconciler over objects, recording the
// events it emits in recorder.
func lazyReconciler(c client.Client, recorder *events.FakeRecorder) *EtcdMemberReconciler {
	return &EtcdMemberReconciler{Options: Options{
		Client: c, PKI: c, Scheme: etcdScheme, Recorder: recorder,
		MemberReadyTimeout: 5 * time.Minute, MaxRecreates: 3,
	}}
}

// lazyInvalidTemplates returns the two templates the member controller
// cannot render: one without the etcd container and one setting a flag the
// operator owns.
func lazyInvalidTemplates() map[string]*corev1.PodTemplateSpec {
	noEtcd := testPodTemplate()
	noEtcd.Spec.Containers = nil
	protected := testPodTemplate()
	protected.Spec.Containers[0].Args = []string{"--data-dir=/somewhere/else"}
	return map[string]*corev1.PodTemplateSpec{
		"no etcd container":     noEtcd,
		"a protected etcd flag": protected,
	}
}

// A member that already runs a Pod is left alone whatever its spec template
// says: the member controller reads nothing to build a Pod it does not start,
// so a template that cannot be rendered is not reported on the member (the
// cluster controller reports it on the cluster), and the Pod keeps its token
// and its labels.
func TestMemberWithAPodIsLeftAloneByAnInvalidTemplate(t *testing.T) {
	for name, template := range lazyInvalidTemplates() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cluster := testCluster()
			member := lazyMember(cluster, template)
			pod := lazyPod(cluster, member)
			objects := append([]client.Object{cluster, member, pod, lazyClaim(member)}, lazyCertificates(cluster, member)...)
			c := fake.NewClientBuilder().WithScheme(etcdScheme).WithObjects(objects...).Build()
			recorder := events.NewFakeRecorder(8)
			r := lazyReconciler(c, recorder)

			result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(member)})
			if err != nil {
				t.Fatalf("a member that runs its Pod should not fail: %v", err)
			}
			if result != (ctrl.Result{}) {
				t.Errorf("a member that runs its Pod is settled, want no requeue, got %v", result)
			}
			select {
			case event := <-recorder.Events:
				t.Errorf("a member that runs its Pod must not report an invalid template, got %q", event)
			default:
			}
			stored := &corev1.Pod{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(pod), stored); err != nil {
				t.Fatalf("reading the Pod of the member: %v", err)
			}
			if got := podToken(stored); got != lazyToken {
				t.Errorf("the Pod should keep the token it carries, want %q, got %q", lazyToken, got)
			}
			if !maps.Equal(stored.Labels, pod.Labels) {
				t.Errorf("the Pod should keep its labels, want %v, got %v", pod.Labels, stored.Labels)
			}
			if !maps.Equal(stored.Annotations, pod.Annotations) {
				t.Errorf("the Pod should keep its annotations, want %v, got %v", pod.Annotations, stored.Annotations)
			}
		})
	}
}

// A member without a Pod still reports a template it cannot render, as a
// Warning event on the member, and looks again at its slot in the settled
// requeue, Options.SettledRequeue: nothing else wakes it while the template
// that breaks it stays. No Pod is created.
func TestMemberWithoutAPodReportsAnInvalidTemplate(t *testing.T) {
	for name, template := range lazyInvalidTemplates() {
		for _, requeue := range []struct {
			name   string
			set    time.Duration
			period time.Duration
		}{
			{"configured", 7 * time.Second, 7 * time.Second},
			{"default", 0, defaultSettledRequeue},
		} {
			t.Run(name+"/"+requeue.name, func(t *testing.T) {
				ctx := context.Background()
				cluster := testCluster()
				member := lazyMember(cluster, template)
				objects := append([]client.Object{cluster, member, lazyClaim(member)}, lazyCertificates(cluster, member)...)
				c := fake.NewClientBuilder().WithScheme(etcdScheme).WithObjects(objects...).Build()
				recorder := events.NewFakeRecorder(8)
				r := lazyReconciler(c, recorder)
				now := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
				r.Now = func() time.Time { return now }
				r.SettledRequeue = requeue.set

				result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(member)})
				if err != nil {
					t.Fatalf("an invalid template should not be a transient error: %v", err)
				}
				want := settledWait(member.Namespace+"/"+member.Name, requeue.period, now)
				if result.RequeueAfter != want {
					t.Errorf("an invalid template should requeue at its slot %v, got %v", want, result.RequeueAfter)
				}
				select {
				case event := <-recorder.Events:
					if !strings.Contains(event, corev1.EventTypeWarning) || !strings.Contains(event, eventMemberTemplateInvalid) {
						t.Errorf("want a Warning %s event, got %q", eventMemberTemplateInvalid, event)
					}
				default:
					t.Error("an invalid template should record a Warning event")
				}
				assertNoPod(t, c, member)
			})
		}
	}
}

// A member without a Pod whose certificate Secrets are not issued yet waits:
// the state its Pod is built from cannot be computed, and no Pod is created.
func TestMemberWithoutAPodWaitsForItsCertificates(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := lazyMember(cluster, testPodTemplate())
	c := fake.NewClientBuilder().WithScheme(etcdScheme).
		WithObjects(cluster, member, lazyClaim(member)).Build()
	recorder := events.NewFakeRecorder(8)
	r := lazyReconciler(c, recorder)

	result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(member)})
	if err != nil {
		t.Fatalf("certificates that are not issued yet should not be a transient error: %v", err)
	}
	if result.RequeueAfter != memberRequeue {
		t.Errorf("certificates that are not issued yet should requeue after %v, got %v", memberRequeue, result.RequeueAfter)
	}
	select {
	case event := <-recorder.Events:
		t.Errorf("certificates that are not issued yet are not an invalid template: no event, got %q", event)
	default:
	}
	assertNoPod(t, c, member)
}

// A member without a Pod whose claims are missing waits: the claims converge
// before any Pod is started.
func TestMemberWithoutAPodWaitsForItsClaims(t *testing.T) {
	ctx := context.Background()
	cluster := testCluster()
	member := lazyMember(cluster, testPodTemplate())
	objects := append([]client.Object{cluster, member}, lazyCertificates(cluster, member)...)
	c := fake.NewClientBuilder().WithScheme(etcdScheme).WithObjects(objects...).Build()
	recorder := events.NewFakeRecorder(8)
	r := lazyReconciler(c, recorder)

	result, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(member)})
	if err != nil {
		t.Fatalf("a member whose claims are missing should not fail: %v", err)
	}
	if result.RequeueAfter != memberRequeue {
		t.Errorf("a member whose claims are missing should requeue after %v, got %v", memberRequeue, result.RequeueAfter)
	}
	assertNoPod(t, c, member)
}

// The token rule does not move: a Pod that does not carry the token of its
// member is deleted, and one that carries it is left alone — whatever the
// template of the member says, since a member that runs a Pod is not read
// for a state it does not use.
func TestMemberTokenRuleOnARunningPod(t *testing.T) {
	for _, tc := range []struct {
		name     string
		template *corev1.PodTemplateSpec
		stale    bool
		deleted  bool
	}{
		{name: "a Pod carrying the token stays", template: testPodTemplate()},
		{name: "a Pod carrying a stale token is restarted", template: testPodTemplate(), stale: true, deleted: true},
		{name: "a stale token is restarted under an invalid template",
			template: lazyInvalidTemplates()["a protected etcd flag"], stale: true, deleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cluster := testCluster()
			member := lazyMember(cluster, tc.template)
			pod := lazyPod(cluster, member)
			if tc.stale {
				pod.Annotations[etcdv1alpha1.EtcdRestartAnnotation] = "an-older-token"
			}
			objects := append([]client.Object{cluster, member, pod, lazyClaim(member)}, lazyCertificates(cluster, member)...)
			c := fake.NewClientBuilder().WithScheme(etcdScheme).WithObjects(objects...).Build()
			recorder := events.NewFakeRecorder(8)
			r := lazyReconciler(c, recorder)

			if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(member)}); err != nil {
				t.Fatalf("reconciling the member: %v", err)
			}
			err := c.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
			switch {
			case tc.deleted && !apierrors.IsNotFound(err):
				t.Errorf("a Pod that does not carry the token of its member should be deleted, got %v", err)
			case !tc.deleted && err != nil:
				t.Errorf("a Pod carrying the token of its member should stay: %v", err)
			}
			if !tc.deleted {
				select {
				case event := <-recorder.Events:
					t.Errorf("a Pod carrying the token of its member is left alone, got %q", event)
				default:
				}
				return
			}
			select {
			case event := <-recorder.Events:
				if !strings.Contains(event, eventMemberRestarted) {
					t.Errorf("want a %s event, got %q", eventMemberRestarted, event)
				}
			default:
				t.Errorf("a restarted Pod should record a %s event", eventMemberRestarted)
			}
		})
	}
}

// readCounter counts the reads of Secrets and ConfigMaps a client makes: the
// two kinds of object the state a member Pod is built from is read from.
type readCounter struct {
	client.Client
	secrets    int
	configMaps int
}

func (c *readCounter) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch obj.(type) {
	case *corev1.Secret:
		c.secrets++
	case *corev1.ConfigMap:
		c.configMaps++
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// A member that already runs a Pod reads no certificate Secret and no trust
// bundle: the state a Pod is built from is computed only when there is no
// Pod. The same member without its Pod does read them, which is what makes
// the zero count mean something.
func TestMemberWithAPodReadsNoSecretAndNoTrustBundle(t *testing.T) {
	for _, tc := range []struct {
		name       string
		withPod    bool
		wantSecret int
		wantBundle int
	}{
		{name: "with a Pod", withPod: true},
		{name: "without a Pod", wantSecret: 3, wantBundle: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cluster := testCluster()
			member := lazyMember(cluster, testPodTemplate())
			objects := append([]client.Object{cluster, member, lazyClaim(member)}, lazyCertificates(cluster, member)...)
			if tc.withPod {
				objects = append(objects, lazyPod(cluster, member))
			}
			counter := &readCounter{Client: fake.NewClientBuilder().WithScheme(etcdScheme).WithObjects(objects...).Build()}
			recorder := events.NewFakeRecorder(8)
			r := lazyReconciler(counter, recorder)

			if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(member)}); err != nil {
				t.Fatalf("reconciling the member: %v", err)
			}
			if counter.secrets != tc.wantSecret {
				t.Errorf("Secret reads: want %d, got %d", tc.wantSecret, counter.secrets)
			}
			if counter.configMaps != tc.wantBundle {
				t.Errorf("trust bundle reads: want %d, got %d", tc.wantBundle, counter.configMaps)
			}
		})
	}
}

// assertNoPod fails the test when the member has a Pod.
func assertNoPod(t *testing.T, c client.Client, member *etcdv1alpha1.EtcdMember) {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(member.Namespace)); err != nil {
		t.Fatalf("listing the Pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("no Pod should be created, got %v", pods.Items)
	}
}
