package etcd

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// fixtureWrite is one write a step test saw: what was written, to which
// object, and whether through the status subresource.
type fixtureWrite struct {
	op     string
	kind   string
	name   string
	status bool
}

// stepFixture is a settled EtcdCluster and everything a pass reads of it: the
// cluster, its members, Pods and certificates in a controller-runtime fake
// client, and the etcd protocol scripted by fakeProtocol. A test takes a pass
// from it and drives one Step without starting a control plane.
type stepFixture struct {
	t          *testing.T
	client     client.Client
	writes     []fixtureWrite
	protocol   *fakeProtocol
	recorder   *events.FakeRecorder
	reconciler *EtcdClusterReconciler
	cluster    *etcdv1alpha1.EtcdCluster
	now        time.Time
	// failDelete, when set, can refuse a Delete through the fixture's client:
	// an error fails it without reaching the fake store.
	failDelete func(client.Object) error
}

// newStepFixture builds a settled cluster of replicas Ready voters: every
// member has its Pod running from the desired template, its claims and
// certificates exist, and etcd lists it as a Ready voter (member 0 leads).
func newStepFixture(t *testing.T, replicas int) *stepFixture {
	t.Helper()
	f := &stepFixture{
		t:        t,
		protocol: newFakeProtocol(),
		recorder: events.NewFakeRecorder(512),
		now:      time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC),
	}
	cluster := testCluster()
	cluster.Spec.Version = "3.7.0"
	cluster.Spec.Replicas = int32(replicas)
	cluster.Generation = 1
	template, err := EffectiveTemplate(cluster)
	if err != nil {
		t.Fatalf("rendering the template of the cluster: %v", err)
	}
	f.cluster = cluster

	objects := []client.Object{cluster}
	addSecret := func(name string, data map[string][]byte) {
		objects = append(objects, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace},
			Data:       data,
		})
	}
	addSecret(cluster.Name+caSuffix, map[string][]byte{"ca.crt": []byte("the-ca"), "tls.crt": []byte("the CA"), "tls.key": []byte("the key")})
	addSecret(cluster.Name+adminSuffix, map[string][]byte{"ca.crt": []byte("the-ca"), "tls.crt": []byte("the admin certificate"), "tls.key": []byte("the key")})
	objects = append(objects, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: trustedCAName(cluster), Namespace: cluster.Namespace},
		Data:       map[string]string{"ca.crt": "the-ca"},
	})

	members := make([]*etcdv1alpha1.EtcdMember, 0, replicas)
	for i := range replicas {
		name := MemberName(cluster, i)
		id := uint64(101 + i)
		f.protocol.members = append(f.protocol.members, Member{
			ID: id, Name: name, PeerURL: PeerURL(cluster, name), ClientURL: ClientURL(cluster, name),
			Ready: true, Leader: i == 0, Version: cluster.Spec.Version,
		})
		member := &etcdv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name:       name,
				Namespace:  cluster.Namespace,
				UID:        types.UID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1)),
				Labels:     map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
				Finalizers: []string{etcdv1alpha1.EtcdMemberFinalizer},
			},
			Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: template.DeepCopy()},
			Status: etcdv1alpha1.EtcdMemberStatus{
				Phase:    etcdv1alpha1.EtcdMemberPhaseReady,
				MemberID: strconv.FormatUint(id, 10),
				State:    etcdv1alpha1.EtcdMemberVoter,
				Ready:    true,
				PeerURL:  PeerURL(cluster, name),
				Conditions: []metav1.Condition{{
					Type: etcdv1alpha1.ConditionReady, Status: metav1.ConditionTrue,
					Reason: etcdv1alpha1.ReasonMemberReady, Message: name + " answers the etcd protocol as a voter",
					LastTransitionTime: metav1.NewTime(f.now),
				}},
			},
		}
		if err := own(cluster, member, etcdScheme); err != nil {
			t.Fatalf("owning %s: %v", name, err)
		}
		members = append(members, member)
		objects = append(objects, member)
		addSecret(name+peerSuffix, map[string][]byte{"ca.crt": []byte("the-ca"), "tls.crt": []byte("the peer certificate of " + name), "tls.key": []byte("the key")})
		addSecret(name+serverSuffix, map[string][]byte{"ca.crt": []byte("the-ca"), "tls.crt": []byte("the server certificate of " + name), "tls.key": []byte("the key")})
		for _, claimTemplate := range cluster.Spec.VolumeClaimTemplates {
			claim, err := MemberClaim(cluster, member, claimTemplate, etcdScheme)
			if err != nil {
				t.Fatalf("building the claim of %s: %v", name, err)
			}
			objects = append(objects, claim)
		}
	}
	f.protocol.clusterID = 1
	f.protocol.authEnabled = true

	cluster.Status = etcdv1alpha1.EtcdClusterStatus{
		ObservedGeneration: cluster.Generation,
		Phase:              etcdv1alpha1.EtcdClusterPhaseReady,
		Version:            cluster.Spec.Version,
		AdminSecret:        cluster.Name + adminSuffix,
		ClusterID:          strconv.FormatUint(f.protocol.clusterID, 10),
		Endpoints:          EndpointURLs(cluster, activeMemberNames(members)),
		Members:            statusFromListed(cluster, members, f.protocol.members),
	}

	f.client = fake.NewClientBuilder().
		WithScheme(etcdScheme).
		WithStatusSubresource(&etcdv1alpha1.EtcdCluster{}, &etcdv1alpha1.EtcdMember{}).
		WithObjects(objects...).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				f.record("create", obj, false)
				return c.Create(ctx, obj, opts...)
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				f.record("update", obj, false)
				return c.Update(ctx, obj, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				f.record("delete", obj, false)
				if f.failDelete != nil {
					if err := f.failDelete(obj); err != nil {
						return err
					}
				}
				return c.Delete(ctx, obj, opts...)
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				f.record("patch", obj, false)
				return c.Patch(ctx, obj, patch, opts...)
			},
			SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				f.record("update", obj, subResource == "status")
				return c.SubResource(subResource).Update(ctx, obj, opts...)
			},
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				f.record("patch", obj, subResource == "status")
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	ctx := context.Background()
	for _, member := range members {
		state, err := desiredMemberPodState(ctx, f.client, f.client, cluster, member, member.Spec.PodTemplate)
		if err != nil {
			t.Fatalf("computing the desired Pod of %s: %v", member.Name, err)
		}
		pod, err := MemberPod(cluster, member, state, PodSpec{Members: slices.Clone(f.protocol.members), Role: etcdv1alpha1.EtcdRoleVoter}, etcdScheme)
		if err != nil {
			t.Fatalf("building the Pod of %s: %v", member.Name, err)
		}
		pod.Status.Phase = corev1.PodRunning
		if err := f.client.Create(ctx, pod); err != nil {
			t.Fatalf("creating the Pod of %s: %v", member.Name, err)
		}
		stored := &etcdv1alpha1.EtcdMember{}
		if err := f.client.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
			t.Fatalf("reading %s to store its ready template hash: %v", member.Name, err)
		}
		stored.Status.ReadyTemplateHash = state.TemplateHash
		if err := f.client.Status().Update(ctx, stored); err != nil {
			t.Fatalf("storing the ready template hash of %s: %v", member.Name, err)
		}
	}

	f.reconciler = &EtcdClusterReconciler{Options: Options{
		Client:                  f.client,
		PKI:                     f.client,
		Scheme:                  etcdScheme,
		Recorder:                f.recorder,
		Dial:                    f.protocol.dial,
		Now:                     func() time.Time { return f.now },
		MemberReadyTimeout:      5 * time.Minute,
		MaxRecreates:            3,
		SnapshotAgentImage:      "example.com/etcd-operator:test",
		MaxConcurrentReconciles: 1,
	}}
	f.reset()
	return f
}

// record appends one write to the log of the fixture.
func (f *stepFixture) record(op string, obj client.Object, status bool) {
	f.writes = append(f.writes, fixtureWrite{
		op:     op,
		kind:   fmt.Sprintf("%T", obj),
		name:   obj.GetName(),
		status: status,
	})
}

// reset forgets the writes and etcd calls made so far, so a test sees only
// what the Step it drives does.
func (f *stepFixture) reset() {
	f.writes = nil
	f.protocol.mu.Lock()
	f.protocol.calls = nil
	f.protocol.dials = nil
	f.protocol.mu.Unlock()
}

// storedCluster reads the EtcdCluster from the fake client.
func (f *stepFixture) storedCluster() *etcdv1alpha1.EtcdCluster {
	f.t.Helper()
	cluster := &etcdv1alpha1.EtcdCluster{}
	if err := f.client.Get(context.Background(), client.ObjectKey{Namespace: f.cluster.Namespace, Name: f.cluster.Name}, cluster); err != nil {
		f.t.Fatalf("reading the EtcdCluster: %v", err)
	}
	return cluster
}

// storedMembers reads the EtcdMembers from the fake client, by ordinal.
func (f *stepFixture) storedMembers() []etcdv1alpha1.EtcdMember {
	f.t.Helper()
	var list etcdv1alpha1.EtcdMemberList
	if err := f.client.List(context.Background(), &list, client.InNamespace(f.cluster.Namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: f.cluster.Name}); err != nil {
		f.t.Fatalf("listing the EtcdMembers: %v", err)
	}
	items := slices.Clone(list.Items)
	slices.SortFunc(items, func(a, b etcdv1alpha1.EtcdMember) int { return strings.Compare(a.Name, b.Name) })
	return items
}

// setReplicas updates spec.replicas of the stored cluster.
func (f *stepFixture) setReplicas(replicas int) {
	f.t.Helper()
	cluster := f.storedCluster()
	cluster.Spec.Replicas = int32(replicas)
	if err := f.client.Update(context.Background(), cluster); err != nil {
		f.t.Fatalf("updating spec.replicas: %v", err)
	}
	f.reset()
}

// newPass returns a pass over the fixture as a refresh would have left it: the
// cluster and its members read from the fake client, the membership live from
// the fake protocol, the status ready to be written and the protocol open.
func (f *stepFixture) newPass() *pass {
	f.t.Helper()
	ctx := context.Background()
	cluster := f.storedCluster()
	members := f.storedMembers()
	memberPtrs := make([]*etcdv1alpha1.EtcdMember, 0, len(members))
	for i := range members {
		memberPtrs = append(memberPtrs, &members[i])
	}
	membership := newMembership(cluster, memberPtrs, cluster.Status.Members)
	membership.formingTimeout = f.reconciler.formingProtocolTimeout()
	membership.live = true
	membership.liveClusterID = f.protocol.clusterID
	membership.listed = slices.Clone(f.protocol.members)
	membership.projectStatus()
	membership.endpoints = nil
	for _, member := range membership.nonTerminating() {
		membership.endpoints = append(membership.endpoints, ClientURL(cluster, member.Name))
	}
	template, err := EffectiveTemplate(cluster)
	if err != nil {
		f.t.Fatalf("rendering the template of the cluster: %v", err)
	}
	status := &etcdv1alpha1.EtcdClusterStatus{
		ObservedGeneration: cluster.Generation,
		Phase:              cluster.Status.Phase,
		Endpoints:          EndpointURLs(cluster, activeMemberNames(memberPtrs)),
		Version:            cluster.Status.Version,
		AdminSecret:        cluster.Status.AdminSecret,
		ClusterID:          cluster.Status.ClusterID,
		CA:                 cluster.Status.CA.DeepCopy(),
		Maintenance:        cluster.Status.Maintenance.DeepCopy(),
		Members:            membership.statusEntries(),
		RetainedDataClaim:  cluster.Status.RetainedDataClaim,
	}
	pods := map[string]*corev1.Pod{}
	for _, member := range memberPtrs {
		pod := &corev1.Pod{}
		if err := f.client.Get(ctx, client.ObjectKey{Namespace: member.Namespace, Name: member.Name}, pod); err == nil {
			pods[member.Name] = pod
		}
	}
	secrets := map[string]*corev1.Secret{}
	admin := &corev1.Secret{}
	if err := f.client.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: cluster.Name + adminSuffix}, admin); err == nil {
		secrets[admin.Name] = admin
	}
	return &pass{
		r:          f.reconciler,
		cluster:    cluster,
		status:     status,
		membership: membership,
		now:        f.now,
		secrets:    secrets,
		template:   template,
		identity:   Identity{CA: []byte("the-ca"), Certificate: []byte("the admin certificate"), Key: []byte("the key")},
		block:      upgradeBlockOf(cluster, template, membership),
		protocol:   &dialedFake{fakeProtocol: f.protocol},
		pods:       pods,
	}
}
