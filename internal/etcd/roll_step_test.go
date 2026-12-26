package etcd

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// A roll refused by the quorum precheck must not move the leader or write the
// new template into a member: the refused restart has no side effect.
func TestRollQuorumRefusalDoesNotMoveLeaderOrPatchTemplate(t *testing.T) {
	f := newStepFixture(t, 3)
	ctx := context.Background()

	// A fourth voter listed by etcd belongs to a foreign EtcdMember: the
	// readiness gate leaves it alone, and because it does not answer there
	// are 3 answering voters out of 4, exactly a majority. Restarting the
	// stale leader events-0 would leave 2 answering out of 4, fewer than a
	// majority.
	addForeignStepFixtureMember(t, f)
	leader := stepFixtureMemberNamed(t, f, "events-0")
	leader.Spec.PodTemplate = leader.Spec.PodTemplate.DeepCopy()
	leader.Spec.PodTemplate.Spec.Containers[0].Env = append(leader.Spec.PodTemplate.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "OLD_TEMPLATE", Value: "true"})
	if err := f.client.Update(ctx, &leader); err != nil {
		t.Fatalf("making the template of %s stale: %v", leader.Name, err)
	}
	oldTemplate := leader.Spec.PodTemplate.DeepCopy()

	f.reset()
	p := f.newPass()
	s, err := p.roll(ctx)
	if err != nil {
		t.Fatalf("roll: %v", err)
	}
	if s.kind != stageRefused {
		t.Errorf("stage kind should be refused, got %d", s.kind)
	}
	if s.phase != etcdv1alpha1.EtcdClusterPhaseProvisioning {
		t.Errorf("stage phase should be Provisioning, got %q", s.phase)
	}
	if s.reason != etcdv1alpha1.ReasonEtcdQuorumWouldBreak {
		t.Errorf("stage reason should be %s, got %q", etcdv1alpha1.ReasonEtcdQuorumWouldBreak, s.reason)
	}
	const wantMessage = "restarting events-0 would leave 2 of 4 voters answering: fewer than a majority"
	if s.message != wantMessage {
		t.Errorf("stage message should be %q, got %q", wantMessage, s.message)
	}
	if s.requeue != memberRequeue {
		t.Errorf("stage requeue should be %v, got %v", memberRequeue, s.requeue)
	}

	if calls := stepFixtureProtocolCalls(f); len(calls) != 0 {
		t.Errorf("a refused restart must not call etcd, got %v", calls)
	}
	if dials := stepFixtureProtocolDials(f); len(dials) != 0 {
		t.Errorf("a refused restart must not dial etcd, got %v", dials)
	}
	if len(f.writes) != 0 {
		t.Errorf("a refused restart must not write, got %+v", f.writes)
	}

	stored := stepFixtureMemberNamed(t, f, "events-0")
	if !apiequality.Semantic.DeepEqual(oldTemplate, stored.Spec.PodTemplate) {
		t.Errorf("a refused restart must not patch the Pod template of %s, got %+v", stored.Name, stored.Spec.PodTemplate)
	}
	if token := memberToken(&stored); token != "" {
		t.Errorf("a refused restart must not ask for a restart, got token %q", token)
	}
	f.protocol.mu.Lock()
	leaderStillLeads := false
	for _, member := range f.protocol.members {
		if member.Name == "events-0" && member.Leader {
			leaderStillLeads = true
		}
	}
	f.protocol.mu.Unlock()
	if !leaderStillLeads {
		t.Error("a refused restart must leave the leader where it was")
	}
}

// addForeignStepFixtureMember adds a fourth EtcdMember owned by another controller,
// with its certificates, its Pod and its non-answering entry in the scripted
// etcd, to a settled step fixture.
func addForeignStepFixtureMember(t *testing.T, f *stepFixture) {
	t.Helper()
	ctx := context.Background()
	cluster := f.storedCluster()
	template := mustTemplate(t, cluster)
	controlled := true
	foreign := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{
			Name: "events-3", Namespace: cluster.Namespace,
			UID:    types.UID("foreign-member-uid"),
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: "ConfigMap", Name: "someone", UID: "foreign",
				Controller: &controlled,
			}},
		},
		Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: template},
	}
	if err := f.client.Create(ctx, foreign); err != nil {
		t.Fatalf("creating the foreign EtcdMember: %v", err)
	}
	for _, suffix := range []string{peerSuffix, serverSuffix} {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: foreign.Name + suffix, Namespace: cluster.Namespace},
			Data: map[string][]byte{
				"ca.crt":  []byte("the-ca"),
				"tls.crt": []byte("the " + suffix + " certificate of " + foreign.Name),
				"tls.key": []byte("the key"),
			},
		}
		if err := f.client.Create(ctx, secret); err != nil {
			t.Fatalf("issuing Secret %s: %v", secret.Name, err)
		}
	}
	state, err := desiredMemberPodState(ctx, f.client, f.client, cluster, foreign, foreign.Spec.PodTemplate)
	if err != nil {
		t.Fatalf("computing the desired Pod of %s: %v", foreign.Name, err)
	}
	controller := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: foreign.Name, Namespace: cluster.Namespace,
			Labels: map[string]string{
				etcdv1alpha1.EtcdClusterLabel:    cluster.Name,
				etcdv1alpha1.EtcdMemberLabel:     foreign.Name,
				etcdv1alpha1.EtcdMemberRoleLabel: etcdv1alpha1.EtcdRoleVoter,
			},
			Annotations: map[string]string{
				etcdv1alpha1.EtcdPodTemplateHashAnnotation: state.PodHash,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: etcdv1alpha1.GroupVersion.String(), Kind: "EtcdMember",
				Name: foreign.Name, UID: foreign.UID, Controller: &controller,
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "etcd", Image: "busybox"}}},
	}
	if err := f.client.Create(ctx, pod); err != nil {
		t.Fatalf("creating the Pod of the foreign EtcdMember: %v", err)
	}
	f.protocol.mu.Lock()
	defer f.protocol.mu.Unlock()
	f.protocol.members = append(f.protocol.members, Member{
		ID: 9001, Name: foreign.Name, PeerURL: PeerURL(cluster, foreign.Name),
		ClientURL: ClientURL(cluster, foreign.Name), Ready: false, Version: cluster.Spec.Version,
	})
}
