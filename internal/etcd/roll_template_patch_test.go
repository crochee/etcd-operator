package etcd

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// clusterPass runs one pass of the cluster controller alone. The member
// controller stays out of it, so the Pod of the member a roll asked to
// restart is still the old one when the next pass runs: the roll is in
// flight, as it is between the two controllers of a live cluster.
func clusterPass(t *testing.T, h *harness, cluster *etcdv1alpha1.EtcdCluster) {
	t.Helper()
	_, err := h.reconciler.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	if err != nil {
		t.Fatalf("reconciling EtcdCluster %s: %v", cluster.Name, err)
	}
}

// A roll in flight writes nothing: the member the roll asked to restart
// already carries the template the cluster renders — its Pod is out of date
// because its certificate was renewed — so the next pass over it has no spec
// to patch and no token to write.
func TestRollInFlightWritesNothingOnTheNextPass(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 3)
	victim := memberByName(t, members, "east-1")

	// The peer certificate of east-1 is renewed: the template in its spec is
	// still the one the cluster renders, and only its Pod is out of date.
	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: victim.Name + peerSuffix}
	if err := h.client.Get(ctx, key, secret); err != nil {
		t.Fatalf("reading the peer Secret of %s: %v", victim.Name, err)
	}
	base := secret.DeepCopy()
	secret.Data["tls.crt"] = []byte("a renewed peer certificate of " + victim.Name)
	if err := h.client.Patch(ctx, secret, client.MergeFrom(base)); err != nil {
		t.Fatalf("renewing the peer certificate of %s: %v", victim.Name, err)
	}

	// The first pass asks for the restart: the token of the member names the
	// Pod hash the pass wants.
	clusterPass(t, h, cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	victim = h.storedMember(memberByName(t, h.members(cluster), "east-1"))
	if !apiequality.Semantic.DeepEqual(victim.Spec.PodTemplate, mustTemplate(t, cluster)) {
		t.Fatalf("the member should carry the template the cluster renders, got %+v", victim.Spec.PodTemplate)
	}
	token := memberToken(victim)
	if want := h.podTemplateHashOf(cluster, victim.Name, victim.Spec.PodTemplate); token != want {
		t.Fatalf("the roll should write the Pod hash it wants on the member, got %q want %q", token, want)
	}

	// The member controller has not restarted the Pod yet, so the roll is
	// still in flight: a second pass over it writes nothing.
	h.counter.writes = 0
	clusterPass(t, h, cluster)
	if h.counter.writes != 0 {
		t.Errorf("a pass over a roll in flight should write nothing, made %d writes", h.counter.writes)
	}
	if got := memberToken(h.storedMember(memberByName(t, h.members(cluster), "east-1"))); got != token {
		t.Errorf("the token of the member should stay %q, got %q", token, got)
	}
}

// A member whose spec does not carry the template the cluster renders takes
// it exactly once: the pass that hands it over writes the token too, one
// member at a time, and the next pass over the roll in flight has nothing
// left to write.
func TestRollPatchesADifferingTemplateOnceAndOneMemberAtATime(t *testing.T) {
	h := newHarness(t)
	cluster, members := h.readyCluster("east", 3)
	original := mustTemplate(t, cluster).DeepCopy()
	tokens := map[string]string{}
	for i := range members {
		tokens[members[i].Name] = memberToken(&members[i])
	}

	// The cluster renders another template: every member's spec differs.
	cluster.Spec.Version = "3.7.1"
	cluster = h.reupdate(cluster)
	desired := mustTemplate(t, cluster)

	clusterPass(t, h, cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	moved := 0
	stored := h.members(cluster)
	for i := range stored {
		member := &stored[i]
		switch {
		case apiequality.Semantic.DeepEqual(member.Spec.PodTemplate, desired):
			moved++
			want := h.podTemplateHashOf(cluster, member.Name, member.Spec.PodTemplate)
			if got := memberToken(member); got != want {
				t.Errorf("the roll should write the Pod hash it wants on %s, got %q want %q", member.Name, got, want)
			}
		case apiequality.Semantic.DeepEqual(member.Spec.PodTemplate, original):
			if got := memberToken(member); got != tokens[member.Name] {
				t.Errorf("%s should keep its token %q, got %q", member.Name, tokens[member.Name], got)
			}
		default:
			t.Errorf("member %s carries neither the template it had nor the one the cluster renders, got %+v",
				member.Name, member.Spec.PodTemplate)
		}
	}
	if moved != 1 {
		t.Fatalf("one member should take the template the cluster renders per pass, got %d", moved)
	}

	// The Pod of the member that took the template has not restarted yet, so
	// the roll is still in flight: the template was patched once, and the
	// next pass writes nothing more.
	h.counter.writes = 0
	clusterPass(t, h, cluster)
	if h.counter.writes != 0 {
		t.Errorf("a pass over a roll in flight should write nothing, made %d writes", h.counter.writes)
	}
}

// A member with no template in its spec is still handed the one the cluster
// renders.
func TestMemberWithoutATemplateIsStillHandedTheClusterTemplate(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 3)
	stored := h.storedMember(&members[0])
	stored.Spec.PodTemplate = nil
	if err := h.client.Update(ctx, stored); err != nil {
		t.Fatalf("clearing the template of %s: %v", stored.Name, err)
	}
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	adopted := h.storedMember(&members[0])
	if !apiequality.Semantic.DeepEqual(adopted.Spec.PodTemplate, mustTemplate(t, cluster)) {
		t.Fatalf("the member with no template should be handed the one the cluster renders, got %+v",
			adopted.Spec.PodTemplate)
	}
}

// A member that never came up on the template it was given still takes the
// template the cluster renders now.
func TestNeverReadyMemberStillTakesTheClusterTemplate(t *testing.T) {
	h := newHarness(t)
	cluster, _ := h.readyCluster("east", 3)
	original := mustTemplate(t, cluster).DeepCopy()

	// A template that keeps a member from coming up: the roll hands it to one
	// member and restarts the Pod of that member on it.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{"--no-such-flag=true"}
	cluster = h.reupdate(cluster)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	stuck := ""
	for _, member := range h.members(cluster) {
		if !apiequality.Semantic.DeepEqual(member.Spec.PodTemplate, original) {
			stuck = member.Name
		}
	}
	if stuck == "" {
		t.Fatal("the roll should have handed the new template to one member")
	}

	// etcd never answers under it, and the cluster renders the working
	// template again: the member that never came up takes it back.
	h.setMemberReady(cluster, stuck, false)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = nil
	cluster = h.reupdate(cluster)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	recovered := h.storedMember(memberByName(t, h.members(cluster), stuck))
	if !apiequality.Semantic.DeepEqual(recovered.Spec.PodTemplate, mustTemplate(t, cluster)) {
		t.Fatalf("the never-ready member should take the template the cluster renders, got %+v",
			recovered.Spec.PodTemplate)
	}
}
