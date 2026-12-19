package etcd

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// A Pod template that keeps a member from coming up (a bad etcd flag, for
// example) must not cost the member its data: past the ready timeout and
// MaxRecreates alike the member that has never been Ready on the template it
// was given is neither recreated nor replaced, its claim stays and etcd still
// lists it. The cluster reports the stable MemberNeverReady reason instead.
// Once the template is fixed the member takes the working template back and
// becomes Ready again.
func TestNeverReadyMemberOnNewTemplateIsNotRecreatedOrReplaced(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 3)
	original := mustTemplate(t, cluster).DeepCopy()
	claim := h.claim(memberByName(t, members, "east-1"))
	if claim == nil {
		t.Fatal("east-1 has no data claim")
	}
	claimUID, memberID := claim.UID, h.memberIDOf(cluster, "east-1")

	// Change the template. The roll hands it to the first follower, east-1
	// (east-0 leads), and restarts its Pod on it; the other members keep the
	// old template because the roll stops at a member that is not Ready.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{"--no-such-flag=true"}
	cluster = h.reupdate(cluster)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	stuck := h.storedMember(memberByName(t, h.members(cluster), "east-1"))
	if apiequality.Semantic.DeepEqual(stuck.Spec.PodTemplate, original) {
		t.Fatal("the roll should have handed the new template to east-1")
	}
	for _, name := range []string{"east-0", "east-2"} {
		if other := h.storedMember(memberByName(t, h.members(cluster), name)); !apiequality.Semantic.DeepEqual(other.Spec.PodTemplate, original) {
			t.Errorf("%s should still carry the old template, got %+v", name, other.Spec.PodTemplate)
		}
	}

	// The Pod of east-1 runs, but etcd never answers under the new template.
	pod := h.pod(stuck)
	if pod == nil {
		t.Fatal("the Pod of east-1 should have been recreated on the new template")
	}
	pod.Status.Phase = corev1.PodRunning
	if err := h.client.Status().Update(ctx, pod); err != nil {
		t.Fatalf("marking the Pod running: %v", err)
	}
	podUID := pod.UID
	h.setMemberReady(cluster, "east-1", false)
	h.reconcile(cluster) // records the not-ready transition time
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)

	// Past the ready timeout, three times over: no recreate, no replace, no
	// deletion, and the cluster says why.
	for attempt := 1; attempt <= 3; attempt++ {
		h.advance(6 * time.Minute)
		h.protocol.calls = nil
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		member := h.storedMember(memberByName(t, h.members(cluster), "east-1"))
		if member.Status.RecreateCount != 0 {
			t.Fatalf("attempt %d: recreateCount should stay 0, got %d", attempt, member.Status.RecreateCount)
		}
		if member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing || !member.DeletionTimestamp.IsZero() {
			t.Fatalf("attempt %d: the member should not be replaced, phase %q deleting %v",
				attempt, member.Status.Phase, !member.DeletionTimestamp.IsZero())
		}
		if h.callCount("Remove") != 0 {
			t.Fatalf("attempt %d: no member should be removed from etcd", attempt)
		}
		if h.memberIDOf(cluster, "east-1") != memberID {
			t.Fatalf("attempt %d: the member should still be listed in etcd with ID %d", attempt, memberID)
		}
		if got := h.pod(member); got == nil || got.UID != podUID {
			t.Fatalf("attempt %d: the Pod should not be recreated", attempt)
		}
		if got := h.claim(member); got == nil || got.UID != claimUID {
			t.Fatalf("attempt %d: the data claim should not be touched", attempt)
		}
		condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
		if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdMemberNeverReady {
			t.Fatalf("attempt %d: the cluster should report %s, got %+v", attempt, etcdv1alpha1.ReasonEtcdMemberNeverReady, condition)
		}
		if !strings.Contains(condition.Message, "east-1") {
			t.Errorf("attempt %d: the condition should name the member, got %q", attempt, condition.Message)
		}
	}

	// Even a member already at MaxRecreates is not replaced: it stays in etcd
	// and its claim stays.
	stored := h.storedMember(memberByName(t, h.members(cluster), "east-1"))
	stored.Status.RecreateCount = h.reconciler.maxRecreates()
	if err := h.client.Status().Update(ctx, stored); err != nil {
		t.Fatalf("setting recreateCount: %v", err)
	}
	h.advance(6 * time.Minute)
	h.protocol.calls = nil
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	member := h.storedMember(memberByName(t, h.members(cluster), "east-1"))
	if member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing || !member.DeletionTimestamp.IsZero() {
		t.Fatalf("a member at MaxRecreates should not be replaced either, phase %q deleting %v",
			member.Status.Phase, !member.DeletionTimestamp.IsZero())
	}
	if h.callCount("Remove") != 0 {
		t.Error("a member at MaxRecreates should not be removed from etcd")
	}
	if h.memberIDOf(cluster, "east-1") != memberID {
		t.Errorf("the member at MaxRecreates should still be listed in etcd with ID %d", memberID)
	}
	if got := h.claim(member); got == nil || got.UID != claimUID {
		t.Error("the data claim of the member at MaxRecreates should stay")
	}

	// Fix the template: the member takes the old template back, its Pod is
	// restarted on it, it becomes Ready again and its recreate count resets.
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = nil
	cluster = h.reupdate(cluster)
	cluster, after := h.settle(cluster)
	if !h.allReady(cluster) {
		t.Fatalf("the cluster should settle Ready again, got %+v", cluster.Status)
	}
	recovered := h.storedMember(memberByName(t, after, "east-1"))
	if !apiequality.Semantic.DeepEqual(recovered.Spec.PodTemplate, original) {
		t.Errorf("the member should carry the working template again, got %+v", recovered.Spec.PodTemplate)
	}
	if recovered.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReady {
		t.Errorf("the member should be Ready again, got phase %q", recovered.Status.Phase)
	}
	if recovered.Status.RecreateCount != 0 {
		t.Errorf("recreateCount should reset once the member is Ready, got %d", recovered.Status.RecreateCount)
	}
	if h.memberIDOf(cluster, "east-1") != memberID {
		t.Errorf("the recovered member should keep its etcd identity %d", memberID)
	}
	if got := h.claim(recovered); got == nil || got.UID != claimUID {
		t.Error("the data claim should be the same one throughout")
	}
	recoveredPod := h.pod(recovered)
	if recoveredPod == nil {
		t.Fatal("the member should have a Pod again")
	}
	if got, want := recoveredPod.Annotations[etcdv1alpha1.EtcdPodTemplateHashAnnotation],
		h.podTemplateHashOf(cluster, "east-1", recovered.Spec.PodTemplate); got != want {
		t.Errorf("the Pod should run the working template again, hash %q want %q", got, want)
	}
}

// A Pod whose etcd container never starts on the template it was given — it
// exits on a bad flag — is reported the same way: past the ready timeout the
// member is neither recreated nor replaced, its claim stays and the cluster
// reports MemberNeverReady.
func TestNeverReadyMemberWithAnUnstartingPodIsReported(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 3)
	claim := h.claim(memberByName(t, members, "east-1"))
	if claim == nil {
		t.Fatal("east-1 has no data claim")
	}
	claimUID := claim.UID

	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{"--no-such-flag=true"}
	cluster = h.reupdate(cluster)
	h.reconcile(cluster)
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	stuck := h.storedMember(memberByName(t, h.members(cluster), "east-1"))
	pod := h.pod(stuck)
	if pod == nil {
		t.Fatal("the Pod of east-1 should have been recreated on the new template")
	}
	// The Pod does not start: its etcd container cannot run the new template.
	pod.Status.Phase = corev1.PodPending
	if err := h.client.Status().Update(ctx, pod); err != nil {
		t.Fatalf("marking the Pod pending: %v", err)
	}
	podUID := pod.UID
	h.setMemberReady(cluster, "east-1", false)
	h.reconcile(cluster) // records the not-ready transition time
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)

	for attempt := 1; attempt <= 2; attempt++ {
		h.advance(6 * time.Minute)
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		member := h.storedMember(memberByName(t, h.members(cluster), "east-1"))
		if member.Status.RecreateCount != 0 {
			t.Fatalf("attempt %d: recreateCount should stay 0, got %d", attempt, member.Status.RecreateCount)
		}
		if member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing || !member.DeletionTimestamp.IsZero() {
			t.Fatalf("attempt %d: the member should not be replaced, phase %q deleting %v",
				attempt, member.Status.Phase, !member.DeletionTimestamp.IsZero())
		}
		if got := h.pod(member); got == nil || got.UID != podUID {
			t.Fatalf("attempt %d: the Pod should not be recreated", attempt)
		}
		if got := h.claim(member); got == nil || got.UID != claimUID {
			t.Fatalf("attempt %d: the data claim should not be touched", attempt)
		}
		condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
		if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdMemberNeverReady {
			t.Fatalf("attempt %d: the cluster should report %s, got %+v", attempt, etcdv1alpha1.ReasonEtcdMemberNeverReady, condition)
		}
	}
}

// A one-member cluster whose Pod never comes up on a bad template reports
// MemberNeverReady past the ready timeout on the forming and unreachable
// paths too, instead of Unavailable or forming forever.
func TestNeverReadyBeyondFormingOrUnreachableEtcdIsReported(t *testing.T) {
	t.Run("forming seed", func(t *testing.T) {
		h := newHarness(t)
		cluster := h.createCluster("east", `{"version": "3.7.0", "replicas": 1,
			"podTemplate": {"spec": {"containers": [{"name": "etcd", "args": ["--no-such-flag=true"]}]}}}`)
		h.reconcile(cluster) // creates the seed member
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		h.reconcile(cluster) // records the not-ready transition time
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		if members := h.members(cluster); len(members) != 1 || members[0].Name != "east-0" {
			t.Fatalf("the cluster should have the seed member east-0, got %v", memberNames(members))
		}
		h.advance(6 * time.Minute)
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
		if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdMemberNeverReady {
			t.Fatalf("Ready should be False with %s, got %+v", etcdv1alpha1.ReasonEtcdMemberNeverReady, condition)
		}
		if !strings.Contains(condition.Message, "east-0") {
			t.Errorf("the condition should name the member, got %q", condition.Message)
		}
	})

	t.Run("etcd unreachable", func(t *testing.T) {
		h := newHarness(t)
		cluster, _ := h.readyCluster("east", 1)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		cluster.Spec.PodTemplate.Spec.Containers[0].Args = []string{"--no-such-flag=true"}
		cluster = h.reupdate(cluster)
		h.reconcile(cluster) // rolls the seed onto the bad template
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		h.setMemberReady(cluster, "east-0", false)
		h.reconcile(cluster) // records the not-ready transition time
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		h.protocol.mu.Lock()
		h.protocol.failures["Members"] = errUnreachable
		h.protocol.mu.Unlock()
		h.advance(6 * time.Minute)
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
		if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdMemberNeverReady {
			t.Fatalf("Ready should be False with %s, got %+v", etcdv1alpha1.ReasonEtcdMemberNeverReady, condition)
		}
		if !strings.Contains(condition.Message, "east-0") {
			t.Errorf("the condition should name the member, got %q", condition.Message)
		}
	})
}
