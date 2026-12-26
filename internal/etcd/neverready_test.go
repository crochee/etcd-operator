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
	// The member answered on the template it was given: its status names the
	// hash of that template.
	answeredMember := memberByName(t, members, "east-1")
	answered, err := memberTemplateHash(cluster, answeredMember, answeredMember.Spec.PodTemplate)
	if err != nil {
		t.Fatal("the Pod template of east-1 should render")
	}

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
	// The member last answered under the template it had before the roll: the
	// memory in its status is stale on the new one until it answers there.
	if stuck.Status.ReadyTemplateHash != answered {
		t.Errorf("the template change should leave the memory of east-1 on the template it answered on, got %q want %q",
			stuck.Status.ReadyTemplateHash, answered)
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
	if recovered.Status.ReadyTemplateHash != answered {
		t.Errorf("the member that answered on the working template again should name it, got %q want %q",
			recovered.Status.ReadyTemplateHash, answered)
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

// The memory of a member that answered lives in its status alone: a member
// whose status does not name the template hash of its spec — none, as after
// an operator upgrade, or the hash of an earlier template — never entered the
// recreate ladder. Past the ready timeout it is neither recreated nor
// replaced, its claim stays and the cluster reports MemberNeverReady. Once it
// answers on its template the pass writes the hash, and the ladder applies to
// it again.
func TestMemberIsNeverReadyWhileItsStatusNamesAnotherTemplate(t *testing.T) {
	for name, memory := range map[string]string{
		"no memory":           "",
		"an earlier template": "the hash of an earlier template",
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			cluster, members := h.readyCluster("east", 3)
			member := h.storedMember(memberByName(t, members, "east-1"))
			memberID := h.memberIDOf(cluster, "east-1")
			pod, claim := h.pod(member), h.claim(member)
			if pod == nil || claim == nil {
				t.Fatalf("east-1 should have a Pod and a data claim, got %+v and %+v", pod, claim)
			}
			podUID, claimUID := pod.UID, claim.UID

			// The status of the member no longer names the template it
			// answered on.
			member.Status.ReadyTemplateHash = memory
			if err := h.client.Status().Update(ctx, member); err != nil {
				t.Fatalf("losing the memory of %s: %v", member.Name, err)
			}

			// The member stops answering: past the ready timeout it stays out
			// of the ladder, and the cluster says why.
			h.setMemberReady(cluster, "east-1", false)
			h.reconcile(cluster) // records the not-ready transition time
			h.advance(6 * time.Minute)
			h.protocol.calls = nil
			h.reconcile(cluster)
			cluster = h.storedCluster(cluster.Namespace, cluster.Name)
			member = h.storedMember(memberByName(t, h.members(cluster), "east-1"))
			if member.Status.RecreateCount != 0 || member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseRecreating {
				t.Fatalf("the member should stay out of the recreate ladder, recreateCount %d phase %q",
					member.Status.RecreateCount, member.Status.Phase)
			}
			if member.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing || !member.DeletionTimestamp.IsZero() {
				t.Fatalf("the member should not be replaced, phase %q deleting %v",
					member.Status.Phase, !member.DeletionTimestamp.IsZero())
			}
			if h.callCount("Remove") != 0 {
				t.Error("no member should be removed from etcd")
			}
			if h.memberIDOf(cluster, "east-1") != memberID {
				t.Errorf("the member should still be listed in etcd with ID %d", memberID)
			}
			if got := h.pod(member); got == nil || got.UID != podUID {
				t.Error("the Pod should not be recreated")
			}
			if got := h.claim(member); got == nil || got.UID != claimUID {
				t.Error("the data claim should not be touched")
			}
			condition := h.conditionOf(cluster, etcdv1alpha1.ConditionReady)
			if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != etcdv1alpha1.ReasonEtcdMemberNeverReady {
				t.Fatalf("the cluster should report %s, got %+v", etcdv1alpha1.ReasonEtcdMemberNeverReady, condition)
			}
			if !strings.Contains(condition.Message, "east-1") {
				t.Errorf("the condition should name the member, got %q", condition.Message)
			}

			// The member answers on the template its Pod runs again: the pass
			// writes the hash of that template into its status...
			h.setMemberReady(cluster, "east-1", true)
			h.reconcile(cluster)
			member = h.storedMember(member)
			hash, err := memberTemplateHash(cluster, member, member.Spec.PodTemplate)
			if err != nil {
				t.Fatal("the Pod template of east-1 should render")
			}
			if member.Status.ReadyTemplateHash != hash {
				t.Fatalf("the member that answered on its template should name it in its status, got %q want %q",
					member.Status.ReadyTemplateHash, hash)
			}

			// ...and the ladder applies to it again.
			h.setMemberReady(cluster, "east-1", false)
			h.reconcile(cluster) // records the not-ready transition time
			h.advance(6 * time.Minute)
			h.reconcile(cluster)
			member = h.storedMember(member)
			if member.Status.RecreateCount != 1 {
				t.Fatalf("a member that answered on its template enters the ladder again, recreateCount %d", member.Status.RecreateCount)
			}
			recreated := h.pod(member)
			if recreated == nil || recreated.UID == podUID || recreated.Annotations[etcdv1alpha1.EtcdRestartAnnotation] != memberToken(member) {
				t.Errorf("the ladder should have recreated the Pod on the token of its member, got %+v", recreated)
			}
		})
	}
}

// A member that answers the etcd protocol from a Pod built from the template
// its spec names carries the hash of that template in its status, and gets it
// in the one status write of its pass: never through a second write.
func TestReadyTemplateHashIsWrittenWithTheMemberStatus(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	cluster, members := h.readyCluster("east", 3)
	for i := range members {
		stored := h.storedMember(&members[i])
		hash, err := memberTemplateHash(cluster, stored, stored.Spec.PodTemplate)
		if err != nil {
			t.Fatalf("the Pod template of %s should render", stored.Name)
		}
		if stored.Status.ReadyTemplateHash != hash {
			t.Errorf("a member that answered on its template should carry its hash in its status, got %q want %q",
				stored.Status.ReadyTemplateHash, hash)
		}
	}

	// The memory is lost, as it is when the operator is upgraded, and the
	// status is stale in one more field: one pass writes both back in the one
	// status write.
	member := h.storedMember(memberByName(t, members, "east-1"))
	hash, err := memberTemplateHash(cluster, member, member.Spec.PodTemplate)
	if err != nil {
		t.Fatal("the Pod template of east-1 should render")
	}
	member.Status.ReadyTemplateHash = ""
	member.Status.Conditions[0].Message = "a stale message"
	if err := h.client.Status().Update(ctx, member); err != nil {
		t.Fatalf("losing the memory of %s: %v", member.Name, err)
	}
	h.counter.writes = 0
	h.reconcile(cluster)
	member = h.storedMember(member)
	if h.counter.writes != 1 {
		t.Errorf("the hash should come back in the one status write of the pass, made %d writes", h.counter.writes)
	}
	if member.Status.ReadyTemplateHash != hash || member.Status.Conditions[0].Message == "a stale message" {
		t.Errorf("the one status write should carry both the hash and the condition, got hash %q want %q, condition %+v",
			member.Status.ReadyTemplateHash, hash, member.Status.Conditions[0])
	}
}

// answeredOn reads the ready memory from the status of the member alone: a
// member whose status names the template hash of its spec answered the etcd
// protocol on its current template, and one whose status names another hash,
// or none, did not. A member with no template in its spec is not judged by
// the never-ready guard; a template that cannot be rendered is one the member
// never answered on.
func TestMemberAnsweredOnIsReadFromTheStatus(t *testing.T) {
	cluster := testCluster()
	member := testPodStateMember(cluster)
	hash, err := memberTemplateHash(cluster, member, member.Spec.PodTemplate)
	if err != nil {
		t.Fatalf("the Pod template should render: %v", err)
	}

	if answeredOn(cluster, member) {
		t.Error("a member whose status names no template has not answered on its template")
	}
	member.Status.ReadyTemplateHash = hash
	if !answeredOn(cluster, member) {
		t.Error("a member whose status names the template hash of its spec answered on it")
	}
	member.Status.ReadyTemplateHash = "an earlier template"
	if answeredOn(cluster, member) {
		t.Error("a member whose status names an earlier template has not answered on its template")
	}

	unrenderable := testPodStateMember(cluster)
	unrenderable.Status.ReadyTemplateHash = hash
	unrenderable.Spec.PodTemplate = testPodTemplate()
	unrenderable.Spec.PodTemplate.Spec.Containers = nil
	if answeredOn(cluster, unrenderable) {
		t.Error("a member whose template cannot be rendered has not answered on it, whatever its status names")
	}

	withoutTemplate := testPodStateMember(cluster)
	withoutTemplate.Status.ReadyTemplateHash = hash
	withoutTemplate.Spec.PodTemplate = nil
	if !answeredOn(cluster, withoutTemplate) {
		t.Error("a member with no template in its spec is not judged by the never-ready guard")
	}
}
