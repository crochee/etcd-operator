//go:build e2e

// The kind e2e: it drives a real EtcdCluster on a kind cluster with the real
// etcd image and cert-manager. Run it with `make e2e`, which prepares the
// cluster, the images and the operator.
package e2e

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ctrl "sigs.k8s.io/controller-runtime"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

func TestEtcdClusterLifecycleOnKind(t *testing.T) {
	if os.Getenv("E2E_SKIP") != "" {
		t.Skip("E2E_SKIP is set")
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(etcdv1alpha1.AddToScheme(scheme))
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	ctx := context.Background()
	namespace := "etcd-e2e"
	ensureNamespace(t, ctx, c, namespace)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e", Namespace: namespace},
		Spec:       e2eClusterSpec("3.7.0-0", 3),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating the EtcdCluster: %v", err)
	}
	deleteOnCleanup(t, c, cluster)
	waitReady(t, c, cluster, 3, "3.7.0-0", 8*time.Minute)

	// The user-facing facts of status are set.
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the EtcdCluster: %v", err)
	}
	wantEndpoints := []string{
		"https://e2e-0.e2e." + namespace + ".svc:2379",
		"https://e2e-1.e2e." + namespace + ".svc:2379",
		"https://e2e-2.e2e." + namespace + ".svc:2379",
	}
	if stored.Status.AdminSecret != "e2e-admin" ||
		!slices.Equal(stored.Status.Endpoints, wantEndpoints) || stored.Status.ClusterID == "" {
		t.Errorf("status should carry admin secret, endpoints and cluster ID, got %+v", stored.Status)
	}
	if stored.Spec.PodTemplate == nil || len(stored.Spec.PodTemplate.Spec.Containers) != 1 ||
		stored.Spec.PodTemplate.Spec.Containers[0].Name != "etcd" {
		t.Errorf("the spec should carry the user's Pod template with the etcd container, got %+v", stored.Spec.PodTemplate)
	}
	pdb := &policyv1.PodDisruptionBudget{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), pdb); err != nil {
		t.Fatalf("reading the PDB: %v", err)
	}
	if pdb.Spec.MinAvailable.IntValue() != 2 {
		t.Errorf("PDB minAvailable should be 2 for 3 voters, got %d", pdb.Spec.MinAvailable.IntValue())
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "e2e-admin"}, &corev1.Secret{}); err != nil {
		t.Errorf("the admin credential Secret should exist: %v", err)
	}

	// Scale up to 5 through learners, then down to 3.
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) { ec.Spec.Replicas = 5 })
	waitReady(t, c, cluster, 5, "3.7.0-0", 10*time.Minute)
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) { ec.Spec.Replicas = 3 })
	waitReady(t, c, cluster, 3, "3.7.0-0", 8*time.Minute)

	// A version change rolls the members one at a time.
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) { ec.Spec.Version = "3.7.1-0" })
	waitReady(t, c, cluster, 3, "3.7.1-0", 10*time.Minute)

	// Every member carries the template its Pod was started from in its spec.
	var rolled etcdv1alpha1.EtcdMemberList
	if err := c.List(ctx, &rolled, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		t.Fatalf("listing the EtcdMembers: %v", err)
	}
	if len(rolled.Items) != 3 {
		t.Fatalf("the cluster should have 3 members, got %d", len(rolled.Items))
	}
	for _, member := range rolled.Items {
		if member.Spec.PodTemplate == nil || len(member.Spec.PodTemplate.Spec.Containers) != 1 ||
			member.Spec.PodTemplate.Spec.Containers[0].Image != "registry.k8s.io/etcd:3.7.1-0" {
			t.Errorf("member %s should carry the template its Pod was started from in its spec, got %+v", member.Name, member.Spec.PodTemplate)
		}
	}

	// The etcd args written in the Pod template reach every member Pod and
	// become part of the template hash, so changing them rolls the members.
	const extraArg = "--log-level=debug"
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) {
		ec.Spec.PodTemplate.Spec.Containers[0].Args = []string{extraArg}
	})
	waitMemberPodsCarryArgs(t, c, namespace, cluster.Name, 3, []string{extraArg}, nil, 10*time.Minute)
	waitReady(t, c, cluster, 3, "3.7.1-0", 10*time.Minute)
	assertMemberPodsCarryArgs(t, c, namespace, cluster.Name, 3, []string{extraArg}, nil)

	// Record the identity of every member and its data claim before the bad
	// flag: none of them may be replaced while the member does not come up.
	membersBefore := map[string]string{}
	claimsBefore := map[string]string{}
	var before etcdv1alpha1.EtcdMemberList
	if err := c.List(ctx, &before, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		t.Fatalf("listing the EtcdMembers: %v", err)
	}
	for _, member := range before.Items {
		membersBefore[member.Name] = string(member.UID)
		claimName := "data-" + member.Name
		claim := &corev1.PersistentVolumeClaim{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: claimName}, claim); err != nil {
			t.Fatalf("reading the data claim %s of %s: %v", claimName, member.Name, err)
		}
		claimsBefore[claimName] = string(claim.UID)
	}

	// A misspelled flag stops the etcd of the member that gets it from
	// coming up. Past the ready timeout the member is neither recreated nor
	// replaced: its EtcdMember, Pod and data claim stay, and the cluster
	// reports MemberNeverReady.
	const badArg = "--no-such-etcd-flag=1"
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) {
		ec.Spec.PodTemplate.Spec.Containers[0].Args = []string{extraArg, badArg}
	})
	failingPod, stuckMember := waitForPodWithEtcdArg(t, c, namespace, cluster.Name, badArg, 5*time.Minute)
	neverReady := waitClusterReadyCondition(t, c, cluster, metav1.ConditionFalse,
		etcdv1alpha1.ReasonEtcdMemberNeverReady, 10*time.Minute)
	for _, condition := range neverReady.Status.Conditions {
		if condition.Type == etcdv1alpha1.ConditionReady && !strings.Contains(condition.Message, stuckMember) {
			t.Errorf("the %s condition should name %s, got %q",
				etcdv1alpha1.ReasonEtcdMemberNeverReady, stuckMember, condition.Message)
		}
	}
	stuck := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: stuckMember}, stuck); err != nil {
		t.Fatalf("reading the never-ready EtcdMember %s: %v", stuckMember, err)
	}
	if string(stuck.UID) != membersBefore[stuckMember] {
		t.Errorf("the never-ready member should not be replaced, UID changed from %s to %s",
			membersBefore[stuckMember], stuck.UID)
	}
	if !stuck.DeletionTimestamp.IsZero() || stuck.Status.Phase == etcdv1alpha1.EtcdMemberPhaseReplacing {
		t.Errorf("the never-ready member should not be deleted or replaced, got phase %q deleting %v",
			stuck.Status.Phase, !stuck.DeletionTimestamp.IsZero())
	}
	if stuck.Status.RecreateCount != 0 {
		t.Errorf("the never-ready member should not enter the recreate ladder, got recreateCount %d",
			stuck.Status.RecreateCount)
	}
	claimName := "data-" + stuckMember
	claim := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: claimName}, claim); err != nil {
		t.Fatalf("the data claim %s of the never-ready member should still exist: %v", claimName, err)
	}
	if string(claim.UID) != claimsBefore[claimName] {
		t.Errorf("the data claim %s should be the same one, UID changed from %s to %s",
			claimName, claimsBefore[claimName], claim.UID)
	}
	if !claim.DeletionTimestamp.IsZero() {
		t.Errorf("the data claim %s should not be deleted, got %+v", claimName, claim)
	}
	pod := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: stuckMember}, pod); err != nil {
		t.Fatalf("reading the Pod of the never-ready member: %v", err)
	}
	if string(pod.UID) != string(failingPod.UID) {
		t.Errorf("the Pod of the never-ready member should not be recreated, UID changed from %s to %s",
			failingPod.UID, pod.UID)
	}
	if !slices.Contains(etcdArgsOf(pod), badArg) {
		t.Errorf("the Pod of the never-ready member should still carry %s, got %v", badArg, etcdArgsOf(pod))
	}
	var allMembers etcdv1alpha1.EtcdMemberList
	if err := c.List(ctx, &allMembers, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		t.Fatalf("listing the EtcdMembers: %v", err)
	}
	if len(allMembers.Items) != 3 {
		t.Errorf("the cluster should still have 3 members, got %d", len(allMembers.Items))
	}
	for _, member := range allMembers.Items {
		if string(member.UID) != membersBefore[member.Name] {
			t.Errorf("member %s should not be replaced, UID changed from %s to %s",
				member.Name, membersBefore[member.Name], member.UID)
		}
	}

	// Fixing the flag rolls the never-ready member onto the working template
	// and the cluster becomes Ready again, with the same member and claims.
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) {
		ec.Spec.PodTemplate.Spec.Containers[0].Args = []string{extraArg}
	})
	waitMemberPodsCarryArgs(t, c, namespace, cluster.Name, 3, []string{extraArg}, []string{badArg}, 10*time.Minute)
	waitReady(t, c, cluster, 3, "3.7.1-0", 10*time.Minute)
	assertMemberPodsCarryArgs(t, c, namespace, cluster.Name, 3, []string{extraArg}, []string{badArg})
	for _, member := range allMembers.Items {
		claimName := "data-" + member.Name
		claim := &corev1.PersistentVolumeClaim{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: claimName}, claim); err != nil {
			t.Errorf("the data claim %s of %s should survive the recovery: %v", claimName, member.Name, err)
			continue
		}
		if string(claim.UID) != claimsBefore[claimName] {
			t.Errorf("the data claim %s should be the same one after recovery, UID changed from %s to %s",
				claimName, claimsBefore[claimName], claim.UID)
		}
	}
	recovered := &etcdv1alpha1.EtcdMember{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: stuckMember}, recovered); err != nil {
		t.Fatalf("reading the recovered EtcdMember %s: %v", stuckMember, err)
	}
	if string(recovered.UID) != membersBefore[stuckMember] {
		t.Errorf("the recovered member should keep its identity, UID changed from %s to %s",
			membersBefore[stuckMember], recovered.UID)
	}
	if recovered.Status.Phase != etcdv1alpha1.EtcdMemberPhaseReady {
		t.Errorf("the recovered member should be Ready, got phase %q", recovered.Status.Phase)
	}

	// Paused suppresses changes.
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) {
		ec.Spec.Paused = true
		ec.Spec.Replicas = 5
	})
	time.Sleep(15 * time.Second)
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the paused EtcdCluster: %v", err)
	}
	if len(stored.Status.Members) != 3 {
		t.Errorf("a paused cluster should still have 3 members, got %d", len(stored.Status.Members))
	}
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) {
		ec.Spec.Paused = false
		ec.Spec.Replicas = 3
	})

	// Deleting the cluster takes its members and claims with it.
	if err := c.Delete(ctx, cluster); err != nil {
		t.Fatalf("deleting the EtcdCluster: %v", err)
	}
	deadline := time.Now().Add(3 * time.Minute)
	for {
		err := c.Get(ctx, client.ObjectKeyFromObject(cluster), &etcdv1alpha1.EtcdCluster{})
		if apierrors.IsNotFound(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the EtcdCluster should be gone, got %v", err)
		}
		time.Sleep(2 * time.Second)
	}
	var claims corev1.PersistentVolumeClaimList
	if err := c.List(ctx, &claims, client.InNamespace(namespace)); err != nil {
		t.Fatalf("listing the claims: %v", err)
	}
	if len(claims.Items) != 0 {
		t.Errorf("the claims should go with the cluster, got %d", len(claims.Items))
	}
}

// Scaling a three-member cluster to zero keeps only the last member's data
// claim: the members and Pods are gone, the claim still exists and is owned
// by the EtcdCluster (marked retained-data), and status.retainedDataClaim
// names it. Scaling back to one recreates the original member on that claim:
// etcd restores from the WAL, the cluster ID is unchanged and a key written
// before the stop is still readable.
func TestScaleToZeroRetainsAndResumesDataOnKind(t *testing.T) {
	if os.Getenv("E2E_SKIP") != "" {
		t.Skip("E2E_SKIP is set")
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(etcdv1alpha1.AddToScheme(scheme))
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	ctx := context.Background()
	namespace := "etcd-e2e-zero"
	ensureNamespace(t, ctx, c, namespace)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "zero", Namespace: namespace},
		Spec:       e2eClusterSpec("3.7.0-0", 3),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating the EtcdCluster: %v", err)
	}
	deleteOnCleanup(t, c, cluster)
	waitReady(t, c, cluster, 3, "3.7.0-0", 8*time.Minute)

	before := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), before); err != nil {
		t.Fatalf("reading the EtcdCluster: %v", err)
	}
	if before.Status.ClusterID == "" || len(before.Status.Endpoints) != 3 {
		t.Fatalf("the cluster should carry its cluster ID and 3 endpoints, got %+v", before.Status)
	}
	clusterID := before.Status.ClusterID
	const key = "scale-to-zero-key"
	const value = "written-before-scaling-to-zero"
	etcdctl(t, c, namespace, cluster.Name+"-admin", before.Status.Endpoints[0], "put", key, value)

	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) { ec.Spec.Replicas = 0 })
	zeroed := waitClusterReadyCondition(t, c, cluster, metav1.ConditionFalse,
		etcdv1alpha1.ReasonEtcdScaledToZero, 8*time.Minute)
	retainedName := zeroed.Status.RetainedDataClaim
	if retainedName == "" {
		t.Fatalf("status.retainedDataClaim should name the retained claim, got %q", retainedName)
	}
	retainedMember, ok := strings.CutPrefix(retainedName, "data-")
	if !ok || retainedMember == "" {
		t.Fatalf("status.retainedDataClaim should be data-<member>, got %q", retainedName)
	}
	if zeroed.Status.ClusterID != clusterID {
		t.Errorf("scaling to zero should keep the latched cluster ID %q, got %q", clusterID, zeroed.Status.ClusterID)
	}
	if len(zeroed.Status.Members) != 0 || len(zeroed.Status.Endpoints) != 0 {
		t.Errorf("the scaled-to-zero cluster should report no members and no endpoints, got %+v", zeroed.Status)
	}
	var remaining etcdv1alpha1.EtcdMemberList
	if err := c.List(ctx, &remaining, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		t.Fatalf("listing the EtcdMembers: %v", err)
	}
	if len(remaining.Items) != 0 {
		t.Errorf("every EtcdMember should be gone when scaled to zero, got %d", len(remaining.Items))
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		t.Fatalf("listing the member Pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("every member Pod should be gone when scaled to zero, got %d", len(pods.Items))
	}
	var claims corev1.PersistentVolumeClaimList
	if err := c.List(ctx, &claims, client.InNamespace(namespace)); err != nil {
		t.Fatalf("listing the claims: %v", err)
	}
	if len(claims.Items) != 1 || claims.Items[0].Name != retainedName {
		names := make([]string, 0, len(claims.Items))
		for _, claim := range claims.Items {
			names = append(names, claim.Name)
		}
		t.Fatalf("only the retained data claim %s should be left, got %v", retainedName, names)
	}
	claim := &claims.Items[0]
	if !metav1.IsControlledBy(claim, zeroed) {
		t.Errorf("the retained claim should be owned by the EtcdCluster, got %+v", metav1.GetControllerOf(claim))
	}
	if owner := metav1.GetControllerOf(claim); owner == nil || owner.Kind != "EtcdCluster" || owner.Name != cluster.Name {
		t.Errorf("the retained claim's controller should be the EtcdCluster %s, got %+v", cluster.Name, owner)
	}
	if claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel] != "true" {
		t.Errorf("the retained claim should carry %s=true, got labels %v",
			etcdv1alpha1.EtcdRetainedDataLabel, claim.Labels)
	}
	retainedUID := claim.UID

	// Scaling back to one resumes the original member on the retained claim:
	// the cluster ID is unchanged and the key written before the stop is
	// still readable.
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) { ec.Spec.Replicas = 1 })
	waitReady(t, c, cluster, 1, "3.7.0-0", 8*time.Minute)
	resumed := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), resumed); err != nil {
		t.Fatalf("reading the resumed EtcdCluster: %v", err)
	}
	if resumed.Status.ClusterID != clusterID {
		t.Errorf("the resumed cluster should keep its cluster ID %q, got %q", clusterID, resumed.Status.ClusterID)
	}
	var members etcdv1alpha1.EtcdMemberList
	if err := c.List(ctx, &members, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		t.Fatalf("listing the resumed EtcdMembers: %v", err)
	}
	if len(members.Items) != 1 || members.Items[0].Name != retainedMember {
		names := make([]string, 0, len(members.Items))
		for _, member := range members.Items {
			names = append(names, member.Name)
		}
		t.Fatalf("the resumed member should be %s, got %v", retainedMember, names)
	}
	resumedMember := &members.Items[0]
	returnedClaim := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: retainedName}, returnedClaim); err != nil {
		t.Fatalf("the retained claim should still be the same claim after the resume: %v", err)
	}
	if returnedClaim.UID != retainedUID {
		t.Errorf("the resumed member should reuse the retained claim, UID changed from %s to %s",
			retainedUID, returnedClaim.UID)
	}
	waitRetainedClaimReturned(t, c, cluster, retainedName, resumedMember.Name, 2*time.Minute)
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), resumed); err != nil {
		t.Fatalf("reading the EtcdCluster: %v", err)
	}
	if resumed.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should clear after the resume, got %q", resumed.Status.RetainedDataClaim)
	}
	if len(resumed.Status.Endpoints) != 1 {
		t.Fatalf("the resumed cluster should have one endpoint, got %v", resumed.Status.Endpoints)
	}
	got := etcdctl(t, c, namespace, cluster.Name+"-admin", resumed.Status.Endpoints[0], "get", key, "--print-value-only")
	if got != value {
		t.Errorf("the key %s written before scaling to zero should read back %q, got %q", key, value, got)
	}
}

// When the retained data claim is deleted before scaling back up, the
// operator refuses to resume the cluster: it reports Ready=False with
// RetainedDataUnavailable, creates no member or Pod, and keeps the latched
// cluster ID. Setting the accept-empty annotation discards the retained
// record and lets a new empty cluster form with a new cluster ID.
func TestScaleToZeroRefusesMissingRetainedDataUntilAcceptedOnKind(t *testing.T) {
	if os.Getenv("E2E_SKIP") != "" {
		t.Skip("E2E_SKIP is set")
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(etcdv1alpha1.AddToScheme(scheme))
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	ctx := context.Background()
	namespace := "etcd-e2e-zero-refuse"
	ensureNamespace(t, ctx, c, namespace)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "refuse", Namespace: namespace},
		Spec:       e2eClusterSpec("3.7.0-0", 1),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating the EtcdCluster: %v", err)
	}
	deleteOnCleanup(t, c, cluster)
	waitReady(t, c, cluster, 1, "3.7.0-0", 8*time.Minute)
	before := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), before); err != nil {
		t.Fatalf("reading the EtcdCluster: %v", err)
	}
	clusterID := before.Status.ClusterID
	if clusterID == "" {
		t.Fatal("the cluster should have latched its cluster ID")
	}
	const key = "deleted-claim-key"
	const value = "written-before-scaling-to-zero"
	etcdctl(t, c, namespace, cluster.Name+"-admin", before.Status.Endpoints[0], "put", key, value)

	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) { ec.Spec.Replicas = 0 })
	zeroed := waitClusterReadyCondition(t, c, cluster, metav1.ConditionFalse,
		etcdv1alpha1.ReasonEtcdScaledToZero, 8*time.Minute)
	retainedName := zeroed.Status.RetainedDataClaim
	if retainedName == "" {
		t.Fatalf("status.retainedDataClaim should name the retained claim, got %q", retainedName)
	}
	claim := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: retainedName}, claim); err != nil {
		t.Fatalf("reading the retained claim %s: %v", retainedName, err)
	}
	if !metav1.IsControlledBy(claim, zeroed) {
		t.Errorf("the retained claim should be owned by the EtcdCluster, got %+v", metav1.GetControllerOf(claim))
	}
	retainedUID := claim.UID
	if err := c.Delete(ctx, claim); err != nil {
		t.Fatalf("deleting the retained claim: %v", err)
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: retainedName}, &corev1.PersistentVolumeClaim{})
		if apierrors.IsNotFound(err) {
			break
		}
		if err != nil {
			t.Fatalf("reading the deleted retained claim: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("the retained claim %s should be gone", retainedName)
		}
		time.Sleep(2 * time.Second)
	}

	// Scaling back up refuses: no empty cluster is created over the missing
	// data.
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) { ec.Spec.Replicas = 1 })
	refused := waitClusterReadyCondition(t, c, cluster, metav1.ConditionFalse,
		etcdv1alpha1.ReasonEtcdRetainedDataUnavailable, 5*time.Minute)
	if refused.Status.ClusterID != clusterID {
		t.Errorf("the refused cluster should keep the latched cluster ID %q, got %q",
			clusterID, refused.Status.ClusterID)
	}
	if refused.Status.RetainedDataClaim != retainedName {
		t.Errorf("the refused cluster should keep status.retainedDataClaim %q, got %q",
			retainedName, refused.Status.RetainedDataClaim)
	}
	time.Sleep(15 * time.Second)
	var members etcdv1alpha1.EtcdMemberList
	if err := c.List(ctx, &members, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		t.Fatalf("listing the EtcdMembers: %v", err)
	}
	if len(members.Items) != 0 {
		t.Errorf("refusing unusable retained data should create no member, got %d", len(members.Items))
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		t.Fatalf("listing the member Pods: %v", err)
	}
	if len(pods.Items) != 0 {
		t.Errorf("refusing unusable retained data should create no Pod, got %d", len(pods.Items))
	}

	// With the explicit acceptance the cluster forms anew: a fresh data claim
	// is created and the key written before scaling to zero is gone. (The
	// fresh bootstrap can report the same cluster ID: etcd derives member
	// and cluster IDs from the member name, peer URL and cluster token, which
	// are the same for this single-member cluster.)
	update(t, c, cluster, func(ec *etcdv1alpha1.EtcdCluster) {
		if ec.Annotations == nil {
			ec.Annotations = map[string]string{}
		}
		ec.Annotations[etcdv1alpha1.EtcdClusterAcceptEmptyAnnotation] = "true"
	})
	waitReady(t, c, cluster, 1, "3.7.0-0", 8*time.Minute)
	accepted := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), accepted); err != nil {
		t.Fatalf("reading the EtcdCluster after accepting an empty cluster: %v", err)
	}
	if accepted.Status.ClusterID == "" {
		t.Errorf("the cluster formed after accepting empty should latch its cluster ID")
	}
	if accepted.Status.RetainedDataClaim != "" {
		t.Errorf("status.retainedDataClaim should clear after accepting empty, got %q",
			accepted.Status.RetainedDataClaim)
	}
	freshClaim := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: retainedName}, freshClaim); err != nil {
		t.Fatalf("the new cluster should create a fresh data claim %s: %v", retainedName, err)
	}
	if freshClaim.UID == retainedUID {
		t.Errorf("the new cluster should not reuse the deleted retained claim, UID stayed %s", retainedUID)
	}
	if len(accepted.Status.Endpoints) != 1 {
		t.Fatalf("the new cluster should have one endpoint, got %v", accepted.Status.Endpoints)
	}
	if got := etcdctl(t, c, namespace, cluster.Name+"-admin", accepted.Status.Endpoints[0],
		"get", key, "--print-value-only"); got != "" {
		t.Errorf("the cluster formed after accepting empty should not hold the old key %s, got %q", key, got)
	}
}

// A member a user created by hand names its cluster by the
// etcd.crochee.io/cluster label alone: the operator adopts it, hands it the
// template the cluster renders, adds it as a learner and promotes it, and
// the cluster lists it among its endpoints.
func TestAMemberAUserCreatedWithTheClusterLabelJoinsOnKind(t *testing.T) {
	if os.Getenv("E2E_SKIP") != "" {
		t.Skip("E2E_SKIP is set")
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(etcdv1alpha1.AddToScheme(scheme))
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	ctx := context.Background()
	namespace := "etcd-e2e-manual"
	ensureNamespace(t, ctx, c, namespace)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "manual", Namespace: namespace},
		Spec:       e2eClusterSpec("3.7.0-0", 1),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating the EtcdCluster: %v", err)
	}
	deleteOnCleanup(t, c, cluster)
	waitReady(t, c, cluster, 1, "3.7.0-0", 8*time.Minute)

	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "manual-9", Namespace: namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
	}
	if err := c.Create(ctx, member); err != nil {
		t.Fatalf("creating the EtcdMember by hand: %v", err)
	}
	deleteOnCleanup(t, c, member)

	wantEndpoint := "https://manual-9.manual." + namespace + ".svc:2379"
	deadline := time.Now().Add(10 * time.Minute)
	stored := &etcdv1alpha1.EtcdMember{}
	for {
		if err := c.Get(ctx, client.ObjectKeyFromObject(member), stored); err != nil {
			t.Fatalf("reading the EtcdMember: %v", err)
		}
		clusterStored := &etcdv1alpha1.EtcdCluster{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), clusterStored); err != nil {
			t.Fatalf("reading the EtcdCluster: %v", err)
		}
		if stored.Status.State == etcdv1alpha1.EtcdMemberVoter && stored.Status.Ready &&
			slices.Contains(clusterStored.Status.Endpoints, wantEndpoint) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the hand-made member did not join as a Ready voter; member %+v, cluster %+v",
				stored.Status, clusterStored.Status)
		}
		time.Sleep(3 * time.Second)
	}
	if metav1.GetControllerOf(stored) != nil {
		t.Errorf("the hand-made member should stay nobody's, got owner %+v", metav1.GetControllerOf(stored))
	}
	if stored.Spec.PodTemplate == nil || len(stored.Spec.PodTemplate.Spec.Containers) != 1 ||
		stored.Spec.PodTemplate.Spec.Containers[0].Image != "registry.k8s.io/etcd:3.7.0-0" {
		t.Errorf("the hand-made member should have been handed the template the cluster renders, got %+v", stored.Spec.PodTemplate)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "manual-9"}, &corev1.Pod{}); err != nil {
		t.Errorf("the Pod of the hand-made member should exist: %v", err)
	}
}

// An EtcdSnapshot with a PVC destination runs the snapshot-save Job in the
// operator image against one member, writes snapshot.db to a claim the
// operator creates, reports Succeeded with the location/size/revision, and
// keeps the claim and the file when the user deletes the EtcdSnapshot CR
// without the prune annotation.
func TestEtcdSnapshotToPVCSucceedsAndKeepsDataOnDeletion(t *testing.T) {
	if os.Getenv("E2E_SKIP") != "" {
		t.Skip("E2E_SKIP is set")
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(etcdv1alpha1.AddToScheme(scheme))
	c, err := client.New(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	ctx := context.Background()
	namespace := "etcd-e2e-snapshot"
	ensureNamespace(t, ctx, c, namespace)
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "backup", Namespace: namespace},
		Spec:       e2eClusterSpec("3.7.0-0", 1),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating the EtcdCluster: %v", err)
	}
	deleteOnCleanup(t, c, cluster)
	waitReady(t, c, cluster, 1, "3.7.0-0", 8*time.Minute)

	snapName := "backup-snap"
	snap := &etcdv1alpha1.EtcdSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: snapName, Namespace: namespace},
		Spec: etcdv1alpha1.EtcdSnapshotSpec{
			Cluster: cluster.Name,
			Member:  cluster.Name + "-0",
			Destination: etcdv1alpha1.EtcdSnapshotDestination{
				PVC: &etcdv1alpha1.EtcdSnapshotPVC{Size: resource.MustParse("1Gi")},
			},
		},
	}
	if err := c.Create(ctx, snap); err != nil {
		t.Fatalf("creating the EtcdSnapshot: %v", err)
	}
	stored := waitSnapshotSucceeded(t, c, snap, 8*time.Minute)
	claimName := snapName + "-data"
	wantLocation := "pvc://" + claimName + "/snapshot.db"
	if stored.Status.Location != wantLocation || stored.Status.SizeBytes <= 0 || stored.Status.Revision <= 0 ||
		stored.Status.JobName != snapName {
		t.Errorf("the succeeded EtcdSnapshot should report location %q, a positive size and revision and its Job, got %+v",
			wantLocation, stored.Status)
	}
	claim := &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: claimName}, claim); err != nil {
		t.Fatalf("the snapshot claim should exist: %v", err)
	}
	if claim.Status.Phase != corev1.ClaimBound {
		t.Errorf("the snapshot claim should be Bound, got %+v", claim.Status)
	}

	// Run etcdutl snapshot status from the etcd image on the claim: exit 0
	// proves snapshot.db is there and is a readable snapshot.
	reader := runSnapshotReader(t, c, namespace, claimName, snapName+"-reader")
	if err := c.Delete(ctx, reader); err != nil {
		t.Fatalf("deleting the reader Pod: %v", err)
	}
	waitPodGone(t, c, reader, 2*time.Minute)

	// Deleting the EtcdSnapshot without the prune annotation releases its
	// finalizer and keeps the claim and the snapshot file.
	if err := c.Delete(ctx, snap); err != nil {
		t.Fatalf("deleting the EtcdSnapshot: %v", err)
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		err := c.Get(ctx, client.ObjectKeyFromObject(snap), &etcdv1alpha1.EtcdSnapshot{})
		if apierrors.IsNotFound(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the EtcdSnapshot should be gone after the finalizer is released, got %v", err)
		}
		time.Sleep(2 * time.Second)
	}
	// Leave time for the garbage collector to act if it wrongly considered
	// the claim owned by the deleted snapshot.
	time.Sleep(15 * time.Second)
	claim = &corev1.PersistentVolumeClaim{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: claimName}, claim); err != nil {
		t.Fatalf("deleting the EtcdSnapshot without prune should keep its claim: %v", err)
	}
	if !claim.DeletionTimestamp.IsZero() {
		t.Errorf("deleting the EtcdSnapshot without prune should not delete its claim, got %+v", claim)
	}
	runSnapshotReader(t, c, namespace, claimName, snapName+"-reader-after")
}

// etcdctl runs etcdctl in the etcd image against endpoint with the admin
// certificate and returns its standard output without trailing whitespace.
func etcdctl(t *testing.T, c client.Client, namespace, adminSecret, endpoint string, args ...string) string {
	t.Helper()
	ctx := context.Background()
	podName := fmt.Sprintf("%s-etcdctl-%d", adminSecret, time.Now().UnixNano())
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: namespace},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Volumes: []corev1.Volume{{
				Name: "credentials",
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{SecretName: adminSecret},
				},
			}},
			Containers: []corev1.Container{{
				Name:    "etcdctl",
				Image:   "registry.k8s.io/etcd:3.7.0-0",
				Command: []string{"/usr/local/bin/etcdctl"},
				Args: append([]string{
					"--endpoints=" + endpoint,
					"--cacert=/etc/etcd/ca.crt",
					"--cert=/etc/etcd/tls.crt",
					"--key=/etc/etcd/tls.key",
				}, args...),
				VolumeMounts: []corev1.VolumeMount{{
					Name: "credentials", MountPath: "/etc/etcd", ReadOnly: true,
				}},
			}},
		},
	}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatalf("creating the etcdctl Pod: %v", err)
	}
	clientset, err := kubernetes.NewForConfig(ctrl.GetConfigOrDie())
	if err != nil {
		t.Fatalf("creating the clientset: %v", err)
	}
	deadline := time.Now().Add(3 * time.Minute)
	stored := &corev1.Pod{}
	var logs string
	for {
		if err := c.Get(ctx, client.ObjectKeyFromObject(pod), stored); err != nil {
			t.Fatalf("reading the etcdctl Pod: %v", err)
		}
		if stored.Status.Phase == corev1.PodSucceeded || stored.Status.Phase == corev1.PodFailed {
			raw, err := clientset.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{}).Do(ctx).Raw()
			if err != nil {
				t.Fatalf("reading the logs of the etcdctl Pod: %v", err)
			}
			logs = strings.TrimSpace(string(raw))
			if stored.Status.Phase == corev1.PodFailed {
				t.Fatalf("etcdctl %v failed: %s", args, logs)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the etcdctl Pod did not finish; status %+v", stored.Status)
		}
		time.Sleep(2 * time.Second)
	}
	if err := c.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("deleting the etcdctl Pod: %v", err)
	}
	return logs
}

// waitRetainedClaimReturned waits until the retained claim is owned by the
// member that resumed it again and no longer carries the retention marker.
func waitRetainedClaimReturned(t *testing.T, c client.Client, cluster *etcdv1alpha1.EtcdCluster,
	claimName, memberName string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	ctx := context.Background()
	for {
		member := &etcdv1alpha1.EtcdMember{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: memberName}, member); err != nil {
			t.Fatalf("reading the resumed EtcdMember %s: %v", memberName, err)
		}
		claim := &corev1.PersistentVolumeClaim{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: claimName}, claim); err != nil {
			t.Fatalf("reading the retained claim %s: %v", claimName, err)
		}
		_, marked := claim.Labels[etcdv1alpha1.EtcdRetainedDataLabel]
		if metav1.IsControlledBy(claim, member) && !marked {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the retained claim %s should be returned to %s; owner %+v labels %v",
				claimName, memberName, metav1.GetControllerOf(claim), claim.Labels)
		}
		time.Sleep(2 * time.Second)
	}
}

// waitSnapshotSucceeded waits for snapshot to reach Succeeded and returns it.
func waitSnapshotSucceeded(t *testing.T, c client.Client, snapshot *etcdv1alpha1.EtcdSnapshot, timeout time.Duration) *etcdv1alpha1.EtcdSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	stored := &etcdv1alpha1.EtcdSnapshot{}
	for {
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(snapshot), stored); err != nil {
			t.Fatalf("reading the EtcdSnapshot: %v", err)
		}
		switch stored.Status.Phase {
		case etcdv1alpha1.EtcdSnapshotPhaseSucceeded:
			return stored
		case etcdv1alpha1.EtcdSnapshotPhaseFailed:
			t.Fatalf("the EtcdSnapshot failed: %s: %s", stored.Status.Reason, stored.Status.Message)
		}
		if time.Now().After(deadline) {
			t.Fatalf("the EtcdSnapshot did not succeed; status %+v", stored.Status)
		}
		time.Sleep(3 * time.Second)
	}
}

// runSnapshotReader runs `etcdutl snapshot status` of the etcd image on the
// claim, read-only, as the snapshot agent's non-root user, and waits for the
// Pod to succeed.
func runSnapshotReader(t *testing.T, c client.Client, namespace, claimName, podName string) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	runAsUser := int64(65532)
	runAsNonRoot := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: namespace},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: &runAsNonRoot,
				RunAsUser:    &runAsUser,
			},
			Volumes: []corev1.Volume{{
				Name: "backup",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: claimName, ReadOnly: true,
					},
				},
			}},
			Containers: []corev1.Container{{
				Name:    "reader",
				Image:   "registry.k8s.io/etcd:3.7.0-0",
				Command: []string{"/usr/local/bin/etcdutl"},
				Args:    []string{"snapshot", "status", "/backup/snapshot.db"},
				VolumeMounts: []corev1.VolumeMount{{
					Name: "backup", MountPath: "/backup", ReadOnly: true,
				}},
			}},
		},
	}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatalf("creating the snapshot reader Pod: %v", err)
	}
	deadline := time.Now().Add(3 * time.Minute)
	stored := &corev1.Pod{}
	for {
		if err := c.Get(ctx, client.ObjectKeyFromObject(pod), stored); err != nil {
			t.Fatalf("reading the snapshot reader Pod: %v", err)
		}
		switch stored.Status.Phase {
		case corev1.PodSucceeded:
			return stored
		case corev1.PodFailed:
			t.Fatalf("the snapshot reader Pod failed: %+v", stored.Status)
		}
		if time.Now().After(deadline) {
			t.Fatalf("the snapshot reader Pod did not finish; status %+v", stored.Status)
		}
		time.Sleep(2 * time.Second)
	}
}

// waitPodGone waits for pod to be deleted and gone.
func waitPodGone(t *testing.T, c client.Client, pod *corev1.Pod, timeout time.Duration) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	for {
		err := c.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
		if apierrors.IsNotFound(err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the Pod %s should be gone, got %v", pod.Name, err)
		}
		time.Sleep(2 * time.Second)
	}
}

// waitForPodWithEtcdArg waits for one member Pod of the cluster to carry arg
// in the args of its etcd container and returns the Pod and its name.
func waitForPodWithEtcdArg(t *testing.T, c client.Client, namespace, clusterName, arg string, timeout time.Duration) (*corev1.Pod, string) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	for {
		var pods corev1.PodList
		if err := c.List(ctx, &pods, client.InNamespace(namespace),
			client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: clusterName}); err != nil {
			t.Fatalf("listing the member Pods: %v", err)
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			if !pod.DeletionTimestamp.IsZero() {
				continue
			}
			if slices.Contains(etcdArgsOf(pod), arg) {
				return pod.DeepCopy(), pod.Name
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no member Pod carried %s; pods %+v", arg, pods.Items)
		}
		time.Sleep(3 * time.Second)
	}
}

// waitClusterReadyCondition waits for the cluster's Ready condition to carry
// status and reason and returns the stored cluster.
func waitClusterReadyCondition(t *testing.T, c client.Client, cluster *etcdv1alpha1.EtcdCluster,
	status metav1.ConditionStatus, reason string, timeout time.Duration) *etcdv1alpha1.EtcdCluster {
	t.Helper()
	deadline := time.Now().Add(timeout)
	stored := &etcdv1alpha1.EtcdCluster{}
	for {
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(cluster), stored); err != nil {
			t.Fatalf("reading the EtcdCluster: %v", err)
		}
		for _, condition := range stored.Status.Conditions {
			if condition.Type == etcdv1alpha1.ConditionReady && condition.Status == status && condition.Reason == reason {
				return stored.DeepCopy()
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("EtcdCluster did not report Ready=%s reason %s within %s; status %+v",
				status, reason, timeout, stored.Status)
		}
		time.Sleep(3 * time.Second)
	}
}

// waitMemberPodsCarryArgs waits until every member Pod of the cluster carries
// each want arg in its etcd container and none of unwanted.
func waitMemberPodsCarryArgs(t *testing.T, c client.Client, namespace, clusterName string,
	replicas int, want, unwanted []string, timeout time.Duration) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	for {
		var pods corev1.PodList
		if err := c.List(ctx, &pods, client.InNamespace(namespace),
			client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: clusterName}); err != nil {
			t.Fatalf("listing the member Pods: %v", err)
		}
		carrying := len(pods.Items) == replicas
		for i := range pods.Items {
			pod := &pods.Items[i]
			if !pod.DeletionTimestamp.IsZero() {
				carrying = false
				continue
			}
			args := etcdArgsOf(pod)
			for _, arg := range want {
				if !slices.Contains(args, arg) {
					carrying = false
				}
			}
			for _, arg := range unwanted {
				if slices.Contains(args, arg) {
					carrying = false
				}
			}
		}
		if carrying {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the member Pods did not all carry %v without %v; pods %+v", want, unwanted, pods.Items)
		}
		time.Sleep(3 * time.Second)
	}
}

// assertMemberPodsCarryArgs checks that each member Pod's etcd container
// keeps the operator's flags first, carries every want arg and none of
// unwanted.
func assertMemberPodsCarryArgs(t *testing.T, c client.Client, namespace, clusterName string,
	replicas int, want, unwanted []string) {
	t.Helper()
	var pods corev1.PodList
	if err := c.List(context.Background(), &pods, client.InNamespace(namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: clusterName}); err != nil {
		t.Fatalf("listing the member Pods: %v", err)
	}
	if len(pods.Items) != replicas {
		t.Fatalf("the cluster should have %d member Pods, got %d", replicas, len(pods.Items))
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		args := etcdArgsOf(pod)
		if len(args) < 2 || args[0] != "--name" || args[1] != "$(POD_NAME)" {
			t.Errorf("the Pod of %s should carry the operator's flags first, got %v", pod.Name, args)
		}
		for _, arg := range want {
			if !slices.Contains(args, arg) {
				t.Errorf("the Pod of %s should carry %s, got %v", pod.Name, arg, args)
			}
		}
		for _, arg := range unwanted {
			if slices.Contains(args, arg) {
				t.Errorf("the Pod of %s should not carry %s, got %v", pod.Name, arg, args)
			}
		}
	}
}

// ensureNamespace creates the fixed-name Namespace of a test, tolerating one a
// previous e2e run left behind.
func ensureNamespace(t *testing.T, ctx context.Context, c client.Client, name string) {
	t.Helper()
	switch err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}); {
	case err == nil:
	case apierrors.IsAlreadyExists(err):
		// A previous e2e run may have left the namespace behind.
	default:
		t.Fatalf("creating the Namespace %s: %v", name, err)
	}
}

// etcdArgsOf returns the args of the etcd container of a member Pod.
func etcdArgsOf(pod *corev1.Pod) []string {
	for _, container := range pod.Spec.Containers {
		if container.Name == "etcd" {
			return container.Args
		}
	}
	return nil
}

// deleteOnCleanup deletes the object when the test ends, however it ends: a
// test that fails halfway would otherwise leave its members running, and
// their Pods take CPU from the tests after it.
func deleteOnCleanup(t *testing.T, c client.Client, obj client.Object) {
	t.Helper()
	t.Cleanup(func() {
		if err := c.Delete(context.Background(), obj); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting %T %s: %v", obj, obj.GetName(), err)
		}
	})
}

// e2eClusterSpec is the spec of the clusters of the e2e: the etcd image
// repository and version, the data claim template and a Pod template with
// the etcd container the operator overlays.
func e2eClusterSpec(version string, replicas int32) etcdv1alpha1.EtcdClusterSpec {
	return etcdv1alpha1.EtcdClusterSpec{
		Repository: "registry.k8s.io/etcd", Version: version, Replicas: replicas,
		VolumeClaimTemplates: []etcdv1alpha1.EtcdClaimTemplate{{
			Name: "data",
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}},
		// The limit caps what a member may use; the request is what the
		// scheduler reserves for it. A limit alone makes Kubernetes reserve
		// the same amount, and a four-core CI runner cannot fit three members
		// of a CPU each next to its system Pods and the operator.
		PodTemplate: &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "etcd",
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m")},
				Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
			},
		}}}},
	}
}

func update(t *testing.T, c client.Client, cluster *etcdv1alpha1.EtcdCluster, mutate func(*etcdv1alpha1.EtcdCluster)) {
	t.Helper()
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the EtcdCluster: %v", err)
	}
	mutate(stored)
	if err := c.Update(context.Background(), stored); err != nil {
		t.Fatalf("updating the EtcdCluster: %v", err)
	}
}

func waitReady(t *testing.T, c client.Client, cluster *etcdv1alpha1.EtcdCluster, replicas int, version string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	stored := &etcdv1alpha1.EtcdCluster{}
	for {
		if err := c.Get(context.Background(), client.ObjectKeyFromObject(cluster), stored); err != nil {
			t.Fatalf("reading the EtcdCluster: %v", err)
		}
		ready := false
		for _, condition := range stored.Status.Conditions {
			if condition.Type == etcdv1alpha1.ConditionReady && condition.Status == metav1.ConditionTrue {
				ready = true
			}
		}
		voters := 0
		for _, member := range stored.Status.Members {
			if member.State == etcdv1alpha1.EtcdMemberVoter && member.Ready {
				voters++
			}
		}
		// etcd reports its version as 3.7.0 while the spec tag is 3.7.0-0.
		if ready && voters == replicas && len(stored.Status.Members) == replicas &&
			strings.TrimSuffix(stored.Status.Version, "-0") == strings.TrimSuffix(version, "-0") {
			var members etcdv1alpha1.EtcdMemberList
			if err := c.List(context.Background(), &members, client.InNamespace(cluster.Namespace),
				client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
				t.Fatalf("listing the EtcdMembers: %v", err)
			}
			names := make([]string, 0, len(members.Items))
			for _, member := range members.Items {
				names = append(names, member.Name)
			}
			slices.Sort(names)
			want := make([]string, 0, replicas)
			for i := range replicas {
				want = append(want, fmt.Sprintf("%s-%d", cluster.Name, i))
			}
			if slices.Equal(names, want) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("EtcdCluster did not reach %d ready members on %s; status %+v", replicas, version, stored.Status)
		}
		time.Sleep(3 * time.Second)
	}
}
