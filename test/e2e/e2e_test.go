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
	_ = c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e", Namespace: namespace},
		Spec:       e2eClusterSpec("3.7.0-0", 3),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating the EtcdCluster: %v", err)
	}
	waitReady(t, c, cluster, 3, "3.7.0-0", 8*time.Minute)

	// The user-facing facts of status are set.
	stored := &etcdv1alpha1.EtcdCluster{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cluster), stored); err != nil {
		t.Fatalf("reading the EtcdCluster: %v", err)
	}
	wantEndpoints := []string{
		"https://e2e-0.e2e-peers." + namespace + ".svc:2379",
		"https://e2e-1.e2e-peers." + namespace + ".svc:2379",
		"https://e2e-2.e2e-peers." + namespace + ".svc:2379",
	}
	if stored.Status.AdminSecret != "e2e-admin" || stored.Status.Endpoint != "https://e2e-client."+namespace+".svc:2379" ||
		!slices.Equal(stored.Status.Endpoints, wantEndpoints) || stored.Status.ClusterID == "" {
		t.Errorf("status should carry admin secret, endpoints and cluster ID, got %+v", stored.Status)
	}
	// The client Service is headless: its name resolves to every member that
	// answers.
	clientService := &corev1.Service{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "e2e-client"}, clientService); err != nil {
		t.Fatalf("reading the client Service: %v", err)
	}
	if clientService.Spec.ClusterIP != corev1.ClusterIPNone || clientService.Spec.PublishNotReadyAddresses {
		t.Errorf("the client Service should be headless and resolve to Ready members only, got %+v", clientService.Spec)
	}
	if stored.Spec.PodTemplate == nil || len(stored.Spec.PodTemplate.Spec.Containers) != 1 ||
		stored.Spec.PodTemplate.Spec.Containers[0].Image != "registry.k8s.io/etcd:3.7.0-0" {
		t.Errorf("the spec should carry the Pod template the cluster renders, got %+v", stored.Spec.PodTemplate)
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
	_ = c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}})
	cluster := &etcdv1alpha1.EtcdCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "manual", Namespace: namespace},
		Spec:       e2eClusterSpec("3.7.0-0", 1),
	}
	if err := c.Create(ctx, cluster); err != nil {
		t.Fatalf("creating the EtcdCluster: %v", err)
	}
	waitReady(t, c, cluster, 1, "3.7.0-0", 8*time.Minute)

	member := &etcdv1alpha1.EtcdMember{
		ObjectMeta: metav1.ObjectMeta{Name: "manual-9", Namespace: namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
	}
	if err := c.Create(ctx, member); err != nil {
		t.Fatalf("creating the EtcdMember by hand: %v", err)
	}

	wantEndpoint := "https://manual-9.manual-peers." + namespace + ".svc:2379"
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
		PodTemplate: &corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:      "etcd",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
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
