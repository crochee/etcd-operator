package etcd

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// harness drives the single EtcdCluster reconciler against the envtest
// control plane with the etcd protocol scripted by fakeProtocol. It plays
// the part of kubelet and etcd too: pods start, members answer, leaders are
// elected and deleted pods finish terminating.
type harness struct {
	t                  *testing.T
	client             client.Client
	counter            *writeCounter
	recorder           *events.FakeRecorder
	protocol           *fakeProtocol
	reconciler         *EtcdClusterReconciler
	memberReconciler   *EtcdMemberReconciler
	snapshotReconciler *EtcdSnapshotReconciler
	now                time.Time
	nextID             uint64
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	counter, recorder, protocol := newWriteCounter(), events.NewFakeRecorder(512), newFakeProtocol()
	c := newClient(t, counter)
	h := &harness{t: t, client: c, counter: counter, recorder: recorder, protocol: protocol,
		now: time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC), nextID: 2000}
	options := Options{
		Client: c, PKI: c, Scheme: etcdScheme, Recorder: recorder, Dial: protocol.dial,
		Now:                     func() time.Time { return h.now },
		MemberReadyTimeout:      5 * time.Minute,
		MaxRecreates:            3,
		SnapshotAgentImage:      "example.com/etcd-operator:test",
		MaxConcurrentReconciles: 1,
	}
	h.reconciler = &EtcdClusterReconciler{Options: options}
	h.memberReconciler = &EtcdMemberReconciler{Options: options}
	h.snapshotReconciler = &EtcdSnapshotReconciler{Options: options}
	return h
}

// advance moves the clock forward by d.
func (h *harness) advance(d time.Duration) { h.now = h.now.Add(d) }

// createCluster creates a namespace of the test, an EtcdCluster called name
// with the JSON spec and its certificates as cert-manager would issue them,
// and returns the stored EtcdCluster.
func (h *harness) createCluster(name, spec string) *etcdv1alpha1.EtcdCluster {
	h.t.Helper()
	ctx := context.Background()
	namespace := newNamespace(h.t, h.client)
	if err := h.client.Create(ctx, newClusterUnstructured(h.t, namespace, name, spec)); err != nil {
		h.t.Fatalf("creating EtcdCluster %s/%s: %v", namespace, name, err)
	}
	cluster := h.storedCluster(namespace, name)
	h.issueCertificates(cluster)
	return cluster
}

// issueCertificates writes the Secrets cert-manager issues for the
// cluster-level certificates of the cluster: the CA of a self-CA cluster and
// the admin certificate. The peer and server certificates belong to the
// members (issueMemberCertificates).
func (h *harness) issueCertificates(cluster *etcdv1alpha1.EtcdCluster) {
	h.t.Helper()
	for _, role := range []string{caSuffix, adminSuffix} {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: cluster.Name + role, Namespace: cluster.Namespace,
				Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
			Data: map[string][]byte{"ca.crt": []byte("the-ca"), "tls.crt": []byte("the " + role + " certificate"), "tls.key": []byte("the key")},
		}
		if err := h.client.Create(context.Background(), secret); err != nil {
			h.t.Fatalf("issuing Secret %s: %v", secret.Name, err)
		}
	}
}

// issueMemberCertificates writes the peer and server Secrets cert-manager
// issues for the Certificates of a member, when they are not there yet.
func (h *harness) issueMemberCertificates(cluster *etcdv1alpha1.EtcdCluster, members []etcdv1alpha1.EtcdMember) {
	h.t.Helper()
	for i := range members {
		if !members[i].DeletionTimestamp.IsZero() {
			continue
		}
		name := members[i].Name
		for _, role := range []string{peerSuffix, serverSuffix} {
			key := client.ObjectKey{Namespace: cluster.Namespace, Name: name + role}
			existing := &corev1.Secret{}
			err := h.client.Get(context.Background(), key, existing)
			if err == nil {
				continue
			}
			if !apierrors.IsNotFound(err) {
				h.t.Fatalf("reading Secret %s: %v", key, err)
			}
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name + role, Namespace: cluster.Namespace,
					Labels: map[string]string{
						etcdv1alpha1.EtcdClusterLabel: cluster.Name,
						etcdv1alpha1.EtcdMemberLabel:  name,
					}},
				Data: map[string][]byte{"ca.crt": []byte("the-ca"), "tls.crt": []byte("the " + role + " certificate of " + name), "tls.key": []byte("the key")},
			}
			if err := h.client.Create(context.Background(), secret); err != nil && !apierrors.IsAlreadyExists(err) {
				h.t.Fatalf("issuing Secret %s: %v", secret.Name, err)
			}
		}
	}
}

func (h *harness) storedCluster(namespace, name string) *etcdv1alpha1.EtcdCluster {
	h.t.Helper()
	cluster := &etcdv1alpha1.EtcdCluster{}
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, cluster); err != nil {
		h.t.Fatalf("reading EtcdCluster %s/%s: %v", namespace, name, err)
	}
	return cluster
}

func (h *harness) reconcile(cluster *etcdv1alpha1.EtcdCluster) ctrl.Result {
	h.t.Helper()
	ctx := context.Background()
	result, err := h.reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	if err != nil {
		h.t.Fatalf("reconciling EtcdCluster %s/%s: %v", cluster.Namespace, cluster.Name, err)
	}
	// The member controller reconciles every member of the cluster, until
	// neither it nor the cluster controller writes anything more.
	if err := h.client.Get(ctx, client.ObjectKeyFromObject(cluster), &etcdv1alpha1.EtcdCluster{}); apierrors.IsNotFound(err) {
		return result
	}
	for range 10 {
		before := h.counter.writes
		cluster := h.storedCluster(cluster.Namespace, cluster.Name)
		// cert-manager issues the peer and server Secrets of each member.
		h.issueMemberCertificates(cluster, h.members(cluster))
		for _, member := range h.members(cluster) {
			if _, err := h.memberReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&member)}); err != nil {
				h.t.Fatalf("reconciling EtcdMember %s: %v", member.Name, err)
			}
		}
		if h.counter.writes == before {
			break
		}
	}
	return result
}

// members lists the EtcdMembers of the cluster the way the reconciler does:
// the ones the operator created for it and the ones a user created by hand,
// which carry its label.
func (h *harness) members(cluster *etcdv1alpha1.EtcdCluster) []etcdv1alpha1.EtcdMember {
	h.t.Helper()
	var list etcdv1alpha1.EtcdMemberList
	if err := h.client.List(context.Background(), &list, client.InNamespace(cluster.Namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: cluster.Name}); err != nil {
		h.t.Fatalf("listing the EtcdMembers: %v", err)
	}
	items := make([]etcdv1alpha1.EtcdMember, 0, len(list.Items))
	items = append(items, list.Items...)
	slices.SortFunc(items, func(a, b etcdv1alpha1.EtcdMember) int { return strings.Compare(a.Name, b.Name) })
	return items
}

func (h *harness) storedMember(member *etcdv1alpha1.EtcdMember) *etcdv1alpha1.EtcdMember {
	h.t.Helper()
	stored := &etcdv1alpha1.EtcdMember{}
	if err := h.client.Get(context.Background(), client.ObjectKeyFromObject(member), stored); err != nil {
		h.t.Fatalf("reading EtcdMember %s: %v", member.Name, err)
	}
	return stored
}

func (h *harness) pod(member *etcdv1alpha1.EtcdMember) *corev1.Pod {
	h.t.Helper()
	pod := &corev1.Pod{}
	err := h.client.Get(context.Background(), client.ObjectKey{Namespace: member.Namespace, Name: member.Name}, pod)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		h.t.Fatalf("reading the Pod of %s: %v", member.Name, err)
	}
	return pod
}

func (h *harness) claim(member *etcdv1alpha1.EtcdMember) *corev1.PersistentVolumeClaim {
	h.t.Helper()
	claim := &corev1.PersistentVolumeClaim{}
	err := h.client.Get(context.Background(), client.ObjectKey{Namespace: member.Namespace, Name: dataClaimName(member)}, claim)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		h.t.Fatalf("reading the claim of %s: %v", member.Name, err)
	}
	return claim
}

// etcdTurn stands in for kubelet and etcd between passes: a member with a
// running Pod is listed as answering by its name; a member whose Pod is gone
// or terminating does not answer; a deleted Pod is finalized; and when no
// voter leads, one is elected.
func (h *harness) etcdTurn(cluster *etcdv1alpha1.EtcdCluster) {
	cluster = h.storedCluster(cluster.Namespace, cluster.Name)
	members := h.members(cluster)
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	for i := range members {
		member := &members[i]
		if !member.DeletionTimestamp.IsZero() {
			continue
		}
		pod := h.pod(member)
		peerURL := PeerURL(cluster, member.Name)
		index := slices.IndexFunc(h.protocol.members, func(listed Member) bool { return listed.PeerURL == peerURL })
		switch {
		case pod != nil && pod.DeletionTimestamp.IsZero():
			if pod.Status.Phase != corev1.PodRunning {
				pod.Status.Phase = corev1.PodRunning
				if err := h.client.Status().Update(context.Background(), pod); err != nil {
					h.t.Fatalf("marking the Pod of %s running: %v", member.Name, err)
				}
			}
			if index < 0 {
				h.nextID++
				h.protocol.members = append(h.protocol.members, Member{
					ID: h.nextID, Name: member.Name, PeerURL: peerURL, ClientURL: ClientURL(cluster, member.Name),
					Ready: true, Version: cluster.Spec.Version,
				})
			} else {
				h.protocol.members[index].Name = member.Name
				h.protocol.members[index].ClientURL = ClientURL(cluster, member.Name)
				h.protocol.members[index].Ready = true
				h.protocol.members[index].Version = cluster.Spec.Version
			}
		case pod != nil && !pod.DeletionTimestamp.IsZero():
			if index >= 0 {
				h.protocol.members[index].Ready = false
				h.protocol.members[index].Leader = false
			}
			// Kubelet finalizes the deleted Pod: envtest has none.
			if err := h.client.Delete(context.Background(), pod, client.GracePeriodSeconds(0)); err != nil && !apierrors.IsNotFound(err) {
				h.t.Fatalf("finalizing the deleted Pod %s: %v", pod.Name, err)
			}
		default:
			if index >= 0 {
				h.protocol.members[index].Ready = false
				h.protocol.members[index].Leader = false
			}
		}
	}
	// A member whose EtcdMember is gone (removed from etcd) is no longer
	// listed: the fake's Remove already dropped it. Here a leader is elected
	// from the answering voters when there is none.
	hasLeader := slices.ContainsFunc(h.protocol.members, func(listed Member) bool { return listed.Leader })
	if !hasLeader {
		for i := range h.protocol.members {
			if !h.protocol.members[i].Learner && h.protocol.members[i].Ready {
				h.protocol.members[i].Leader = true
				break
			}
		}
	}
	if h.protocol.clusterID == 0 && slices.ContainsFunc(h.protocol.members, func(listed Member) bool { return listed.Ready }) {
		h.protocol.clusterID = 1
	}
	h.gc(cluster.Namespace)
}

// gc stands in for the garbage collector and the PVC protection controller
// that envtest has none of: a deleted Pod is finalized, a deleted PVC loses
// its protection finalizer, and a member whose dependents are gone loses the
// foregroundDeletion finalizer.
func (h *harness) gc(namespace string) {
	h.t.Helper()
	ctx := context.Background()
	var pods corev1.PodList
	if err := h.client.List(ctx, &pods, client.InNamespace(namespace)); err == nil {
		for i := range pods.Items {
			pod := &pods.Items[i]
			if !pod.DeletionTimestamp.IsZero() {
				if err := h.client.Delete(ctx, pod, client.GracePeriodSeconds(0)); err != nil && !apierrors.IsNotFound(err) {
					h.t.Fatalf("finalizing pod %s: %v", pod.Name, err)
				}
			}
		}
	}
	var claims corev1.PersistentVolumeClaimList
	if err := h.client.List(ctx, &claims, client.InNamespace(namespace)); err == nil {
		for i := range claims.Items {
			claim := &claims.Items[i]
			if claim.DeletionTimestamp.IsZero() {
				continue
			}
			if len(claim.Finalizers) > 0 {
				base := claim.DeepCopy()
				claim.Finalizers = nil
				if err := h.client.Patch(ctx, claim, client.MergeFrom(base)); err != nil {
					h.t.Fatalf("finalizing claim %s: %v", claim.Name, err)
				}
			}
		}
	}
	var members etcdv1alpha1.EtcdMemberList
	if err := h.client.List(ctx, &members, client.InNamespace(namespace)); err == nil {
		for i := range members.Items {
			member := &members.Items[i]
			if member.DeletionTimestamp.IsZero() || slices.Contains(member.Finalizers, etcdv1alpha1.EtcdMemberFinalizer) {
				continue
			}
			if len(member.Finalizers) > 0 {
				base := member.DeepCopy()
				member.Finalizers = nil
				if err := h.client.Patch(ctx, member, client.MergeFrom(base)); err != nil {
					h.t.Fatalf("collecting member %s: %v", member.Name, err)
				}
			}
		}
	}
}

// allReady reports whether every member of the cluster is a listed answering
// voter.
func (h *harness) allReady(cluster *etcdv1alpha1.EtcdCluster) bool {
	if len(cluster.Status.Members) != int(cluster.Spec.Replicas) {
		return false
	}
	for _, member := range cluster.Status.Members {
		if member.State != etcdv1alpha1.EtcdMemberVoter || !member.Ready {
			return false
		}
	}
	condition := meta.FindStatusCondition(cluster.Status.Conditions, etcdv1alpha1.ConditionReady)
	return condition != nil && condition.Status == metav1.ConditionTrue
}

// settle drives the reconciler and the kubelet/etcd stand-in until the
// cluster is Ready with every member it asks for, and returns it.
func (h *harness) settle(cluster *etcdv1alpha1.EtcdCluster) (*etcdv1alpha1.EtcdCluster, []etcdv1alpha1.EtcdMember) {
	h.t.Helper()
	for range 300 {
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		h.etcdTurn(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		if h.allReady(cluster) && len(h.members(cluster)) == int(cluster.Spec.Replicas) {
			return cluster, h.members(cluster)
		}
	}
	h.t.Fatalf("EtcdCluster %s never became Ready with %d members; status %+v", cluster.Name, cluster.Spec.Replicas, cluster.Status)
	return nil, nil
}

// settleMembers drives the reconciler and the kubelet/etcd stand-in until the
// cluster has want members, every one of them a Ready voter, and returns it:
// a cluster with a member a user created by hand has more members than
// spec.replicas asks for.
func (h *harness) settleMembers(cluster *etcdv1alpha1.EtcdCluster, want int) (*etcdv1alpha1.EtcdCluster, []etcdv1alpha1.EtcdMember) {
	h.t.Helper()
	for range 300 {
		h.reconcile(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		h.etcdTurn(cluster)
		cluster = h.storedCluster(cluster.Namespace, cluster.Name)
		members := h.members(cluster)
		if len(members) != want || len(cluster.Status.Members) != want {
			continue
		}
		all := true
		for _, member := range cluster.Status.Members {
			if member.State != etcdv1alpha1.EtcdMemberVoter || !member.Ready {
				all = false
			}
		}
		condition := meta.FindStatusCondition(cluster.Status.Conditions, etcdv1alpha1.ConditionReady)
		if all && condition != nil && condition.Status == metav1.ConditionTrue {
			return cluster, members
		}
	}
	h.t.Fatalf("EtcdCluster %s never became Ready with %d members; status %+v", cluster.Name, want, cluster.Status)
	return nil, nil
}

// readyCluster creates an EtcdCluster and settles it.
func (h *harness) readyCluster(name string, replicas int) (*etcdv1alpha1.EtcdCluster, []etcdv1alpha1.EtcdMember) {
	h.t.Helper()
	cluster := h.createCluster(name, fmt.Sprintf(`{"version": "3.7.0", "replicas": %d}`, replicas))
	return h.settle(cluster)
}

// reconcileSnapshot runs one pass of the EtcdSnapshot reconciler for snapshot.
func (h *harness) reconcileSnapshot(snapshot *etcdv1alpha1.EtcdSnapshot) ctrl.Result {
	h.t.Helper()
	result, err := h.snapshotReconciler.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: client.ObjectKeyFromObject(snapshot)})
	if err != nil {
		h.t.Fatalf("reconciling EtcdSnapshot %s/%s: %v", snapshot.Namespace, snapshot.Name, err)
	}
	return result
}

// storedSnapshot reads the EtcdSnapshot called snapshot's name.
func (h *harness) storedSnapshot(snapshot *etcdv1alpha1.EtcdSnapshot) *etcdv1alpha1.EtcdSnapshot {
	h.t.Helper()
	stored := &etcdv1alpha1.EtcdSnapshot{}
	if err := h.client.Get(context.Background(), client.ObjectKeyFromObject(snapshot), stored); err != nil {
		h.t.Fatalf("reading EtcdSnapshot %s: %v", snapshot.Name, err)
	}
	return stored
}

// reupdate stores cluster again after a test changed its spec.
func (h *harness) reupdate(cluster *etcdv1alpha1.EtcdCluster) *etcdv1alpha1.EtcdCluster {
	h.t.Helper()
	if err := h.client.Update(context.Background(), cluster); err != nil {
		h.t.Fatalf("updating EtcdCluster %s: %v", cluster.Name, err)
	}
	return h.storedCluster(cluster.Namespace, cluster.Name)
}

// memberIDOf returns the ID etcd gave the member called name.
func (h *harness) memberIDOf(cluster *etcdv1alpha1.EtcdCluster, name string) uint64 {
	h.t.Helper()
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	for _, listed := range h.protocol.members {
		if listed.PeerURL == PeerURL(cluster, name) {
			return listed.ID
		}
	}
	h.t.Fatalf("etcd does not list %s", name)
	return 0
}

// setMemberReady makes etcd list the member as answering or not, as a test
// needs to script a failure.
func (h *harness) setMemberReady(cluster *etcdv1alpha1.EtcdCluster, name string, ready bool) {
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	for i := range h.protocol.members {
		if h.protocol.members[i].PeerURL == PeerURL(cluster, name) {
			h.protocol.members[i].Ready = ready
			if !ready {
				h.protocol.members[i].Leader = false
			}
		}
	}
}

// raiseAlarm sets an alarm on the fake etcd.
func (h *harness) raiseAlarm(alarm Alarm) {
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	h.protocol.alarms = append(h.protocol.alarms, alarm)
}

// dialMark is where probedDialsSince starts counting the dials.
func (h *harness) dialMark() int {
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	return len(h.protocol.dials)
}

// probedDials returns the endpoints of the dials since the mark that asked
// for one endpoint — the probes of the members — sorted.
func (h *harness) probedDialsSince(mark int) []string {
	h.t.Helper()
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	var probed []string
	for _, dial := range h.protocol.dials[mark:] {
		if len(dial.Endpoints) == 1 {
			probed = append(probed, dial.Endpoints[0])
		}
	}
	return slices.Sorted(slices.Values(probed))
}

// callOrder returns the methods the fake protocol saw, in order.
func (h *harness) callOrder() []string {
	h.t.Helper()
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	return slices.Clone(h.protocol.calls)
}

// callCount returns how many times the fake protocol saw the method called.
func (h *harness) callCount(method string) int {
	h.protocol.mu.Lock()
	defer h.protocol.mu.Unlock()
	count := 0
	for _, call := range h.protocol.calls {
		if call == method {
			count++
		}
	}
	return count
}

// versionsOf returns the resourceVersion of everything the reconciler touches
// in the namespace.
func (h *harness) versionsOf(namespace string) map[string]string {
	h.t.Helper()
	versions := map[string]string{}
	for _, kind := range []struct {
		name string
		list client.ObjectList
	}{
		{"EtcdCluster", &etcdv1alpha1.EtcdClusterList{}}, {"EtcdMember", &etcdv1alpha1.EtcdMemberList{}},
		{"EtcdSnapshot", &etcdv1alpha1.EtcdSnapshotList{}}, {"Job", &batchv1.JobList{}},
		{"Service", &corev1.ServiceList{}}, {"ConfigMap", &corev1.ConfigMapList{}},
		{"PersistentVolumeClaim", &corev1.PersistentVolumeClaimList{}}, {"Pod", &corev1.PodList{}},
		{"Secret", &corev1.SecretList{}}, {"Issuer", &certmanagerv1.IssuerList{}},
		{"Certificate", &certmanagerv1.CertificateList{}}, {"PodDisruptionBudget", &policyv1.PodDisruptionBudgetList{}},
	} {
		if err := h.client.List(context.Background(), kind.list, client.InNamespace(namespace)); err != nil {
			h.t.Fatalf("listing %T: %v", kind.list, err)
		}
		if err := meta.EachListItem(kind.list, func(object runtime.Object) error {
			obj := object.(client.Object)
			versions[kind.name+"/"+obj.GetName()] = obj.GetResourceVersion()
			return nil
		}); err != nil {
			h.t.Fatalf("walking %T: %v", kind.list, err)
		}
	}
	return versions
}

// events returns the recorded events as strings so far.
func (h *harness) events() []string {
	h.t.Helper()
	var found []string
	for {
		select {
		case event := <-h.recorder.Events:
			found = append(found, event)
		default:
			return found
		}
	}
}

// conditionOf returns the named condition of the cluster.
func (h *harness) conditionOf(cluster *etcdv1alpha1.EtcdCluster, conditionType string) *metav1.Condition {
	return meta.FindStatusCondition(cluster.Status.Conditions, conditionType)
}
