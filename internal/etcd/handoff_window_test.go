package etcd

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	cmmeta "github.com/cert-manager/cert-manager/pkg/apis/meta/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
	certstate "github.com/crochee/etcd-operator/certificate"
)

// The handoff window, made permanent. When a shard moves from one replica to
// another, two managers pass over the same EtcdCluster at once for a moment;
// here two managers of the operator run in one process over one cluster for
// the whole test, neither of them sharded (Options.Sharding is nil: neither
// has a predicate nor an ownership gate). That is the worst case of the
// window, and it lasts. A scale up and down, a roll and a CA rotation are
// driven under it, and what is asserted is what is left once both settle:
// etcd lists the members spec.replicas asks for, by name, none a learner and
// none a ghost; every member has its claims; authentication is on; the status
// agrees with etcd; a roll and a rotation change no identity and recreate no
// claim. The same scenarios run under one manager alone: what is left is the
// same, so a difference would be the concurrency and not the scenario. Both
// run under the two ways etcd answers two passes adding one member as a
// learner at once, the second add accepted or refused.

const (
	// handoffEtcdVersion is the etcd version the cluster runs.
	handoffEtcdVersion = "3.7.0"
	// handoffTick is how often the stand-ins for cert-manager and kubelet
	// look at what is theirs.
	handoffTick = 20 * time.Millisecond
	// handoffRendezvous is how long the live refresh of the first manager
	// waits for the other: both passes then read the same live state before
	// either acts, which is the interleaving the window is at its worst in.
	handoffRendezvous = time.Second
	// handoffSettle is how long a step may take to settle.
	handoffSettle = 2 * time.Minute

	// pvProtectionFinalizer is what the API server puts on a claim, and the
	// PV protection controller takes off a deleted claim no Pod runs.
	pvProtectionFinalizer = "kubernetes.io/pvc-protection"
)

// handoffAdds are the two ways etcd answers two passes adding the same member
// as a learner at once. The scripted protocol by default accepts the second
// add and lists a second entry at the peer URL, the ghost; etcd 3.7 refuses
// it with "etcdserver: Peer URLs already exists", and the pass that got the
// refusal errors out and comes back to a member that is listed already. The
// invariants once both settle are the same.
var handoffAdds = []struct {
	name string
	etcd func(*fakeProtocol) *fakeProtocol
	// refuses says the two managers are expected to get a refusal: they add
	// the same member at once, and the second add is the one refused.
	refuses bool
}{
	{"the accepted add", func(p *fakeProtocol) *fakeProtocol { return p }, false},
	{"the refused add", func(p *fakeProtocol) *fakeProtocol { return p.refusingAListedPeerURL() }, true},
}

// The subtests — a way etcd answers by a scenario by a replica count — run
// side by side: each owns its namespace, its managers and its protocol. What
// one manager leaves is the control the two managers are held against, so a
// scenario compares the two once both of its replica counts are over.
func TestTheHandoffWindowIsHarmless(t *testing.T) {
	scenarios := []struct {
		name string
		run  func(*testing.T, *handoff)
	}{
		{"a scale up and down", func(t *testing.T, h *handoff) { h.scaleUpAndDown(t) }},
		{"a roll", func(t *testing.T, h *handoff) { h.roll(t) }},
		{"a CA rotation", func(t *testing.T, h *handoff) { h.rotateCA(t) }},
	}
	for _, add := range handoffAdds {
		t.Run(add.name, func(t *testing.T) {
			t.Parallel()
			for _, scenario := range scenarios {
				t.Run(scenario.name, func(t *testing.T) {
					t.Parallel()
					// left is what the scenario left under each replica
					// count, by the count.
					var left [3]string
					t.Cleanup(func() {
						if left[2] != left[1] {
							t.Errorf("under two managers the scenario left %s; under one it left %s", left[2], left[1])
						}
					})
					for _, managers := range []int{1, 2} {
						t.Run(fmt.Sprintf("%d manager(s)", managers), func(t *testing.T) {
							t.Parallel()
							h := newHandoff(t, managers, add.etcd)
							scenario.run(t, h)
							// A refusal is what tells the refused add apart:
							// two managers add the same member at once, and
							// the second add is the one refused.
							refused := h.world.protocol.refusedLearners.Load()
							if refused > 0 {
								t.Logf("etcd refused %d adds as a learner", refused)
							}
							if (refused > 0) != (add.refuses && managers == 2) {
								t.Errorf("under %d managers etcd refused %d adds as a learner; a refusal was expected here: %t",
									managers, refused, add.refuses && managers == 2)
							}
							left[managers] = h.left(t)
						})
					}
				})
			}
		})
	}
}

// scaleUpAndDown scales the cluster 1 → 3 → 5 → 3 while the managers
// reconcile.
func (h *handoff) scaleUpAndDown(t *testing.T) {
	for _, replicas := range []int32{3, 5, 3} {
		h.scaleTo(t, replicas)
	}
}

// scaleTo is one step of a scenario: the cluster grows or shrinks to
// replicas under the rendezvous, and every member that is there before and
// after keeps its identity and its claim.
func (h *handoff) scaleTo(t *testing.T, replicas int32) {
	t.Helper()
	before := h.mark(t)
	h.begin()
	h.patchCluster(t, func(cluster *etcdv1alpha1.EtcdCluster) { cluster.Spec.Replicas = replicas })
	h.awaitSettled(t, int(replicas))
	h.end(t, before)
	h.keptIdentity(t, before)
}

// roll changes the Pod template of a three-member cluster, which restarts
// every member one at a time, followers first and the leader last.
func (h *handoff) roll(t *testing.T) {
	h.scaleTo(t, 3)
	before := h.mark(t)
	h.begin()
	h.patchCluster(t, func(cluster *etcdv1alpha1.EtcdCluster) {
		etcd := &cluster.Spec.PodTemplate.Spec.Containers[0]
		etcd.Env = append(etcd.Env, corev1.EnvVar{Name: "HANDOFF_ROLL", Value: "1"})
	})
	h.awaitSettled(t, len(before.ids))
	h.end(t, before)
	h.keptIdentity(t, before)
	h.restartedEveryPod(t, before)
}

// restartedEveryPod fails unless every member the step started with runs a
// new Pod: a roll restarts every member, and so does a rotation.
func (h *handoff) restartedEveryPod(t *testing.T, before handoffMark) {
	t.Helper()
	pods := h.pods(t)
	for member, pod := range before.pods {
		if current := pods[member]; current == pod || current == "" {
			t.Errorf("the Pod of %s was not recreated", member)
		}
	}
}

// rotateCA starts a rotation of the CA of a three-member cluster with the
// one-shot annotation and runs it to Complete, which rolls every member
// twice.
func (h *handoff) rotateCA(t *testing.T) {
	h.scaleTo(t, 3)
	before := h.mark(t)
	root := h.rootCA(t)
	h.begin()
	h.patchCluster(t, func(cluster *etcdv1alpha1.EtcdCluster) {
		if cluster.Annotations == nil {
			cluster.Annotations = map[string]string{}
		}
		cluster.Annotations[etcdv1alpha1.RotateCAAnnotation] = "true"
	})
	err := waitUntil(t.Context(), handoffSettle, func() error {
		if err := h.world.settled(len(before.ids)); err != nil {
			return err
		}
		cluster := h.cluster(t)
		if cluster.Status.CA == nil || cluster.Status.CA.Rotation == nil {
			return errors.New("the rotation is not recorded")
		}
		if phase := cluster.Status.CA.Rotation.Phase; phase != etcdv1alpha1.CARotationPhaseComplete {
			return fmt.Errorf("the rotation is in %s", phase)
		}
		if condition := meta.FindStatusCondition(cluster.Status.Conditions, etcdv1alpha1.ConditionCARotated); condition == nil || condition.Status != metav1.ConditionTrue {
			return errors.New("CARotated is not True")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("the CA rotation of EtcdCluster %s did not complete: %v\n%s", h.world.name, err, h.describe(t))
	}
	h.end(t, before)
	h.keptIdentity(t, before)
	h.restartedEveryPod(t, before)
	if rotated := h.rootCA(t); rotated == root {
		t.Error("the CA did not rotate")
	}
}

// handoff is one cluster under the managers of a test: the world it lives
// in and the managers that pass over it.
type handoff struct {
	world    *handoffWorld
	managers []*handoffManager
}

// handoffManager is one manager of a test, and how many times it dialed the
// etcd protocol of the cluster: only a pass of the cluster controller dials.
type handoffManager struct {
	name  string
	dials atomic.Int64
}

// newHandoff starts managers managers over one namespace, none of them
// sharded, and the stand-ins for cert-manager and kubelet; the etcd the
// members answer from is the one etcd makes of a new fake protocol. Then it
// creates one EtcdCluster of one member under the rendezvous and waits until
// it settles.
func newHandoff(t *testing.T, managers int, etcd func(*fakeProtocol) *fakeProtocol) *handoff {
	t.Helper()
	c := newClient(t, nil)
	world := &handoffWorld{
		t: t, client: c, namespace: newNamespace(t, c), name: objectName(t),
		protocol: etcd(newFakeProtocol()), gate: newRendezvous(), started: make(chan struct{}),
	}
	world.protocol.clusterID = 7
	world.run(t.Context())
	h := &handoff{world: world}
	for i := range managers {
		h.managers = append(h.managers, world.startManager(t, fmt.Sprintf("manager-%d", i)))
	}
	before := h.mark(t)
	h.begin()
	if err := c.Create(t.Context(), newClusterUnstructured(t, world.namespace, world.name,
		fmt.Sprintf(`{"version": %q, "replicas": 1}`, handoffEtcdVersion))); err != nil {
		t.Fatalf("creating EtcdCluster %s: %v", world.name, err)
	}
	h.awaitSettled(t, 1)
	h.end(t, before)
	return h
}

// begin opens a step of the scenario under the rendezvous, with two managers.
func (h *handoff) begin() {
	if len(h.managers) == 2 {
		h.world.gate.arm()
	}
}

// end closes a step: the rendezvous goes away, and the test fails unless
// every manager passed over the cluster during the step and, with two, the
// two of them were inside a pass on it at once.
func (h *handoff) end(t *testing.T, before handoffMark) {
	t.Helper()
	h.world.gate.disarm()
	for i, manager := range h.managers {
		if dials := manager.dials.Load() - before.dials[i]; dials == 0 {
			t.Errorf("%s did not pass over the cluster during the step", manager.name)
		}
	}
	if together := h.world.gate.count() - before.together; len(h.managers) == 2 && together == 0 {
		t.Errorf("the two managers were never inside a pass over the cluster at once")
	} else if len(h.managers) == 2 {
		t.Logf("the two managers were inside a pass over the cluster at once %d times during the step", together)
	}
}

// handoffMark is what a step starts from: the dials of the managers, the
// overlaps of their passes, and the identity of every member and of its data
// claim, with the Pod each runs.
type handoffMark struct {
	dials    []int64
	together int
	ids      map[string]uint64
	claims   map[string]types.UID
	pods     map[string]types.UID
}

func (h *handoff) mark(t *testing.T) handoffMark {
	t.Helper()
	mark := handoffMark{together: h.world.gate.count(), ids: h.memberIDs(), claims: h.claims(t), pods: h.pods(t)}
	for _, manager := range h.managers {
		mark.dials = append(mark.dials, manager.dials.Load())
	}
	return mark
}

// keptIdentity fails unless every member the step started with is the same
// member still, on the same claim: a roll and a rotation restart Pods and
// change nothing else, and a member that survives a scale down survives it
// whole.
func (h *handoff) keptIdentity(t *testing.T, before handoffMark) {
	t.Helper()
	ids, claims := h.memberIDs(), h.claims(t)
	for member, id := range before.ids {
		if current, ok := ids[member]; ok && current != id {
			t.Errorf("%s changed identity: member %d, was %d", member, current, id)
		}
		if current, ok := claims[member]; ok && current != before.claims[member] {
			t.Errorf("the data claim of %s was recreated", member)
		}
	}
}

// memberIDs returns the ID etcd gives every member it lists, by name.
func (h *handoff) memberIDs() map[string]uint64 {
	ids := map[string]uint64{}
	for _, member := range h.world.listed() {
		ids[member.Name] = member.ID
	}
	return ids
}

// claims returns the UID of the data claim of every member, by member.
func (h *handoff) claims(t *testing.T) map[string]types.UID {
	t.Helper()
	claims := map[string]types.UID{}
	for _, member := range h.world.members(t) {
		claim := &corev1.PersistentVolumeClaim{}
		key := client.ObjectKey{Namespace: h.world.namespace, Name: ClaimName("data", member)}
		switch err := h.world.client.Get(t.Context(), key, claim); {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			t.Fatalf("reading the claim %s: %v", key, err)
		default:
			claims[member] = claim.UID
		}
	}
	return claims
}

// pods returns the UID of the Pod of every member, by member.
func (h *handoff) pods(t *testing.T) map[string]types.UID {
	t.Helper()
	pods := map[string]types.UID{}
	for _, member := range h.world.members(t) {
		pod := &corev1.Pod{}
		key := client.ObjectKey{Namespace: h.world.namespace, Name: member}
		switch err := h.world.client.Get(t.Context(), key, pod); {
		case apierrors.IsNotFound(err):
			continue
		case err != nil:
			t.Fatalf("reading the Pod of %s: %v", member, err)
		default:
			pods[member] = pod.UID
		}
	}
	return pods
}

// rootCA returns the certificate the CA Secret of the cluster holds.
func (h *handoff) rootCA(t *testing.T) string {
	t.Helper()
	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: h.world.namespace, Name: h.world.name + caSuffix}
	if err := h.world.client.Get(t.Context(), key, secret); err != nil {
		t.Fatalf("reading Secret %s: %v", key, err)
	}
	return string(secret.Data["tls.crt"])
}

// cluster reads the EtcdCluster straight from the API server.
func (h *handoff) cluster(t *testing.T) *etcdv1alpha1.EtcdCluster {
	t.Helper()
	cluster := &etcdv1alpha1.EtcdCluster{}
	key := client.ObjectKey{Namespace: h.world.namespace, Name: h.world.name}
	if err := h.world.client.Get(t.Context(), key, cluster); err != nil {
		t.Fatalf("reading EtcdCluster %s: %v", key, err)
	}
	return cluster
}

// patchCluster updates the EtcdCluster as a user would, under a conflict
// retry: the managers write its status while the step runs.
func (h *handoff) patchCluster(t *testing.T, mutate func(*etcdv1alpha1.EtcdCluster)) {
	t.Helper()
	key := client.ObjectKey{Namespace: h.world.namespace, Name: h.world.name}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cluster := &etcdv1alpha1.EtcdCluster{}
		if err := h.world.client.Get(t.Context(), key, cluster); err != nil {
			return err
		}
		mutate(cluster)
		return h.world.client.Update(t.Context(), cluster)
	})
	if err != nil {
		t.Fatalf("updating EtcdCluster %s: %v", key, err)
	}
}

// awaitSettled waits until the cluster is settled with replicas members and
// fails with what is wrong when it never is.
func (h *handoff) awaitSettled(t *testing.T, replicas int) {
	t.Helper()
	if err := waitUntil(t.Context(), handoffSettle, func() error { return h.world.settled(replicas) }); err != nil {
		t.Fatalf("EtcdCluster %s did not settle with %d members: %v\n%s", h.world.name, replicas, err, h.describe(t))
	}
}

// left returns what the scenario left, in the terms the control compares:
// the ordinals of the members etcd lists and of the endpoints the status
// publishes — the cluster of every run has a name of its own —, how many
// members are learners, and whether authentication is on.
func (h *handoff) left(t *testing.T) string {
	t.Helper()
	var members, endpoints []string
	learners := 0
	for _, member := range h.world.listed() {
		ordinal, _ := ordinalOf(member.Name)
		members = append(members, strconv.Itoa(ordinal))
		if member.Learner {
			learners++
		}
	}
	for _, endpoint := range h.cluster(t).Status.Endpoints {
		ordinal, _ := ordinalOf(dnsLabel(endpoint))
		endpoints = append(endpoints, strconv.Itoa(ordinal))
	}
	slices.Sort(members)
	slices.Sort(endpoints)
	return fmt.Sprintf("members=%v learners=%d auth=%t endpoints=%v", members, learners, h.world.authEnabled(), endpoints)
}

// describe returns the cluster, what etcd says of it and what runs for it,
// for a failure.
func (h *handoff) describe(t *testing.T) string {
	t.Helper()
	cluster := h.cluster(t)
	ctx, labels := t.Context(), client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: h.world.name}
	var b strings.Builder
	fmt.Fprintf(&b, "EtcdCluster %s: phase %s, conditions %s", h.world.name, cluster.Status.Phase, describeConditions(cluster.Status.Conditions))
	for _, member := range h.world.listed() {
		fmt.Fprintf(&b, "; etcd lists %q at %s (ID %d, learner %t, ready %t, leader %t)",
			member.Name, member.PeerURL, member.ID, member.Learner, member.Ready, member.Leader)
	}
	for _, name := range h.world.members(t) {
		member := &etcdv1alpha1.EtcdMember{}
		if err := h.world.client.Get(ctx, client.ObjectKey{Namespace: h.world.namespace, Name: name}, member); err != nil {
			continue
		}
		fmt.Fprintf(&b, "; EtcdMember %s is %s, %s, ready %t, recreate count %d, member ID %q, annotations %v",
			name, member.Status.Phase, member.Status.State, member.Status.Ready, member.Status.RecreateCount,
			member.Status.MemberID, member.Annotations)
	}
	var pods corev1.PodList
	if err := h.world.client.List(ctx, &pods, client.InNamespace(h.world.namespace), labels); err == nil {
		for _, pod := range pods.Items {
			fmt.Fprintf(&b, "; Pod %s is %s", pod.Name, pod.Status.Phase)
		}
	}
	if failures := h.world.issuer.failures(); failures != "" {
		fmt.Fprintf(&b, "; %s", failures)
	}
	return b.String()
}

// describeConditions returns the conditions with their reason and message.
func describeConditions(conditions []metav1.Condition) string {
	parts := make([]string, 0, len(conditions))
	for _, condition := range conditions {
		parts = append(parts, fmt.Sprintf("%s=%s (%s: %s)", condition.Type, condition.Status, condition.Reason, condition.Message))
	}
	return strings.Join(parts, ", ")
}

// waitUntil polls what until it returns nil and fails with its last answer
// after timeout.
func waitUntil(ctx context.Context, timeout time.Duration, what func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		last := what()
		if last == nil {
			return nil
		}
		if !time.Now().Before(deadline) {
			return last
		}
		timer := time.NewTimer(handoffTick)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// handoffWorld is the world one EtcdCluster of the handoff tests lives in:
// the one etcd protocol its members answer from, which every manager of the
// test dials; a stand-in for cert-manager that issues and re-issues the
// certificates of a rotating CA; a stand-in for kubelet that starts a member
// when its Pod is there and stops it when its Pod is gone; the two
// controllers of a control plane that envtest does not run; and the
// rendezvous that makes the passes of the managers meet.
type handoffWorld struct {
	t         *testing.T
	client    client.Client
	namespace string
	name      string
	protocol  *fakeProtocol
	gate      *rendezvous
	issuer    *handoffIssuer
	// started is closed once the seed formed the cluster: until then the
	// member list does not answer, as a client to an etcd that is not up.
	started   chan struct{}
	startOnce sync.Once
}

// run plays cert-manager, kubelet and the two controllers of a control plane
// envtest does not run until ctx is done, and returns once informers watch
// what they act on.
func (w *handoffWorld) run(ctx context.Context) {
	informers, err := cache.New(controlPlane(w.t), cache.Options{
		Scheme:            etcdScheme,
		DefaultNamespaces: map[string]cache.Config{w.namespace: {}},
	})
	if err != nil {
		w.t.Fatalf("the cache of the stand-ins: %v", err)
	}
	var running sync.WaitGroup
	running.Add(1)
	go func() {
		defer running.Done()
		if err := informers.Start(ctx); err != nil && ctx.Err() == nil {
			w.t.Errorf("the cache of the stand-ins stopped: %v", err)
		}
	}()
	// The stand-ins outlive the managers of the test, which start after the
	// world: a pass still running when the test ends still finds its world.
	w.t.Cleanup(running.Wait)
	w.issuer = &handoffIssuer{world: w, under: map[string]string{}, dirty: map[string]*certmanagerv1.Certificate{}, failed: map[string]error{}}
	kubelet := &handoffKubelet{world: w, pods: map[string]*corev1.Pod{}, started: map[types.UID]bool{}}
	collector := &handoffCollector{world: w, claims: map[string]bool{}, members: map[string]bool{}}
	w.watch(ctx, informers, &certmanagerv1.Certificate{}, w.issuer.changed, nil)
	w.watch(ctx, informers, &corev1.Pod{}, kubelet.changed, kubelet.gone)
	w.watch(ctx, informers, &corev1.PersistentVolumeClaim{}, collector.claimChanged, nil)
	w.watch(ctx, informers, &etcdv1alpha1.EtcdMember{}, collector.memberChanged, nil)
	running.Add(1)
	go func() {
		defer running.Done()
		ticker := time.NewTicker(handoffTick)
		defer ticker.Stop()
		for {
			w.issuer.tick(ctx)
			kubelet.tick(ctx)
			collector.tick(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// watch calls changed for every object of the kind the informer of the
// cache of the stand-ins sees added or changed, and gone for every one it
// sees deleted.
func (w *handoffWorld) watch(ctx context.Context, informers cache.Cache, kind client.Object, changed, gone func(any)) {
	w.t.Helper()
	informer, err := informers.GetInformer(ctx, kind)
	if err != nil {
		w.t.Fatalf("watching the %Ts: %v", kind, err)
	}
	_, err = informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc: changed, UpdateFunc: func(_, object any) { changed(object) }, DeleteFunc: gone,
	})
	if err != nil {
		w.t.Fatalf("handling the %Ts: %v", kind, err)
	}
}

// handoffCollector plays the two controllers of a control plane that envtest
// does not run, each of which lets an object go once the operator did its
// part. The API server puts kubernetes.io/pvc-protection on every claim; the
// PV protection controller takes it off a claim that is being deleted and
// that no Pod runs. A foreground deletion puts foregroundDeletion on the
// object; the garbage collector takes it off once the dependents are gone,
// which the operator makes sure of before it releases its own finalizer.
type handoffCollector struct {
	world *handoffWorld
	mu    sync.Mutex
	// claims and members are the names of the objects to look at.
	claims  map[string]bool
	members map[string]bool
}

func (c *handoffCollector) claimChanged(object any) {
	if claim, ok := object.(*corev1.PersistentVolumeClaim); ok {
		c.mu.Lock()
		c.claims[claim.Name] = true
		c.mu.Unlock()
	}
}

func (c *handoffCollector) memberChanged(object any) {
	if member, ok := object.(*etcdv1alpha1.EtcdMember); ok {
		c.mu.Lock()
		c.members[member.Name] = true
		c.mu.Unlock()
	}
}

// tick looks at every claim and EtcdMember that changed since the last tick.
func (c *handoffCollector) tick(ctx context.Context) {
	c.mu.Lock()
	claims, members := slices.Collect(maps.Keys(c.claims)), slices.Collect(maps.Keys(c.members))
	clear(c.claims)
	clear(c.members)
	c.mu.Unlock()
	for _, name := range claims {
		if err := c.release(ctx, &corev1.PersistentVolumeClaim{}, name, pvProtectionFinalizer, nil); err != nil && ctx.Err() == nil {
			c.world.t.Errorf("taking the protection off claim %s: %v", name, err)
		}
	}
	// The finalizer of the operator is released last: the Pod, the claims
	// and the certificates of the member are gone by then.
	after := func(object client.Object) bool {
		return !slices.Contains(object.GetFinalizers(), etcdv1alpha1.EtcdMemberFinalizer)
	}
	for _, name := range members {
		if err := c.release(ctx, &etcdv1alpha1.EtcdMember{}, name, metav1.FinalizerDeleteDependents, after); err != nil && ctx.Err() == nil {
			c.world.t.Errorf("finishing the deletion of EtcdMember %s: %v", name, err)
		}
	}
}

// release takes the finalizer off the object called name once it is being
// deleted, carries the finalizer and after says so, and leaves the rest
// alone.
func (c *handoffCollector) release(ctx context.Context, object client.Object, name, finalizer string,
	after func(client.Object) bool) error {
	if err := c.world.client.Get(ctx, client.ObjectKey{Namespace: c.world.namespace, Name: name}, object); err != nil {
		return client.IgnoreNotFound(err)
	}
	if object.GetDeletionTimestamp().IsZero() || !slices.Contains(object.GetFinalizers(), finalizer) {
		return nil
	}
	if after != nil && !after(object) {
		return nil
	}
	base := object.DeepCopyObject().(client.Object)
	object.SetFinalizers(slices.DeleteFunc(slices.Clone(object.GetFinalizers()), func(f string) bool { return f == finalizer }))
	return c.world.client.Patch(ctx, object, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

// startManager runs one manager of the operator over the namespace until the
// test ends, with the three controllers registered through SetupWithManager
// and no sharding: Options.Sharding is nil, so the manager has no predicate
// and no ownership gate, and passes over the cluster like the other one.
func (w *handoffWorld) startManager(t *testing.T, name string) *handoffManager {
	t.Helper()
	m := &handoffManager{name: name}
	startManagerWithCache(t, controlPlane(t), fleetCacheOptions(t, w.namespace), func(mgr ctrl.Manager) error {
		return SetupWithManager(mgr, Options{
			Client: mgr.GetClient(), Scheme: etcdScheme, Dial: w.dialFor(name, &m.dials),
			SnapshotAgentImage: testSnapshotAgentImage,
		})
	})
	return m
}

// dialFor is the DialFunc of one manager: the protocol of the cluster behind
// the rendezvous, counting the dials.
func (w *handoffWorld) dialFor(manager string, dials *atomic.Int64) DialFunc {
	return func(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
		protocol, err := w.protocol.dial(ctx, endpoints, identity)
		if err != nil {
			return nil, err
		}
		dials.Add(1)
		return &gatedProtocol{Protocol: protocol, world: w, gate: w.gate, manager: manager}, nil
	}
}

// listed returns what etcd lists, in the order it lists it.
func (w *handoffWorld) listed() []Member {
	w.protocol.mu.Lock()
	defer w.protocol.mu.Unlock()
	return slices.Clone(w.protocol.members)
}

// authEnabled reports whether the cluster authenticates its clients.
func (w *handoffWorld) authEnabled() bool {
	w.protocol.mu.Lock()
	defer w.protocol.mu.Unlock()
	return w.protocol.authEnabled
}

// members returns the names of the EtcdMembers of the cluster, sorted.
func (w *handoffWorld) members(t *testing.T) []string {
	t.Helper()
	var list etcdv1alpha1.EtcdMemberList
	if err := w.client.List(t.Context(), &list, client.InNamespace(w.namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: w.name}); err != nil {
		t.Fatalf("listing the EtcdMembers: %v", err)
	}
	names := make([]string, 0, len(list.Items))
	for _, member := range list.Items {
		names = append(names, member.Name)
	}
	slices.Sort(names)
	return names
}

// settled reports what is wrong with the cluster when it is not settled with
// replicas members, and nil when it is. Settled is: etcd lists exactly the
// members spec.replicas asks for, by name, each a voter that answers, and
// nothing else — no learner, no ghost, nobody twice; every member has its
// claims; authentication is on; the EtcdMembers agree with etcd; and the
// status of the cluster says the same: Ready, its members, its endpoints.
func (w *handoffWorld) settled(replicas int) error {
	ctx := context.Background()
	cluster := &etcdv1alpha1.EtcdCluster{}
	if err := w.client.Get(ctx, client.ObjectKey{Namespace: w.namespace, Name: w.name}, cluster); err != nil {
		return err
	}
	want := make([]string, 0, replicas)
	for ordinal := range replicas {
		want = append(want, MemberName(cluster, ordinal))
	}
	var problems []string
	listed := w.listed()
	names := make([]string, 0, len(listed))
	ids := map[string]uint64{}
	for _, member := range listed {
		names = append(names, member.Name)
		ids[member.Name] = member.ID
		if member.Name == "" || member.Learner || !member.Ready {
			problems = append(problems, fmt.Sprintf("etcd lists %q at %s as ID %d, learner %t, ready %t",
				member.Name, member.PeerURL, member.ID, member.Learner, member.Ready))
		}
	}
	slices.Sort(names)
	if !slices.Equal(names, want) {
		problems = append(problems, fmt.Sprintf("etcd lists %v, want %v", names, want))
	}
	if !w.authEnabled() {
		problems = append(problems, "authentication is off")
	}
	var members etcdv1alpha1.EtcdMemberList
	if err := w.client.List(ctx, &members, client.InNamespace(w.namespace),
		client.MatchingLabels{etcdv1alpha1.EtcdClusterLabel: w.name}); err != nil {
		return err
	}
	memberNames := make([]string, 0, len(members.Items))
	for _, member := range members.Items {
		memberNames = append(memberNames, member.Name)
		if !member.DeletionTimestamp.IsZero() {
			problems = append(problems, fmt.Sprintf("EtcdMember %s is being deleted", member.Name))
			continue
		}
		if member.Status.State != etcdv1alpha1.EtcdMemberVoter || !member.Status.Ready {
			problems = append(problems, fmt.Sprintf("EtcdMember %s is %s and %s, ready %t", member.Name, member.Status.Phase, member.Status.State, member.Status.Ready))
		}
		for _, template := range cluster.Spec.VolumeClaimTemplates {
			claim := &corev1.PersistentVolumeClaim{}
			name := ClaimName(template.Name, member.Name)
			switch err := w.client.Get(ctx, client.ObjectKey{Namespace: w.namespace, Name: name}, claim); {
			case apierrors.IsNotFound(err):
				problems = append(problems, fmt.Sprintf("EtcdMember %s has no claim %s", member.Name, name))
			case err != nil:
				return err
			case !claim.DeletionTimestamp.IsZero():
				problems = append(problems, fmt.Sprintf("the claim %s is being deleted", name))
			}
		}
	}
	slices.Sort(memberNames)
	if !slices.Equal(memberNames, want) {
		problems = append(problems, fmt.Sprintf("the EtcdMembers are %v, want %v", memberNames, want))
	}
	status := cluster.Status
	if condition := meta.FindStatusCondition(status.Conditions, etcdv1alpha1.ConditionReady); condition == nil || condition.Status != metav1.ConditionTrue {
		problems = append(problems, fmt.Sprintf("the cluster is not Ready: %s", describeConditions(status.Conditions)))
	}
	if status.ObservedGeneration != cluster.Generation {
		problems = append(problems, fmt.Sprintf("the status observed generation %d and the cluster is at %d", status.ObservedGeneration, cluster.Generation))
	}
	statusNames := make([]string, 0, len(status.Members))
	for _, member := range status.Members {
		statusNames = append(statusNames, member.Name)
		if member.State != etcdv1alpha1.EtcdMemberVoter || !member.Ready || member.MemberID != strconv.FormatUint(ids[member.Name], 10) {
			problems = append(problems, fmt.Sprintf("status.members has %s as %s, ready %t, member %s; etcd lists it as %d",
				member.Name, member.State, member.Ready, member.MemberID, ids[member.Name]))
		}
	}
	slices.Sort(statusNames)
	if !slices.Equal(statusNames, want) {
		problems = append(problems, fmt.Sprintf("status.members is %v, want %v", statusNames, want))
	}
	if !slices.Equal(status.Endpoints, EndpointURLs(cluster, want)) {
		problems = append(problems, fmt.Sprintf("status.endpoints is %v, want %v", status.Endpoints, EndpointURLs(cluster, want)))
	}
	if len(problems) == 0 {
		return nil
	}
	return errors.New(strings.Join(problems, "; "))
}

// rendezvous makes the passes of the managers meet. Armed, the live refresh
// of a pass — its MemberList, what every decision of the pass is made from —
// waits for the live refresh of a pass of another manager before it reads,
// up to handoffRendezvous; both passes then act on the same view of etcd.
// It counts the times two managers were inside a live refresh at once,
// armed or not.
type rendezvous struct {
	mu       sync.Mutex
	armed    bool
	inside   map[string]int
	released chan struct{}
	together int
}

func newRendezvous() *rendezvous {
	return &rendezvous{inside: map[string]int{}}
}

func (g *rendezvous) arm() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.armed = true
}

func (g *rendezvous) disarm() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.armed = false
	g.release()
}

// count returns how many times two managers were inside a live refresh at
// once.
func (g *rendezvous) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.together
}

// release lets every pass that waits through; the mutex is held.
func (g *rendezvous) release() {
	if g.released != nil {
		close(g.released)
		g.released = nil
	}
}

// enter is where the live refresh of a pass of manager begins; the function
// it returns is where it ends.
func (g *rendezvous) enter(ctx context.Context, manager string) func() {
	g.mu.Lock()
	g.inside[manager]++
	var wait <-chan struct{}
	if len(g.inside) >= 2 {
		// Another manager is inside: this is the overlap, and the end of
		// the wait of whoever came first.
		g.together++
		g.release()
	} else if g.armed {
		if g.released == nil {
			g.released = make(chan struct{})
		}
		wait = g.released
	}
	g.mu.Unlock()
	if wait != nil {
		timer := time.NewTimer(handoffRendezvous)
		select {
		case <-wait:
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.inside[manager]--; g.inside[manager] <= 0 {
			delete(g.inside, manager)
		}
	}
}

// gatedProtocol is the protocol of the cluster as one manager dials it: its
// member list answers once the cluster is formed, and its live refresh goes
// through the rendezvous.
type gatedProtocol struct {
	Protocol
	world   *handoffWorld
	gate    *rendezvous
	manager string
}

func (p *gatedProtocol) Members(ctx context.Context) ([]Member, uint64, error) {
	select {
	case <-p.world.started:
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
	leave := p.gate.enter(ctx, p.manager)
	defer leave()
	return p.Protocol.Members(ctx)
}

// handoffIssuer is the stand-in for cert-manager. It issues every Certificate
// of the namespace into the Secret the Certificate names, signed as its
// Issuer says: a self-signed Issuer signs with the key it issues, a CA Issuer
// with the Secret it names. So the root of a rotation comes to be: under the
// rotating Issuer it is a new CA signed by the frozen old one, and ca.crt is
// that old CA. It issues a Certificate again when the operator asks for it
// (the Issuing condition set, how a re-issuance is requested) and when the
// Certificate changes its Issuer (how the root comes under the rotating one);
// every issuance is a new key, and the Secret carries the labels of the
// Certificate's secretTemplate, the labels the operator reads its PKI
// through. Once issued, the Certificate says so: Ready True and Issuing
// False.
type handoffIssuer struct {
	world *handoffWorld
	mu    sync.Mutex
	// under is the Issuer each Certificate was last issued under; dirty the
	// Certificates to look at again; failed what kept the stand-in from
	// issuing each, for the failure message.
	under  map[string]string
	dirty  map[string]*certmanagerv1.Certificate
	failed map[string]error
	serial atomic.Int64
}

// changed notes a Certificate that was added or changed.
func (i *handoffIssuer) changed(object any) {
	if certificate, ok := object.(*certmanagerv1.Certificate); ok {
		i.mu.Lock()
		i.dirty[certificate.Name] = certificate
		i.mu.Unlock()
	}
}

// tick looks at every Certificate that changed since the last tick; one it
// cannot issue yet stays for the next tick.
func (i *handoffIssuer) tick(ctx context.Context) {
	i.mu.Lock()
	dirty := maps.Clone(i.dirty)
	clear(i.dirty)
	i.mu.Unlock()
	for name, certificate := range dirty {
		err := i.serve(ctx, certificate)
		if err != nil && ctx.Err() != nil {
			return
		}
		i.mu.Lock()
		delete(i.failed, name)
		if err != nil {
			// Retried every tick: a Certificate is issued before its Issuer
			// has a CA to sign with, for one.
			i.dirty[name], i.failed[name] = certificate, err
		}
		i.mu.Unlock()
	}
}

// failures returns what keeps the stand-in from issuing, for a failure
// message.
func (i *handoffIssuer) failures() string {
	i.mu.Lock()
	defer i.mu.Unlock()
	var failures []string
	for name, err := range i.failed {
		failures = append(failures, fmt.Sprintf("cert-manager could not issue Certificate %s: %v", name, err))
	}
	slices.Sort(failures)
	return strings.Join(failures, "; ")
}

// serve issues certificate when it is to be issued, and makes its status say
// it is issued.
func (i *handoffIssuer) serve(ctx context.Context, certificate *certmanagerv1.Certificate) error {
	issuerName := certificate.Spec.IssuerRef.Name
	i.mu.Lock()
	under, issued := i.under[certificate.Name]
	i.mu.Unlock()
	secret := &corev1.Secret{}
	err := i.world.client.Get(ctx, client.ObjectKey{Namespace: certificate.Namespace, Name: certificate.Spec.SecretName}, secret)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	exists := err == nil
	if exists && issued && under == issuerName && !handoffIssuing(certificate) {
		return i.confirm(ctx, certificate)
	}
	signer, signerKey, err := i.signer(ctx, certificate)
	if err != nil {
		return err
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	serial, now := i.serial.Add(1), time.Now().Add(-time.Hour)
	var issuedPEM, caPEM []byte
	switch {
	case certificate.Spec.IsCA && signer == nil:
		cert, err := handoffCA(key, nil, nil, serial, now)
		if err != nil {
			return err
		}
		issuedPEM, caPEM = etcdCertPEM(cert), etcdCertPEM(cert)
	case certificate.Spec.IsCA:
		cert, err := handoffCA(key, signer, signerKey, serial, now)
		if err != nil {
			return err
		}
		issuedPEM, caPEM = etcdCertPEM(cert), etcdCertPEM(signer)
	case signer != nil:
		cert, err := handoffLeaf(key, signer, signerKey, serial, now, certificate.Spec.CommonName)
		if err != nil {
			return err
		}
		issuedPEM, caPEM = etcdCertPEM(cert), etcdCertPEM(signer)
	default:
		return fmt.Errorf("Issuer %s of Certificate %s signs with nothing a leaf is signed with", issuerName, certificate.Name)
	}
	data := map[string][]byte{"ca.crt": caPEM, "tls.crt": issuedPEM, "tls.key": handoffKeyPEM(key)}
	labels := maps.Clone(certificate.Labels)
	if template := certificate.Spec.SecretTemplate; template != nil && template.Labels != nil {
		labels = maps.Clone(template.Labels)
	}
	if !exists {
		secret = &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name: certificate.Spec.SecretName, Namespace: certificate.Namespace, Labels: labels}, Data: data}
		if err := i.world.client.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	} else {
		secret.Data = data
		if err := i.world.client.Update(ctx, secret); err != nil {
			return err
		}
	}
	i.mu.Lock()
	i.under[certificate.Name] = issuerName
	i.mu.Unlock()
	return i.confirm(ctx, certificate)
}

// confirm makes the status of the Certificate say it is issued, when it does
// not: the operator reads the state off it.
func (i *handoffIssuer) confirm(ctx context.Context, certificate *certmanagerv1.Certificate) error {
	if !handoffIssuing(certificate) && handoffIssued(certificate) {
		return nil
	}
	fresh := &certmanagerv1.Certificate{}
	key := client.ObjectKey{Namespace: certificate.Namespace, Name: certificate.Name}
	if err := i.world.client.Get(ctx, key, fresh); err != nil {
		return err
	}
	if !handoffIssuing(fresh) && handoffIssued(fresh) {
		return nil
	}
	now := ptr.To(metav1.NewTime(time.Now()))
	fresh.Status.Conditions = []certmanagerv1.CertificateCondition{
		{Type: certmanagerv1.CertificateConditionReady, Status: cmmeta.ConditionTrue, Reason: certmanagerv1.CertificateRequestReasonIssued,
			Message: "Certificate is up to date", ObservedGeneration: fresh.Generation, LastTransitionTime: now},
		{Type: certmanagerv1.CertificateConditionIssuing, Status: cmmeta.ConditionFalse, Reason: certmanagerv1.CertificateRequestReasonIssued,
			Message: "Certificate issued", ObservedGeneration: fresh.Generation, LastTransitionTime: now},
	}
	return i.world.client.Status().Update(ctx, fresh)
}

// signer returns the CA the Issuer of certificate signs with, nil for a
// self-signed Issuer.
func (i *handoffIssuer) signer(ctx context.Context, certificate *certmanagerv1.Certificate) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	issuer := &certmanagerv1.Issuer{}
	key := client.ObjectKey{Namespace: certificate.Namespace, Name: certificate.Spec.IssuerRef.Name}
	if err := i.world.client.Get(ctx, key, issuer); err != nil {
		return nil, nil, err
	}
	if issuer.Spec.SelfSigned != nil {
		return nil, nil, nil
	}
	if issuer.Spec.CA == nil || issuer.Spec.CA.SecretName == "" {
		return nil, nil, fmt.Errorf("Issuer %s signs with nothing the stand-in knows", key)
	}
	secret := &corev1.Secret{}
	if err := i.world.client.Get(ctx, client.ObjectKey{Namespace: certificate.Namespace, Name: issuer.Spec.CA.SecretName}, secret); err != nil {
		return nil, nil, err
	}
	cert, err := certstate.FirstCertificate(secret.Data["tls.crt"])
	if err != nil {
		return nil, nil, err
	}
	block, _ := pem.Decode(secret.Data["tls.key"])
	if block == nil {
		return nil, nil, fmt.Errorf("the Secret %s holds no private key", issuer.Spec.CA.SecretName)
	}
	private, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		return nil, nil, err
	}
	return cert, private, nil
}

// handoffIssuing reports whether the operator asked for the Certificate to
// be issued again.
func handoffIssuing(certificate *certmanagerv1.Certificate) bool {
	for _, condition := range certificate.Status.Conditions {
		if condition.Type == certmanagerv1.CertificateConditionIssuing && condition.Status == cmmeta.ConditionTrue {
			return true
		}
	}
	return false
}

// handoffIssued reports whether the Certificate says its Secret is issued,
// the way the operator reads it.
func handoffIssued(certificate *certmanagerv1.Certificate) bool {
	state, _ := certstate.StateOf(certificate)
	return state == certstate.Issued
}

// handoffCA builds a CA certificate for key, signed by parent with
// parentKey, or self-signed when parent is nil.
func handoffCA(key *ecdsa.PrivateKey, parent *x509.Certificate, parentKey *ecdsa.PrivateKey,
	serial int64, notBefore time.Time) (*x509.Certificate, error) {
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "etcd:handoff:ca"},
		NotBefore:             notBefore,
		NotAfter:              notBefore.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	signer, signerKey := template, key
	if parent != nil {
		signer, signerKey = parent, parentKey
	}
	der, err := x509.CreateCertificate(rand.Reader, template, signer, &key.PublicKey, signerKey)
	if err != nil {
		return nil, fmt.Errorf("signing a CA: %w", err)
	}
	return x509.ParseCertificate(der)
}

// handoffLeaf builds a leaf certificate for key with the common name, signed
// by parent with parentKey, for the client and the server side.
func handoffLeaf(key *ecdsa.PrivateKey, parent *x509.Certificate, parentKey *ecdsa.PrivateKey,
	serial int64, notBefore time.Time, commonName string) (*x509.Certificate, error) {
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    notBefore,
		NotAfter:     notBefore.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, parentKey)
	if err != nil {
		return nil, fmt.Errorf("signing a leaf: %w", err)
	}
	return x509.ParseCertificate(der)
}

// handoffKeyPEM returns the private key as the Secret of a Certificate holds
// it.
func handoffKeyPEM(key *ecdsa.PrivateKey) []byte {
	der, _ := x509.MarshalECPrivateKey(key)
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der})
}

// handoffKubelet is the stand-in for kubelet and the etcd it starts: a
// member answers once its Pod is there and etcd lists it, and stops when
// its Pod is gone; its Pod reports Running and Ready. Of two entries etcd
// lists at one peer URL, the first is the one the member answers as: a
// second is one etcd never saw start. When no member leads, the lowest
// ordinal of the voters that answer does.
type handoffKubelet struct {
	world *handoffWorld
	mu    sync.Mutex
	// pods are the Pods of the members of the cluster, by member.
	pods map[string]*corev1.Pod
	// started are the Pods whose member was started; the loop alone reads
	// and writes it.
	started map[types.UID]bool
}

// changed notes the Pod of a member of the cluster.
func (k *handoffKubelet) changed(object any) {
	if pod, ok := object.(*corev1.Pod); ok && k.ours(pod) {
		k.mu.Lock()
		k.pods[pod.Labels[etcdv1alpha1.EtcdMemberLabel]] = pod
		k.mu.Unlock()
	}
}

// gone forgets the Pod of a member of the cluster.
func (k *handoffKubelet) gone(object any) {
	pod, ok := object.(*corev1.Pod)
	if !ok {
		if tombstone, ok := object.(toolscache.DeletedFinalStateUnknown); ok {
			pod, _ = tombstone.Obj.(*corev1.Pod)
		}
	}
	if pod != nil && k.ours(pod) {
		k.mu.Lock()
		delete(k.pods, pod.Labels[etcdv1alpha1.EtcdMemberLabel])
		k.mu.Unlock()
	}
}

// ours reports whether the Pod runs a member of the cluster.
func (k *handoffKubelet) ours(pod *corev1.Pod) bool {
	return pod.Namespace == k.world.namespace && pod.Labels[etcdv1alpha1.EtcdClusterLabel] == k.world.name &&
		pod.Labels[etcdv1alpha1.EtcdMemberLabel] != ""
}

// tick starts the members whose Pod is there, and stops the ones whose Pod
// is gone.
func (k *handoffKubelet) tick(ctx context.Context) {
	k.mu.Lock()
	pods := maps.Clone(k.pods)
	k.mu.Unlock()
	running := map[string]bool{}
	for member, pod := range pods {
		running[member] = pod.DeletionTimestamp.IsZero()
		if !running[member] || k.started[pod.UID] {
			continue
		}
		if !k.world.memberStarts(pod) {
			continue // etcd does not list the member yet
		}
		reported := pod.DeepCopy()
		reported.Status.Phase = corev1.PodRunning
		reported.Status.Conditions = []corev1.PodCondition{{
			Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now())}}
		switch err := k.world.client.Status().Update(ctx, reported); {
		case err == nil, apierrors.IsNotFound(err):
			k.started[pod.UID] = true
		case apierrors.IsConflict(err), ctx.Err() != nil:
			// The informer brings the Pod as it is now; the next tick reports it.
		default:
			k.world.t.Errorf("reporting the Pod of %s running: %v", member, err)
		}
	}
	k.world.membersWithoutPods(running)
}

// memberStarts makes the member of pod answer: the entry etcd lists at its
// peer URL takes its name and answers, and the first member of all forms the
// cluster. It reports false when etcd lists nothing at the peer URL and is
// formed already: the member was not added yet.
func (w *handoffWorld) memberStarts(pod *corev1.Pod) bool {
	member := pod.Labels[etcdv1alpha1.EtcdMemberLabel]
	owner := &etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: w.name, Namespace: w.namespace}}
	peerURL, clientURL := PeerURL(owner, member), ClientURL(owner, member)
	p := w.protocol
	p.mu.Lock()
	defer p.mu.Unlock()
	index := slices.IndexFunc(p.members, func(listed Member) bool { return listed.PeerURL == peerURL })
	switch {
	case index >= 0:
		p.members[index].Name, p.members[index].ClientURL = member, clientURL
		p.members[index].Ready, p.members[index].Version = true, handoffEtcdVersion
	case len(p.members) == 0:
		p.nextID++
		p.members = append(p.members, Member{
			ID: p.nextID, Name: member, PeerURL: peerURL, ClientURL: clientURL,
			Ready: true, Leader: true, Version: handoffEtcdVersion,
		})
		w.startOnce.Do(func() { close(w.started) })
	default:
		return false
	}
	return true
}

// membersWithoutPods stops the members whose Pod is not running: they answer
// no more and lead no more, and when nobody leads the lowest ordinal of the
// voters that answers does.
func (w *handoffWorld) membersWithoutPods(running map[string]bool) {
	p := w.protocol
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.members {
		if p.members[i].Name != "" && p.members[i].Ready && !running[p.members[i].Name] {
			p.members[i].Ready, p.members[i].Leader = false, false
		}
	}
	if slices.ContainsFunc(p.members, func(member Member) bool { return member.Leader }) {
		return
	}
	leader := -1
	for i := range p.members {
		if member := p.members[i]; memberReady(member) && (leader < 0 || lifecycleOrdinalBefore(member, p.members[leader])) {
			leader = i
		}
	}
	if leader >= 0 {
		p.members[leader].Leader = true
	}
}
