package etcd

import (
	"context"
	"crypto/x509"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// fleetKinds is every kind a manager over a fleet has in its cache: the three
// custom resources its controllers watch, and what a pass reads through its
// client, the kinds CacheOptions scopes.
var fleetKinds = []client.Object{
	&etcdv1alpha1.EtcdCluster{}, &etcdv1alpha1.EtcdMember{}, &etcdv1alpha1.EtcdSnapshot{},
	&corev1.Pod{}, &corev1.PersistentVolumeClaim{}, &corev1.ConfigMap{}, &corev1.Service{},
	&policyv1.PodDisruptionBudget{}, &batchv1.Job{}, &corev1.Secret{},
	&certmanagerv1.Certificate{}, &certmanagerv1.Issuer{},
}

// The fleet: settled EtcdClusters in one namespace, written with the renderers
// of the operator the way the reconcilers leave them, each answering from a
// fakeProtocol of its own. A manager over a fleet sees what a manager of the
// operator sees once its clusters are up, and the counters of the process say
// what the passes ask the API server for. The scale test builds on it.

// fleetEtcdVersion is the etcd version the clusters of a fleet run.
const fleetEtcdVersion = "3.7.0"

// fleetCluster is one EtcdCluster of a fleet with the members it runs and the
// etcd protocol they answer from.
type fleetCluster struct {
	cluster  *etcdv1alpha1.EtcdCluster
	members  []*etcdv1alpha1.EtcdMember
	protocol *fakeProtocol
}

// fleet is a number of settled EtcdClusters in one namespace. Every cluster
// answers from a fakeProtocol of its own, so that no pass takes the members
// of another cluster for ghosts, and dial tells the protocols apart by the
// cluster an endpoint's host names.
type fleet struct {
	t          *testing.T
	client     client.Client
	namespace  string
	clusters   []*fleetCluster
	byName     map[string]*fleetCluster
	nextID     uint64
	nextSerial int64
}

// issued holds a certificate and its key as cert-manager writes them into a
// Secret.
type issued struct {
	cert []byte
	key  []byte
}

// newFleet builds clusters EtcdClusters called c0, c1... in a namespace of
// their own, replicas Ready members each, with authentication on.
func newFleet(t *testing.T, clusters, replicas int) *fleet {
	t.Helper()
	c := newClient(t, nil)
	f := &fleet{t: t, client: c, namespace: newNamespace(t, c),
		byName: map[string]*fleetCluster{}, nextID: 1000}
	for i := range clusters {
		f.build(fmt.Sprintf("c%d", i), replicas)
	}
	return f
}

// build writes one cluster of the fleet: the objects the operator and
// cert-manager leave behind, the Pods and claims as kubelet and the storage
// have them, the statuses as the controllers report them, and the etcd
// protocol its members answer from.
func (f *fleet) build(name string, replicas int) *fleetCluster {
	fc := &fleetCluster{protocol: newFakeProtocol()}
	f.byName[name] = fc
	f.clusters = append(f.clusters, fc)
	protocol := fc.protocol
	protocol.clusterID = uint64(len(f.clusters))
	protocol.authEnabled = true
	now := time.Now()

	// The EtcdCluster goes through the API server as a user's does: the
	// defaults and the validation are its own.
	f.create(newClusterUnstructured(f.t, f.namespace, name,
		fmt.Sprintf(`{"version": %q, "replicas": %d}`, fleetEtcdVersion, replicas)))
	cluster := &etcdv1alpha1.EtcdCluster{}
	f.get(cluster, name)
	cluster.Finalizers = []string{etcdv1alpha1.EtcdClusterFinalizer}
	f.update(cluster)
	fc.cluster = cluster
	clusterLabels := map[string]string{etcdv1alpha1.EtcdClusterLabel: name}

	// What etcd lists: replicas Ready voters, the first one leading.
	for ordinal := range replicas {
		id := f.nextID
		f.nextID++
		memberName := MemberName(cluster, ordinal)
		protocol.members = append(protocol.members, Member{
			ID: id, Name: memberName, PeerURL: PeerURL(cluster, memberName), ClientURL: ClientURL(cluster, memberName),
			Ready: true, Version: fleetEtcdVersion, Leader: ordinal == 0,
		})
	}

	// The PKI as cert-manager leaves it: the root the cluster signs with, the
	// Issuers and Certificates of the operator, and the Secrets issued into.
	ca := newEtcdTestKey(f.t)
	root := ca.ca(f.t, nil, nil, f.serial(), now.Add(-time.Hour))
	rootPEM, rootKeyPEM := etcdCertPEM(root), ca.keyPEM(f.t)
	issuers, err := Issuers(cluster, etcdScheme)
	if err != nil {
		f.t.Fatalf("rendering the Issuers of %s: %v", name, err)
	}
	for _, issuer := range issuers {
		f.create(issuer)
	}
	certificates, err := Certificates(cluster, etcdScheme)
	if err != nil {
		f.t.Fatalf("rendering the Certificates of %s: %v", name, err)
	}
	for _, certificate := range certificates {
		f.create(certificate)
	}
	f.secret(name+caSuffix, clusterLabels, map[string][]byte{"tls.crt": rootPEM, "tls.key": rootKeyPEM})
	admin := f.issue(root, ca, now, etcdv1alpha1.EtcdAdminUser)
	adminSecret := f.secret(name+adminSuffix, clusterLabels, map[string][]byte{
		"ca.crt": rootPEM, "tls.crt": admin.cert, "tls.key": admin.key})
	configMap, err := TrustedCAConfigMapWithOwn(cluster, etcdScheme, TrustedCABundle(rootPEM, nil), rootPEM)
	if err != nil {
		f.t.Fatalf("rendering the trusted CA ConfigMap of %s: %v", name, err)
	}
	f.create(configMap)
	service, err := HeadlessService(cluster, etcdScheme)
	if err != nil {
		f.t.Fatalf("rendering the Service of %s: %v", name, err)
	}
	f.create(service)
	pdb, err := PDB(cluster, replicas, replicas, etcdScheme)
	if err != nil {
		f.t.Fatalf("rendering the PDB of %s: %v", name, err)
	}
	f.create(pdb)

	template, err := EffectiveTemplate(cluster)
	if err != nil {
		f.t.Fatalf("rendering the Pod template of %s: %v", name, err)
	}
	for ordinal := range replicas {
		memberName := MemberName(cluster, ordinal)
		memberLabels := map[string]string{etcdv1alpha1.EtcdClusterLabel: name, etcdv1alpha1.EtcdMemberLabel: memberName}
		member := &etcdv1alpha1.EtcdMember{
			ObjectMeta: metav1.ObjectMeta{
				Name: memberName, Namespace: f.namespace,
				Labels:     map[string]string{etcdv1alpha1.EtcdClusterLabel: name},
				Finalizers: []string{etcdv1alpha1.EtcdMemberFinalizer},
			},
			Spec: etcdv1alpha1.EtcdMemberSpec{PodTemplate: template.DeepCopy()},
		}
		if err := own(cluster, member, etcdScheme); err != nil {
			f.t.Fatalf("owning EtcdMember %s: %v", memberName, err)
		}
		f.create(member)
		// Read back: the UID and the generation the API server gave it.
		f.get(member, memberName)
		fc.members = append(fc.members, member)

		memberCertificates, err := MemberCertificates(cluster, member, etcdScheme)
		if err != nil {
			f.t.Fatalf("rendering the Certificates of %s: %v", memberName, err)
		}
		for _, certificate := range memberCertificates {
			f.create(certificate)
		}
		for _, claimTemplate := range cluster.Spec.VolumeClaimTemplates {
			claim, err := MemberClaim(cluster, member, claimTemplate, etcdScheme)
			if err != nil {
				f.t.Fatalf("rendering the claim of %s: %v", memberName, err)
			}
			f.create(claim)
		}
		peer := f.issue(root, ca, now, memberName)
		peerSecret := f.secret(memberName+peerSuffix, memberLabels, map[string][]byte{
			"ca.crt": rootPEM, "tls.crt": peer.cert, "tls.key": peer.key})
		server := f.issue(root, ca, now, memberName)
		serverSecret := f.secret(memberName+serverSuffix, memberLabels, map[string][]byte{
			"ca.crt": rootPEM, "tls.crt": server.cert, "tls.key": server.key})

		// The Pod as kubelet has it: Running, at the hash of its template,
		// its certificates and the trust bundle.
		effective, err := effectiveMemberTemplate(cluster, member, member.Spec.PodTemplate)
		if err != nil {
			f.t.Fatalf("rendering the template of %s: %v", memberName, err)
		}
		state := memberPodStateFor(effective, map[string]*corev1.Secret{
			memberName + peerSuffix:   peerSecret,
			memberName + serverSuffix: serverSecret,
			name + adminSuffix:        adminSecret,
		}, configMap.Data)
		pod, err := MemberPod(cluster, member, state, PodSpec{Members: slices.Clone(protocol.members), Role: etcdv1alpha1.EtcdRoleVoter}, etcdScheme)
		if err != nil {
			f.t.Fatalf("rendering the Pod of %s: %v", memberName, err)
		}
		f.create(pod)
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(now)}}
		f.setStatus(pod)

		// The member as the cluster controller last reported it.
		member.Status = etcdv1alpha1.EtcdMemberStatus{
			ObservedGeneration: member.Generation,
			Phase:              etcdv1alpha1.EtcdMemberPhaseReady,
			MemberID:           strconv.FormatUint(protocol.members[ordinal].ID, 10),
			State:              etcdv1alpha1.EtcdMemberVoter,
			Ready:              true,
			PeerURL:            PeerURL(cluster, memberName),
			ReadyTemplateHash:  state.TemplateHash,
			Conditions: []metav1.Condition{{
				Type: etcdv1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: etcdv1alpha1.ReasonMemberReady,
				Message: fmt.Sprintf("%s answers the etcd protocol as a voter", memberName),
				// LastTransitionTime: whatever: a status that stays keeps the time it had.
				ObservedGeneration: member.Generation, LastTransitionTime: metav1.NewTime(now),
			}},
		}
		f.setStatus(member)
	}

	// The cluster as its controller last reported it.
	status := etcdv1alpha1.EtcdClusterStatus{
		ObservedGeneration: cluster.Generation,
		Phase:              etcdv1alpha1.EtcdClusterPhaseReady,
		Endpoints:          EndpointURLs(cluster, activeMemberNames(fc.members)),
		Version:            fleetEtcdVersion,
		AdminSecret:        name + adminSuffix,
		ClusterID:          strconv.FormatUint(protocol.clusterID, 10),
		CA:                 &etcdv1alpha1.EtcdCAStatus{IssuerRef: etcdv1alpha1.EtcdIssuerRef{Name: name + caSuffix}},
		Members:            statusFromListed(cluster, fc.members, protocol.members),
	}
	status.Conditions = conditions(status, stageReady, etcdv1alpha1.ReasonEtcdMembersReady,
		fmt.Sprintf("all %d members are Ready voters, and authentication is on", replicas),
		cluster.Generation, metav1.NewTime(now), nil)
	cluster.Status = status
	f.setStatus(cluster)
	return fc
}

// dial hands out the protocol of the cluster an endpoint's host names,
// https://<member>.<cluster>.<namespace>.svc:<port>.
func (f *fleet) dial(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("no endpoint names a cluster of the fleet")
	}
	host, _, _ := strings.Cut(strings.TrimPrefix(endpoints[0], "https://"), ":")
	parts := strings.Split(host, ".")
	if len(parts) < 3 || parts[2] != f.namespace {
		return nil, fmt.Errorf("the endpoint %s names no cluster of namespace %s", endpoints[0], f.namespace)
	}
	fc := f.byName[parts[1]]
	if fc == nil {
		return nil, fmt.Errorf("no cluster of the fleet is called %s", parts[1])
	}
	return fc.protocol.dial(ctx, endpoints, identity)
}

// issue signs a certificate with the root, as cert-manager issues a
// Certificate of the operator into a Secret.
func (f *fleet) issue(root *x509.Certificate, ca etcdTestKey, now time.Time, commonName string) issued {
	key := newEtcdTestKey(f.t)
	cert := key.leaf(f.t, root, ca.PrivateKey, f.serial(), now.Add(-time.Hour), commonName)
	return issued{cert: etcdCertPEM(cert), key: key.keyPEM(f.t)}
}

func (f *fleet) serial() int64 {
	f.nextSerial++
	return f.nextSerial
}

func (f *fleet) create(objects ...client.Object) {
	f.t.Helper()
	for _, object := range objects {
		if err := f.client.Create(context.Background(), object); err != nil {
			f.t.Fatalf("creating %T %s: %v", object, object.GetName(), err)
		}
	}
}

func (f *fleet) get(object client.Object, name string) {
	f.t.Helper()
	if err := f.client.Get(context.Background(), client.ObjectKey{Namespace: f.namespace, Name: name}, object); err != nil {
		f.t.Fatalf("reading %T %s: %v", object, name, err)
	}
}

func (f *fleet) update(object client.Object) {
	f.t.Helper()
	if err := f.client.Update(context.Background(), object); err != nil {
		f.t.Fatalf("updating %T %s: %v", object, object.GetName(), err)
	}
}

// setStatus stores the status of object through the status subresource.
func (f *fleet) setStatus(object client.Object) {
	f.t.Helper()
	if err := f.client.Status().Update(context.Background(), object); err != nil {
		f.t.Fatalf("reporting the status of %T %s: %v", object, object.GetName(), err)
	}
}

// secret writes a Secret cert-manager issues: labelled as its Certificate's
// secretTemplate says, and returns it.
func (f *fleet) secret(name string, labels map[string]string, data map[string][]byte) *corev1.Secret {
	f.t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: f.namespace, Labels: labels,
	}, Data: data}
	f.create(secret)
	return secret
}

// A cluster of the fleet is settled as built: a pass of each reconciler over
// it, through a client talking straight to the API server as the harness has
// it, writes nothing, leaves the cluster Ready and comes back at its slot in
// the default settled requeue. The budget test measures a fleet on the
// strength of this.
func TestAFleetClusterIsSettledAsBuilt(t *testing.T) {
	f := newFleet(t, 2, 3)
	counter := newWriteCounter()
	now := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	options := Options{
		Client: newClient(t, counter), Scheme: etcdScheme, Recorder: events.NewFakeRecorder(64), Dial: f.dial,
		Now:                func() time.Time { return now },
		MemberReadyTimeout: 5 * time.Minute, MaxRecreates: 3,
	}
	options.PKI = options.Client
	clusterReconciler := &EtcdClusterReconciler{Options: options}
	memberReconciler := &EtcdMemberReconciler{Options: options}

	for _, fc := range f.clusters {
		result, err := clusterReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(fc.cluster)})
		if err != nil {
			t.Fatalf("the pass over EtcdCluster %s: %v", fc.cluster.Name, err)
		}
		want := settledWait(f.namespace+"/"+fc.cluster.Name, defaultSettledRequeue, now)
		if result.RequeueAfter != want {
			t.Errorf("a settled cluster should come back at its slot %v, got %v", want, result.RequeueAfter)
		}
		stored := &etcdv1alpha1.EtcdCluster{}
		f.get(stored, fc.cluster.Name)
		condition := meta.FindStatusCondition(stored.Status.Conditions, etcdv1alpha1.ConditionReady)
		if condition == nil || condition.Status != metav1.ConditionTrue {
			t.Errorf("EtcdCluster %s should be Ready after a pass, got %+v", fc.cluster.Name, stored.Status)
		}
		for _, member := range fc.members {
			result, err := memberReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(member)})
			if err != nil || result != (ctrl.Result{}) {
				t.Errorf("the pass over EtcdMember %s should leave it alone, got %v, %v", member.Name, result, err)
			}
		}
	}
	if counter.writes != 0 {
		t.Errorf("the passes over a settled fleet should write nothing, wrote %d times: %v", counter.writes, counter.deletes)
	}
}

// requestCounter counts the requests a manager's transport carries to the
// API server, by what they ask for: a single object (GET), a collection
// (LIST) or a write (POST, PUT, PATCH, DELETE). client-go counts a LIST as a
// GET in its metric, so the verb alone cannot tell a list from a read; the
// path can, as a list ends on the resource and a read goes on to the name.
// Watches and discovery are not counted: a manager keeps the former open and
// asks the latter once per kind at startup, and neither is what a pass asks
// for.
type requestCounter struct {
	gets   atomic.Int64
	lists  atomic.Int64
	writes atomic.Int64
}

// wrap returns cfg with every request of the manager counted.
func (c *requestCounter) wrap(cfg *rest.Config) *rest.Config {
	wrapped := rest.CopyConfig(cfg)
	wrapped.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		return roundTripFunc(func(r *http.Request) (*http.Response, error) {
			c.count(r)
			return rt.RoundTrip(r)
		})
	}
	return wrapped
}

func (c *requestCounter) count(r *http.Request) {
	if r.URL.Query().Get("watch") == "true" {
		return
	}
	switch {
	case r.Method != http.MethodGet:
		c.writes.Add(1)
	case isACollection(r.URL.Path):
		c.lists.Add(1)
	default:
		c.gets.Add(1)
	}
}

// isACollection reports whether a GET path addresses a whole resource: the
// path ends on the resource, where a read of one object ends on its name.
func isACollection(path string) bool {
	segments := strings.Split(strings.Trim(path, "/"), "/")
	if segments[0] == "api" {
		return len(segments) == 3 || len(segments) == 5
	}
	return len(segments) == 4 || len(segments) == 6
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// counted is what a requestCounter counted: GETs, LISTs and writes.
type counted struct {
	gets, lists, writes int64
}

// read returns what the counter counted so far.
func (c *requestCounter) read() counted {
	return counted{gets: c.gets.Load(), lists: c.lists.Load(), writes: c.writes.Load()}
}

// since returns what was counted since before.
func (r counted) since(before counted) counted {
	return counted{gets: r.gets - before.gets, lists: r.lists - before.lists, writes: r.writes - before.writes}
}

// fleetCacheOptions returns the cache of the operator over the namespace of a
// fleet alone: what CacheOptions scopes, bounded to it, as the standalone
// operator's --namespace does.
func fleetCacheOptions(t *testing.T, namespace string) cache.Options {
	t.Helper()
	opts, err := CacheOptions()
	if err != nil {
		t.Fatalf("the cache options of the operator: %v", err)
	}
	opts.DefaultNamespaces = map[string]cache.Config{namespace: {}}
	return opts
}

// startManagerUntil runs a manager on cfg with cacheOptions until ctx is done,
// with the controllers register adds to it, and returns the manager and what
// its Start ended with, once it did. It returns once the cache is synced and
// every kind of fleetKinds has its synced informer. The controllers start
// their sources after it. A source that is still waiting for its informer
// when ctx ends reports the cancellation as a failure to get it, and its
// WaitForSync may return that failure instead of ending: an informer already
// synced leaves a source the milliseconds between its start and the sync of
// its handler, instead of the time a list takes.
func startManagerUntil(t *testing.T, ctx context.Context, cfg *rest.Config, cacheOptions cache.Options,
	register func(ctrl.Manager) error) (ctrl.Manager, <-chan error) {
	t.Helper()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  etcdScheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:   cacheOptions,
		// The managers of this package register controllers of the same names;
		// a unique controller name only keeps the metrics of one apart.
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		// The runnables of the manager start on the base context, cut off
		// from cancellation: the manager stops them itself. The values of
		// ctx reach them through it, a logger for a test to read back.
		BaseContext: func() context.Context { return context.WithoutCancel(ctx) },
	})
	if err != nil {
		t.Fatalf("creating the manager: %v", err)
	}
	if err := register(mgr); err != nil {
		t.Fatalf("registering the controllers: %v", err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		t.Fatal("the cache of the manager did not sync")
	}
	// WaitForCacheSync covers the informers that exist by then; the sources
	// of the controllers are still creating theirs. Getting each kind's
	// informer creates it and returns once it is synced.
	for _, kind := range fleetKinds {
		if _, err := mgr.GetCache().GetInformer(ctx, kind); err != nil {
			t.Fatalf("syncing the informer of %T: %v", kind, err)
		}
	}
	return mgr, stopped
}

// startManagerWithCache runs a manager as startManagerUntil does until the
// test ends; the test fails when its Start ends with an error.
func startManagerWithCache(t *testing.T, cfg *rest.Config, cacheOptions cache.Options,
	register func(ctrl.Manager) error) ctrl.Manager {
	t.Helper()
	mgr, stopped := startManagerUntil(t, t.Context(), cfg, cacheOptions, register)
	t.Cleanup(func() {
		if err := <-stopped; err != nil {
			t.Errorf("stopping the manager: %v", err)
		}
	})
	return mgr
}
