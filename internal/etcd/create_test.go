//go:build scale

package etcd

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"text/tabwriter"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The creation storm: what it costs one process of the operator to bring a
// number of EtcdClusters up at once, from nothing to every one of them Ready.
// It is the sibling of the steady-state scale test, and what it measures is
// what that one cannot: the passes of a forming cluster, how long they wait
// for etcd that is not there yet, how many objects a cluster costs the API
// server, and how long the whole fleet takes to come up at a given
// concurrency.
//
// What stands in for the world is a cert-manager that issues a Secret for
// every Certificate as soon as it exists, and a kubelet and etcd that start
// a member's Pod CREATE_POD_DELAY after it is created, report it Running and
// make it answer from then on. Both watch what they act on, so that what
// they ask the API server does not grow with the storm. Everything else is
// the operator: its passes, its writes, its workers. The table in the log is
// the measurement.

// The environment variables that set the storm, and what the test takes when
// they name nothing.
const (
	createClustersEnv       = "CREATE_CLUSTERS"
	createReplicasEnv       = "CREATE_REPLICAS"
	createConcurrencyEnv    = "CREATE_CONCURRENCY"
	createFormingTimeoutEnv = "CREATE_FORMING_TIMEOUT"
	createRateEnv           = "CREATE_RATE"
	createPodDelayEnv       = "CREATE_POD_DELAY"

	defaultCreateClusters = 100
	defaultCreateReplicas = 3

	// createStartInterval is how often the stand-in for kubelet looks at
	// the Pods whose time to start has come.
	createStartInterval = 20 * time.Millisecond
	// createIssuers is how many Certificates the stand-in for cert-manager
	// issues at once.
	createIssuers = 8
	// createPollInterval is how often the test looks at what the operator
	// reported.
	createPollInterval = 100 * time.Millisecond
	// createTimeout bounds the whole storm.
	createTimeout = 30 * time.Minute
	// createEtcdVersion is the etcd version the clusters of a storm run.
	createEtcdVersion = "3.7.0"
)

// storm is a number of EtcdClusters created at once in one namespace, each
// answering from a fakeProtocol of its own.
type storm struct {
	t         *testing.T
	client    client.Client
	namespace string
	// podDelay is how long a member's Pod takes to answer once it exists.
	podDelay time.Duration

	mu       sync.Mutex
	clusters map[string]*stormCluster

	// ca, cert and key are what the stand-in for cert-manager issues: one
	// root and one leaf for the whole storm, which is all the operator reads
	// of a Secret.
	ca, cert, key []byte
}

// stormCluster is one cluster of the storm: the protocol its members answer
// from, and started, closed once a member of it answers.
type stormCluster struct {
	protocol *fakeProtocol
	started  chan struct{}
	once     sync.Once
}

// newStorm returns a storm of clusters clusters in namespace, whose Pods take
// podDelay to start answering, registered before any of them exists: a pass
// may dial a cluster the moment its first member does.
func newStorm(t *testing.T, c client.Client, namespace string, clusters int, podDelay time.Duration) *storm {
	t.Helper()
	root := newEtcdTestKey(t)
	caCert := root.ca(t, nil, nil, 1, time.Now().Add(-time.Hour))
	leaf := newEtcdTestKey(t)
	leafCert := leaf.leaf(t, caCert, root.PrivateKey, 2, time.Now().Add(-time.Hour), "etcd")
	s := &storm{
		t: t, client: c, namespace: namespace, podDelay: podDelay,
		clusters: map[string]*stormCluster{},
		ca:       etcdCertPEM(caCert), cert: etcdCertPEM(leafCert), key: leaf.keyPEM(t),
	}
	for i := range clusters {
		protocol := newFakeProtocol()
		protocol.clusterID = uint64(i + 1)
		s.clusters[fmt.Sprintf("c%d", i)] = &stormCluster{protocol: protocol, started: make(chan struct{})}
	}
	return s
}

// dial hands out the protocol of the cluster an endpoint's host names,
// https://<member>.<cluster>.<namespace>.svc:<port>.
func (s *storm) dial(ctx context.Context, endpoints []string, identity Identity) (Protocol, error) {
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("no endpoint names a cluster of the storm")
	}
	host, _, _ := strings.Cut(strings.TrimPrefix(endpoints[0], "https://"), ":")
	parts := strings.Split(host, ".")
	if len(parts) < 3 || parts[2] != s.namespace {
		return nil, fmt.Errorf("the endpoint %s names no cluster of namespace %s", endpoints[0], s.namespace)
	}
	s.mu.Lock()
	cluster := s.clusters[parts[1]]
	s.mu.Unlock()
	if cluster == nil {
		return nil, fmt.Errorf("no cluster of the storm is called %s", parts[1])
	}
	protocol, err := cluster.protocol.dial(ctx, endpoints, identity)
	if err != nil {
		return nil, err
	}
	return &stormProtocol{Protocol: protocol, cluster: cluster}, nil
}

// stormProtocol answers the member list of a cluster of the storm the way a
// client to etcd does: nothing comes back while no member of the cluster
// answers, and the call runs out of time with its context instead of failing
// at once. That wait is what a pass over a forming cluster spends on a seed
// that is not there yet.
type stormProtocol struct {
	Protocol
	cluster *stormCluster
}

func (p *stormProtocol) Members(ctx context.Context) ([]Member, uint64, error) {
	select {
	case <-p.cluster.started:
		return p.Protocol.Members(ctx)
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
}

// pendingPod is a Pod the stand-in for kubelet is to start at at.
type pendingPod struct {
	pod *corev1.Pod
	at  time.Time
}

// run plays cert-manager and kubelet until ctx is done: every Certificate
// gets its Secret, and every Pod starts the member it belongs to once its
// delay is over. It watches the Certificates and the Pods of the namespace,
// the way the two do, and returns when ctx is done and nothing of it is
// left running.
func (s *storm) run(ctx context.Context) error {
	informers, err := cache.New(testCfg, cache.Options{
		Scheme:            etcdScheme,
		DefaultNamespaces: map[string]cache.Config{s.namespace: {}},
	})
	if err != nil {
		return fmt.Errorf("the cache of the stand-ins: %w", err)
	}
	go func() {
		if err := informers.Start(ctx); err != nil && ctx.Err() == nil {
			s.t.Errorf("the cache of the stand-ins stopped: %v", err)
		}
	}()
	certificates, err := informers.GetInformer(ctx, &certmanagerv1.Certificate{})
	if err != nil {
		return fmt.Errorf("watching the Certificates: %w", err)
	}
	pods, err := informers.GetInformer(ctx, &corev1.Pod{})
	if err != nil {
		return fmt.Errorf("watching the Pods: %w", err)
	}

	toIssue := make(chan *certmanagerv1.Certificate)
	var issuing sync.WaitGroup
	for range createIssuers {
		issuing.Add(1)
		go func() {
			defer issuing.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case certificate := <-toIssue:
					s.issue(ctx, certificate)
				}
			}
		}()
	}
	var starting sync.Mutex
	pending := []pendingPod{}
	onCertificate := func(object any) {
		if certificate, ok := object.(*certmanagerv1.Certificate); ok {
			select {
			case toIssue <- certificate:
			case <-ctx.Done():
			}
		}
	}
	if _, err := certificates.AddEventHandler(toolscache.ResourceEventHandlerFuncs{AddFunc: onCertificate}); err != nil {
		return fmt.Errorf("handling the Certificates: %w", err)
	}
	onPod := func(object any) {
		if pod, ok := object.(*corev1.Pod); ok {
			starting.Lock()
			pending = append(pending, pendingPod{pod: pod, at: pod.CreationTimestamp.Add(s.podDelay)})
			starting.Unlock()
		}
	}
	if _, err := pods.AddEventHandler(toolscache.ResourceEventHandlerFuncs{AddFunc: onPod}); err != nil {
		return fmt.Errorf("handling the Pods: %w", err)
	}

	ticker := time.NewTicker(createStartInterval)
	defer ticker.Stop()
	for {
		starting.Lock()
		now := time.Now()
		var due, waiting []pendingPod
		for _, p := range pending {
			if p.at.After(now) {
				waiting = append(waiting, p)
			} else {
				due = append(due, p)
			}
		}
		pending = waiting
		starting.Unlock()
		for _, p := range due {
			s.start(ctx, p.pod)
		}
		select {
		case <-ctx.Done():
			issuing.Wait()
			return nil
		case <-ticker.C:
		}
	}
}

// issue writes the Secret of certificate, with the labels its
// secretTemplate asks for: the labels the operator reads its PKI through. A
// refusal once the storm is over is the stand-in being told to stop, not a
// failure it made.
func (s *storm) issue(ctx context.Context, certificate *certmanagerv1.Certificate) {
	labels := certificate.Labels
	if certificate.Spec.SecretTemplate != nil && certificate.Spec.SecretTemplate.Labels != nil {
		labels = certificate.Spec.SecretTemplate.Labels
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: certificate.Spec.SecretName, Namespace: s.namespace, Labels: labels,
		},
		Data: map[string][]byte{"ca.crt": s.ca, "tls.crt": s.cert, "tls.key": s.key},
	}
	if err := s.client.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) && ctx.Err() == nil {
		s.t.Errorf("issuing Secret %s: %v", secret.Name, err)
	}
}

// start makes the member of pod answer, and reports its Pod Running as
// kubelet does a Pod whose containers started: that change is the event the
// cluster controller is woken by, and without it a forming cluster would
// wait for its next pass where a real one does not.
func (s *storm) start(ctx context.Context, pod *corev1.Pod) {
	member, clusterName := pod.Labels[etcdv1alpha1.EtcdMemberLabel], pod.Labels[etcdv1alpha1.EtcdClusterLabel]
	if member == "" || clusterName == "" {
		return
	}
	s.mu.Lock()
	cluster := s.clusters[clusterName]
	s.mu.Unlock()
	if cluster == nil {
		return
	}
	owner := &etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{Name: clusterName, Namespace: s.namespace}}
	peerURL, clientURL := PeerURL(owner, member), ClientURL(owner, member)
	protocol := cluster.protocol
	protocol.mu.Lock()
	index := slices.IndexFunc(protocol.members, func(m Member) bool { return m.PeerURL == peerURL })
	switch {
	case index >= 0:
		// A member etcd listed as a learner answers under its name.
		protocol.members[index].Name = member
		protocol.members[index].ClientURL = clientURL
		protocol.members[index].Ready = true
		protocol.members[index].Version = createEtcdVersion
	case len(protocol.members) == 0:
		// The seed forms the cluster: it is the first member etcd lists.
		protocol.nextID++
		protocol.members = append(protocol.members, Member{
			ID: protocol.nextID, Name: member, PeerURL: peerURL, ClientURL: clientURL,
			Ready: true, Leader: true, Version: createEtcdVersion,
		})
	}
	protocol.mu.Unlock()
	cluster.once.Do(func() { close(cluster.started) })
	if pod.Status.Phase == corev1.PodRunning {
		return
	}
	running := pod.DeepCopy()
	running.Status.Phase = corev1.PodRunning
	if err := s.client.Status().Update(ctx, running); err != nil && ctx.Err() == nil {
		s.t.Errorf("reporting the Pod of %s running: %v", member, err)
	}
}

// TestCreateStorm creates CREATE_CLUSTERS EtcdClusters of CREATE_REPLICAS
// members at once and measures what it takes the operator to bring them all
// to Ready: the wall time, how long each cluster took, the passes of the
// three controllers and how long they ran, what they asked the API server
// for, the pool of protocol clients, the memory of the process and the depth
// of the workqueues. CREATE_CONCURRENCY and CREATE_FORMING_TIMEOUT override
// the concurrency of the controllers and the wait of a forming pass, so that
// the same storm can be run at the settings being weighed; CREATE_RATE is
// how many passes a second each controller may start; CREATE_POD_DELAY is
// how long a member Pod takes to start answering.
func TestCreateStorm(t *testing.T) {
	clusters := envInt(t, createClustersEnv, defaultCreateClusters)
	replicas := envInt(t, createReplicasEnv, defaultCreateReplicas)
	concurrency := envInt(t, createConcurrencyEnv, 0)
	formingTimeout := envDuration(t, createFormingTimeoutEnv, 0)
	rate := envInt(t, createRateEnv, 0)
	podDelay := envDuration(t, createPodDelayEnv, 0)

	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	s := newStorm(t, c, namespace, clusters, podDelay)

	requests := &requestCounter{}
	pool := NewClientPool(s.dial, 0, 0)
	options := Options{Dial: pool.Dial, SettledRequeue: defaultSettledRequeue}
	if concurrency > 0 {
		options.MaxConcurrentReconciles = concurrency
	}
	if formingTimeout > 0 {
		options.FormingProtocolTimeout = formingTimeout
	}
	if rate > 0 {
		options.MaxReconcilesPerSecond = rate
	}
	workers := options.MaxConcurrentReconciles
	if workers <= 0 {
		workers = defaultMaxConcurrentReconciles
	}
	before := readCounters(t, requests)
	startManagerWithCache(t, requests.wrap(testCfg), fleetCacheOptions(t, namespace), func(mgr ctrl.Manager) error {
		if err := mgr.Add(pool); err != nil {
			return fmt.Errorf("registering the protocol client pool: %w", err)
		}
		options.Client = mgr.GetClient()
		return SetupWithManager(mgr, options)
	})
	// The stand-ins run until the storm is over, and are waited for: a
	// stand-in still writing after the test read its counters would be a
	// request the table does not know about.
	world, stopWorld := context.WithCancel(t.Context())
	worldDone := make(chan struct{})
	storm, endStorm := context.WithCancel(t.Context())
	defer endStorm()
	go func() {
		defer close(worldDone)
		if err := s.run(world); err != nil && world.Err() == nil {
			t.Errorf("the stand-ins for cert-manager and kubelet: %v", err)
			// Nothing would bring the clusters up: end the storm now rather
			// than at its timeout.
			endStorm()
		}
	}()

	// The storm: every cluster at once, as a user creating a fleet does.
	started := time.Now()
	spec := fmt.Sprintf(`{"version": %q, "replicas": %d}`, createEtcdVersion, replicas)
	for i := range clusters {
		name := fmt.Sprintf("c%d", i)
		if err := c.Create(t.Context(), newClusterUnstructured(t, namespace, name, spec)); err != nil {
			t.Fatalf("creating EtcdCluster %s: %v", name, err)
		}
	}
	created := time.Since(started)

	stop := make(chan struct{})
	sampled := make(chan samples, 1)
	go func() { sampled <- sample(t.Context(), stop) }()
	readyAt := map[string]time.Time{}
	err := wait.PollUntilContextTimeout(storm, createPollInterval, createTimeout, true,
		func(ctx context.Context) (bool, error) {
			var list etcdv1alpha1.EtcdClusterList
			if err := c.List(ctx, &list, client.InNamespace(namespace)); err != nil {
				return false, err
			}
			now := time.Now()
			for i := range list.Items {
				name := list.Items[i].Name
				if _, seen := readyAt[name]; seen {
					continue
				}
				condition := meta.FindStatusCondition(list.Items[i].Status.Conditions, etcdv1alpha1.ConditionReady)
				if condition != nil && condition.Status == metav1.ConditionTrue {
					readyAt[name] = now
				}
			}
			return len(readyAt) == clusters, nil
		})
	close(stop)
	queues := <-sampled
	if queues.err != nil {
		t.Fatalf("sampling the workqueues: %v", queues.err)
	}
	stopWorld()
	<-worldDone
	elapsed := time.Since(started)
	if err != nil {
		// Why the rest did not: what their Ready condition says, counted.
		var list etcdv1alpha1.EtcdClusterList
		if listErr := c.List(t.Context(), &list, client.InNamespace(namespace)); listErr != nil {
			t.Fatalf("the storm did not come up (%v), and its clusters cannot be listed: %v", err, listErr)
		}
		stuck := map[string]int{}
		for i := range list.Items {
			if _, seen := readyAt[list.Items[i].Name]; seen {
				continue
			}
			condition := meta.FindStatusCondition(list.Items[i].Status.Conditions, etcdv1alpha1.ConditionReady)
			if condition == nil {
				stuck["no Ready condition"]++
				continue
			}
			stuck[condition.Reason+": "+condition.Message]++
		}
		t.Fatalf("the storm did not come up in %v: %d of %d clusters are Ready; the others report %v",
			createTimeout, len(readyAt), clusters, stuck)
	}

	after := readCounters(t, requests)
	resident, peak := residentMemory(t)
	asked := after.requests.since(before.requests)
	passes := after.passes.since(before.passes)
	seconds := elapsed.Seconds()

	latencies := make([]time.Duration, 0, len(readyAt))
	for _, at := range readyAt {
		latencies = append(latencies, at.Sub(started))
	}
	slices.Sort(latencies)
	percentile := func(p float64) time.Duration {
		return latencies[int(p*float64(len(latencies)-1))].Round(time.Millisecond)
	}

	var table strings.Builder
	report := tabwriter.NewWriter(&table, 0, 0, 2, ' ', 0)
	row := func(what, value string) { fmt.Fprintf(report, "%s\t%s\n", what, value) }
	row("clusters", fmt.Sprintf("%d of %d members, created in %v", clusters, replicas, created.Round(time.Millisecond)))
	row("all Ready after", elapsed.Round(time.Millisecond).String())
	row("cluster Ready p50/p90/max", fmt.Sprintf("%v / %v / %v", percentile(0.5), percentile(0.9), percentile(1)))
	row("concurrency", fmt.Sprintf("%d workers per controller", workers))
	if rate > 0 {
		row("reconciles per second", fmt.Sprintf("%d per controller", rate))
	} else {
		row("reconciles per second", "unpaced")
	}
	row("forming wait", options.formingProtocolTimeout().String())
	row("pod delay", podDelay.String())
	for _, controller := range []string{"etcdcluster", "etcdmember", "etcdsnapshot"} {
		times := sinceOrAll(after.times[controller], before.times[controller])
		row(controller+" passes", fmt.Sprintf("%d (%.2f/s)", int(passes[controller]), passes[controller]/seconds))
		row(controller+" mean duration", times.mean().Round(10*time.Microsecond).String())
		bound, within := times.slowest()
		slowest := "<=" + bound.Round(10*time.Microsecond).String()
		if !within {
			slowest = ">" + bound.Round(10*time.Microsecond).String()
		}
		row(controller+" max duration", slowest)
		row(controller+" worker time", fmt.Sprintf("%.1fs of %.1fs (%.0f%% of %d workers)",
			times.sum, float64(workers)*seconds, 100*times.sum/(float64(workers)*seconds), workers))
		row(controller+" errors", fmt.Sprintf("%d", int(after.errors-before.errors)))
	}
	row("api GET", fmt.Sprintf("%d (%.2f/s)", asked.gets, float64(asked.gets)/seconds))
	row("api LIST", fmt.Sprintf("%d (%.2f/s)", asked.lists, float64(asked.lists)/seconds))
	row("api write", fmt.Sprintf("%d (%.2f/s, %.1f per cluster)", asked.writes, float64(asked.writes)/seconds,
		float64(asked.writes)/float64(clusters)))
	row("pool hits", fmt.Sprintf("%d", int(after.hits-before.hits)))
	row("pool misses", fmt.Sprintf("%d", int(after.misses-before.misses)))
	row("pool evictions", fmt.Sprintf("%d", int(after.evictions-before.evictions)))
	row("pool entries", fmt.Sprintf("%d", int(after.entries)))
	row("memory resident", fmt.Sprintf("%.1fMiB", float64(resident)/(1<<20)))
	row("memory peak", fmt.Sprintf("%.1fMiB", float64(peak)/(1<<20)))
	for _, controller := range []string{"etcdcluster", "etcdmember", "etcdsnapshot"} {
		row("queue depth "+controller, fmt.Sprintf("%.0f (max of %d samples)", queues.depth[controller], queues.count))
	}
	if err := report.Flush(); err != nil {
		t.Fatalf("writing the table: %v", err)
	}
	t.Logf("create: %d clusters of %d members created at once\n"+
		"api requests as the transport of the manager carried them, WATCH excluded; a write is a POST, PUT, PATCH or DELETE.\n%s",
		clusters, replicas, table.String())

	if errors := after.errors - before.errors; errors != 0 {
		t.Errorf("no pass of the storm should fail, %d did", int(errors))
	}
	if rate > 0 {
		// No controller started more passes than its rate allows over the
		// storm; the second more is the one the counters were read in.
		for _, controller := range []string{"etcdcluster", "etcdmember", "etcdsnapshot"} {
			if limit := float64(rate)*(seconds+1) + 3; passes[controller] > limit {
				t.Errorf("%s started %d passes in %.1fs, more than the %d a second it is allowed",
					controller, int(passes[controller]), seconds, rate)
			}
		}
	}
}

// sinceOrAll returns what a histogram holds since before, or all of it when
// before holds nothing: a controller that ran no pass before the storm has
// no buckets to take away.
func sinceOrAll(after, before passTimes) passTimes {
	if len(before.upperBounds) == 0 && len(before.native) == 0 {
		return after
	}
	return after.since(before)
}

// envInt returns the non-negative number the environment variable name
// holds, or fallback when it names nothing.
func envInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw, set := os.LookupEnv(name)
	if !set || raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		t.Fatalf("%s must be a number, got %q", name, raw)
	}
	return value
}

// envDuration returns the duration the environment variable name holds, or
// fallback when it names nothing.
func envDuration(t *testing.T, name string, fallback time.Duration) time.Duration {
	t.Helper()
	raw, set := os.LookupEnv(name)
	if !set || raw == "" {
		return fallback
	}
	value, err := time.ParseDuration(raw)
	if err != nil || value < 0 {
		t.Fatalf("%s must be a duration, got %q", name, raw)
	}
	return value
}
