package etcd

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// The world a forming EtcdCluster needs, as the creation storm (`make
// create`) and the sharded replicas of the sharding tests bring clusters up
// in: a cert-manager that issues a Secret for every Certificate as soon as
// it exists, and a kubelet and etcd that start a member's Pod after the
// delay a storm gives them, report it Running and make it answer from then
// on. Both watch what they act on, so that what they ask the API server does
// not grow with the clusters. Everything else is the operator: its passes,
// its writes, its workers.

// How the stand-ins work.
const (
	// stormStartInterval is how often the stand-in for kubelet looks at the
	// Pods whose time to start has come.
	stormStartInterval = 20 * time.Millisecond
	// stormIssuers is how many Certificates the stand-in for cert-manager
	// issues at once.
	stormIssuers = 8
	// stormEtcdVersion is the etcd version the clusters of a storm run.
	stormEtcdVersion = "3.7.0"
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
	informers, err := cache.New(controlPlane(s.t), cache.Options{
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
	for range stormIssuers {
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

	ticker := time.NewTicker(stormStartInterval)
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
		protocol.members[index].Version = stormEtcdVersion
	case len(protocol.members) == 0:
		// The seed forms the cluster: it is the first member etcd lists.
		protocol.nextID++
		protocol.members = append(protocol.members, Member{
			ID: protocol.nextID, Name: member, PeerURL: peerURL, ClientURL: clientURL,
			Ready: true, Leader: true, Version: stormEtcdVersion,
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
