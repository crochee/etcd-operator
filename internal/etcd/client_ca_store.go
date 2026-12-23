package etcd

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// listClientCAs lists the ca.crt of the Client CA Secrets a reader sees in
// namespace: every Secret carrying EtcdClientCALabel whose ca.crt is not
// empty, with the bytes of that key, in the order of their names. The
// Secrets of one namespace are asked for alone: an operator scoped to
// namespaces, holding a Role in each, may list those and is refused a List
// across every namespace. The caller wraps a failure with what it was
// listing for.
func listClientCAs(ctx context.Context, reader client.Reader, namespace string) ([][]byte, error) {
	var list corev1.SecretList
	if err := reader.List(ctx, &list, client.InNamespace(namespace), client.HasLabels{etcdv1alpha1.EtcdClientCALabel}); err != nil {
		return nil, err
	}
	slices.SortFunc(list.Items, func(a, b corev1.Secret) int { return strings.Compare(a.Name, b.Name) })
	cas := make([][]byte, 0, len(list.Items))
	for i := range list.Items {
		if pem := list.Items[i].Data[etcdv1alpha1.EtcdClientCAKey]; len(pem) > 0 {
			cas = append(cas, pem)
		}
	}
	return cas, nil
}

// clientCAList is one listing of a namespace, shared by the callers that
// wait for it: done is closed once pems and err are set.
type clientCAList struct {
	done chan struct{}
	pems [][]byte
	err  error
}

// clientCANamespace is what the store holds of one namespace.
type clientCANamespace struct {
	// listedAt is when the last list came back: zero before the first, and
	// after one that failed.
	listedAt time.Time
	pems     [][]byte
	// loading is the list in flight, nil when none is.
	loading *clientCAList
}

// clientCAStore is the cache of the Client CA Secrets, one list per
// namespace: the Secrets of a namespace are read through the API reader at
// most once per ttl and kept as their ca.crt PEMs, so that the passes over
// a fleet of EtcdClusters ask the API server for one list per namespace per
// ttl instead of one per pass, and an operator scoped to namespaces is
// asked for the Secrets of the namespaces of its clusters alone. The
// Secrets a consumer declares carry no cluster label, so no cache of the
// manager holds them. A caller that finds the list of its namespace expired
// while another of the same namespace is in flight waits for that one. The
// namespaces the store holds are those of the EtcdClusters it is asked for,
// one entry each. A change to a Client CA Secret reaches a cluster within
// two settled periods: the list lives one, and a cluster's pass comes once
// per one. etcd.SetupWithManager always sets a store on Options.ClientCAs,
// with the settled requeue as its TTL; it is nil only where the reconcilers
// are built directly, as the test harness builds them, and every pass then
// lists the Secrets of the namespace of its cluster. The store is safe for
// concurrent use.
type clientCAStore struct {
	ttl time.Duration
	now func() time.Time

	mu         sync.Mutex
	namespaces map[string]*clientCANamespace
}

// NewClientCAStore returns a store that lists the Client CA Secrets of each
// namespace again at most once per ttl, at the times now reports (time.Now
// when nil). A zero ttl lists on every call, sharing the list in flight.
func NewClientCAStore(ttl time.Duration, now func() time.Time) *clientCAStore {
	if now == nil {
		now = time.Now
	}
	return &clientCAStore{ttl: ttl, now: now, namespaces: map[string]*clientCANamespace{}}
}

// list returns the ca.crt PEMs of the Client CA Secrets of namespace, in the
// order of their names, read-only: the bytes are the store's own. The list
// is fresh for ttl from the moment it came back; a list that failed is not
// kept, so the next caller lists again.
func (s *clientCAStore) list(ctx context.Context, reader client.Reader, namespace string) ([][]byte, error) {
	s.mu.Lock()
	// The clock is read under the lock: whether the list is fresh and whether
	// one is in flight are judged together.
	now := s.now()
	cached := s.namespaces[namespace]
	if cached == nil {
		cached = &clientCANamespace{}
		s.namespaces[namespace] = cached
	}
	if s.ttl > 0 && now.Sub(cached.listedAt) < s.ttl {
		pems := cached.pems
		s.mu.Unlock()
		return pems, nil
	}
	loading := cached.loading
	lists := loading == nil
	if lists {
		loading = &clientCAList{done: make(chan struct{})}
		cached.loading = loading
	}
	s.mu.Unlock()

	if lists {
		loading.pems, loading.err = listClientCAs(ctx, reader, namespace)
		s.mu.Lock()
		cached.loading = nil
		if loading.err == nil && s.ttl > 0 {
			cached.pems, cached.listedAt = loading.pems, s.now()
		}
		s.mu.Unlock()
		close(loading.done)
	}
	select {
	case <-loading.done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if loading.err != nil {
		return nil, loading.err
	}
	return loading.pems, nil
}
