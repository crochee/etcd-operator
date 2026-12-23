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

// clientCA is one Client CA Secret: where it is and the PEM it declares.
type clientCA struct {
	namespace string
	name      string
	pem       []byte
}

// listClientCAs lists the Client CA Secrets a reader sees in namespace, in
// every namespace when it is empty: every Secret carrying EtcdClientCALabel
// whose ca.crt is not empty, with the bytes of that key, in the order of
// their namespaces and names. The caller wraps a failure with what it was
// listing for.
func listClientCAs(ctx context.Context, reader client.Reader, namespace string) ([]clientCA, error) {
	var list corev1.SecretList
	if err := reader.List(ctx, &list, client.InNamespace(namespace), client.HasLabels{etcdv1alpha1.EtcdClientCALabel}); err != nil {
		return nil, err
	}
	entries := make([]clientCA, 0, len(list.Items))
	for i := range list.Items {
		if pem := list.Items[i].Data[etcdv1alpha1.EtcdClientCAKey]; len(pem) > 0 {
			entries = append(entries, clientCA{namespace: list.Items[i].Namespace, name: list.Items[i].Name, pem: pem})
		}
	}
	slices.SortFunc(entries, func(a, b clientCA) int {
		if byNamespace := strings.Compare(a.namespace, b.namespace); byNamespace != 0 {
			return byNamespace
		}
		return strings.Compare(a.name, b.name)
	})
	return entries, nil
}

// clientCAList is one listing of every namespace, shared by the callers that
// wait for it: done is closed once entries and err are set.
type clientCAList struct {
	done    chan struct{}
	entries []clientCA
	err     error
}

// clientCAStore is the cache of the Client CA Secrets of every namespace: the
// list is read through the API reader at most once per ttl and kept as
// namespace, name and PEM, so that the passes over a fleet of EtcdClusters
// ask the API server for one list per ttl instead of one per pass. The
// Secrets a consumer declares carry no cluster label, so no cache of the
// manager holds them. A caller that finds the list expired while another list
// is in flight waits for that one. The store is safe for concurrent use.
type clientCAStore struct {
	ttl time.Duration
	now func() time.Time

	mu sync.Mutex
	// listedAt is when the last list came back: zero before the first.
	listedAt time.Time
	entries  []clientCA
	// loading is the list in flight, nil when none is.
	loading *clientCAList
}

// NewClientCAStore returns a store that lists the Client CA Secrets again at
// most once per ttl, at the times now reports (time.Now when nil). A zero ttl
// lists on every call, sharing the list in flight.
func NewClientCAStore(ttl time.Duration, now func() time.Time) *clientCAStore {
	if now == nil {
		now = time.Now
	}
	return &clientCAStore{ttl: ttl, now: now}
}

// list returns the ca.crt PEMs of the Client CA Secrets of namespace, in the
// order of their names, read-only: the bytes are the store's own. The list is
// fresh for ttl from the moment it came back; a list that failed is not kept,
// so the next caller lists again.
func (s *clientCAStore) list(ctx context.Context, reader client.Reader, namespace string) ([][]byte, error) {
	s.mu.Lock()
	// The clock is read under the lock: whether the list is fresh and whether
	// one is in flight are judged together.
	if s.ttl > 0 && s.now().Sub(s.listedAt) < s.ttl {
		cas := pemsOf(s.entries, namespace)
		s.mu.Unlock()
		return cas, nil
	}
	loading := s.loading
	lists := loading == nil
	if lists {
		loading = &clientCAList{done: make(chan struct{})}
		s.loading = loading
	}
	s.mu.Unlock()

	if lists {
		// Every namespace: the Secrets of one are only part of what is kept.
		loading.entries, loading.err = listClientCAs(ctx, reader, "")
		s.mu.Lock()
		s.loading = nil
		if loading.err == nil {
			s.entries, s.listedAt = loading.entries, s.now()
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
	s.mu.Lock()
	defer s.mu.Unlock()
	return pemsOf(s.entries, namespace), nil
}

// pemsOf returns the PEMs of the Client CA Secrets of namespace, in the order
// they are kept: that of their names.
func pemsOf(entries []clientCA, namespace string) [][]byte {
	cas := make([][]byte, 0, len(entries))
	for _, entry := range entries {
		if entry.namespace == namespace {
			cas = append(cas, entry.pem)
		}
	}
	return cas
}
