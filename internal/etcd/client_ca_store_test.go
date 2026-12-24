package etcd

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// secretListCounter counts the Lists of Secrets made through the client it
// wraps: what the reconciler asks the API server for the Client CA Secrets,
// and how many of them went across every namespace.
type secretListCounter struct {
	lists    atomic.Int64
	unscoped atomic.Int64
}

// client returns a client of the control plane behind the counter.
func (c *secretListCounter) client(t *testing.T) client.Client {
	t.Helper()
	return interceptor.NewClient(newDirectClient(t, interceptor.Funcs{}), interceptor.Funcs{
		List: func(ctx context.Context, wrapped client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.SecretList); ok {
				c.lists.Add(1)
				var options client.ListOptions
				for _, opt := range opts {
					opt.ApplyToList(&options)
				}
				if options.Namespace == "" {
					c.unscoped.Add(1)
				}
			}
			return wrapped.List(ctx, list, opts...)
		},
	})
}

// count returns the Lists of Secrets made so far.
func (c *secretListCounter) count() int64 { return c.lists.Load() }

// acrossEveryNamespace returns the Lists of Secrets made so far that named
// no namespace: a Role of a namespace refuses them.
func (c *secretListCounter) acrossEveryNamespace() int64 { return c.unscoped.Load() }

// pemsEqual reports whether two lists of PEMs hold the same bytes in the
// same order.
func pemsEqual(a, b [][]byte) bool {
	return slices.EqualFunc(a, b, bytes.Equal)
}

// declareClientCA writes the Secret a consumer declares its client CA with.
func (h *harness) declareClientCA(cluster *etcdv1alpha1.EtcdCluster, name, pem string) *corev1.Secret {
	h.t.Helper()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: cluster.Namespace, Labels: map[string]string{etcdv1alpha1.EtcdClientCALabel: "true"},
	}, Data: map[string][]byte{etcdv1alpha1.EtcdClientCAKey: []byte(pem)}}
	if err := h.client.Create(context.Background(), secret); err != nil {
		h.t.Fatalf("declaring the client CA Secret %s: %v", name, err)
	}
	return secret
}

// trustBundle reads the ca.crt of the trusted CA ConfigMap of the cluster.
func (h *harness) trustBundle(cluster *etcdv1alpha1.EtcdCluster) string {
	h.t.Helper()
	configMap := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: cluster.Namespace, Name: trustedCAName(cluster)}
	if err := h.client.Get(context.Background(), key, configMap); err != nil {
		h.t.Fatalf("reading the trusted CA ConfigMap %s: %v", key, err)
	}
	return configMap.Data["ca.crt"]
}

// A Client CA Secret a consumer declares after the cluster is Ready is in the
// trusted CA bundle after the next pass, and leaves it once it is gone. With
// no store behind the reconciler every pass lists the Secrets, as it always
// did.
func TestClientCASecretsAreTrustedAfterTheNextPass(t *testing.T) {
	h := newHarness(t)
	counter := &secretListCounter{}
	wrapped := counter.client(t)
	h.reconciler.Client, h.reconciler.PKI = wrapped, wrapped
	cluster, _ := h.readyCluster("east", 1)

	consumer := h.declareClientCA(cluster, "consumer-ca", "the consumer CA")
	before := counter.count()
	h.reconcile(cluster)
	if bundle := h.trustBundle(cluster); !strings.Contains(bundle, "the consumer CA") {
		t.Errorf("a Client CA Secret declared after the cluster is Ready should be trusted after the next pass, bundle %q", bundle)
	}
	if err := h.client.Delete(context.Background(), consumer); err != nil {
		t.Fatalf("deleting the client CA Secret: %v", err)
	}
	h.reconcile(cluster)
	if bundle := h.trustBundle(cluster); strings.Contains(bundle, "the consumer CA") {
		t.Errorf("a Client CA Secret that is gone should leave the trust bundle after the next pass, bundle %q", bundle)
	}
	if passes := counter.count() - before; passes != 2 {
		t.Errorf("without a store every pass should list the Client CA Secrets: 2 passes, %d lists", passes)
	}
}

// With a store behind the reconciler the Client CA Secrets are listed once
// per TTL: the first pass lists, the passes within the TTL do not, and a
// Secret added or removed is seen by the first pass after the TTL.
func TestClientCASecretsAreListedOncePerTTL(t *testing.T) {
	h := newHarness(t)
	counter := &secretListCounter{}
	wrapped := counter.client(t)
	h.reconciler.Client, h.reconciler.PKI = wrapped, wrapped
	cluster, _ := h.readyCluster("east", 1)
	consumer := h.declareClientCA(cluster, "consumer-ca", "the consumer CA")
	h.reconciler.ClientCAs = NewClientCAStore(time.Minute, func() time.Time { return h.now })
	before := counter.count()

	h.reconcile(cluster)
	if lists := counter.count() - before; lists != 1 {
		t.Fatalf("the first pass should list the Client CA Secrets once, got %d lists", lists)
	}
	if bundle := h.trustBundle(cluster); !strings.Contains(bundle, "the consumer CA") {
		t.Fatalf("the Client CA Secret should be trusted after the first pass, bundle %q", bundle)
	}
	for range 2 {
		h.reconcile(cluster)
	}
	if lists := counter.count() - before; lists != 1 {
		t.Errorf("the passes within the TTL should not list again, got %d lists", lists)
	}

	// Within the TTL the bundle keeps what was listed.
	h.declareClientCA(cluster, "aaa-ca", "another CA")
	if err := h.client.Delete(context.Background(), consumer); err != nil {
		t.Fatalf("deleting the client CA Secret: %v", err)
	}
	h.reconcile(cluster)
	if lists := counter.count() - before; lists != 1 {
		t.Errorf("a pass within the TTL of the last list should not list again, got %d lists", lists)
	}
	if bundle := h.trustBundle(cluster); !strings.Contains(bundle, "the consumer CA") || strings.Contains(bundle, "another CA") {
		t.Errorf("within the TTL the trust bundle should be what was listed, bundle %q", bundle)
	}

	h.advance(time.Minute)
	h.reconcile(cluster)
	if lists := counter.count() - before; lists != 2 {
		t.Errorf("the first pass after the TTL should list again, got %d lists", lists)
	}
	if bundle := h.trustBundle(cluster); !strings.Contains(bundle, "another CA") || strings.Contains(bundle, "the consumer CA") {
		t.Errorf("after the TTL the trust bundle should hold the Client CA Secrets that are there now, bundle %q", bundle)
	}
	// Every list is the namespace's own: an operator scoped to namespaces
	// holds a Role in each, which refuses a List across every namespace.
	if unscoped := counter.acrossEveryNamespace(); unscoped != 0 {
		t.Errorf("every List of the Client CA Secrets should name the namespace of the cluster, %d went across every namespace", unscoped)
	}
}

// scopedSecretLister is a reader with the rights of an operator scoped to
// namespaces, holding a Role in each of them and no ClusterRole: a List of
// Secrets in a namespace answers the Client CA Secret of that namespace once
// release is closed, and a List across every namespace is refused. It counts
// the Lists it is asked, by namespace.
type scopedSecretLister struct {
	release chan struct{}

	mu     sync.Mutex
	listed map[string]int
}

func newScopedSecretLister() *scopedSecretLister {
	return &scopedSecretLister{release: make(chan struct{}), listed: map[string]int{}}
}

func (r *scopedSecretLister) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "")
}

func (r *scopedSecretLister) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var options client.ListOptions
	for _, opt := range opts {
		opt.ApplyToList(&options)
	}
	r.mu.Lock()
	r.listed[options.Namespace]++
	r.mu.Unlock()
	if options.Namespace == "" {
		return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "",
			errors.New("listing Secrets across every namespace is outside the Role of the operator"))
	}
	<-r.release
	*list.(*corev1.SecretList) = corev1.SecretList{Items: []corev1.Secret{{
		ObjectMeta: metav1.ObjectMeta{Name: "consumer-ca", Namespace: options.Namespace},
		Data:       map[string][]byte{etcdv1alpha1.EtcdClientCAKey: []byte("the consumer CA of " + options.Namespace)},
	}}}
	return nil
}

// lists returns how many times the reader was asked to list the Secrets of
// namespace, across every namespace when it is empty.
func (r *scopedSecretLister) lists(namespace string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.listed[namespace]
}

// An operator scoped to namespaces holds a Role in each of them, not a
// ClusterRole: its reader lists the Secrets of one namespace and is refused
// a List across every namespace. The store asks for the namespace of its
// caller and for nothing else, so the passes of a scoped operator get the
// Client CA Secrets of their clusters.
func TestAClientCAStoreListsTheNamespaceOfItsCallerAlone(t *testing.T) {
	reader := newScopedSecretLister()
	close(reader.release)
	store := NewClientCAStore(time.Minute, func() time.Time { return time.Unix(0, 0) })

	cas, err := store.list(context.Background(), reader, "team-a")
	if err != nil {
		t.Fatalf("listing the Client CA Secrets of a namespace through a reader scoped to namespaces: %v", err)
	}
	if want := [][]byte{[]byte("the consumer CA of team-a")}; !pemsEqual(cas, want) {
		t.Errorf("the store should answer the Client CA Secrets of the namespace of its caller, got %q", cas)
	}
	if lists := reader.lists(""); lists != 0 {
		t.Errorf("the store should never list across every namespace, a Role refuses it: %d such Lists", lists)
	}
}

// Each namespace is listed on its own, once per TTL: the passes of two
// namespaces ask for two lists, each answered with the Secrets of its own
// namespace, and for one more each once the TTL is over.
func TestAClientCAStoreListsEachNamespaceOncePerTTL(t *testing.T) {
	reader := newScopedSecretLister()
	close(reader.release)
	now := time.Unix(0, 0)
	store := NewClientCAStore(time.Minute, func() time.Time { return now })
	namespaces := []string{"team-a", "team-b"}
	listed := func(namespace string) {
		t.Helper()
		cas, err := store.list(context.Background(), reader, namespace)
		if err != nil {
			t.Fatalf("listing the Client CA Secrets of %s: %v", namespace, err)
		}
		if want := [][]byte{[]byte("the consumer CA of " + namespace)}; !pemsEqual(cas, want) {
			t.Errorf("the store should answer the Client CA Secrets of %s alone, got %q", namespace, cas)
		}
	}

	for range 2 {
		for _, namespace := range namespaces {
			listed(namespace)
		}
	}
	for _, namespace := range namespaces {
		if lists := reader.lists(namespace); lists != 1 {
			t.Errorf("the Secrets of %s should be listed once per TTL, listed %d times", namespace, lists)
		}
	}

	now = now.Add(time.Minute)
	for _, namespace := range namespaces {
		listed(namespace)
		if lists := reader.lists(namespace); lists != 2 {
			t.Errorf("the Secrets of %s should be listed once more after the TTL, listed %d times", namespace, lists)
		}
	}
	if lists := reader.lists(""); lists != 0 {
		t.Errorf("the store should never list across every namespace, a Role refuses it: %d such Lists", lists)
	}
}

// Callers that find the list expired while another list is in flight share
// that list instead of each asking the API server: one List serves them all,
// with the same answer.
func TestClientCAStoreSharesTheListInFlight(t *testing.T) {
	reader := newScopedSecretLister()
	// The clock is read where a caller decides whether the list is fresh, so
	// each reading of it says a caller reached that decision.
	clocks := make(chan struct{}, 3)
	store := NewClientCAStore(time.Minute, func() time.Time {
		clocks <- struct{}{}
		return time.Unix(0, 0)
	})
	type answer struct {
		cas [][]byte
		err error
	}
	answers := make(chan answer, 3)
	call := func() {
		cas, err := store.list(context.Background(), reader, "ns")
		answers <- answer{cas, err}
	}
	go call()
	<-clocks
	// The first caller is listing, blocked on the reader; two more arrive
	// before it is done.
	for range 2 {
		go call()
		<-clocks
	}
	close(reader.release)
	want := [][]byte{[]byte("the consumer CA of ns")}
	for range 3 {
		answer := <-answers
		if answer.err != nil || !pemsEqual(answer.cas, want) {
			t.Errorf("every caller should get the list in flight, got %q, %v", answer.cas, answer.err)
		}
	}
	if lists := reader.lists("ns"); lists != 1 {
		t.Errorf("the callers that found a list in flight should share it: want 1 List, got %d", lists)
	}
}

// A store with a zero TTL keeps no list: every call asks the reader again.
func TestAClientCAStoreWithZeroTTLListsEveryTime(t *testing.T) {
	reader := newScopedSecretLister()
	close(reader.release)
	store := NewClientCAStore(0, func() time.Time { return time.Unix(0, 0) })
	for range 3 {
		cas, err := store.list(context.Background(), reader, "ns")
		if err != nil || len(cas) != 1 || string(cas[0]) != "the consumer CA of ns" {
			t.Fatalf("every call should list and answer the Secret, got %q, %v", cas, err)
		}
	}
	if lists := reader.lists("ns"); lists != 3 {
		t.Errorf("a store with a zero TTL should list on every call, 3 calls listed %d times", lists)
	}
}
