package etcd

import (
	"context"
	"slices"
	"strings"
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
// wraps: what the reconciler asks the API server for the Client CA Secrets.
type secretListCounter struct {
	lists atomic.Int64
}

// client returns a client of the control plane behind the counter.
func (c *secretListCounter) client(t *testing.T) client.Client {
	t.Helper()
	inner, err := client.NewWithWatch(testCfg, client.Options{Scheme: etcdScheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	return interceptor.NewClient(inner, interceptor.Funcs{
		List: func(ctx context.Context, wrapped client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.SecretList); ok {
				c.lists.Add(1)
			}
			return wrapped.List(ctx, list, opts...)
		},
	})
}

// count returns the Lists of Secrets made so far.
func (c *secretListCounter) count() int64 { return c.lists.Load() }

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
}

// gatedSecretLister is a reader whose List of Secrets answers one Client CA
// Secret once release is closed, counting every List it is asked.
type gatedSecretLister struct {
	release chan struct{}
	lists   atomic.Int64
}

func (r *gatedSecretLister) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "")
}

func (r *gatedSecretLister) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	r.lists.Add(1)
	<-r.release
	list.(*corev1.SecretList).Items = []corev1.Secret{{
		ObjectMeta: metav1.ObjectMeta{Name: "consumer-ca", Namespace: "ns"},
		Data:       map[string][]byte{etcdv1alpha1.EtcdClientCAKey: []byte("the consumer CA")},
	}}
	return nil
}

// Callers that find the list expired while another list is in flight share
// that list instead of each asking the API server: one List serves them all,
// with the same answer.
func TestClientCAStoreSharesTheListInFlight(t *testing.T) {
	reader := &gatedSecretLister{release: make(chan struct{})}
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
	want := [][]byte{[]byte("the consumer CA")}
	for range 3 {
		answer := <-answers
		if answer.err != nil || !slices.EqualFunc(answer.cas, want, func(a, b []byte) bool { return string(a) == string(b) }) {
			t.Errorf("every caller should get the list in flight, got %q, %v", answer.cas, answer.err)
		}
	}
	if lists := reader.lists.Load(); lists != 1 {
		t.Errorf("the callers that found a list in flight should share it: want 1 List, got %d", lists)
	}
}

// A store with a zero TTL keeps no list: every call asks the reader again.
func TestAClientCAStoreWithZeroTTLListsEveryTime(t *testing.T) {
	reader := &gatedSecretLister{release: make(chan struct{})}
	close(reader.release)
	store := NewClientCAStore(0, func() time.Time { return time.Unix(0, 0) })
	for range 3 {
		cas, err := store.list(context.Background(), reader, "ns")
		if err != nil || len(cas) != 1 || string(cas[0]) != "the consumer CA" {
			t.Fatalf("every call should list and answer the Secret, got %q, %v", cas, err)
		}
	}
	if lists := reader.lists.Load(); lists != 3 {
		t.Errorf("a store with a zero TTL should list on every call, 3 calls listed %d times", lists)
	}
}
