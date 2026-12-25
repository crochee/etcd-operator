package etcd

import (
	"context"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

// A finalizer another actor added between the read of an object and the
// patch that adds or removes the finalizer of the operator is not lost: the
// patch carries the resourceVersion of the object the pass read, so the API
// server refuses it on what it no longer holds, and the pass comes back on a
// fresh read. A finalizer holds an object alive for whoever wrote it; one
// that is dropped without a trace lets a cluster or a snapshot go while
// somebody still needs it.
func TestAFinalizerOfAnotherActorSurvivesThePatchOfTheOperator(t *testing.T) {
	const consumerFinalizer = "consumer.example.io/keep-me"
	for _, tc := range []struct {
		name       string
		finalizers []string
		patch      func(context.Context, client.Client, client.Object) (bool, error)
		want       []string
	}{
		{
			name: "the operator adds its finalizer",
			patch: func(ctx context.Context, c client.Client, obj client.Object) (bool, error) {
				return ensureFinalizer(ctx, c, obj, etcdv1alpha1.EtcdClusterFinalizer)
			},
			want: []string{consumerFinalizer, etcdv1alpha1.EtcdClusterFinalizer},
		},
		{
			name:       "the operator releases its finalizer",
			finalizers: []string{etcdv1alpha1.EtcdClusterFinalizer},
			patch: func(ctx context.Context, c client.Client, obj client.Object) (bool, error) {
				return releaseFinalizer(ctx, c, obj, etcdv1alpha1.EtcdClusterFinalizer)
			},
			want: []string{consumerFinalizer},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			real := newDirectClient(t, interceptor.Funcs{})
			namespace := newNamespace(t, real)
			key := client.ObjectKey{Namespace: namespace, Name: "east"}
			if err := real.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
				Name: key.Name, Namespace: namespace, Finalizers: tc.finalizers}}); err != nil {
				t.Fatalf("creating the object: %v", err)
			}
			// The copy the pass read.
			stale := &corev1.ConfigMap{}
			if err := real.Get(ctx, key, stale); err != nil {
				t.Fatalf("reading the object: %v", err)
			}
			// Another actor adds its finalizer.
			other := stale.DeepCopy()
			other.Finalizers = append(other.Finalizers, consumerFinalizer)
			if err := real.Update(ctx, other); err != nil {
				t.Fatalf("the other actor adding its finalizer: %v", err)
			}
			// The operator patches the copy it read: the API server refuses a
			// patch on what it no longer holds.
			if _, err := tc.patch(ctx, real, stale); err != nil && !apierrors.IsConflict(err) {
				t.Fatalf("patching the copy the pass read: %v", err)
			}
			// The pass comes back on a fresh read.
			fresh := &corev1.ConfigMap{}
			if err := real.Get(ctx, key, fresh); err != nil {
				t.Fatalf("reading the object again: %v", err)
			}
			if _, err := tc.patch(ctx, real, fresh); err != nil {
				t.Fatalf("patching the object as the API server holds it: %v", err)
			}
			stored := &corev1.ConfigMap{}
			if err := real.Get(ctx, key, stored); err != nil {
				t.Fatalf("reading the object back: %v", err)
			}
			if !slices.Equal(stored.Finalizers, tc.want) {
				t.Errorf("the finalizers are %v, want %v", stored.Finalizers, tc.want)
			}
		})
	}
}
