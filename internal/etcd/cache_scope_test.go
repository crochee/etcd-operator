package etcd

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	etcdv1alpha1 "github.com/crochee/etcd-operator/api/v1alpha1"
)

func TestConvergeFindsObjectsOutsideTheCache(t *testing.T) {
	ctx := context.Background()
	real, err := client.NewWithWatch(controlPlane(t), client.Options{Scheme: etcdScheme})
	if err != nil {
		t.Fatalf("creating the client: %v", err)
	}
	namespace := newNamespace(t, real)
	cluster := &etcdv1alpha1.EtcdCluster{ObjectMeta: metav1.ObjectMeta{
		Name: "east", Namespace: namespace, UID: types.UID("cluster-uid"),
	}}
	desired := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "east-trusted-ca", Namespace: namespace,
			Labels: map[string]string{etcdv1alpha1.EtcdClusterLabel: cluster.Name}},
		Data: map[string]string{"ca.crt": "new"},
	}
	if err := own(cluster, desired, etcdScheme); err != nil {
		t.Fatalf("owning the desired ConfigMap: %v", err)
	}
	foreign := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: namespace},
		Data:       map[string]string{"ca.crt": "foreign"},
	}
	if err := real.Create(ctx, foreign); err != nil {
		t.Fatalf("creating the foreign ConfigMap: %v", err)
	}
	// Simulate a scoped cache: the cached client does not see the ConfigMap,
	// while the direct reader does.
	hidden := interceptor.NewClient(real, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok {
				return apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	_, err = converge(ctx, hidden, real, &corev1.ConfigMap{}, desired,
		adoptObject(cluster, etcdv1alpha1.EtcdClusterLabel, "ConfigMap", replaceField(configMapData)))
	var conflict *foreignError
	if !errors.As(err, &conflict) {
		t.Fatalf("converge should report the foreign object it only sees through the direct reader, got %v", err)
	}
	stored := &corev1.ConfigMap{}
	if err := real.Get(ctx, client.ObjectKeyFromObject(desired), stored); err != nil {
		t.Fatalf("reading the ConfigMap back: %v", err)
	}
	if stored.Data["ca.crt"] != "foreign" {
		t.Error("converge must not overwrite a foreign object")
	}
}
