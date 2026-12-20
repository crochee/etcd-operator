package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestEtcdClusterCapsAndUniquenessOfClaimTemplates(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	ctx := context.Background()

	duplicate := newClusterUnstructured(t, namespace, "duplicate-claims",
		`{"version":"3.7.0","volumeClaimTemplates":[
			{"name":"data","spec":{}},
			{"name":"data","spec":{}}
		]}`)
	err := c.Create(ctx, duplicate)
	if !slices.Contains(invalidFields(t, err), "spec.volumeClaimTemplates") {
		t.Errorf("duplicate claim template names should be refused, got %v", err)
	}

	templates := make([]any, 0, 9)
	for i := range 9 {
		name := fmt.Sprintf("claim-%d", i)
		if i == 0 {
			name = "data"
		}
		templates = append(templates, map[string]any{"name": name, "spec": map[string]any{}})
	}
	raw, err := json.Marshal(map[string]any{"version": "3.7.0", "volumeClaimTemplates": templates})
	if err != nil {
		t.Fatal(err)
	}
	tooMany := newClusterUnstructured(t, namespace, "too-many-claims", string(raw))
	err = c.Create(ctx, tooMany)
	if !slices.Contains(invalidFields(t, err), "spec.volumeClaimTemplates") {
		t.Errorf("more than 8 claim templates should be refused, got %v", err)
	}
}

func TestEtcdSnapshotRejectsAnOverlongEndpoint(t *testing.T) {
	c := newClient(t, nil)
	namespace := newNamespace(t, c)
	endpoint := "https://" + strings.Repeat("a", 2100)
	spec := fmt.Sprintf(`{"cluster":"east","member":"east-0","destination":{"s3":{"bucket":"backups","key":"k","endpoint":%q,"credentialsSecret":{"name":"creds"}}}}`, endpoint)
	object := newUnstructured(t, "EtcdSnapshot", namespace, "too-long-endpoint", spec)
	err := c.Create(context.Background(), object)
	if !slices.Contains(invalidFields(t, err), "spec.destination.s3.endpoint") {
		t.Errorf("an overlong endpoint should be refused on the endpoint field, got %v", err)
	}
}
