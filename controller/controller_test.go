package controller

import (
	"testing"

	"github.com/crochee/etcd-operator/internal/sharding"
)

// The public Sharding is what a host such as kcm sets; the Config of the
// sharding package is what runs. Each field maps onto its counterpart, and
// one left empty stays empty, which is what makes the package take its
// default. No Sharding at all is not sharded.
func TestShardConfigMapsThePublicShardingOntoTheConfig(t *testing.T) {
	if got := shardConfig(nil); got != nil {
		t.Errorf("without Sharding the operator is not sharded, got %+v", got)
	}
	for _, tc := range []struct {
		name   string
		public Sharding
		want   sharding.Config
	}{
		{
			name:   "every field named",
			public: Sharding{PodName: "etcd-operator-7d9f6c", LeaseNamespace: "operators", LeasePrefix: "etcd-"},
			want:   sharding.Config{PodName: "etcd-operator-7d9f6c", LeaseNamespace: "operators", LeasePrefix: "etcd-"},
		},
		{
			name:   "the pod name alone, the rest left to the defaults",
			public: Sharding{PodName: "etcd-operator-7d9f6c"},
			want:   sharding.Config{PodName: "etcd-operator-7d9f6c"},
		},
		{
			name:   "the lease namespace alone",
			public: Sharding{LeaseNamespace: "operators"},
			want:   sharding.Config{LeaseNamespace: "operators"},
		},
		{
			name:   "the lease prefix alone",
			public: Sharding{LeasePrefix: "etcd-"},
			want:   sharding.Config{LeasePrefix: "etcd-"},
		},
		{
			name:   "nothing named",
			public: Sharding{},
			want:   sharding.Config{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := shardConfig(&tc.public)
			if got == nil || *got != tc.want {
				t.Errorf("the Config of %+v is %+v, want %+v", tc.public, got, tc.want)
			}
		})
	}
}
