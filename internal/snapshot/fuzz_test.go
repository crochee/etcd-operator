package snapshot

import (
	"context"
	"net/http"
	"net/url"
	"testing"
)

func FuzzObjectURL(f *testing.F) {
	f.Add("backups", "etcd/east-0.db", "https://s3.example.com", "us-east-1")
	f.Add("", "key", "", "")
	f.Add("bucket", "dir/a b/ü?x#y", "https://s3.example.com:9000/prefix/", "eu-west-1")
	f.Add("bucket", "key", "http://s3.example.com", "")
	f.Add("bucket", "key", "https://user:pass@host/", "")
	f.Fuzz(func(t *testing.T, bucket, key, endpoint, region string) {
		cfg := S3Config{Bucket: bucket, Key: key, Endpoint: endpoint, Region: region}
		raw, err := ObjectURL(cfg)
		if bucket == "" || key == "" {
			if err == nil {
				t.Fatal("ObjectURL should refuse an empty bucket or key")
			}
			return
		}
		if err != nil {
			return
		}
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("ObjectURL returned an unparsable URL %q: %v", raw, err)
		}
		if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			t.Fatalf("ObjectURL returned %q, want an http(s) URL with a host", raw)
		}
		again, err := ObjectURL(cfg)
		if err != nil || again != raw {
			t.Fatalf("ObjectURL is not deterministic: %q then %q (%v)", raw, again, err)
		}
		req, err := newRequest(context.Background(), http.MethodGet, cfg, emptyPayloadSHA256, nil)
		if err != nil {
			t.Fatalf("newRequest failed for an accepted URL %q: %v", raw, err)
		}
		if req.Header.Get("Authorization") == "" || req.Header.Get("X-Amz-Date") == "" {
			t.Fatal("a signed request must carry its Authorization and X-Amz-Date headers")
		}
	})
}
