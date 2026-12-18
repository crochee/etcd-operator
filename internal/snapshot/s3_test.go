package snapshot

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestObjectURL(t *testing.T) {
	tests := []struct {
		name string
		cfg  S3Config
		want string
	}{
		{
			name: "virtual hosted AWS",
			cfg:  S3Config{Bucket: "backups", Key: "etcd/db 1+2", Region: "eu-west-1"},
			want: "https://backups.s3.eu-west-1.amazonaws.com/etcd/db%201%2B2",
		},
		{
			name: "virtual hosted defaults region",
			cfg:  S3Config{Bucket: "backups", Key: "etcd/db"},
			want: "https://backups.s3.us-east-1.amazonaws.com/etcd/db",
		},
		{
			name: "path style endpoint",
			cfg:  S3Config{Bucket: "backups", Key: "etcd/a b+c~d", Endpoint: "http://127.0.0.1:9000/"},
			want: "http://127.0.0.1:9000/backups/etcd/a%20b%2Bc~d",
		},
		{
			name: "path style keeps endpoint prefix",
			cfg:  S3Config{Bucket: "backups", Key: "db", Endpoint: "https://s3.example.com/base/"},
			want: "https://s3.example.com/base/backups/db",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ObjectURL(tt.cfg)
			if err != nil {
				t.Fatalf("ObjectURL: %v", err)
			}
			if got != tt.want {
				t.Errorf("ObjectURL = %q, want %q", got, tt.want)
			}
		})
	}

	for name, cfg := range map[string]S3Config{
		"empty bucket":      {Key: "db"},
		"empty key":         {Bucket: "backups"},
		"bad scheme":        {Bucket: "b", Key: "k", Endpoint: "ftp://example.com"},
		"no host":           {Bucket: "b", Key: "k", Endpoint: "https://"},
		"endpoint query":    {Bucket: "b", Key: "k", Endpoint: "https://example.com?x=1"},
		"endpoint fragment": {Bucket: "b", Key: "k", Endpoint: "https://example.com#frag"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ObjectURL(cfg); err == nil {
				t.Error("ObjectURL should fail")
			}
		})
	}
}

type capturedRequest struct {
	method  string
	path    string
	host    string
	headers http.Header
}

func TestDownloadSignsGet(t *testing.T) {
	for _, sessionToken := range []string{"", "session-token"} {
		name := "without session token"
		if sessionToken != "" {
			name = "with session token"
		}
		t.Run(name, func(t *testing.T) {
			captured := make(chan capturedRequest, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				captured <- capturedRequest{
					method:  r.Method,
					path:    r.URL.EscapedPath(),
					host:    r.Host,
					headers: r.Header.Clone(),
				}
				writeBody(w, []byte("snapshot-bytes"))
			}))
			defer srv.Close()

			cfg := S3Config{
				Bucket:          "backups",
				Key:             "dir/db 1+2",
				Endpoint:        srv.URL + "/",
				Region:          "us-west-2",
				AccessKeyID:     "AKIDEXAMPLE",
				SecretAccessKey: "SECRETEXAMPLE",
				SessionToken:    sessionToken,
			}
			var out bytes.Buffer
			if err := Download(context.Background(), cfg, nil, &out); err != nil {
				t.Fatalf("Download: %v", err)
			}
			if out.String() != "snapshot-bytes" {
				t.Errorf("downloaded body = %q", out.String())
			}
			req := <-captured
			if req.method != http.MethodGet {
				t.Errorf("method = %q, want GET", req.method)
			}
			if req.path != "/backups/dir/db%201%2B2" {
				t.Errorf("path = %q", req.path)
			}
			const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
			if got := req.headers.Get("X-Amz-Content-Sha256"); got != emptyHash {
				t.Errorf("x-amz-content-sha256 = %q, want %q", got, emptyHash)
			}
			amzDate := req.headers.Get("X-Amz-Date")
			when, err := time.Parse("20060102T150405Z", amzDate)
			if err != nil {
				t.Fatalf("x-amz-date %q: %v", amzDate, err)
			}
			if token := req.headers.Get("X-Amz-Security-Token"); token != sessionToken {
				t.Errorf("x-amz-security-token = %q, want %q", token, sessionToken)
			}
			wantSigned := "host;x-amz-content-sha256;x-amz-date"
			if sessionToken != "" {
				wantSigned += ";x-amz-security-token"
			}
			date := when.UTC().Format("20060102")
			prefix := "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/" + date + "/us-west-2/s3/aws4_request" +
				", SignedHeaders=" + wantSigned + ", Signature="
			auth := req.headers.Get("Authorization")
			if !strings.HasPrefix(auth, prefix) {
				t.Fatalf("Authorization = %q, want prefix %q", auth, prefix)
			}
			signature := strings.TrimPrefix(auth, prefix)
			if len(signature) != 64 {
				t.Errorf("signature length = %d, want 64 (%q)", len(signature), signature)
			}
			want := recomputeS3Signature(t, req, amzDate, "us-west-2", "SECRETEXAMPLE", emptyHash)
			if signature != want {
				t.Errorf("signature = %s, want %s", signature, want)
			}
		})
	}
}

func recomputeS3Signature(t *testing.T, req capturedRequest, amzDate, region, secret, payloadHash string) string {
	t.Helper()
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	if req.headers.Get("X-Amz-Security-Token") != "" {
		signedHeaders += ";x-amz-security-token"
	}
	var canonicalHeaders strings.Builder
	for _, name := range strings.Split(signedHeaders, ";") {
		value := req.headers.Get(name)
		if name == "host" {
			value = req.host
		}
		canonicalHeaders.WriteString(name + ":" + value + "\n")
	}
	canonicalRequest := strings.Join([]string{
		req.method,
		req.path,
		"",
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")
	scope := amzDate[:8] + "/" + region + "/s3/aws4_request"
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		sumHex([]byte(canonicalRequest)),
	}, "\n")
	dateKey := testHMAC([]byte("AWS4"+secret), amzDate[:8])
	regionKey := testHMAC(dateKey, region)
	serviceKey := testHMAC(regionKey, "s3")
	signingKey := testHMAC(serviceKey, "aws4_request")
	return hex.EncodeToString(testHMAC(signingKey, stringToSign))
}

func sumHex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func testHMAC(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func TestDownloadTrustsCACert(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeBody(w, []byte("secure-snapshot"))
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	defer srv.Close()
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	cfg := S3Config{
		Bucket:          "backups",
		Key:             "db",
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		AccessKeyID:     "AKIDEXAMPLE",
		SecretAccessKey: "SECRETEXAMPLE",
	}
	var out bytes.Buffer
	if err := Download(context.Background(), cfg, caPEM, &out); err != nil {
		t.Fatalf("Download with CA cert: %v", err)
	}
	if out.String() != "secure-snapshot" {
		t.Errorf("downloaded body = %q", out.String())
	}

	out.Reset()
	if err := Download(context.Background(), cfg, nil, &out); err == nil {
		t.Error("Download without CA cert should not trust the test server")
	}
	if err := Download(context.Background(), cfg, []byte("not a certificate"), &out); err == nil {
		t.Error("Download with invalid CA cert should fail")
	}
}

func TestDownloadErrorBodyIsBounded(t *testing.T) {
	body := []byte("failure-body:" + strings.Repeat("x", 100<<10))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		writeBody(w, body)
	}))
	defer srv.Close()
	cfg := S3Config{
		Bucket:          "backups",
		Key:             "db",
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		AccessKeyID:     "AKIDEXAMPLE",
		SecretAccessKey: "SECRETEXAMPLE",
	}
	err := Download(context.Background(), cfg, nil, io.Discard)
	if err == nil {
		t.Fatal("Download should fail on a non-200 response")
	}
	msg := err.Error()
	if !strings.Contains(msg, "500") {
		t.Errorf("error should name the status, got %q", msg)
	}
	if !strings.Contains(msg, "failure-body:") {
		t.Errorf("error should include the response body, got %q", msg)
	}
	if len(msg) > (64<<10)+1024 {
		t.Errorf("error message is %d bytes, error body should be capped at 64 KiB", len(msg))
	}
}

var errWriterFailed = errors.New("writer failed")

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errWriterFailed
}

func TestDownloadReturnsWriterError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeBody(w, []byte("snapshot-bytes"))
	}))
	defer srv.Close()
	cfg := S3Config{
		Bucket:          "backups",
		Key:             "db",
		Endpoint:        srv.URL,
		Region:          "us-east-1",
		AccessKeyID:     "AKIDEXAMPLE",
		SecretAccessKey: "SECRETEXAMPLE",
	}
	err := Download(context.Background(), cfg, nil, failingWriter{})
	if !errors.Is(err, errWriterFailed) {
		t.Errorf("Download error = %v, want %v", err, errWriterFailed)
	}
}

func writeBody(w http.ResponseWriter, body []byte) {
	if _, err := w.Write(body); err != nil {
		// A client that stops reading an oversized error body closes early; the
		// test checks the client side, so the server write error is irrelevant.
		return
	}
}
