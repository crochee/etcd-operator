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
	"strconv"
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
	body    []byte
}

// capture reads the whole request and keeps it for the test.
func capture(t *testing.T, w http.ResponseWriter, r *http.Request, captured chan<- capturedRequest) {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Errorf("reading the request body: %v", err)
	}
	captured <- capturedRequest{
		method:  r.Method,
		path:    r.URL.EscapedPath(),
		host:    r.Host,
		headers: r.Header.Clone(),
		body:    body,
	}
}

// checkSignature proves the request is signed for its own method, path and
// signed headers with the SigV4 scheme of S3, its payload hashing to
// payloadHash.
func checkSignature(t *testing.T, req capturedRequest, accessKeyID, region, secret, payloadHash string) {
	t.Helper()
	if got := req.headers.Get("X-Amz-Content-Sha256"); got != payloadHash {
		t.Errorf("x-amz-content-sha256 = %q, want %q", got, payloadHash)
	}
	amzDate := req.headers.Get("X-Amz-Date")
	when, err := time.Parse("20060102T150405Z", amzDate)
	if err != nil {
		t.Fatalf("x-amz-date %q: %v", amzDate, err)
	}
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	if req.headers.Get("X-Amz-Security-Token") != "" {
		signedHeaders += ";x-amz-security-token"
	}
	date := when.UTC().Format("20060102")
	prefix := "AWS4-HMAC-SHA256 Credential=" + accessKeyID + "/" + date + "/" + region + "/s3/aws4_request" +
		", SignedHeaders=" + signedHeaders + ", Signature="
	auth := req.headers.Get("Authorization")
	if !strings.HasPrefix(auth, prefix) {
		t.Fatalf("Authorization = %q, want prefix %q", auth, prefix)
	}
	signature := strings.TrimPrefix(auth, prefix)
	if len(signature) != 64 {
		t.Errorf("signature length = %d, want 64 (%q)", len(signature), signature)
	}
	want := recomputeS3Signature(t, req, amzDate, region, secret, payloadHash)
	if signature != want {
		t.Errorf("signature = %s, want %s", signature, want)
	}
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
			if token := req.headers.Get("X-Amz-Security-Token"); token != sessionToken {
				t.Errorf("x-amz-security-token = %q, want %q", token, sessionToken)
			}
			const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
			checkSignature(t, req, "AKIDEXAMPLE", "us-west-2", "SECRETEXAMPLE", emptyHash)
		})
	}
}

// The payload of an upload is signed as UNSIGNED-PAYLOAD, so the body needs
// no hash and no second pass over it.
const unsignedPayloadHash = "UNSIGNED-PAYLOAD"

func TestUploadSignsPut(t *testing.T) {
	for _, sessionToken := range []string{"", "session-token"} {
		name := "without session token"
		if sessionToken != "" {
			name = "with session token"
		}
		t.Run(name, func(t *testing.T) {
			captured := make(chan capturedRequest, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				capture(t, w, r, captured)
				w.WriteHeader(http.StatusOK)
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
			if err := Upload(context.Background(), cfg, nil, strings.NewReader("snapshot-bytes")); err != nil {
				t.Fatalf("Upload: %v", err)
			}
			req := <-captured
			if req.method != http.MethodPut {
				t.Errorf("method = %q, want PUT", req.method)
			}
			if req.path != "/backups/dir/db%201%2B2" {
				t.Errorf("path = %q", req.path)
			}
			if string(req.body) != "snapshot-bytes" {
				t.Errorf("uploaded body = %q", req.body)
			}
			if token := req.headers.Get("X-Amz-Security-Token"); token != sessionToken {
				t.Errorf("x-amz-security-token = %q, want %q", token, sessionToken)
			}
			checkSignature(t, req, "AKIDEXAMPLE", "us-west-2", "SECRETEXAMPLE", unsignedPayloadHash)
		})
	}
}

// gatedReader hands out its first part at once and its second only once the
// server holds the first: a client that buffered the whole body before
// sending any of it would wait for a signal it can never give.
type gatedReader struct {
	first, second *bytes.Reader
	opened        <-chan struct{}
	waiting       bool
}

func (r *gatedReader) Read(p []byte) (int, error) {
	if r.first.Len() > 0 {
		return r.first.Read(p)
	}
	if r.waiting {
		select {
		case <-r.opened:
		case <-time.After(30 * time.Second):
			return 0, errors.New("the server never received the first part: the upload does not stream")
		}
		r.waiting = false
	}
	return r.second.Read(p)
}

// gatedS3 is a fake S3 endpoint that signals once it holds the first part of
// a request body and then keeps the whole request: a client that held the
// whole body before sending any of it would never open the signal.
type gatedS3 struct {
	url      string
	opened   <-chan struct{}
	captured <-chan capturedRequest
}

func startGatedS3(t *testing.T, part int) gatedS3 {
	t.Helper()
	opened := make(chan struct{})
	captured := make(chan capturedRequest, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		head := make([]byte, part)
		if _, err := io.ReadFull(r.Body, head); err != nil {
			t.Errorf("reading the first part of the body: %v", err)
			return
		}
		close(opened)
		rest, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading the rest of the body: %v", err)
			return
		}
		captured <- capturedRequest{
			method:  r.Method,
			path:    r.URL.EscapedPath(),
			host:    r.Host,
			headers: r.Header.Clone(),
			body:    append(head, rest...),
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return gatedS3{url: srv.URL, opened: opened, captured: captured}
}

func TestUploadStreamsBody(t *testing.T) {
	const part = 64 << 10
	first := bytes.Repeat([]byte("a"), part)
	second := bytes.Repeat([]byte("b"), part)
	s3 := startGatedS3(t, part)

	cfg := S3Config{
		Bucket:          "backups",
		Key:             "db",
		Endpoint:        s3.url,
		Region:          "us-east-1",
		AccessKeyID:     "AKIDEXAMPLE",
		SecretAccessKey: "SECRETEXAMPLE",
	}
	body := &gatedReader{first: bytes.NewReader(first), second: bytes.NewReader(second), opened: s3.opened, waiting: true}
	if err := Upload(context.Background(), cfg, nil, body); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	req := <-s3.captured
	if want := append(bytes.Clone(first), second...); !bytes.Equal(req.body, want) {
		t.Errorf("uploaded %d bytes, want the %d bytes of both parts", len(req.body), len(want))
	}
}

func TestUploadTrustsCACert(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capture(t, w, r, make(chan capturedRequest, 1))
		w.WriteHeader(http.StatusOK)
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
	if err := Upload(context.Background(), cfg, caPEM, strings.NewReader("secure-snapshot")); err != nil {
		t.Fatalf("Upload with CA cert: %v", err)
	}
	if err := Upload(context.Background(), cfg, nil, strings.NewReader("secure-snapshot")); err == nil {
		t.Error("Upload without CA cert should not trust the test server")
	}
	if err := Upload(context.Background(), cfg, []byte("not a certificate"), strings.NewReader("secure-snapshot")); err == nil {
		t.Error("Upload with invalid CA cert should fail")
	}
}

var errReaderFailed = errors.New("reader failed")

// failingReader hands out its head and then fails, as a snapshot stream does
// when the member goes away half way.
type failingReader struct {
	head []byte
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.head) == 0 {
		return 0, errReaderFailed
	}
	n := copy(p, r.head)
	r.head = r.head[n:]
	return n, nil
}

func TestUploadReturnsReaderError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			// The body ends early, as it does when the member goes away while
			// it streams the snapshot: the connection is dropped without an
			// answer, so the client fails on its own read rather than on a
			// status it might never get.
			conn, _, hijackErr := w.(http.Hijacker).Hijack()
			if hijackErr != nil {
				t.Errorf("hijacking the connection: %v", hijackErr)
				return
			}
			if err := conn.Close(); err != nil {
				t.Errorf("closing the connection: %v", err)
			}
			return
		}
		w.WriteHeader(http.StatusOK)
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
	err := Upload(context.Background(), cfg, nil, &failingReader{head: []byte("partial-snapshot")})
	if !errors.Is(err, errReaderFailed) {
		t.Errorf("Upload error = %v, want %v", err, errReaderFailed)
	}
}

func TestDeleteSignsDelete(t *testing.T) {
	for _, status := range []int{http.StatusNoContent, http.StatusOK} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			captured := make(chan capturedRequest, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				capture(t, w, r, captured)
				w.WriteHeader(status)
			}))
			defer srv.Close()

			cfg := S3Config{
				Bucket:          "backups",
				Key:             "dir/db 1+2",
				Endpoint:        srv.URL + "/",
				Region:          "us-west-2",
				AccessKeyID:     "AKIDEXAMPLE",
				SecretAccessKey: "SECRETEXAMPLE",
				SessionToken:    "session-token",
			}
			if err := Delete(context.Background(), cfg, nil); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			req := <-captured
			if req.method != http.MethodDelete {
				t.Errorf("method = %q, want DELETE", req.method)
			}
			if req.path != "/backups/dir/db%201%2B2" {
				t.Errorf("path = %q", req.path)
			}
			if len(req.body) != 0 {
				t.Errorf("body = %q, want none", req.body)
			}
			if token := req.headers.Get("X-Amz-Security-Token"); token != "session-token" {
				t.Errorf("x-amz-security-token = %q, want session-token", token)
			}
			const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
			checkSignature(t, req, "AKIDEXAMPLE", "us-west-2", "SECRETEXAMPLE", emptyHash)
		})
	}
}

func TestUploadAndDeleteReportErrorStatus(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
	}{
		{"forbidden", http.StatusForbidden, "<Error><Code>SignatureDoesNotMatch</Code></Error>"},
		{"no such bucket", http.StatusNotFound, "<Error><Code>NoSuchBucket</Code></Error>"},
		{"oversized server error", http.StatusInternalServerError, "failure-body:" + strings.Repeat("x", 100<<10)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				writeBody(w, []byte(tt.body))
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
			for name, call := range map[string]func() error{
				"Upload": func() error { return Upload(context.Background(), cfg, nil, strings.NewReader("snapshot-bytes")) },
				"Delete": func() error { return Delete(context.Background(), cfg, nil) },
			} {
				err := call()
				if err == nil {
					t.Fatalf("%s should fail on a %d response", name, tt.status)
				}
				msg := err.Error()
				if !strings.Contains(msg, strconv.Itoa(tt.status)) {
					t.Errorf("%s error should name the status, got %q", name, msg)
				}
				if !strings.Contains(msg, tt.body[:min(len(tt.body), 32)]) {
					t.Errorf("%s error should include the response body, got %q", name, msg)
				}
				if len(msg) > (64<<10)+1024 {
					t.Errorf("%s error message is %d bytes, error body should be capped at 64 KiB", name, len(msg))
				}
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
