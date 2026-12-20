// Package snapshot is the snapshot agent of the operator: it takes a snapshot
// of an etcd member into an S3 object or a file, and restores an S3 object
// into an etcd data directory with etcdutl. S3 is reached with stdlib SigV4
// requests: no AWS SDK.
package snapshot

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
)

const (
	// emptyPayloadSHA256 is the SHA-256 of an empty request body, signed by a
	// GET and a DELETE.
	emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	// unsignedPayload is what a PUT signs its payload as: the body is streamed
	// as it is read, never hashed, so the endpoint has to accept an unsigned
	// payload (AWS S3 and MinIO do).
	unsignedPayload = "UNSIGNED-PAYLOAD"
	// maxErrorBody bounds how much of a non-200 response body an error carries.
	maxErrorBody = 64 << 10
	// responseHeaderTimeout bounds waiting for the response headers; the caller's
	// context bounds the rest of the transfer.
	responseHeaderTimeout = 30 * time.Second
)

// S3Config names one object and how to reach it.
type S3Config struct {
	Bucket, Key, Endpoint, Region              string // Endpoint empty = AWS S3 in Region
	AccessKeyID, SecretAccessKey, SessionToken string
}

// ObjectURL returns the request URL: virtual-hosted
// https://<bucket>.s3.<region>.amazonaws.com/<escaped key> when Endpoint is
// empty, otherwise path-style <endpoint>/<bucket>/<escaped key>.
func ObjectURL(cfg S3Config) (string, error) {
	if cfg.Bucket == "" {
		return "", errors.New("s3: bucket is empty")
	}
	if cfg.Key == "" {
		return "", errors.New("s3: key is empty")
	}
	if err := validBucket(cfg.Bucket); err != nil {
		return "", err
	}
	keyPath := escapeKey(cfg.Key)
	if cfg.Endpoint == "" {
		region := cfg.Region
		if region == "" {
			region = "us-east-1"
		}
		if err := validRegion(region); err != nil {
			return "", err
		}
		return "https://" + cfg.Bucket + ".s3." + region + ".amazonaws.com/" + keyPath, nil
	}
	scheme, host, base, err := endpointBase(cfg.Endpoint)
	if err != nil {
		return "", err
	}
	return scheme + "://" + host + base + "/" + cfg.Bucket + "/" + keyPath, nil
}

// validBucket refuses a bucket that is not a DNS name: the bucket becomes a
// host label in the virtual-hosted URL and a path segment in the path-style
// one, and percent-escaping a host label would produce a URL no client can
// parse.
func validBucket(bucket string) error {
	if problems := utilvalidation.IsDNS1123Subdomain(bucket); len(problems) > 0 {
		return fmt.Errorf("s3: bucket %q is not a valid bucket name: %s", bucket, strings.Join(problems, "; "))
	}
	return nil
}

// validRegion refuses a region that is not a DNS label: it is part of the
// host of the virtual-hosted URL.
func validRegion(region string) error {
	if problems := utilvalidation.IsDNS1123Label(region); len(problems) > 0 {
		return fmt.Errorf("s3: region %q is not a valid region: %s", region, strings.Join(problems, "; "))
	}
	return nil
}

// endpointBase returns the scheme, the host and the path prefix of an
// endpoint, refusing one that is not an http or https URL with a host or that
// carries a query or a fragment.
func endpointBase(endpoint string) (scheme, host, base string, err error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", "", "", fmt.Errorf("s3: endpoint %q: %w", endpoint, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", "", "", fmt.Errorf("s3: endpoint %q must be an http or https URL with a host", endpoint)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", "", "", fmt.Errorf("s3: endpoint %q must not carry a query or fragment", endpoint)
	}
	return u.Scheme, u.Host, strings.TrimRight(u.EscapedPath(), "/"), nil
}

// Download streams the object into w with a SigV4 signed GET.
func Download(ctx context.Context, cfg S3Config, caCert []byte, w io.Writer) error {
	if w == nil {
		return errors.New("s3: nil writer")
	}
	req, err := newRequest(ctx, http.MethodGet, cfg, emptyPayloadSHA256, nil)
	if err != nil {
		return err
	}
	return send(req, caCert, statusOK, func(resp *http.Response) error {
		if _, err := io.Copy(w, resp.Body); err != nil {
			closeErr := resp.Body.Close()
			return errors.Join(fmt.Errorf("s3: stream %s: %w", req.URL.Redacted(), err), closeErr)
		}
		return closeBody(resp)
	})
}

// Upload streams r into the object with a SigV4 signed PUT. The payload is
// signed as UNSIGNED-PAYLOAD: r goes out as it is read, never held in memory
// or on disk to be hashed first.
func Upload(ctx context.Context, cfg S3Config, caCert []byte, r io.Reader) error {
	if r == nil {
		return errors.New("s3: nil reader")
	}
	req, err := newRequest(ctx, http.MethodPut, cfg, unsignedPayload, r)
	if err != nil {
		return err
	}
	return send(req, caCert, status2xx, closeBody)
}

// Delete removes the object with a SigV4 signed DELETE. S3 answers the delete
// of an object that is not there with success, so deleting twice is no error.
func Delete(ctx context.Context, cfg S3Config, caCert []byte) error {
	req, err := newRequest(ctx, http.MethodDelete, cfg, emptyPayloadSHA256, nil)
	if err != nil {
		return err
	}
	return send(req, caCert, status2xx, closeBody)
}

// newRequest builds the signed request for the object, its body hashing to
// payloadHash in the signature.
func newRequest(ctx context.Context, method string, cfg S3Config, payloadHash string, body io.Reader) (*http.Request, error) {
	if ctx == nil {
		return nil, errors.New("s3: nil context")
	}
	rawURL, err := ObjectURL(cfg)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, fmt.Errorf("s3: build request: %w", err)
	}
	signRequest(req, cfg, time.Now().UTC(), payloadHash)
	return req, nil
}

// send sends the signed request and hands the response to handle when its
// status is accepted; otherwise it returns the error of the status, carrying
// a bounded part of the body the endpoint answered with. The connection is
// released once handle returns.
func send(req *http.Request, caCert []byte, accepted func(int) bool, handle func(*http.Response) error) error {
	transport, err := newTransport(caCert)
	if err != nil {
		return err
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{
		Transport: transport,
		// S3 does not need redirects, and following one would lose the signature.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("s3: %s %s: %w", req.Method, req.URL.Redacted(), err)
	}
	if accepted(resp.StatusCode) {
		return handle(resp)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	closeErr := resp.Body.Close()
	if readErr != nil {
		return errors.Join(
			fmt.Errorf("s3: %s %s: %s: read error body: %w", req.Method, req.URL.Redacted(), resp.Status, readErr),
			closeErr,
		)
	}
	statusErr := fmt.Errorf("s3: %s %s: %s: %s", req.Method, req.URL.Redacted(), resp.Status, strings.TrimSpace(string(body)))
	return errors.Join(statusErr, closeErr)
}

// statusOK accepts the one status a GET answers with.
func statusOK(status int) bool { return status == http.StatusOK }

// status2xx accepts what an S3 endpoint answers a write with: 200 for a PUT,
// 204 for a DELETE.
func status2xx(status int) bool { return status >= 200 && status < 300 }

func closeBody(resp *http.Response) error {
	if err := resp.Body.Close(); err != nil {
		return fmt.Errorf("s3: close response body: %w", err)
	}
	return nil
}

// signRequest adds the SigV4 headers, including Authorization, to an S3
// request whose payload hashes to payloadHash.
func signRequest(req *http.Request, cfg S3Config, now time.Time, payloadHash string) {
	amzDate := now.UTC().Format("20060102T150405Z")
	date := now.UTC().Format("20060102")
	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}

	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	names := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	values := map[string]string{
		"host":                 req.URL.Host,
		"x-amz-content-sha256": payloadHash,
		"x-amz-date":           amzDate,
	}
	if cfg.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", cfg.SessionToken)
		names = append(names, "x-amz-security-token")
		values["x-amz-security-token"] = cfg.SessionToken
	}

	var canonicalHeaders strings.Builder
	for _, name := range names {
		canonicalHeaders.WriteString(name)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(values[name])
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(names, ";")
	canonicalRequest := strings.Join([]string{
		req.Method,
		req.URL.EscapedPath(),
		"",
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := date + "/" + region + "/s3/aws4_request"
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		sha256Hex(canonicalRequest),
	}, "\n")

	dateKey := hmacSHA256([]byte("AWS4"+cfg.SecretAccessKey), date)
	regionKey := hmacSHA256(dateKey, region)
	serviceKey := hmacSHA256(regionKey, "s3")
	signingKey := hmacSHA256(serviceKey, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+cfg.AccessKeyID+"/"+scope+
		", SignedHeaders="+signedHeaders+
		", Signature="+signature)
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

// awsEscape percent-encodes s as RFC 3986 requires for SigV4, keeping only
// unreserved characters.
func awsEscape(s string) string {
	const upperHex = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(upperHex[c>>4])
		b.WriteByte(upperHex[c&0x0f])
	}
	return b.String()
}

func escapeKey(key string) string {
	segments := strings.Split(key, "/")
	for i := range segments {
		segments[i] = awsEscape(segments[i])
	}
	return strings.Join(segments, "/")
}

func newTransport(caCert []byte) (*http.Transport, error) {
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if len(caCert) > 0 {
		roots, err := x509.SystemCertPool()
		if err != nil || roots == nil {
			roots = x509.NewCertPool()
		}
		if !roots.AppendCertsFromPEM(caCert) {
			return nil, errors.New("s3: CA certificate is not valid PEM")
		}
		tlsConfig.RootCAs = roots
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		TLSClientConfig:       tlsConfig,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: responseHeaderTimeout,
		ExpectContinueTimeout: time.Second,
		IdleConnTimeout:       90 * time.Second,
	}, nil
}
