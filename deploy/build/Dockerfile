# etcd-operator: the controller that turns EtcdCluster resources into etcd
# clusters, and the snapshot restore agent it renders into member Pods.
#
# Build stage: the Go toolchain pinned in go.mod. GOTOOLCHAIN=local keeps the
# build off the network: the image's Go must satisfy go.mod's `go` directive.
FROM golang:1.27 AS build
ENV GOTOOLCHAIN=local
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api/ api/
COPY certificate/ certificate/
COPY cmd/ cmd/
COPY controller/ controller/
COPY internal/ internal/
# GOPROXY: `make images` passes the host's, so the build reuses its module proxy.
ARG GOPROXY
ENV GOPROXY=${GOPROXY:-https://proxy.golang.org,direct}
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/etcd-operator ./cmd/etcd-operator

# Runtime stage: distroless static, no shell, running as nonroot. The binary
# doubles as the snapshot restore agent, which runs inside the etcd image's
# etcdutl (copied there by the seed Pod's install-tools init container).
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/etcd-operator /etcd-operator
USER nonroot:nonroot
ENTRYPOINT ["/etcd-operator"]
