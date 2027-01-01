# Security policy

## Supported versions

Only the newest release line receives security fixes. The project has one
release line so far, `v0.1`; the releases are on the
[Releases page](https://github.com/crochee/etcd-operator/releases), and
`CHANGELOG.md` says what each one changed.

| Version | Supported |
|---|---|
| the latest patch of `v0.1.x` | yes |
| anything older | no |

## Reporting a vulnerability

Use GitHub's private vulnerability reporting: the **Security** tab of the
repository, **Report a vulnerability**. It reaches the maintainer without a
public issue, and GitHub keeps the report private for the whole exchange.
Please do not open a public issue for a vulnerability.

A useful report names the image tag (`ghcr.io/crochee/etcd-operator:<tag>`),
the manifest of the cluster with its Secrets redacted, what you did, what
happened and what you expected. You will get an acknowledgement within a
week; a fix ships as a new tag, and its entry in `CHANGELOG.md` credits the
reporter unless they prefer otherwise. Please give the project reasonable time
to publish a fix before disclosing a report publicly.

## What is in scope

The operator handles secrets by design: the CA of a cluster, the member
certificates, the admin client certificate it publishes in `<cluster>-admin`,
and the S3 credentials a snapshot or a restore reads from a Secret of the
namespace. In scope:

- A way to read one of those Secrets, or to write into a member Pod, without
  the Kubernetes RBAC to do so: a path through the operator's own
  permissions, a rendered Job, an init container, the snapshot agents.
- A way to make the operator act on a cluster it does not own: a
  cross-namespace or cross-tenant confusion through a label, an `EtcdMember`
  created by hand, a Client CA Secret, a `spec.snapshot.s3` reference.
- A member Pod rendered with more privileges than its `podTemplate` asks for,
  with a service account token, or without the security context the operator
  promises (`docs/quickstart.md`, "The Deployment as shipped").
- The supply chain: a workflow, a pinned action, the image build, its
  signature or the install manifest.
- Anything in the operator's own footprint that lets a cluster compromise
  another: an unbounded input (an S3 object, a snapshot, a field of a
  resource), a request made to an address a user controls, a log or an error
  that leaks a credential.

Out of scope, to report to their own projects: vulnerabilities in etcd,
cert-manager, Kubernetes and the base images; and a cluster exposed by its
own configuration, such as an `EtcdCluster` whose template publishes its admin
Secret or a member running with privileges its `podTemplate` asked for.

## Research in good faith

Research that stays within systems you own or have permission to test is
welcome, and is not treated as a violation of this policy. Do not test against
a cluster you do not own, and do not access, change or keep data that is not
yours.
