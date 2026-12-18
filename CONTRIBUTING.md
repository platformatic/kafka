# Contributing to Platformatic Kafka

Welcome to the Platformatic Kafka development guide! This document will help you set up your development environment and contribute to the project.

## Project Overview

Platformatic is an open-source, modern, high-performance, pure TypeScript/JavaScript type safe client for Apache Kafka.

## Prerequisites

- **Node.js**: Version 22.22.0 or 24.6.0 or higher
- **pnpm**: Package manager (follow the [pnpm installation guide](https://pnpm.io/installation))
- **Docker** (optional): Only required for running tests locally.

## Getting Started

### 1. Clone and Setup

```bash
git clone https://github.com/platformatic/kafka.git
cd kafka
```

### 2. Install Dependencies

```bash
pnpm install
```

### 4. Setup Docker Environment (Optional)

This step is only required if you plan to run tests locally.

```bash
docker compose up -d
```

## Development Workflow

### Essential Commands

```bash
# Development workflow
pnpm test              # Run all tests
pnpm run build         # Build the package
pnpm run lint          # Lint the package
```

### Testing

Tests require Docker for Kafka cluster setup.

```
docker compose up -d
```

You can eventually provide a `KAFKA_VERSION` environment variable to select a specific version of Kafka.
Note that the images use Confluent Kafka so you need to add 4 to your desider version. For instance, to run on Kafka 3.9.0:

```
bash
KAFKA_VERSION=7.9.0 docker compose up -d
```

Then you run the test normally:

```bash
pnpm test
```

#### Maintaining the Kerberos image

`docker compose up` pulls the public KDC image pinned in `docker-compose.yml`.
CI uses the same image, including on pull requests. The KDC service has no
build context. Configuration and `init.sh` are mounted at runtime.
Only changes to `docker/kerberos/Dockerfile` require a new image.

Build and push from a maintainer's machine. For Dockerfile changes, including
Renovate base image updates, disable auto-merge, review the Dockerfile, then
publish the image and update the pin in the PR. Only CI runs after the pin
changes test the new image. Use the same pin on `main` and `v2.x` when they
use the same Dockerfile.

**1. Build and test locally.** Run these Bash commands from the repository root.
Use Docker Desktop with the containerd image store or another Buildx builder
that supports both platforms and loading multi-platform images. Check
`docker buildx inspect --bootstrap` for `linux/amd64` and `linux/arm64`.
Choose a new date tag for each build (append `-2`, `-3`, etc. if needed).

```bash
image=ghcr.io/platformatic/kafka-kdc:$(date -u +%Y%m%d)
docker buildx build --platform linux/amd64,linux/arm64 \
  --label org.opencontainers.image.source=https://github.com/platformatic/kafka \
  --tag "$image" --load docker/kerberos
docker image ls --tree "$image"
docker image inspect --format '{{.Descriptor.digest}}' "$image"
```

Check that both architectures are listed. If the image is already built locally,
set `image` to its exact tag and run just the two inspection commands. Rebuilding
can change the digest even with the same Dockerfile.

```bash
export KDC_IMAGE="$image"
docker compose -p kdc-check up --pull never --no-build -d --wait kdc
docker compose -p kdc-check exec -T kdc kinit -kt /data/admin.keytab admin-keytab@EXAMPLE.COM
docker compose -p kdc-check down --volumes
unset KDC_IMAGE
```

If ports 8000 and 8001 are busy, set `KAFKA_KDC_PORT` and `KAFKA_KADMIN_PORT`
to free ports before starting the check.

**2. Publish the tested image.** Use a GitHub account allowed to publish packages
in `platformatic` and a personal access token (classic) with `write:packages`.
Authorize it for organization SSO if required. Push the full index, without
`--platform`.

```bash
docker login ghcr.io -u YOUR_GITHUB_USERNAME  # Paste the token at the password prompt.
docker push "$image"
docker buildx imagetools inspect "$image"
```

On the first push, a package admin must open **Platformatic → Packages →
kafka-kdc → Package settings → Change visibility** and select **Public**.
Public repository visibility alone does not grant anonymous image pulls.

**3. Pin and verify.** Confirm the top-level `Digest` matches the local index
and both platforms appear under `Manifests`. Replace the default inside
`${KDC_IMAGE:-...}` in `docker-compose.yml` with `<image>:<tag>@sha256:<index digest>`.
Do not use a platform-specific digest. From a clean checkout with no GHCR
credentials and no `KDC_IMAGE` override, run:

```bash
docker compose config --images kdc
docker compose pull kdc
docker compose up --no-build -d --wait kdc
```

Keep the previous image available. To roll back, restore the previous tag and
index digest together in Compose and revert the corresponding Dockerfile change.

#### Azure Event Hubs Smoke Tests

The Event Hubs smoke test runs in the regression workflow on `main`, with an Azure environment created
and deleted for each run. See [the Event Hubs guide](docs/regression/eventhubs.md) for OIDC setup, verified cleanup
and recovery, and the retained manual provisioning and local execution instructions.

#### Oracle Streaming Smoke Tests

The Oracle Streaming smoke test runs locally against the Kafka endpoint of a real OCI Streaming pool.
The local runner provisions an isolated pool and a two-partition stream, runs the smoke twice, and verifies
cleanup. See [the Oracle Streaming guide](docs/regression/oracle-streaming.md) for configuration and commands.

#### Memory Tests

Memory tests (`test/memory/*.memory-test.ts`) are not part of the regular test suite or CI.
They use `--expose-gc` and a 3-broker cluster with sustained backpressure to detect heap
leaks in the consumer stream. Run them manually when modifying the consumer stream, fetch
loop, or backpressure handling:

```bash
pnpm run test:memory
```

## Pull Request Process

### Before Submitting

1. Ensure all tests pass: `pnpm test`
2. Run linting: `pnpm run lint`
3. Build all packages: `pnpm run build`

### Creating a Pull Request

1. If your PR fixes a GitHub issue, add this at the top of the PR description:

```
Fixes #<issue-number>.
```

2. Ensure all checks pass and get approval
3. Merge using "squash and merge" option

## Developer Certificate of Origin

All contributions must include a Developer Certificate of Origin (DCO) sign-off. Use the `-s` flag when committing:

```bash
git commit -s -m "Your commit message"
```

This automatically adds your `Signed-off-by` line to the commit message. If working with AI assistance, ensure both contributors are signed off.

```
Developer Certificate of Origin
Version 1.1

Copyright (C) 2004, 2006 The Linux Foundation and its contributors.
1 Letterman Drive
Suite D4700
San Francisco, CA, 94129

Everyone is permitted to copy and distribute verbatim copies of this
license document, but changing it is not allowed.


Developer's Certificate of Origin 1.1

By making a contribution to this project, I certify that:

(a) The contribution was created in whole or in part by me and I
    have the right to submit it under the open source license
    indicated in the file; or

(b) The contribution is based upon previous work that, to the best
    of my knowledge, is covered under an appropriate open source
    license and I have the right under that license to submit that
    work with modifications, whether created in whole or in part
    by me, under the same open source license (unless I am
    permitted to submit under a different license), as indicated
    in the file; or

(c) The contribution was provided directly to me by some other
    person who certified (a), (b) or (c) and I have not modified
    it.

(d) I understand and agree that this project and the contribution
    are public and that a record of the contribution (including all
    personal information I submit with it, including my sign-off) is
    maintained indefinitely and may be redistributed consistent with
    this project or the open source license(s) involved.
```

If you want to know how to retroactively add the DCO to your commits,
check out [this guide](https://github.com/src-d/guide/blob/master/developer-community/fix-DCO.md).

## Getting Help

- Check the [documentation](https://docs.platformatic.dev/)
- Join our [Discord community](https://discord.gg/platformatic) for real-time help and discussions
- Open an issue on GitHub

Thank you for contributing to Platformatic Kafka! 🚀
