#!/bin/bash
# Build script for my-project
# Compiles all three binaries for Linux (amd64)

set -e

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="${PROJECT_ROOT}/bin"
VERSION="${VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo 'dev')}"
BUILD_TIME="$(date -u '+%Y-%m-%d_%H:%M:%S')"
GIT_COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo 'unknown')"

# Build flags
LDFLAGS="-X main.version=${VERSION} -X main.buildTime=${BUILD_TIME} -X main.gitCommit=${GIT_COMMIT}"

echo "=== Building my-project ==="
echo "Version: ${VERSION}"
echo "Build time: ${BUILD_TIME}"
echo "Git commit: ${GIT_COMMIT}"
echo "Output directory: ${BUILD_DIR}"
echo ""

mkdir -p "${BUILD_DIR}"

# Build for Linux amd64
export GOOS=linux
export GOARCH=amd64
export CGO_ENABLED=0

echo "Building worker..."
go build -ldflags "${LDFLAGS}" -o "${BUILD_DIR}/worker" ./cmd/worker

echo "Building agent..."
go build -ldflags "${LDFLAGS}" -o "${BUILD_DIR}/agent" ./cmd/agent

echo "Building controller..."
go build -ldflags "${LDFLAGS}" -o "${BUILD_DIR}/controller" ./cmd/controller

echo ""
echo "=== Build complete ==="
ls -la "${BUILD_DIR}/"

# Optional: create tarball for deployment
if [[ "${1}" == "--tarball" ]]; then
    TARBALL="${PROJECT_ROOT}/my-project-${VERSION}-linux-amd64.tar.gz"
    tar -czf "${TARBALL}" -C "${BUILD_DIR}" worker agent controller
    echo "Created tarball: ${TARBALL}"
fi