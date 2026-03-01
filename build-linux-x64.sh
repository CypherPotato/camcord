#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_DIR="${ROOT_DIR}/dist"
BIN_NAME="camcord-linux-x64"

mkdir -p "${OUTPUT_DIR}"

echo "Building ${BIN_NAME}..."
pushd "${ROOT_DIR}" > /dev/null
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "${OUTPUT_DIR}/${BIN_NAME}" .
popd > /dev/null
echo "Done: ${OUTPUT_DIR}/${BIN_NAME}"