#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SUBMODULE_DIR="${ROOT_DIR}/external/paimon-cpp"
PATCH_FILE="${ROOT_DIR}/patches/paimon-cpp/0001-build-as-subproject-disable-arrow-brotli.patch"

if [[ ! -d "${SUBMODULE_DIR}/.git" && ! -f "${ROOT_DIR}/.gitmodules" ]]; then
    echo "missing external/paimon-cpp submodule" >&2
    exit 1
fi

if [[ ! -f "${PATCH_FILE}" ]]; then
    echo "missing patch file: ${PATCH_FILE}" >&2
    exit 1
fi

if git -C "${SUBMODULE_DIR}" apply --check "${PATCH_FILE}" >/dev/null 2>&1; then
    git -C "${SUBMODULE_DIR}" apply "${PATCH_FILE}"
    echo "applied ${PATCH_FILE}"
    exit 0
fi

if git -C "${SUBMODULE_DIR}" apply --reverse --check "${PATCH_FILE}" >/dev/null 2>&1; then
    echo "patch already applied: ${PATCH_FILE}"
    exit 0
fi

echo "unable to apply patch cleanly: ${PATCH_FILE}" >&2
exit 1
