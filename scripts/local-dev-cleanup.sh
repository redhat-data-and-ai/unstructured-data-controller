#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
kind delete cluster --name unstructured-data-controller
rm -rf tmp/cache
