#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
PROTO_DIR="$ROOT_DIR/proto"

# Generate Python bindings directly into producer/ so that protoc's
# generated imports (e.g. "from marketdata import common_pb2") resolve
# when running with producer/ as the working directory.
PYTHON_OUT="$ROOT_DIR/producer"
protoc \
  --proto_path="$PROTO_DIR" \
  --python_out="$PYTHON_OUT" \
  "$PROTO_DIR"/marketdata/*.proto

# Create __init__.py for the generated marketdata package
touch "$PYTHON_OUT/marketdata/__init__.py" 2>/dev/null || true

# Generate C++ bindings
CPP_OUT="$ROOT_DIR/consumer/generated"
mkdir -p "$CPP_OUT"
protoc \
  --proto_path="$PROTO_DIR" \
  --cpp_out="$CPP_OUT" \
  "$PROTO_DIR"/marketdata/*.proto

echo "Proto generation complete."
echo "  Python: $PYTHON_OUT"
echo "  C++:    $CPP_OUT"
