#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
python3 -m grpc_tools.protoc \
    -I"$ROOT/proto" \
    --python_out="$ROOT" \
    --grpc_python_out="$ROOT" \
    "$ROOT/proto/food_ordering.proto"
echo "Generated food_ordering_pb2.py and food_ordering_pb2_grpc.py"
