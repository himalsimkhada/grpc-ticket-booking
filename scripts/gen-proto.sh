#!/usr/bin/env bash
# Generates the Python gRPC code into every service folder, for running the services without Docker.
# Docker does not need this: each Dockerfile generates the code itself.
set -euo pipefail
cd "$(dirname "$0")/.."
for dir in seat-service booking-service gateway; do
  python -m grpc_tools.protoc -Iproto --python_out="$dir" --grpc_python_out="$dir" proto/ticket.proto
  echo "generated code in $dir/"
done
