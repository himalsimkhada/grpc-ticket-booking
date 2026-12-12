"""Docker healthcheck for the gRPC services: asks the standard gRPC health service on localhost.

Exit code 0 = healthy, 1 = not healthy. Used in compose.yaml: python healthcheck.py
"""
import os
import sys

import grpc
from grpc_health.v1 import health_pb2, health_pb2_grpc

port = os.getenv("PORT", "50051")
try:
    with grpc.insecure_channel(f"localhost:{port}") as channel:
        reply = health_pb2_grpc.HealthStub(channel).Check(health_pb2.HealthCheckRequest(service=""), timeout=1)
    sys.exit(0 if reply.status == health_pb2.HealthCheckResponse.SERVING else 1)
except grpc.RpcError:
    sys.exit(1)