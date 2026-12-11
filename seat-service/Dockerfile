# Stage 1: generate the Python gRPC code from the shared proto file
FROM python:3.12-slim AS gen
RUN pip install --no-cache-dir grpcio-tools==1.86.0
COPY proto/ /proto/
RUN mkdir /gen && python -m grpc_tools.protoc -I/proto --python_out=/gen --grpc_python_out=/gen /proto/ticket.proto

# Stage 2: only the runtime, the generated code and the service
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY seat-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=gen /gen/ .
COPY common/healthcheck.py .
COPY seat-service/*.py .
RUN useradd --system app
USER app
EXPOSE 50051
CMD ["python", "server.py"]