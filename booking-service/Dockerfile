FROM python:3.12-slim AS gen
RUN pip install --no-cache-dir grpcio-tools==1.86.0
COPY proto/ /proto/
RUN mkdir /gen && python -m grpc_tools.protoc -I/proto --python_out=/gen --grpc_python_out=/gen /proto/ticket.proto

FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY booking-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=gen /gen/ .
COPY common/healthcheck.py .
COPY booking-service/*.py .
RUN useradd --system app
USER app
EXPOSE 50052 9464
CMD ["opentelemetry-instrument", "python", "server.py"]