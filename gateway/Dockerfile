FROM python:3.12-slim AS gen
RUN pip install --no-cache-dir grpcio-tools==1.86.0
COPY proto/ /proto/
RUN mkdir /gen && python -m grpc_tools.protoc -I/proto --python_out=/gen --grpc_python_out=/gen /proto/ticket.proto

FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY gateway/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=gen /gen/ .
COPY gateway/*.py .
COPY gateway/static/ static/
RUN useradd --system app
USER app
EXPOSE 8080 9464
CMD ["opentelemetry-instrument", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080", "--timeout-graceful-shutdown", "5"]