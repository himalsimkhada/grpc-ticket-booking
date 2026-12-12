FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY ai-explainer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ai-explainer/*.py .
RUN useradd --system app
USER app
EXPOSE 8000 9464
CMD ["opentelemetry-instrument", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "5"]