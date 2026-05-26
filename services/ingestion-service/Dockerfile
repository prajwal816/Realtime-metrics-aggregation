FROM python:3.11-slim

WORKDIR /app

# Copy shared requirements
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy shared modules
COPY shared /app/shared

# Copy service code
COPY services/ingestion-service /app/services/ingestion-service

# Ensure Python path is correct for module resolution
ENV PYTHONPATH=/app

CMD ["uvicorn", "services.ingestion-service.main:app", "--host", "0.0.0.0", "--port", "8000"]
