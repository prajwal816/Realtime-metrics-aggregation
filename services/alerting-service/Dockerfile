FROM python:3.11-slim

WORKDIR /app

# Copy shared requirements
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy shared modules
COPY shared /app/shared

# Copy service code
COPY services/alerting-service /app/services/alerting-service

# Ensure Python path is correct for module resolution
ENV PYTHONPATH=/app

CMD ["python", "services/alerting-service/main.py"]
