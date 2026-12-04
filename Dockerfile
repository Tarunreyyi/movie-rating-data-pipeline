FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install Python dependencies first for better layer caching
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip --timeout 120 --retries 10 \
    && pip install --no-cache-dir -r requirements.txt --timeout 120 --retries 10

# Copy only required application code, SQL DDL, and source CSV data
COPY src/ ./src/
COPY sql/ ./sql/
COPY data/ ./data/

# Create runtime directories and run as a non-root user
RUN adduser --disabled-password --gecos "" --uid 1000 appuser \
    && mkdir -p /app/logs /app/reports \
    && chown -R appuser:appuser /app

USER appuser

CMD ["python", "-m", "src.main"]
