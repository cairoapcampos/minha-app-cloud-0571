FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir flask

RUN useradd --uid 10001 --create-home --no-log-init appuser

COPY app.py .

USER appuser

EXPOSE 8080

CMD ["python", "app.py"]
