FROM python:3.11-slim
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

COPY scrapers/common/requirements.txt /tmp/common.txt
COPY scrapers/hespress/requirements.txt /tmp/hespress.txt
RUN pip install --no-cache-dir -r /tmp/common.txt -r /tmp/hespress.txt

COPY scrapers/common /app/scrapers/common
COPY scrapers/hespress /app/scrapers/hespress

ENV PYTHONPATH=/app
ENV FLASK_AUTO_INIT=1

EXPOSE 80
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD curl -fsS http://localhost/health || exit 1

CMD ["gunicorn", "-w", "1", "-b", "0.0.0.0:80", "scrapers.hespress.app:app"]
