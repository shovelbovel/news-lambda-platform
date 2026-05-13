FROM python:3.11-slim
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends procps && rm -rf /var/lib/apt/lists/*

COPY scrapers/common/requirements.txt /tmp/common.txt
COPY stream_writer/requirements.txt /tmp/sw.txt
RUN pip install --no-cache-dir -r /tmp/common.txt -r /tmp/sw.txt

COPY scrapers/common /app/scrapers/common
COPY stream_writer /app/stream_writer

ENV PYTHONPATH=/app

CMD ["python", "-m", "stream_writer.main"]
