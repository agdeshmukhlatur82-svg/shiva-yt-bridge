FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    curl \
    unzip \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN curl -fsSL https://deno.land/install.sh | DENO_INSTALL=/usr/local sh

WORKDIR /app

RUN pip install --no-cache-dir --upgrade \
    flask \
    gunicorn \
    edge-tts \
    "yt-dlp[default]"

COPY app.py .

EXPOSE 10000

CMD sh -c "gunicorn --bind 0.0.0.0:${PORT:-10000} --workers 1 --threads 8 --timeout 120 app:app"
