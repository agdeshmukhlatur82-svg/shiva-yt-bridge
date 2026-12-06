FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg nodejs npm git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN git clone --depth 1 https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git /opt/bgutil \
    && cd /opt/bgutil/server \
    && npm install \
    && npx tsc

WORKDIR /app
RUN pip install --no-cache-dir -U flask "yt-dlp[default]" edge-tts bgutil-ytdlp-pot-provider

COPY app.py .

CMD ["sh", "-c", "node /opt/bgutil/server/build/main.js & python app.py"]
