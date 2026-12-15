FROM python:3.12-slim

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    TZ=America/Sao_Paulo

RUN apt-get update && apt-get install -y --no-install-recommends \
      ffmpeg curl ca-certificates rclone tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL https://github.com/AlexxIT/go2rtc/releases/latest/download/go2rtc_linux_amd64 -o /usr/local/bin/go2rtc \
    && chmod +x /usr/local/bin/go2rtc \
    && curl -fsSL https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64 -o /usr/local/bin/cloudflared \
    && chmod +x /usr/local/bin/cloudflared

WORKDIR /app
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY dvr_server.py /app/

RUN mkdir -p /data/recordings /tmp/dvr_buffer /tmp/dvr_hls /tmp/dvr_play_cache /root/.config/rclone

EXPOSE 8090

CMD ["python3", "/app/dvr_server.py"]
