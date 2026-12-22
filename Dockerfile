FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    BOT_DATA_DIR=/data \
    TMPDIR=/data/tmp \
    PORT=8080

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tor ffmpeg \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY harman_tg_bot.py harman_dubber_pro.py ./

RUN mkdir -p /data/tmp \
    && useradd --create-home --uid 1000 botuser \
    && chown -R botuser:botuser /data /app

USER botuser

EXPOSE 8080

CMD ["python", "harman_tg_bot.py", "--threads", "2"]
