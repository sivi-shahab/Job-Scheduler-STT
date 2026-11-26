FROM imageregistry.bankmegadev.com:5000/python/python:3.11.15-slim

# Proxy
ENV http_proxy=http://10.190.21.24:3128 \
    https_proxy=http://10.190.21.24:3128 \
    no_proxy=localhost,127.0.0.1,.bankmega.com \
    HTTP_PROXY=http://10.190.21.24:3128 \
    HTTPS_PROXY=http://10.190.21.24:3128 \
    NO_PROXY=localhost,127.0.0.1,.bankmega.com

# Environment default (semua path writable oleh appuser)
ENV SCHEDULER_LOG_DIR=/app/logs \
    JOB2_LOG_DIR=/app/logs/rec_convert_flow \
    STATE_DIR=/app/logs/state \
    LOCK_DIR=/app/logs/lock \
    PDF_WORK_DIR=/app/tms_pdf \
    PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

# Install system packages
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    openssh-client \
    curl \
    traceroute \
    telnet \
    && rm -rf /var/lib/apt/lists/*

# Install dependencies langsung ke global Python (root) supaya semua user & /bin/sh bisa akses
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

# Create non-root user, directories & symlink kompatibilitas .venv
RUN useradd -m -u 101 appuser \
    && mkdir -p /pythonlibs/.venv/bin /app/logs/rec_convert_flow /app/logs/state /app/logs/lock /app/tms_pdf \
    && ln -sf /usr/local/bin/python /pythonlibs/.venv/bin/python \
    && ln -sf /usr/local/bin/pip /pythonlibs/.venv/bin/pip \
    && chown -R appuser:appuser /pythonlibs /app

WORKDIR /app

USER appuser

# Copy source code
COPY --chown=appuser:appuser refresh_recording_tms_api.py .
COPY --chown=appuser:appuser process_recording.py .
COPY --chown=appuser:appuser env_config.py .
COPY --chown=appuser:appuser scheduler_jobs.py .

# Cleanup Proxy
ENV http_proxy= \
    https_proxy= \
    no_proxy=localhost,127.0.0.1,.bankmega.com \
    HTTP_PROXY= \
    HTTPS_PROXY= \
    NO_PROXY=localhost,127.0.0.1,.bankmega.com

CMD ["python", "scheduler_jobs.py"]