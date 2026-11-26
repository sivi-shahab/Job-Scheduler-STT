FROM imageregistry.bankmegadev.com:5000/python/python:3.11.15-slim

# Proxy
ENV http_proxy=http://10.190.21.24:3128
ENV https_proxy=http://10.190.21.24:3128
ENV no_proxy=localhost,127.0.0.1,.bankmega.com
ENV HTTP_PROXY=http://10.190.21.24:3128
ENV HTTPS_PROXY=http://10.190.21.24:3128
ENV NO_PROXY=localhost,127.0.0.1,.bankmega.com

# Environment default
# Path yang bisa ditulis appuser (default di kode: /home/sys-adm, tidak ada di image)
ENV SCHEDULER_LOG_DIR=/app/logs
ENV JOB2_LOG_DIR=/app/logs/rec_convert_flow
ENV STATE_FILE=/app/logs/.job1_success_date
ENV PDF_WORK_DIR=/app/tms_pdf
ENV PYTHONPATH=/pythonlibs
ENV PYTHONUNBUFFERED=1 
ENV PYTHONDONTWRITEBYTECODE=1
ENV PATH="/pythonlibs/.venv/bin:$PATH"

# Install requirement pacakage
RUN apt-get update && apt-get install -y \
    ffmpeg \
    openssh-client \
    curl \
    traceroute \
    telnet \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -m -u 101 appuser

# Create virtual environment
RUN mkdir -p /pythonlibs
RUN python -m venv /pythonlibs/.venv
RUN chown -R appuser:appuser /pythonlibs

# Work directory
WORKDIR /app

# Prepare permission
RUN chown -R appuser:appuser /app

# Copy source code
COPY --chown=appuser:appuser refresh_recording_tms_api.py . 
COPY --chown=appuser:appuser process_recording.py . 
COPY --chown=appuser:appuser env_config.py .
COPY --chown=appuser:appuser scheduler_jobs.py .
COPY --chown=appuser:appuser job3_cashline.py .
COPY --chown=appuser:appuser requirements.txt .

# Define user
USER appuser

# Install dependency
RUN pip install --upgrade pip
RUN pip install --no-cache-dir \
    -r requirements.txt

# Cleanup Proxy
ENV http_proxy=
ENV https_proxy=
ENV no_proxy=localhost,127.0.0.1,.bankmega.com
ENV HTTP_PROXY=
ENV HTTPS_PROXY=
ENV NO_PROXY=localhost,127.0.0.1,.bankmega.com

CMD ["python", "scheduler_jobs.py"]
