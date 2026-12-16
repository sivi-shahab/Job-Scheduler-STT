"""Fixture bersama test scheduler.

Import ``scheduler_jobs`` punya efek samping: membaca env (key wajib yang hilang
-> sys.exit) dan membuat SCHEDULER_LOG_DIR, STATE_DIR, LOCK_DIR. Karena itu
semua key di-set ke nilai uji (folder di temp) SEBELUM modul itu di-import.
Key yang sudah ada di os.environ tidak ditimpa oleh .env (env_config memakai
setdefault), jadi nilai di sini yang dipakai. Akses jaringan diblokir.
"""
import os
import shutil
import sys
import tempfile
from pathlib import Path

import pytest
import requests

REPO_DIR = Path(__file__).resolve().parents[1]
_TMP_ROOT = Path(tempfile.mkdtemp(prefix="scheduler_stt_test_"))

# Key BARU (opsional) sengaja tidak ada di sini; di-set terpisah di bawah.
BASE_ENV = {
    "SCHEDULER_TIMEZONE": "Asia/Jakarta",
    "SCHEDULER_LOG_DIR": str(_TMP_ROOT / "logs"),
    "SCHEDULER_LOG_MAX_BYTES": "1000000",
    "SCHEDULER_LOG_BACKUP_COUNT": "1",
    "STATE_DIR": str(_TMP_ROOT / "state"),
    "LOCK_DIR": str(_TMP_ROOT / "lock"),
    "PDF_WORK_DIR": str(_TMP_ROOT / "pdf"),
    "JOB1_TIMES": "09:00",
    "JOB1_DAYS": "*",
    "JOB2_TIMES": "09:30",
    "JOB2_DAYS": "*",
    "JOB3_TIMES": "05:00,10:35,12:30,13:00",
    "JOB3_DAYS": "*",
    "MISFIRE_GRACE_MIN": "15",
    "JOB_SERIAL": "true",
    "JOB2_REQUIRE_JOB1": "false",
    "RETRIES": "0",
    "RETRY_DELAY_SEC": "0",
    "JOB_TIMEOUT_SEC": "5",
    "JOB1_CMD": "true",
    "JOB2_CMD": "true",
    "HTTP_TIMEOUT": "60",
    "RECORDING_API_URL": "http://app-a.test/recording/tms-cashline",
    "CASHLINE_NTB_API_BASE": "http://app-a.test/campaign/cashline-ntb",
    "NTB_EKSTERNAL_API_BASE": "http://app-a.test/campaign/new-to-bank-eksternal",
    "WARM_MAX_WORKERS": "2",
    "DOWNLOAD_BASE_URL": "http://dl.test/api/downloads",
    "DOWNLOAD_API_KEY": "test-key",
    "DOWNLOAD_CHUNK_SIZE": "8192",
    "APPB_LOGIN_URL": "http://app-b.test/auth/login",
    "APPB_USERNAME": "scheduler",
    "APPB_PASSWORD": "test-password",
    "UPLOAD_API_URL": "http://app-b.test/upload_transcript",
    "LIST_TRANSCRIPTS_URL": "http://app-b.test/list_transcripts",
    "DEDUP_LIST_LIMIT": "100",
    "JOB3_TARGET_CAMPAIGNS": "CashLine NTB,CashLine Non Bank,New To Bank Eksternal",
    "UPLOAD_CAMPAIGN": "Cashline",
    "JOB3_NTB_CAMPAIGNS": "New To Bank Eksternal",
    "NTB_UPLOAD_CAMPAIGN": "New To Bank Eksternal",
}
NEW_KEYS_ENV = {
    "JOB3_LOOKBACK_DAYS": "3",
    "JOB3_INCLUDE_TODAY": "false",
    "INTAKE_REPORT_URL": "http://app-b.test/pipeline/intake_report",
}

os.environ.update(BASE_ENV)
os.environ.update(NEW_KEYS_ENV)
sys.path.insert(0, str(REPO_DIR))


def pytest_sessionfinish(session, exitstatus):
    shutil.rmtree(_TMP_ROOT, ignore_errors=True)


@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    """Jaring pengaman: request HTTP sungguhan selalu gagal di test."""
    def _blocked(self, request, **kwargs):
        raise RuntimeError(f"akses jaringan diblokir di test: {request.url}")

    monkeypatch.setattr(requests.sessions.Session, "send", _blocked)
