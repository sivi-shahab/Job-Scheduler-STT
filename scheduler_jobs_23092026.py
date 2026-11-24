#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
run_scheduler.py

SATU script -- menggantikan app-scheduler.service (APScheduler) DAN
job3_cron_wrapper.sh (bash terpisah). Jadwal (jam:menit tiap job) jadi
PARAMETER di dalam script ini (lihat JOB_SCHEDULE di bawah) -- bukan
ditulis di crontab.

Cron cukup memicu script ini TIAP MENIT; script sendiri yang menentukan
apakah "sekarang" cocok dengan jadwal job mana pun.

Cara pasang crontab (HANYA 1 baris untuk SEMUA job):
    * * * * * /home/sys-adm/miniconda3/envs/<ENV>/bin/python3 \
        /data/app_scheduler/run_scheduler.py >> /home/sys-adm/logs/scheduler.log 2>&1

Kenapa dipicu TIAP MENIT (bukan langsung di jam eksekusi)?
    Supaya SEMUA logic (termasuk "apakah sekarang jam job ini",
    "apakah job ini sudah jalan hari ini", locking) ada di SATU tempat
    (Python), gampang diubah tanpa edit crontab lagi. Overhead-nya kecil
    -- kalau bukan jam job manapun, script langsung keluar (<1 detik).
"""
import os
import sys
import time
import fcntl
import logging
import subprocess
from datetime import datetime, date
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).parent.resolve()
load_dotenv(dotenv_path=BASE_DIR / ".env")


def _parse_hhmm(value: str, fallback: str) -> tuple[int, int]:
    """Parse 'HH:MM' -> (jam, menit). Balik ke fallback kalau kosong/format salah,
    supaya typo di .env TIDAK bikin scheduler crash total -- cukup 1 job yang
    kena default, sisanya tetap jalan."""
    raw = (value or fallback).strip()
    try:
        hh, mm = raw.split(":")
        hh, mm = int(hh), int(mm)
        assert 0 <= hh <= 23 and 0 <= mm <= 59
        return hh, mm
    except (ValueError, AssertionError):
        log_fallback_hh, log_fallback_mm = fallback.split(":")
        print(f"[WARNING] JOB_SCHEDULE: '{raw}' bukan format HH:MM valid, "
              f"pakai fallback '{fallback}'", file=sys.stderr)
        return int(log_fallback_hh), int(log_fallback_mm)


# ==============================================================
# PARAMETER JADWAL -- [UBAH] dibaca dari .env (JOB1_TIME/JOB2_TIME/
# JOB3_TIME, format "HH:MM"), BUKAN hardcode lagi. Ubah jadwal cukup
# edit .env, TIDAK perlu sentuh script ini sama sekali.
#
# Contoh isi .env:
#   JOB1_TIME=21:30
#   JOB2_TIME=21:35
#   JOB3_TIME=05:00
#   JOB4_TIME=21:40
#   JOB5_TIME=05:10
# ==============================================================
JOB_SCHEDULE = {
    "job1": _parse_hhmm(os.getenv("JOB1_TIME"), "21:30"),
    "job2": _parse_hhmm(os.getenv("JOB2_TIME"), "21:35"),
    "job3": _parse_hhmm(os.getenv("JOB3_TIME"), "05:00"),
    "job4": _parse_hhmm(os.getenv("JOB4_TIME"), "21:40"),
    "job5": _parse_hhmm(os.getenv("JOB5_TIME"), "05:10"),
}

LOG_DIR = Path(os.getenv("LOG_DIR", "/home/sys-adm/logs"))
LOG_DIR.mkdir(parents=True, exist_ok=True)
STATE_DIR = Path(os.getenv("STATE_DIR", "/home/sys-adm"))
LOCK_DIR = Path(os.getenv("LOCK_DIR", "/tmp"))

# File penanda "job X sudah jalan tanggal Y" -- mencegah re-run berkali-kali
# dalam jendela menit yang sama, dan menggantikan .job1_success_date lama.
STATE_FILES = {
    "job1": STATE_DIR / ".job1_last_run",
    "job2": STATE_DIR / ".job2_last_run",
    "job3": STATE_DIR / ".job3_last_run",
    "job4": STATE_DIR / ".job4_last_run",
    "job5": STATE_DIR / ".job5_last_run",
}
JOB1_SUCCESS_FILE = STATE_DIR / ".job1_success_date"  # dibaca job2 (aturan sequential)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "scheduler.log"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("run_scheduler")


def _now() -> datetime:
    # Asumsi jam SERVER sudah WIB (konsisten dengan aturan lama). Kalau
    # server pakai UTC, ganti jadi:
    #   from zoneinfo import ZoneInfo
    #   return datetime.now(ZoneInfo("Asia/Jakarta"))
    return datetime.now()


def _already_ran_today(job_name: str) -> bool:
    """True kalau job ini SUDAH tercatat jalan hari ini -- cegah re-run
    berulang selama menit yang sama (cron dipicu tiap menit, tapi jadwal
    cuma cocok 1 menit per hari)."""
    f = STATE_FILES[job_name]
    if not f.exists():
        return False
    return f.read_text().strip() == date.today().isoformat()


def _mark_ran_today(job_name: str, success: bool):
    STATE_FILES[job_name].write_text(date.today().isoformat())
    if job_name == "job1" and success:
        JOB1_SUCCESS_FILE.write_text(date.today().isoformat())


def _is_scheduled_now(job_name: str) -> bool:
    now = _now()
    hh, mm = JOB_SCHEDULE[job_name]
    return now.hour == hh and now.minute == mm


class _LockGuard:
    """Context manager flock non-blocking -- kalau lock sedang dipegang
    proses lain, __enter__ balik False (TIDAK exception), caller tinggal
    skip. Menggantikan proteksi max_instances=1 APScheduler yang lama."""

    def __init__(self, name: str):
        self.path = LOCK_DIR / f"{name}.lock"
        self.fh = None

    def __enter__(self) -> bool:
        self.fh = open(self.path, "w")
        try:
            fcntl.flock(self.fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            self.fh.close()
            self.fh = None
            return False

    def __exit__(self, *exc):
        if self.fh is not None:
            fcntl.flock(self.fh, fcntl.LOCK_UN)
            self.fh.close()


# ==============================================================
# JOB 1 -- refresh_recording_tms_api.py (proses eksternal, conda env
# terpisah -- TIDAK diimpor sebagai modul Python, dipanggil via subprocess
# persis seperti JOB1_CMD di scheduler_jobs.py lama)
# ==============================================================
def run_job1() -> bool:
    log.info("START Job 1")
    cmd = [
        "python", "refresh_recording_tms_api.py",
        "--source-api", os.getenv("JOB1_SOURCE_API", "http://localhost:8888"),
    ]
    result = subprocess.run(
        cmd, cwd=os.getenv("JOB1_DIR", "/data/app_scheduler"),
        capture_output=True, text=True,
    )
    log.info("Job 1 stdout: %s", result.stdout[-2000:])
    if result.returncode != 0:
        log.error("Job 1 GAGAL (exit %d): %s", result.returncode, result.stderr[-2000:])
        return False
    log.info("Job 1 SUKSES")
    return True


# ==============================================================
# JOB 2 -- process_recordings.py (proses eksternal, conda env terpisah)
# ==============================================================
def run_job2() -> bool:
    # Aturan sequential: HANYA jalan kalau Job 1 sukses HARI INI.
    # if not JOB1_SUCCESS_FILE.exists() or JOB1_SUCCESS_FILE.read_text().strip() != date.today().isoformat():
        # log.warning("SKIP Job 2: Job 1 belum sukses hari ini (aturan sequential)")
        # return False

    log.info("START Job 2")
    cmd = [
        "python", "process_recording.py",
    ]
    result = subprocess.run(
        cmd, cwd=os.getenv("JOB2_DIR", "/data/app_scheduler"),
        capture_output=True, text=True,
    )
    log.info("Job 2 stdout: %s", result.stdout[-2000:])
    if result.returncode != 0:
        log.error("Job 2 GAGAL (exit %d): %s", result.returncode, result.stderr[-2000:])
        return False
    log.info("Job 2 SUKSES")
    return True


# ==============================================================
# JOB 3 -- job3() dari job3_cashline.py, DIIMPOR langsung (bukan
# subprocess) -- perlu BASE_DIR ada di sys.path.
# ==============================================================
def run_job3() -> bool:
    log.info("START Job 3")
    sys.path.insert(0, str(BASE_DIR))
    try:
        from job3_cashline import job3  # noqa: E402  -- import sengaja di sini, bukan di atas
        result = job3()
        log.info("Job 3 SUKSES: %s", result)
        return True
    except Exception:
        log.exception("Job 3 GAGAL")
        return False


# ==============================================================
# JOB 4 -- process_recording_collection.py (proses eksternal, SCP .mp3
# collection dari /data/collections/{bulan}/{tanggal} -> /data/recording/)
# ==============================================================
def run_job4() -> bool:
    log.info("START Job 4")
    cmd = [
        "python", "process_recording_collection.py",
    ]
    result = subprocess.run(
        cmd, cwd=os.getenv("JOB4_DIR", "/data/app_scheduler"),
        capture_output=True, text=True,
    )
    log.info("Job 4 stdout: %s", result.stdout[-2000:])
    if result.returncode != 0:
        log.error("Job 4 GAGAL (exit %d): %s", result.returncode, result.stderr[-2000:])
        return False
    log.info("Job 4 SUKSES")
    return True


# ==============================================================
# JOB 5 -- job5() dari job5_collection.py, DIIMPOR langsung (sama
# seperti Job 3). Download PDF recording collection (:8010) -> upload
# ke App B (:4000) campaign=Collection.
# ==============================================================
def run_job5() -> bool:
    log.info("START Job 5")
    sys.path.insert(0, str(BASE_DIR))
    try:
        from job5_collection import job5  # noqa: E402  -- import sengaja di sini, bukan di atas
        # job5() return False kalau ada file yang gagal download/upload
        # (PDF belum siap / 404 TIDAK dihitung gagal).
        if not job5():
            log.error("Job 5 GAGAL: ada file yang gagal download/upload (lihat log JOB-5 di atas)")
            return False
        log.info("Job 5 SUKSES")
        return True
    except Exception:
        log.exception("Job 5 GAGAL")
        return False


JOB_RUNNERS = {"job1": run_job1, "job2": run_job2, "job3": run_job3, "job4": run_job4, "job5": run_job5}


# def main():
#     for job_name in JOB_SCHEDULE:
#         if not _is_scheduled_now(job_name):
#             continue
#         if _already_ran_today(job_name):
#             continue  # sudah jalan hari ini, jangan ulang di menit yang sama

#         with _LockGuard(job_name) as acquired:
#             if not acquired:
#                 log.warning("SKIP %s: instance sebelumnya masih berjalan (lock aktif)", job_name)
#                 continue
#             success = JOB_RUNNERS[job_name]()
#             _mark_ran_today(job_name, success)

def main():
    while True:
        for job_name in JOB_SCHEDULE:
            if not _is_scheduled_now(job_name):
                continue

            if _already_ran_today(job_name):
                continue

            with _LockGuard(job_name) as acquired:
                if not acquired:
                    log.warning(
                        "SKIP %s: instance sebelumnya masih berjalan (lock aktif)",
                        job_name
                    )
                    continue

                success = JOB_RUNNERS[job_name]()
                _mark_ran_today(job_name, success)

        time.sleep(60)


if __name__ == "__main__":
    main()
