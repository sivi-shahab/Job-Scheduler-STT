#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
run_scheduler.py

SATU script -- menggantikan app-scheduler.service (APScheduler) DAN
job3_cron_wrapper.sh. Jadwal tiap job dibaca dari .env:

    JOBn_TIMES=HH:MM,HH:MM,...   -> boleh BEBERAPA kali run per hari
    JOBn_DAYS=* | mon-fri | mon,wed,fri | sat-sun

Script ini jalan terus (loop), bangun tiap awal menit, lalu menjalankan
job yang jadwalnya cocok dengan jam:menit sekarang.

Job 1 & Job 2 dipanggil dengan "python <script>.py" (python yang ada di
PATH proses scheduler), cwd = JOB1_DIR / JOB2_DIR. Job 2 TIDAK menunggu
Job 1 sukses -- masing-masing jalan murni sesuai jadwalnya sendiri.
"""
import os
import sys
import time
import fcntl
import queue
import logging
import threading
import subprocess
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).parent.resolve()
load_dotenv(dotenv_path=BASE_DIR / ".env")

DAY_NAMES = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]


def _parse_times(job_name: str, value: str | None, fallback: str) -> list[tuple[int, int]]:
    """Parse 'HH:MM,HH:MM,...' -> [(jam, menit), ...] terurut.
    - Variabel TIDAK ada di .env  -> pakai fallback (sesuai catatan di .env).
    - Variabel ada tapi kosong    -> [] = job nonaktif.
    - Entri yang formatnya salah di-skip (warning), entri lain tetap dipakai,
      supaya 1 typo tidak bikin seluruh jadwal job hilang."""
    raw = fallback if value is None else value
    times = set()
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            hh, mm = item.split(":")
            hh, mm = int(hh), int(mm)
            assert 0 <= hh <= 23 and 0 <= mm <= 59
            times.add((hh, mm))
        except (ValueError, AssertionError):
            print(f"[WARNING] {job_name.upper()}_TIMES: '{item}' bukan format HH:MM valid, di-skip",
                  file=sys.stderr)
    return sorted(times)


def _parse_days(job_name: str, value: str | None) -> set[int]:
    """Parse '*', 'mon-fri', 'mon,wed,fri', 'sat-sun', 'fri-mon' -> set weekday (0=Senin).
    Format salah -> fallback setiap hari (warning)."""
    raw = (value or "*").strip().lower()
    if raw == "*":
        return set(range(7))
    days = set()
    try:
        for part in raw.split(","):
            part = part.strip()
            if "-" in part:
                start, end = (DAY_NAMES.index(p.strip()) for p in part.split("-"))
                d = start
                while True:  # dukung range melingkar, mis. fri-mon
                    days.add(d)
                    if d == end:
                        break
                    d = (d + 1) % 7
            else:
                days.add(DAY_NAMES.index(part))
    except ValueError:
        print(f"[WARNING] {job_name.upper()}_DAYS: '{raw}' tidak valid, pakai '*' (setiap hari)",
              file=sys.stderr)
        return set(range(7))
    return days


# ==============================================================
# PARAMETER JADWAL -- dibaca dari .env. Fallback hanya dipakai kalau
# baris JOBn_TIMES DIHAPUS dari .env.
# ==============================================================
_DEFAULT_TIMES = {"job1": "21:30", "job2": "21:35", "job3": "05:00"}

JOB_SCHEDULE = {
    name: {
        "times": _parse_times(name, os.getenv(f"{name.upper()}_TIMES"), fallback),
        "days": _parse_days(name, os.getenv(f"{name.upper()}_DAYS")),
    }
    for name, fallback in _DEFAULT_TIMES.items()
}

# true = job antre di 1 worker, tidak pernah jalan bersamaan
JOB_SERIAL = os.getenv("JOB_SERIAL", "true").strip().lower() in ("1", "true", "yes")

LOG_DIR = Path(os.getenv("LOG_DIR", "/data/logs"))
STATE_DIR = Path(os.getenv("STATE_DIR", "/data/state"))
LOCK_DIR = Path(os.getenv("LOCK_DIR", "/data/tmp"))
for _d in (LOG_DIR, STATE_DIR, LOCK_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# File penanda "slot terakhir yang sudah dijalankan" (format 'YYYY-MM-DD HH:MM')
# -- mencegah slot yang sama jalan 2x kalau scheduler di-restart di menit itu.
STATE_FILES = {name: STATE_DIR / f".{name}_last_slot" for name in JOB_SCHEDULE}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "scheduler.log"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger("run_scheduler")


def _now() -> datetime:
    # Asumsi jam SERVER sudah WIB. Kalau server pakai UTC, ganti jadi:
    #   from zoneinfo import ZoneInfo
    #   return datetime.now(ZoneInfo("Asia/Jakarta"))
    return datetime.now()


def _slot_key(now: datetime) -> str:
    return now.strftime("%Y-%m-%d %H:%M")


def _is_scheduled_now(job_name: str, now: datetime) -> bool:
    sched = JOB_SCHEDULE[job_name]
    return now.weekday() in sched["days"] and (now.hour, now.minute) in sched["times"]


def _already_ran_slot(job_name: str, slot: str) -> bool:
    f = STATE_FILES[job_name]
    return f.exists() and f.read_text().strip() == slot


def _mark_ran_slot(job_name: str, slot: str):
    STATE_FILES[job_name].write_text(slot)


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


def _run_python(job_label: str, cmd: list[str], cwd: str) -> bool:
    result = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    log.info("%s stdout: %s", job_label, result.stdout[-2000:])
    if result.returncode != 0:
        log.error("%s GAGAL (exit %d): %s", job_label, result.returncode, result.stderr[-2000:])
        return False
    log.info("%s SUKSES", job_label)
    return True


# ==============================================================
# JOB 1 -- refresh_recording_tms_api.py (subprocess "python ...")
# ==============================================================
def run_job1() -> bool:
    log.info("START Job 1")
    cmd = [
        "python", "refresh_recording_tms_api.py",
        "--source-api", os.getenv("JOB1_SOURCE_API", "http://localhost:8888"),
    ]
    return _run_python("Job 1", cmd, os.getenv("JOB1_DIR", "/data/app_scheduler"))


# ==============================================================
# JOB 2 -- process_recording.py (subprocess "python ...").
# Independen dari Job 1 -- tidak cek status sukses Job 1.
# ==============================================================
def run_job2() -> bool:
    log.info("START Job 2")
    cmd = ["python", "process_recording.py"]
    return _run_python("Job 2", cmd, os.getenv("JOB2_DIR", "/data/app_scheduler"))


# ==============================================================
# JOB 3 -- job3() dari job3_cashline.py, DIIMPOR langsung (bukan
# subprocess) -- perlu BASE_DIR ada di sys.path.
# ==============================================================
def run_job3() -> bool:
    log.info("START Job 3")
    if str(BASE_DIR) not in sys.path:
        sys.path.insert(0, str(BASE_DIR))
    try:
        from job3_cashline import job3  # noqa: E402  -- import sengaja di sini, bukan di atas
        result = job3()
        log.info("Job 3 SUKSES: %s", result)
        return True
    except Exception:
        log.exception("Job 3 GAGAL")
        return False


JOB_RUNNERS = {"job1": run_job1, "job2": run_job2, "job3": run_job3}

# Job yang sedang antre / berjalan -- slot baru untuk job yang sama di-skip
# (pengganti max_instances=1).
_active = set()
_active_mu = threading.Lock()


def _execute(job_name: str, slot: str):
    try:
        with _LockGuard(job_name) as acquired:
            if not acquired:
                log.warning("SKIP %s slot %s: proses lain masih memegang lock", job_name, slot)
                return
            try:
                JOB_RUNNERS[job_name]()
            except Exception:
                log.exception("%s error tak terduga", job_name)
    finally:
        with _active_mu:
            _active.discard(job_name)


def _serial_worker(q: "queue.Queue[tuple[str, str]]"):
    while True:
        job_name, slot = q.get()
        _execute(job_name, slot)
        q.task_done()


def _sleep_to_next_minute():
    now = time.time()
    time.sleep(60 - (now % 60) + 0.5)


def main():
    for name, sched in JOB_SCHEDULE.items():
        times = ",".join(f"{h:02d}:{m:02d}" for h, m in sched["times"]) or "(nonaktif)"
        days = ",".join(DAY_NAMES[d] for d in sorted(sched["days"]))
        log.info("Jadwal %s: %s | hari: %s", name, times, days)
    log.info("Mode: %s", "SERIAL (antre)" if JOB_SERIAL else "PARALEL")

    q = queue.Queue()
    if JOB_SERIAL:
        threading.Thread(target=_serial_worker, args=(q,), name="worker", daemon=True).start()

    while True:
        now = _now()
        slot = _slot_key(now)
        for job_name in JOB_SCHEDULE:
            if not _is_scheduled_now(job_name, now) or _already_ran_slot(job_name, slot):
                continue
            with _active_mu:
                if job_name in _active:
                    log.warning("SKIP %s slot %s: run sebelumnya masih antre/berjalan", job_name, slot)
                    continue
                _active.add(job_name)
            # Tandai SEBELUM jalan -- slot ini tidak boleh dipicu ulang walau
            # scheduler restart saat job masih berjalan.
            _mark_ran_slot(job_name, slot)
            log.info("Trigger %s slot %s", job_name, slot)
            if JOB_SERIAL:
                q.put((job_name, slot))
            else:
                threading.Thread(target=_execute, args=(job_name, slot),
                                 name=job_name, daemon=True).start()

        _sleep_to_next_minute()


if __name__ == "__main__":
    main()
