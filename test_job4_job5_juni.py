#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
test_job4_job5_juni.py

TEST manual Job 4 + Job 5 untuk data collection 23 s/d 30 Juni 2026 (hardcode).

    python test_job4_job5_juni.py              # job4 lalu job5
    python test_job4_job5_juni.py --job4-only  # hanya salin .mp3 + tulis manifest
    python test_job4_job5_juni.py --job5-only  # hanya download PDF + upload (campaign=Collection)

Job 4 dipanggil per tanggal dengan SOURCE_DIR + TARGET_DATE, karena nama folder
aslinya tidak cocok dengan MONTH_DIR_FMT/DATE_DIR_FMT ("6.  Juni 2026" pakai dua
spasi, sebagian folder tanggal ada akhiran mis. "26 Juni 2026 Sakit").
Job 5 dipanggil dengan dates=TEST_DATES (bukan lookback dari hari ini).
"""
import os
import sys
import logging
import subprocess
from datetime import date, timedelta
from pathlib import Path

BASE_DIR = Path(__file__).parent.resolve()
sys.path.insert(0, str(BASE_DIR))

# ====== HARDCODE data test ======
MONTH_DIR = Path("/data/collections/6.  Juni 2026")
TEST_DATES = [date(2026, 6, 23) + timedelta(days=i) for i in range(8)]  # 23..30 Juni 2026

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("aps_jobs")


def find_date_dir(d: date):
    """Folder tanggal d di MONTH_DIR: persis "{d} Juni 2026" atau dengan akhiran."""
    name = f"{d.day} Juni {d.year}"
    for p in sorted(MONTH_DIR.iterdir()):
        if p.is_dir() and (p.name == name or p.name.startswith(name + " ")):
            return p
    return None


def run_job4() -> bool:
    all_ok = True
    for d in TEST_DATES:
        src = find_date_dir(d)
        if src is None:
            log.info("JOB-4 %s: folder tidak ada, skip", d)
            continue
        log.info("JOB-4 %s: SOURCE_DIR=%s", d, src)
        env = {**os.environ, "SOURCE_DIR": str(src), "TARGET_DATE": d.isoformat()}
        r = subprocess.run([sys.executable, "process_recording_collection.py"],
                           cwd=BASE_DIR, env=env, capture_output=True, text=True)
        for ln in r.stdout.splitlines()[-6:]:
            log.info("  %s", ln.split("] ", 4)[-1])
        if r.returncode != 0:
            all_ok = False
            log.error("JOB-4 %s GAGAL (exit %d)", d, r.returncode)
    return all_ok


def run_job5() -> bool:
    from job5_collection import job5
    return job5(dates=TEST_DATES)


if __name__ == "__main__":
    args = set(sys.argv[1:])
    ok = True
    if "--job5-only" not in args:
        ok = run_job4() and ok
    if "--job4-only" not in args:
        ok = run_job5() and ok
    sys.exit(0 if ok else 1)
