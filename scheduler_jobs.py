#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scheduler_jobs.py

Scheduler daemon untuk Kubernetes Deployment -- menggantikan aps_jobs
(APScheduler daemon) & cron one-shot. Jadwal tiap job (daftar jam:menit + hari)
dibaca dari .env / ConfigMap / Secret (lihat JOB_SCHEDULE di bawah).

Job:
- Job 1 -> isi dashboard.recording_tms_api (refresh_recording_tms_api.py)
- Job 2 -> proses recordings / set processed_at (process_recording.py)
- Job 3 -> ambil daftar cashline (App A) per load_date H-1..H-N -> warm cache ->
           download PDF -> upload_transcript per grup ID ke App B -> laporan
           run (best-effort) ke App B /pipeline/intake_report

Arsitektur Kubernetes Deployment:
- Berjalan terus sebagai proses utama container (PID 1) dengan polling interval
  (default 30 detik) sehingga Pod tetap Running (tidak exit 0 & restart).
- Seluruh log ditulis ke stdout (unbuffered) agar langsung terbaca di Argo CD /
  kubectl logs, sekaligus disimpan ke RotatingFileHandler.
- Pastikan STATE_DIR & LOCK_DIR diarahkan ke PersistentVolumeClaim (PVC) agar
  riwayat slot eksekusi tidak hilang saat Pod restart.

Test manual (abaikan jadwal, tetap pakai lock):
    python scheduler_jobs.py --run job1 job2 job3
"""
import argparse
import fcntl
import logging
import os
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import nullcontext
from datetime import date, datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import requests

from env_config import env, env_bool, env_int, env_list, env_opt, env_opt_bool, env_opt_int

# Pastikan stdout selalu flush per baris di dalam container Kubernetes / Argo CD
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(line_buffering=True)

TZ = ZoneInfo(env("SCHEDULER_TIMEZONE"))


# ==============================================================
# LOGGING
# ==============================================================
LOG_DIR = Path(env("SCHEDULER_LOG_DIR"))
LOG_DIR.mkdir(parents=True, exist_ok=True)

log = logging.getLogger("scheduler_jobs")
log.setLevel(logging.INFO)
log.propagate = False

_formatter = logging.Formatter(
    "%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S%z"
)

_file_handler = RotatingFileHandler(
    LOG_DIR / "aps_jobs.log",
    maxBytes=env_int("SCHEDULER_LOG_MAX_BYTES"),
    backupCount=env_int("SCHEDULER_LOG_BACKUP_COUNT"),
)
_file_handler.setFormatter(_formatter)
log.addHandler(_file_handler)

# Selalu kirim log ke stdout agar langsung terbaca di Argo CD / container logs
_console = logging.StreamHandler(sys.stdout)
_console.setFormatter(_formatter)
log.addHandler(_console)


# ==============================================================
# PARAMETER JADWAL -- dibaca dari .env / K8s Env
# ==============================================================
_DAY_NAMES = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]


def _parse_times(job_name: str) -> list[tuple[int, int]]:
    """'07:00,11:30' -> [(7, 0), (11, 30)], urut naik."""
    env_key = f"{job_name.upper()}_TIMES"
    raw = env(env_key)

    slots = set()
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            hh, mm = (int(x) for x in part.split(":"))
            assert 0 <= hh <= 23 and 0 <= mm <= 59
            slots.add((hh, mm))
        except (ValueError, AssertionError):
            log.warning("%s: '%s' bukan format HH:MM valid, slot ini dilewati", env_key, part)
    return sorted(slots)


def _parse_days(job_name: str) -> set[int]:
    """'mon-fri' -> {0,1,2,3,4} (0 = Senin, sama seperti datetime.weekday())."""
    env_key = f"{job_name.upper()}_DAYS"
    raw = env(env_key).strip().lower()
    if raw == "*":
        return set(range(7))

    days = set()
    try:
        for part in raw.split(","):
            part = part.strip()
            if "-" in part:
                start, end = (_DAY_NAMES.index(x.strip()) for x in part.split("-", 1))
                if start <= end:
                    days.update(range(start, end + 1))
                else:
                    days.update(list(range(start, 7)) + list(range(0, end + 1)))
            else:
                days.add(_DAY_NAMES.index(part))
    except ValueError:
        log.warning("%s: '%s' tidak valid, pakai fallback '*' (tiap hari)", env_key, raw)
        return set(range(7))
    return days


JOB_SCHEDULE = {
    name: {"times": _parse_times(name), "days": _parse_days(name)}
    for name in ("job1", "job2", "job3")
}

MISFIRE_GRACE_MIN = env_int("MISFIRE_GRACE_MIN")
JOB_SERIAL = env_bool("JOB_SERIAL")
JOB2_REQUIRE_JOB1 = env_bool("JOB2_REQUIRE_JOB1")

RETRIES = env_int("RETRIES")
RETRY_DELAY_SEC = env_int("RETRY_DELAY_SEC")
JOB_TIMEOUT_SEC = env_int("JOB_TIMEOUT_SEC")

# Interval pengecekan jadwal dalam mode daemon (detik)
POLL_INTERVAL_SEC = int(os.getenv("SCHEDULER_POLL_SEC", "30"))

STATE_DIR = Path(env("STATE_DIR"))
LOCK_DIR = Path(env("LOCK_DIR"))
STATE_DIR.mkdir(parents=True, exist_ok=True)
LOCK_DIR.mkdir(parents=True, exist_ok=True)

STATE_FILES = {name: STATE_DIR / f".{name}_last_slot" for name in JOB_SCHEDULE}
JOB1_SUCCESS_FILE = STATE_DIR / ".job1_success_date"


# ==============================================================
# KONFIGURASI COMMAND JOB 1 & JOB 2
# ==============================================================
JOB1_CMD = env("JOB1_CMD")
JOB2_CMD = env("JOB2_CMD")


# ==============================================================
# KONFIGURASI JOB 3
# ==============================================================
RECORDING_API_URL = env("RECORDING_API_URL")
CASHLINE_NTB_API_BASE = env("CASHLINE_NTB_API_BASE")
DOWNLOAD_BASE_URL = env("DOWNLOAD_BASE_URL")
DOWNLOAD_API_KEY = env("DOWNLOAD_API_KEY")
UPLOAD_API_URL = env("UPLOAD_API_URL")
UPLOAD_CAMPAIGN = env("UPLOAD_CAMPAIGN")
NTB_CAMPAIGNS = {c.casefold() for c in env_list("JOB3_NTB_CAMPAIGNS")}
NTB_UPLOAD_CAMPAIGN = env("NTB_UPLOAD_CAMPAIGN")
NTB_EKSTERNAL_API_BASE = env("NTB_EKSTERNAL_API_BASE")
LIST_TRANSCRIPTS_URL = env("LIST_TRANSCRIPTS_URL")
JOB3_TARGET_CAMPAIGNS = set(env_list("JOB3_TARGET_CAMPAIGNS"))
PDF_WORK_DIR = Path(env("PDF_WORK_DIR"))
HTTP_TIMEOUT = env_int("HTTP_TIMEOUT")
WARM_MAX_WORKERS = env_int("WARM_MAX_WORKERS")
DEDUP_LIST_LIMIT = env_int("DEDUP_LIST_LIMIT")
DOWNLOAD_CHUNK_SIZE = env_int("DOWNLOAD_CHUNK_SIZE")

APPB_LOGIN_URL = env("APPB_LOGIN_URL")
APPB_USERNAME = env("APPB_USERNAME")
APPB_PASSWORD = env("APPB_PASSWORD")

# Key opsional (boleh tidak ada di .env lama): JOB-3 mundur beberapa tanggal.
# Daftar App A diambil per load_date H-1..H-N (+ H-0 dulu bila INCLUDE_TODAY).
JOB3_LOOKBACK_DAYS = env_opt_int("JOB3_LOOKBACK_DAYS", 3)
JOB3_INCLUDE_TODAY = env_opt_bool("JOB3_INCLUDE_TODAY", False)
if JOB3_LOOKBACK_DAYS < 1:
    sys.exit(f"Konfigurasi 'JOB3_LOOKBACK_DAYS'={JOB3_LOOKBACK_DAYS} minimal 1")


def _default_intake_report_url(upload_url: str) -> str:
    """UPLOAD_API_URL dengan path diganti /pipeline/intake_report ('' bila URL tidak valid)."""
    parts = urlsplit(upload_url.strip())
    if not (parts.scheme and parts.netloc):
        return ""
    return urlunsplit((parts.scheme, parts.netloc, "/pipeline/intake_report", "", ""))


# Laporan run JOB-3 ke App B. Tidak di-set -> diturunkan dari UPLOAD_API_URL;
# di-set kosong (INTAKE_REPORT_URL=) -> laporan dinonaktifkan.
_intake_report_raw = env_opt("INTAKE_REPORT_URL")
INTAKE_REPORT_URL = (
    _default_intake_report_url(UPLOAD_API_URL) if _intake_report_raw is None
    else _intake_report_raw.strip()
)
# Laporan best-effort: timeout pendek supaya tidak menahan loop scheduler.
INTAKE_REPORT_TIMEOUT = min(HTTP_TIMEOUT, 10)


# ==============================================================
# GRACEFUL SHUTDOWN (SIGTERM / SIGINT dari Kubernetes)
# ==============================================================
_shutdown_requested = False


def _handle_signal(signum, _frame):
    global _shutdown_requested
    sig_name = signal.Signals(signum).name
    log.info("Menerima sinyal %s -- akan berhenti setelah siklus saat ini selesai...", sig_name)
    _shutdown_requested = True


signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT, _handle_signal)


# ==============================================================
# UTIL JADWAL, STATE & LOCK
# ==============================================================
def _now() -> datetime:
    return datetime.now(TZ)


def _today() -> date:
    return _now().date()


def _due_slot(job_name: str) -> Optional[str]:
    """Slot jadwal yang jatuh tempo SEKARANG, format 'YYYY-MM-DD HH:MM', atau None."""
    now = _now()
    cfg = JOB_SCHEDULE[job_name]
    if now.weekday() not in cfg["days"]:
        return None
    for hh, mm in reversed(cfg["times"]):
        slot = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if slot <= now:
            if now - slot <= timedelta(minutes=MISFIRE_GRACE_MIN):
                return slot.strftime("%Y-%m-%d %H:%M")
            return None
    return None


def _slot_done(job_name: str, slot: str) -> bool:
    f = STATE_FILES[job_name]
    return f.exists() and f.read_text(encoding="utf-8").strip() == slot


def _mark_slot_done(job_name: str, slot: str):
    STATE_FILES[job_name].write_text(slot, encoding="utf-8")
    _handled_slots[job_name].add(slot)


# --------------------------------------------------------------
# Slot terlewat: slot yang lewat grace tanpa pernah dijalankan.
# Hanya di mode daemon, hanya slot SESUDAH proses start, disimpan di
# memori sampai terkirim di laporan JOB-3 berikutnya.
# --------------------------------------------------------------
_SLOT_FMT = "%Y-%m-%d %H:%M"
_MISSED_SLOTS_MAX = 500

# Per job: slot >= nilai ini belum dinilai. Kosong = pelacakan nonaktif (run manual).
_slot_check_from: dict[str, datetime] = {}
# Slot yang sudah ditangani proses ini (dijalankan / ternyata sudah dijalankan proses lain).
_handled_slots: dict[str, set] = {name: set() for name in JOB_SCHEDULE}
# Slot terlewat yang belum terkirim ke App B: [{"job": "job3", "slot": "YYYY-MM-DD HH:MM"}].
_missed_slots: list[dict] = []


def _job_label(job_name: str) -> str:
    """'job3' -> 'JOB-3' (gaya log job)."""
    return job_name.upper().replace("JOB", "JOB-", 1)


def _start_slot_tracking(started_at: datetime) -> None:
    for name in JOB_SCHEDULE:
        _slot_check_from[name] = started_at


def _scheduled_slots_between(job_name: str, start: datetime, end: datetime) -> list[datetime]:
    """Semua slot jadwal job dengan start <= slot < end (lintas hari, ikut *_DAYS)."""
    cfg = JOB_SCHEDULE[job_name]
    start, end = start.astimezone(TZ), end.astimezone(TZ)
    out = []
    d = start.date()
    while d <= end.date():
        if d.weekday() in cfg["days"]:
            for hh, mm in cfg["times"]:
                slot = datetime(d.year, d.month, d.day, hh, mm, tzinfo=TZ)
                if start <= slot < end:
                    out.append(slot)
        d += timedelta(days=1)
    return out


def _check_missed_slots(job_name: str, now: Optional[datetime] = None) -> list[str]:
    """WARNING sekali per slot yang lewat grace tanpa pernah dijalankan. Return label slot baru."""
    start = _slot_check_from.get(job_name)
    if start is None:
        return []
    cutoff = (now or _now()).astimezone(TZ) - timedelta(minutes=MISFIRE_GRACE_MIN)
    if cutoff <= start:
        return []

    missed = []
    for slot_dt in _scheduled_slots_between(job_name, start, cutoff):
        label = slot_dt.strftime(_SLOT_FMT)
        if label in _handled_slots[job_name] or _slot_done(job_name, label):
            continue
        log.warning(
            "%s: slot %s terlewat (lewat grace %d menit)",
            _job_label(job_name), label, MISFIRE_GRACE_MIN,
        )
        missed.append(label)
        _missed_slots.append({"job": job_name, "slot": label})
    del _missed_slots[:-_MISSED_SLOTS_MAX]

    _slot_check_from[job_name] = cutoff
    cutoff_label = cutoff.strftime(_SLOT_FMT)
    _handled_slots[job_name] = {s for s in _handled_slots[job_name] if s >= cutoff_label}
    return missed


def _is_job1_succeeded_today() -> bool:
    if not JOB1_SUCCESS_FILE.exists():
        return False
    return JOB1_SUCCESS_FILE.read_text(encoding="utf-8").strip() == _today().isoformat()


class _LockGuard:
    """Context manager flock per job & serial global."""

    def __init__(self, name: str, wait: bool = False):
        self.name = name
        self.path = LOCK_DIR / f"{name}.lock"
        self.wait = wait
        self.fh = None

    def __enter__(self) -> bool:
        self.fh = open(self.path, "w")
        try:
            fcntl.flock(self.fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            if not self.wait:
                self.fh.close()
                self.fh = None
                return False
            log.info("Lock '%s' dipegang proses lain -- MENUNGGU giliran ...", self.name)
            fcntl.flock(self.fh, fcntl.LOCK_EX)
            return True

    def __exit__(self, *exc):
        if self.fh is not None:
            fcntl.flock(self.fh, fcntl.LOCK_UN)
            self.fh.close()


def _run_bash(cmd: str) -> int:
    """Jalankan command shell, stream output baris per baris ke log."""
    log.info("RUN: %s (timeout=%ds)", cmd, JOB_TIMEOUT_SEC)
    t0 = time.monotonic()
    proc = subprocess.Popen(
        ["timeout", str(JOB_TIMEOUT_SEC), "bash", "-lc", cmd],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        env=os.environ.copy(),
    )
    assert proc.stdout is not None
    for line in proc.stdout:
        log.info(line.rstrip("\n"))
    proc.wait()
    if proc.returncode == 124:
        log.error("Command kena TIMEOUT (%ds)", JOB_TIMEOUT_SEC)
    log.info("EXIT CODE: %s (durasi=%.1fs)", proc.returncode, time.monotonic() - t0)
    return proc.returncode


def _run_with_retry(label: str, cmd: str) -> bool:
    for attempt in range(RETRIES + 1):
        log.info("%s: percobaan %d/%d", label, attempt + 1, RETRIES + 1)
        rc = _run_bash(cmd)
        if rc == 0:
            return True
        if attempt < RETRIES:
            log.warning(
                "%s gagal (rc=%s). Retry %d/%d dalam %ds ...",
                label, rc, attempt + 1, RETRIES, RETRY_DELAY_SEC,
            )
            time.sleep(RETRY_DELAY_SEC)
    return False


# ==============================================================
# JOB 1
# ==============================================================
def run_job1() -> bool:
    log.info("==== START JOB-1 ====")
    ok = _run_with_retry("JOB-1", JOB1_CMD)
    if ok:
        JOB1_SUCCESS_FILE.write_text(_today().isoformat(), encoding="utf-8")
        log.info("JOB-1 SUKSES")
    else:
        log.error("JOB-1 GAGAL setelah %d retry", RETRIES)
    log.info("==== END JOB-1 ====")
    return ok


# ==============================================================
# JOB 2
# ==============================================================
def run_job2() -> bool:
    if JOB2_REQUIRE_JOB1 and not _is_job1_succeeded_today():
        log.warning("SKIP JOB-2: Job 1 belum sukses hari ini (JOB2_REQUIRE_JOB1=true)")
        return False

    log.info("==== START JOB-2 ====")
    ok = _run_with_retry("JOB-2", JOB2_CMD)
    if ok:
        log.info("JOB-2 SUKSES")
    else:
        log.error("JOB-2 GAGAL setelah %d retry", RETRIES)
    log.info("==== END JOB-2 ====")
    return ok


# ==============================================================
# JOB 3 -- helper App B (login -> JWT Bearer)
# ==============================================================
_appb_token: Optional[str] = None


def _appb_login(force: bool = False) -> Optional[str]:
    global _appb_token
    if _appb_token and not force:
        return _appb_token
    if not (APPB_USERNAME and APPB_PASSWORD):
        log.warning("JOB-3: APPB_USERNAME/APPB_PASSWORD belum di-set -- tidak bisa login App B.")
        return None
    try:
        creds = {"username": APPB_USERNAME, "password": APPB_PASSWORD}
        r = requests.post(APPB_LOGIN_URL, json=creds, timeout=HTTP_TIMEOUT)
        if r.status_code >= 400:
            r = requests.post(APPB_LOGIN_URL, data=creds, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        data = r.json()
        _appb_token = data.get("access_token") or data.get("token") or data.get("jwt")
        if not _appb_token:
            log.error("JOB-3: login App B sukses tapi token tidak ada di response: %s", str(data)[:200])
        else:
            log.info("JOB-3: login App B OK.")
        return _appb_token
    except Exception as e:
        log.error("JOB-3: gagal login App B (%s): %s", APPB_LOGIN_URL, e)
        return None


def _appb_auth_headers() -> dict:
    token = _appb_login()
    if token:
        return {"Authorization": f"Bearer {token}"}
    log.warning("JOB-3: header auth App B KOSONG -- /upload_transcript akan 401.")
    return {}


# ==============================================================
# JOB 3 -- helper download, warm cache, cek duplikat, upload
# ==============================================================
def _download_pdf(tiket_id: str) -> Path:
    url = f"{DOWNLOAD_BASE_URL}/{tiket_id}"
    out = PDF_WORK_DIR / f"{tiket_id}.pdf"
    log.info("JOB-3: download mulai tiket=%s", tiket_id)
    t0 = time.monotonic()
    r = requests.get(url, headers={"X-API-Key": DOWNLOAD_API_KEY}, timeout=HTTP_TIMEOUT, stream=True)
    r.raise_for_status()
    with open(out, "wb") as f:
        for chunk in r.iter_content(chunk_size=DOWNLOAD_CHUNK_SIZE):
            if chunk:
                f.write(chunk)
    if out.stat().st_size == 0:
        raise RuntimeError(f"PDF kosong untuk tiket {tiket_id}")
    log.info(
        "JOB-3: download selesai tiket=%s size=%d bytes durasi=%.1fs -> %s",
        tiket_id, out.stat().st_size, time.monotonic() - t0, out,
    )
    return out


def _is_ntb_group(group_items: list) -> bool:
    if not group_items:
        return False
    return str(group_items[0].get("campaign") or "").strip().casefold() in NTB_CAMPAIGNS


def _warm_cashline_cache(result_id: str, api_base: Optional[str] = None) -> None:
    url = f"{api_base or CASHLINE_NTB_API_BASE}/{result_id}"
    try:
        r = requests.get(url, timeout=HTTP_TIMEOUT)
        if r.status_code == 200:
            log.info("JOB-3: warm cache OK id=%s", result_id)
        elif r.status_code == 404:
            log.info("JOB-3: warm cache -- id=%s tidak ada di DWH (404, wajar)", result_id)
        else:
            log.warning("JOB-3: warm cache id=%s HTTP %s (diabaikan)", result_id, r.status_code)
    except Exception as e:
        log.warning("JOB-3: warm cache GAGAL id=%s: %s (diabaikan)", result_id, e)


def _group_items_by_id(items: list) -> dict:
    groups: dict = {}
    for it in items:
        key = str(it.get("id") or "").strip()
        if not key:
            key = f"_no_id_{str(it.get('tiket_id') or id(it))}"
        groups.setdefault(key, []).append(it)
    return groups


def _already_uploaded_files(group_key: str) -> Optional[set]:
    for attempt in range(2):
        try:
            r = requests.get(
                LIST_TRANSCRIPTS_URL,
                headers=_appb_auth_headers(),
                params={"ticket_id": group_key, "limit": DEDUP_LIST_LIMIT},
                timeout=HTTP_TIMEOUT,
            )
        except Exception as e:
            log.warning("JOB-3: cek duplikat id=%s GAGAL: %s", group_key, e)
            return None
        if r.status_code == 401 and attempt == 0:
            _appb_login(force=True)
            continue
        if r.status_code >= 400:
            log.warning("JOB-3: cek duplikat id=%s HTTP %s", group_key, r.status_code)
            return None
        return {
            str(i.get("filename") or "")
            for i in (r.json().get("items") or [])
            if str(i.get("status") or "") != "failed"
        }
    return None


def _upload_transcript_multi(pdf_paths: list, campaign: Optional[str] = None) -> None:
    if not pdf_paths:
        return
    for attempt in range(2):
        headers = _appb_auth_headers()
        open_files = [open(p, "rb") for p in pdf_paths]
        log.info(
            "JOB-3: upload mulai campaign=%s (%d file, %d bytes) percobaan %d/2",
            campaign or UPLOAD_CAMPAIGN,
            len(pdf_paths),
            sum(p.stat().st_size for p in pdf_paths),
            attempt + 1,
        )
        t0 = time.monotonic()
        try:
            files_payload = [
                ("files", (p.name, fh, "application/pdf"))
                for p, fh in zip(pdf_paths, open_files)
            ]
            data = {"campaign": campaign or UPLOAD_CAMPAIGN, "reuse": "true"}
            r = requests.post(
                UPLOAD_API_URL,
                headers=headers,
                files=files_payload,
                data=data,
                timeout=HTTP_TIMEOUT,
            )
        finally:
            for fh in open_files:
                fh.close()
        log.info(
            "JOB-3: upload response HTTP %s durasi=%.1fs",
            r.status_code, time.monotonic() - t0,
        )
        if r.status_code == 401 and attempt == 0:
            log.warning("JOB-3: upload 401 -- refresh token App B lalu retry.")
            _appb_login(force=True)
            continue
        if r.status_code >= 400:
            raise RuntimeError(f"upload_transcript HTTP {r.status_code}: {r.text[:200]}")
        log.info(
            "JOB-3: upload OK campaign=%s (%d file: %s) -> %s",
            campaign or UPLOAD_CAMPAIGN,
            len(pdf_paths),
            ", ".join(p.name for p in pdf_paths),
            r.text[:200],
        )
        return


# ==============================================================
# JOB 3 -- daftar per load_date (mundur beberapa tanggal) & gabung grup
# ==============================================================
def _url_with_load_date(url: str, load_date: str) -> str:
    """Tambah (atau ganti) parameter load_date, aman bila URL sudah punya query string."""
    parts = urlsplit(url)
    params = [p for p in parts.query.split("&") if p and p.split("=", 1)[0] != "load_date"]
    params.append("load_date=" + quote(load_date))
    return urlunsplit(parts._replace(query="&".join(params)))


def _job3_load_dates(today: Optional[date] = None) -> list[str]:
    """load_date yang diambil JOB-3 (zona SCHEDULER_TIMEZONE): [H-0,] H-1 .. H-JOB3_LOOKBACK_DAYS."""
    today = today or _today()
    first = 0 if JOB3_INCLUDE_TODAY else 1
    return [(today - timedelta(days=i)).isoformat() for i in range(first, JOB3_LOOKBACK_DAYS + 1)]


def _job3_filter_items(items: list) -> tuple[list, int]:
    """Buang item di luar JOB3_TARGET_CAMPAIGNS atau tanpa tiket_id. Return (lolos, jumlah skip)."""
    filtered, skip = [], 0
    for it in items:
        campaign = str(it.get("campaign") or "").strip()
        if campaign not in JOB3_TARGET_CAMPAIGNS:
            skip += 1
            log.info("JOB-3: skip (campaign=%s) tiket=%s", campaign, it.get("tiket_id"))
            continue
        if not str(it.get("tiket_id") or "").strip():
            skip += 1
            log.info("JOB-3: skip (tiket_id kosong) id=%s campaign=%s", it.get("id"), campaign)
            continue
        filtered.append(it)
    return filtered, skip


def _merge_groups(groups: dict, group_dates: dict, new_groups: dict, load_date: str) -> int:
    """Gabung grup satu load_date ke `groups` (kunci id): item digabung, dedup per tiket_id.
    group_dates[id] = load_date pertama tempat id itu muncul. Return jumlah id baru."""
    new_ids = 0
    for key, items in new_groups.items():
        if key not in groups:
            groups[key] = []
            group_dates[key] = load_date
            new_ids += 1
        merged = groups[key]
        seen = {str(it.get("tiket_id") or "").strip() for it in merged}
        for it in items:
            tiket_id = str(it.get("tiket_id") or "").strip()
            if tiket_id in seen:
                continue
            seen.add(tiket_id)
            merged.append(it)
    return new_ids


# ==============================================================
# JOB 3 -- laporan run ke App B (POST /pipeline/intake_report, best-effort)
# ==============================================================
def _error_text(e: BaseException) -> str:
    """'HTTP 404' bila error membawa response HTTP, selain itu pesan exception."""
    status = getattr(getattr(e, "response", None), "status_code", None)
    if status is not None:
        return f"HTTP {status}"
    return (str(e) or type(e).__name__)[:300]


def _report_ticket_id(group_key: str, group_items: list) -> str:
    """Field 'id' App A; grup tanpa id memakai prefix tiket_id sebelum '_' (kunci tiket di App B)."""
    if not group_key.startswith("_no_id_"):
        return group_key
    tiket_id = str(group_items[0].get("tiket_id") or "").strip() if group_items else ""
    return tiket_id.split("_", 1)[0] or group_key


def _job3_problem(ticket_id: str, load_date: Optional[str], outcome: str,
                  tiket_ids_gagal: list, errors: list) -> dict:
    """Satu grup bermasalah: download_gagal | upload_sebagian | upload_gagal."""
    return {
        "ticket_id": ticket_id,
        "load_date": load_date,
        "outcome": outcome,
        "tiket_ids_gagal": list(tiket_ids_gagal),
        "error": "; ".join(dict.fromkeys(errors))[:500],
    }


def _iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def _job3_build_report(slot: Optional[str], started_at: datetime, finished_at: datetime,
                       stats: dict, missed_slots: list) -> dict:
    """Payload laporan sesuai kontrak App B. slot daemon 'YYYY-MM-DD HH:MM' dikirim 'HH:MM'."""
    return {
        "slot": slot.split(" ")[-1] if slot else None,
        "started_at": _iso_utc(started_at),
        "finished_at": _iso_utc(finished_at),
        "load_dates": list(stats["load_dates"]),
        "ok_groups": stats["ok_groups"],
        "fail_groups": stats["fail_groups"],
        "dup_groups": stats["dup_groups"],
        "skip_items": stats["skip_items"],
        "missed_slots": [dict(m) for m in missed_slots],
        "list_errors": [dict(e) for e in stats.get("list_errors", [])],
        "groups": list(stats["groups"]),
    }


def _job3_send_report(report: dict) -> bool:
    """POST laporan dengan Bearer App B (retry sekali bila 401). Tidak pernah melempar."""
    try:
        for attempt in range(2):
            r = requests.post(
                INTAKE_REPORT_URL,
                json=report,
                headers=_appb_auth_headers(),
                timeout=INTAKE_REPORT_TIMEOUT,
            )
            if r.status_code == 401 and attempt == 0:
                log.warning("JOB-3: laporan 401 -- refresh token App B lalu retry.")
                _appb_login(force=True)
                continue
            if r.status_code >= 400:
                log.warning(
                    "JOB-3: laporan ke %s GAGAL HTTP %s: %s (diabaikan)",
                    INTAKE_REPORT_URL, r.status_code, (r.text or "")[:200],
                )
                return False
            log.info(
                "JOB-3: laporan terkirim ke %s (HTTP %s): %d grup bermasalah, %d slot terlewat",
                INTAKE_REPORT_URL, r.status_code, len(report["groups"]), len(report["missed_slots"]),
            )
            return True
    except Exception as e:
        log.warning("JOB-3: laporan ke %s GAGAL: %s (diabaikan)", INTAKE_REPORT_URL, e)
    return False


def _job3_report(slot: Optional[str], started_at: datetime, stats: dict) -> None:
    """Laporkan run JOB-3 ke App B. Best-effort: tidak pernah melempar. Slot terlewat
    dihapus dari memori hanya bila terkirim (atau laporan nonaktif)."""
    try:
        missed = list(_missed_slots)
        if not INTAKE_REPORT_URL:
            log.info("JOB-3: laporan ke App B nonaktif (INTAKE_REPORT_URL kosong)")
            del _missed_slots[:len(missed)]
            return
        report = _job3_build_report(slot, started_at, _now(), stats, missed)
        if _job3_send_report(report):
            del _missed_slots[:len(missed)]
    except Exception as e:
        log.warning("JOB-3: laporan ke App B dilewati karena error: %s", e)


# ==============================================================
# JOB 3 -- cashline: daftar -> warm cache -> download -> upload per grup
# ==============================================================
def run_job3(slot: Optional[str] = None) -> bool:
    """slot = label slot daemon ('YYYY-MM-DD HH:MM'), None untuk run manual (--run).
    Hasil run dilaporkan ke App B (best-effort, tidak memengaruhi return)."""
    log.info("==== START JOB-3 download+upload cashline (group by id) ====")
    started_at = _now()
    stats = {
        "load_dates": [], "ok_groups": 0, "fail_groups": 0, "dup_groups": 0,
        "skip_items": 0, "groups": [], "list_errors": [],
    }
    try:
        return _run_job3(stats)
    finally:
        _job3_report(slot, started_at, stats)
        log.info("==== END JOB-3 ====")


def _run_job3(stats: dict) -> bool:
    """Isi `stats` (dipakai laporan) sambil berjalan, supaya tetap ada walau run terhenti."""
    if not DOWNLOAD_API_KEY:
        log.warning("JOB-3: DOWNLOAD_API_KEY belum di-set di .env -- download PDF kemungkinan ditolak.")
    PDF_WORK_DIR.mkdir(parents=True, exist_ok=True)

    load_dates = _job3_load_dates()
    log.info(
        "JOB-3: [1/4] ambil daftar dari %s untuk %d load_date: %s "
        "(JOB3_LOOKBACK_DAYS=%d, JOB3_INCLUDE_TODAY=%s)",
        RECORDING_API_URL, len(load_dates), ", ".join(load_dates),
        JOB3_LOOKBACK_DAYS, JOB3_INCLUDE_TODAY,
    )
    groups: dict = {}
    group_dates: dict = {}
    failed_dates = []
    for load_date in load_dates:
        url = _url_with_load_date(RECORDING_API_URL, load_date)
        t0 = time.monotonic()
        try:
            resp = requests.get(url, timeout=HTTP_TIMEOUT)
            resp.raise_for_status()
            payload = resp.json()
            items = payload.get("items", []) or []
        except Exception as e:
            failed_dates.append(load_date)
            stats["list_errors"].append({"load_date": load_date, "error": str(e)[:300]})
            log.error("JOB-3: gagal ambil daftar load_date=%s dari %s: %s", load_date, url, e)
            continue
        stats["load_dates"].append(load_date)

        log.info(
            "JOB-3: load_date=%s context=%s count=%s",
            payload.get("load_date"), payload.get("context"), payload.get("count"),
        )
        if str(payload.get("load_date") or load_date) != load_date:
            log.warning(
                "JOB-3: App A membalas load_date=%s padahal diminta %s",
                payload.get("load_date"), load_date,
            )
        log.info(
            "JOB-3: [1/4] daftar load_date=%s diterima: %d item, durasi=%.1fs",
            load_date, len(items), time.monotonic() - t0,
        )

        log.info("JOB-3: [2/4] filter campaign & tiket kosong (load_date=%s)", load_date)
        filtered, skip = _job3_filter_items(items)
        stats["skip_items"] += skip
        date_groups = _group_items_by_id(filtered)
        new_ids = _merge_groups(groups, group_dates, date_groups, load_date)
        log.info(
            "JOB-3: load_date=%s: %d item '%s' valid -> %d grup id (%d id baru)",
            load_date, len(filtered), ", ".join(sorted(JOB3_TARGET_CAMPAIGNS)),
            len(date_groups), new_ids,
        )

    if failed_dates:
        log.error(
            "JOB-3: daftar GAGAL diambil untuk %d/%d load_date: %s",
            len(failed_dates), len(load_dates), ", ".join(failed_dates),
        )
    log.info(
        "JOB-3: total %d grup id dari %d load_date (%s)",
        len(groups), len(stats["load_dates"]), ", ".join(stats["load_dates"]) or "-",
    )

    warm_ids = [k for k in groups if not k.startswith("_no_id_")]
    log.info("JOB-3: [3/4] warming cache untuk %d id", len(warm_ids))
    t0 = time.monotonic()
    if warm_ids:
        with ThreadPoolExecutor(max_workers=WARM_MAX_WORKERS) as executor:
            futures = [
                executor.submit(
                    _warm_cashline_cache,
                    rid,
                    NTB_EKSTERNAL_API_BASE if _is_ntb_group(groups[rid]) else CASHLINE_NTB_API_BASE,
                )
                for rid in warm_ids
            ]
            for future in as_completed(futures):
                future.result()
    log.info(
        "JOB-3: warming cache selesai untuk %d id (max_workers=%d) durasi=%.1fs",
        len(warm_ids), WARM_MAX_WORKERS, time.monotonic() - t0,
    )

    log.info("JOB-3: [4/4] download + upload %d grup", len(groups))
    for group_no, (group_key, group_items) in enumerate(groups.items(), 1):
        log.info(
            "JOB-3: grup %d/%d id=%s (%d item) mulai",
            group_no, len(groups), group_key, len(group_items),
        )
        if not group_key.startswith("_no_id_"):
            existing = _already_uploaded_files(group_key)
            wanted = {f"{str(it.get('tiket_id') or '').strip()}.pdf" for it in group_items}
            if existing is None:
                log.warning("JOB-3: cek duplikat id=%s tidak tersedia -- tetap upload", group_key)
            else:
                log.info(
                    "JOB-3: cek duplikat id=%s: %d/%d file sudah ada di App B",
                    group_key, len(wanted & existing), len(wanted),
                )
            if existing is not None and wanted <= existing:
                stats["dup_groups"] += 1
                log.info("JOB-3: skip id=%s (sudah diupload, %d file)", group_key, len(wanted))
                continue

        ticket_id = _report_ticket_id(group_key, group_items)
        load_date = group_dates.get(group_key)
        downloaded = []
        download_errors: dict = {}
        for it in group_items:
            tiket_id = str(it.get("tiket_id") or "").strip()
            try:
                downloaded.append(_download_pdf(tiket_id))
                log.info("JOB-3: download OK id=%s tiket=%s", group_key, tiket_id)
            except Exception as e:
                download_errors[tiket_id] = _error_text(e)
                log.error("JOB-3: GAGAL download id=%s tiket=%s: %s", group_key, tiket_id, e)

        if not downloaded:
            stats["fail_groups"] += 1
            stats["groups"].append(_job3_problem(
                ticket_id, load_date, "download_gagal",
                list(download_errors), list(download_errors.values()),
            ))
            log.error(
                "JOB-3: grup id=%s GAGAL total (0/%d file ter-download)",
                group_key, len(group_items),
            )
            continue

        try:
            _upload_transcript_multi(
                downloaded,
                NTB_UPLOAD_CAMPAIGN if _is_ntb_group(group_items) else UPLOAD_CAMPAIGN,
            )
            stats["ok_groups"] += 1
            if len(downloaded) < len(group_items):
                stats["groups"].append(_job3_problem(
                    ticket_id, load_date, "upload_sebagian",
                    list(download_errors), list(download_errors.values()),
                ))
                log.warning(
                    "JOB-3: grup id=%s upload SEBAGIAN (%d/%d file ter-download)",
                    group_key, len(downloaded), len(group_items),
                )
        except Exception as e:
            stats["fail_groups"] += 1
            stats["groups"].append(_job3_problem(
                ticket_id, load_date, "upload_gagal",
                [str(it.get("tiket_id") or "").strip() for it in group_items],
                [_error_text(e)],
            ))
            log.error(
                "JOB-3: GAGAL upload grup id=%s (%d file): %s",
                group_key, len(downloaded), e,
            )

    log.info(
        "JOB-3: selesai ok_groups=%s fail_groups=%s dup_groups=%s skip_item=%s "
        "load_date_ok=%s load_date_gagal=%s",
        stats["ok_groups"], stats["fail_groups"], stats["dup_groups"], stats["skip_items"],
        ",".join(stats["load_dates"]) or "-", ",".join(failed_dates) or "-",
    )
    return stats["fail_groups"] == 0 and not failed_dates


# Runner menerima label slot (None = run manual --run). Hanya JOB-3 yang
# memakainya (laporan ke App B); JOB-1/JOB-2 tidak berubah.
JOB_RUNNERS = {
    "job1": lambda slot: run_job1(),
    "job2": lambda slot: run_job2(),
    "job3": run_job3,
}


# ==============================================================
# MAIN
# ==============================================================
def _execute(job_name: str, slot: Optional[str]) -> bool:
    """Jalankan 1 job dengan lock per job (+ lock global bila JOB_SERIAL).
    slot=None berarti run manual (--run): tidak dicek/dicatat di state file.
    slot diteruskan ke runner (JOB-3 memakainya di laporan ke App B)."""
    run_label = f"slot={slot}" if slot else "manual"
    with _LockGuard(job_name) as acquired:
        if not acquired:
            log.warning("SKIP %s: instance sebelumnya masih berjalan (lock aktif)", job_name)
            return False

        serial_lock = _LockGuard("scheduler_serial", wait=True) if JOB_SERIAL else nullcontext(True)
        with serial_lock:
            log.info("%s: lock didapat (%s, JOB_SERIAL=%s)", job_name.upper(), run_label, JOB_SERIAL)
            if slot and _slot_done(job_name, slot):
                log.info("%s: %s sudah dijalankan proses lain, skip", job_name.upper(), run_label)
                _handled_slots[job_name].add(slot)
                return True
            t0 = time.monotonic()
            ok = False
            result = "GAGAL"
            try:
                ok = JOB_RUNNERS[job_name](slot)
                result = "SUKSES" if ok else "TIDAK SUKSES"
            except Exception:
                log.exception("%s: exception tak terduga", job_name.upper())
            log.info(
                "%s: selesai (%s) hasil=%s durasi=%.1fs",
                job_name.upper(), run_label, result, time.monotonic() - t0,
            )
            if slot:
                _mark_slot_done(job_name, slot)
                log.info("%s: slot %s ditandai selesai", job_name.upper(), slot)
            return ok


def _run_tick():
    """Satu siklus pengecekan jadwal seluruh job."""
    # Catat slot terlewat dulu, supaya JOB-3 yang jalan di siklus ini ikut melaporkannya.
    for job_name in JOB_SCHEDULE:
        try:
            _check_missed_slots(job_name)
        except Exception:
            log.exception("%s: gagal cek slot terlewat (diabaikan)", _job_label(job_name))
    for job_name in JOB_SCHEDULE:
        if _shutdown_requested:
            break
        slot = _due_slot(job_name)
        if slot is None or _slot_done(job_name, slot):
            continue
        log.info("%s: slot %s jatuh tempo", job_name.upper(), slot)
        _execute(job_name, slot)


def main():
    parser = argparse.ArgumentParser(description="Scheduler daemon job 1/2/3 untuk Kubernetes")
    parser.add_argument(
        "--run",
        nargs="+",
        choices=list(JOB_RUNNERS),
        help="jalankan job tertentu SEKARANG, abaikan jadwal (untuk test manual)",
    )
    args = parser.parse_args()

    # Mode manual (--run): jalankan sekali lalu keluar dengan exit code yang sesuai
    if args.run:
        log.info("Run manual diminta: %s", ", ".join(args.run))
        all_ok = True
        for job_name in args.run:
            if not _execute(job_name, slot=None):
                all_ok = False
        sys.exit(0 if all_ok else 1)

    # Mode daemon (default untuk Kubernetes Deployment)
    schedule_summary = {
        name: [f"{h:02d}:{m:02d}" for h, m in cfg["times"]]
        for name, cfg in JOB_SCHEDULE.items()
    }
    log.info(
        "Scheduler daemon aktif (TZ=%s, poll=%ds, serial=%s, grace=%dm) | jadwal=%s",
        TZ, POLL_INTERVAL_SEC, JOB_SERIAL, MISFIRE_GRACE_MIN, schedule_summary,
    )
    log.info(
        "JOB-3: lookback=%d hari, include_today=%s, laporan=%s",
        JOB3_LOOKBACK_DAYS, JOB3_INCLUDE_TODAY, INTAKE_REPORT_URL or "nonaktif",
    )
    # Slot terlewat hanya dinilai untuk slot sesudah daemon start.
    _start_slot_tracking(_now())

    while not _shutdown_requested:
        try:
            _run_tick()
        except Exception:
            log.exception("Error tak terduga pada loop scheduler")

        # Tidur per 1 detik agar responsif terhadap SIGTERM dari Kubernetes
        for _ in range(POLL_INTERVAL_SEC):
            if _shutdown_requested:
                break
            time.sleep(1)

    log.info("Scheduler daemon berhenti dengan bersih.")


if __name__ == "__main__":
    main()