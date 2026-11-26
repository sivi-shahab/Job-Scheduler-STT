#!/usr/bin/env python3
# -*- coding: utf-8 -*-
#
"""
APScheduler — tiap job punya jadwal SENDIRI (env JOBn_TIMES / JOBn_DAYS):
- Job 1 (conda env /data/api_insert_table)  -> isi recording_tms_api
- Job 2 (conda env process_recordings)       -> proses recordings (set processed_at)
- Job 3 (HTTP) -> ambil daftar cashline (App A :8002) -> download PDF
            (:8010 /api/downloads, streaming) -> upload_transcript (App B :4000).
            Group by id, download semua file per grup,
            upload semua file grup itu SEKALIGUS (1 request, banyak file).
JOB_SERIAL=true (default): job tidak pernah jalan bersamaan. Kalau Job 1 masih
jalan saat jadwal Job 2 tiba, Job 2 MENUNGGU sampai Job 1 selesai.

Butuh: library `requests` di venv scheduler.
"""
import os
import sys
import signal
import logging
import subprocess
import threading
from datetime import datetime, date
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
    TZ = ZoneInfo("Asia/Jakarta")
except Exception:
    import pytz
    TZ = pytz.timezone("Asia/Jakarta")

import requests

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from logging.handlers import RotatingFileHandler


def _load_env_file(path: Path):
    """Baca KEY=VALUE dari .env ke os.environ (env yang sudah ada tidak ditimpa)."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip().removeprefix("export ").strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        os.environ.setdefault(key, val)


_load_env_file(Path(__file__).resolve().parent / ".env")

# ====== Konfigurasi Utama ======
LOG_DIR = Path(os.getenv("LOG_DIR", "/home/sys-adm/logs"))
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "aps_jobs.log"

STATE_FILE = Path(os.getenv("STATE_FILE", "/home/sys-adm/.job1_success_date"))   # penanda sukses Job-1 per hari
LOCK_FILE = Path("/tmp/aps_jobs.lock")                   # anti double-run

# Jadwal per job (WIB). TIMES: daftar HH:MM dipisah koma (kosong = job nonaktif).
# DAYS (format APScheduler): "*" = tiap hari, "mon-fri", "mon-sat", "mon,wed,fri"
JOB_SCHEDULES = {
    "job1": (os.getenv("JOB1_TIMES", "07:00,11:00,13:00,15:00,16:00"), os.getenv("JOB1_DAYS", "*")),
    "job2": (os.getenv("JOB2_TIMES", "07:05,11:05,13:05,15:05,16:05"), os.getenv("JOB2_DAYS", "*")),
    "job3": (os.getenv("JOB3_TIMES", "07:45,11:45,13:45,15:45,16:45"), os.getenv("JOB3_DAYS", "*")),
}
# true = job antre (tidak pernah jalan bersamaan); false = boleh paralel
JOB_SERIAL = os.getenv("JOB_SERIAL", "true").strip().lower() in ("1", "true", "yes")

# Command Job-1
JOB1_CMD = (
    "cd /data/api_insert_table/app && "
    "/home/sys-adm/miniconda3/bin/conda run -p /data/api_insert_table "
    "--no-capture-output python refresh_recording_tms_api.py --source-api http://localhost:8888"
)
# Command Job-2
JOB2_CMD = (
    "cd /home/sys-adm && "
    "/home/sys-adm/miniconda3/bin/conda run -n process_recordings "
    "--no-capture-output python /home/sys-adm/process_recording.py"
)

# Retry command jobs
RETRIES = 2
RETRY_DELAY_SEC = 30

# APScheduler
MISFIRE_GRACE = 15 * 60
COALESCE = True

# ====== Konfigurasi Job-3 ======
# App A: daftar recording cashline (H-1, processed, context=cashline).
RECORDING_API_URL = os.getenv("RECORDING_API_URL", "http://localhost:8002/recording/tms-cashline")
# [NEW] Base URL endpoint ASLI cashline-ntb (App A, lightweight_server port 8002)
# -- dipakai untuk warming cache PROAKTIF sebelum download+upload (lihat
# _warm_cashline_cache() dan job3() di bawah).
CASHLINE_NTB_API_BASE = os.getenv("CASHLINE_NTB_API_BASE", "http://localhost:8002/campaign/cashline-ntb")
# Download PDF (:8010) — PAKAI endpoint STREAMING (plural) supaya byte PDF dikirim
# langsung (bukan redirect 307 ke presigned CDN yang butuh DNS/SSL call-qc).
DOWNLOAD_BASE_URL = os.getenv("DOWNLOAD_BASE_URL", "http://localhost:8010/api/downloads")
DOWNLOAD_API_KEY  = os.getenv("DOWNLOAD_API_KEY", "zTkQMeKmvq9D59z0NhWczv9o9KrPSfnSs8hLJ0J4r1s")
# Upload transcript App B (:4000).
UPLOAD_API_URL    = os.getenv("UPLOAD_API_URL", "http://localhost:4000/upload_transcript")
UPLOAD_CAMPAIGN   = os.getenv("UPLOAD_CAMPAIGN", "Cashline")
# 6 Nov 2026: campaign New To Bank Eksternal (TMS context NTB002) ikut Job-3.
# Data acuannya beda dari Cashline (App A /campaign/new-to-bank-eksternal/{id})
# dan di App B harus masuk campaign "New To Bank Eksternal" (lihat
# telemarketing-qc-api core/compliance/campaign_kind.py DEFAULT_NTB_CAMPAIGNS),
# bukan "Cashline". Pencocokan nama tidak peka huruf besar/kecil & spasi tepi.
NTB_CAMPAIGNS = {
    c.strip().casefold() for c in os.getenv("JOB3_NTB_CAMPAIGNS", "New To Bank Eksternal").split(",")
    if c.strip()
}
NTB_UPLOAD_CAMPAIGN = os.getenv("NTB_UPLOAD_CAMPAIGN", "New To Bank Eksternal")
NTB_EKSTERNAL_API_BASE = os.getenv(
    "NTB_EKSTERNAL_API_BASE", "http://localhost:8002/campaign/new-to-bank-eksternal"
)
# Daftar transkrip App B — dipakai JOB-3 untuk melewati grup yang PDF-nya sudah
# pernah diupload (lihat _already_uploaded_files()).
LIST_TRANSCRIPTS_URL = os.getenv("LIST_TRANSCRIPTS_URL", "http://localhost:4000/list_transcripts")
# Folder kerja PDF.
PDF_WORK_DIR      = Path(os.getenv("PDF_WORK_DIR", "/home/sys-adm/tms_pdf"))
HTTP_TIMEOUT      = int(os.getenv("HTTP_TIMEOUT", "60"))

# Auth App B (login -> JWT Bearer).
APPB_LOGIN_URL    = os.getenv("APPB_LOGIN_URL", "http://localhost:4000/auth/login")
APPB_USERNAME     = os.getenv("APPB_USERNAME", "")
APPB_PASSWORD     = os.getenv("APPB_PASSWORD", "")

# ====== Logging ======
logger = logging.getLogger("aps_jobs")
logger.setLevel(logging.INFO)
_handler = RotatingFileHandler(LOG_FILE, maxBytes=5_000_000, backupCount=5)
_formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S%z")
_handler.setFormatter(_formatter)
logger.addHandler(_handler)
_console = logging.StreamHandler(sys.stdout)
_console.setFormatter(_formatter)
logger.addHandler(_console)


# ====== Util ======
def _run_bash(cmd: str) -> int:
    logger.info(f"RUN: {cmd}")
    proc = subprocess.Popen(
        ["bash", "-lc", cmd],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, bufsize=1, universal_newlines=True, env=os.environ.copy(),
    )
    assert proc.stdout is not None
    for line in proc.stdout:
        logger.info(line.rstrip("\n"))
    proc.wait()
    logger.info(f"EXIT CODE: {proc.returncode}")
    return proc.returncode


def _write_job1_state_succeeded(dt: date):
    STATE_FILE.write_text(dt.strftime("%Y-%m-%d"), encoding="utf-8")


def _is_job1_succeeded_today(now_dt: datetime) -> bool:
    if not STATE_FILE.exists():
        return False
    try:
        return STATE_FILE.read_text(encoding="utf-8").strip() == now_dt.date().strftime("%Y-%m-%d")
    except Exception:
        return False


def _acquire_lock():
    if LOCK_FILE.exists():
        age = datetime.now(TZ).timestamp() - LOCK_FILE.stat().st_mtime
        if age < 24 * 3600:
            raise RuntimeError("Lock file exists, another instance may be running.")
        try:
            LOCK_FILE.unlink()
        except Exception:
            pass
    LOCK_FILE.write_text(str(os.getpid()), encoding="utf-8")


def _release_lock():
    try:
        if LOCK_FILE.exists():
            LOCK_FILE.unlink()
    except Exception:
        pass


# ====== Auth App B (login -> JWT Bearer) ======
_appb_token = None  # cache token antar-tiket (login sekali per run)


def _appb_login(force: bool = False):
    """Login ke App B -> access_token (JWT). Di-cache; force=True untuk refresh."""
    global _appb_token
    if _appb_token and not force:
        return _appb_token
    if not (APPB_USERNAME and APPB_PASSWORD):
        logger.warning("JOB-3: APPB_USERNAME/APPB_PASSWORD belum di-set — tak bisa login App B.")
        return None
    try:
        # Coba JSON dulu; kalau ditolak, fallback form (OAuth2PasswordRequestForm).
        r = requests.post(
            APPB_LOGIN_URL,
            json={"username": APPB_USERNAME, "password": APPB_PASSWORD},
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code >= 400:
            r = requests.post(
                APPB_LOGIN_URL,
                data={"username": APPB_USERNAME, "password": APPB_PASSWORD},
                timeout=HTTP_TIMEOUT,
            )
        r.raise_for_status()
        data = r.json()
        _appb_token = data.get("access_token") or data.get("token") or data.get("jwt")
        if not _appb_token:
            logger.error("JOB-3: login App B sukses tapi token tak ada di response: %s", str(data)[:200])
        else:
            logger.info("JOB-3: login App B OK.")
        return _appb_token
    except Exception as e:
        logger.error("JOB-3: gagal login App B (%s): %s", APPB_LOGIN_URL, e)
        return None


def _appb_auth_headers() -> dict:
    token = _appb_login()
    if token:
        return {"Authorization": f"Bearer {token}"}
    logger.warning("JOB-3: header auth App B KOSONG — /upload_transcript akan 401.")
    return {}


def _download_pdf(tiket_id: str) -> Path:
    """Download PDF (streaming) dari :8010/api/downloads/{tiket_id} -> {PDF_WORK_DIR}/{tiket_id}.pdf."""
    url = f"{DOWNLOAD_BASE_URL}/{tiket_id}"
    out = PDF_WORK_DIR / f"{tiket_id}.pdf"
    r = requests.get(
        url, headers={"X-API-Key": DOWNLOAD_API_KEY}, timeout=HTTP_TIMEOUT, stream=True
    )
    r.raise_for_status()
    with open(out, "wb") as f:
        for chunk in r.iter_content(chunk_size=8192):
            if chunk:
                f.write(chunk)
    if out.stat().st_size == 0:
        raise RuntimeError(f"PDF kosong untuk tiket {tiket_id}")
    return out


def _is_ntb_group(group_items: list) -> bool:
    """True bila grup ini campaign NTB (dilihat dari item pertama; 1 id = 1 campaign)."""
    if not group_items:
        return False
    return str(group_items[0].get("campaign") or "").strip().casefold() in NTB_CAMPAIGNS


def _warm_cashline_cache(result_id: str, api_base: str = None) -> None:
    """[NEW] Panggil endpoint ASLI /campaign/cashline-ntb/{result_id} secara
    PROAKTIF -- supaya cache (Postgres+Redis+MinIO, lihat services/db.py
    App A) SUDAH TERISI sebelum evaluasi LLM (Celery process_transcript)
    butuh data ini nanti lewat fetch_bundle() cache-first.

    SEPENUHNYA best-effort: gagal untuk 1 id (network error, 404 dari DWH,
    HTTP error lain) TIDAK menghentikan job3() sama sekali -- cuma di-log,
    lanjut ke id berikutnya. 404 dianggap WAJAR (id itu memang tidak ada
    di DWH), bukan error yang perlu dikhawatirkan.
    """
    url = f"{api_base or CASHLINE_NTB_API_BASE}/{result_id}"
    try:
        r = requests.get(url, timeout=HTTP_TIMEOUT)
        if r.status_code == 200:
            logger.info("JOB-3: warm cache OK id=%s", result_id)
        elif r.status_code == 404:
            logger.info("JOB-3: warm cache -- id=%s tidak ada di DWH (404, wajar)", result_id)
        else:
            logger.warning(
                "JOB-3: warm cache id=%s HTTP %s (diabaikan, job3 tetap lanjut)",
                result_id, r.status_code,
            )
    except Exception as e:
        logger.warning(
            "JOB-3: warm cache GAGAL id=%s: %s (diabaikan, job3 tetap lanjut)",
            result_id, e,
        )


def _group_items_by_id(items: list) -> dict:
    """Group item hasil /recording/tms-cashline per field 'id' (dikonfirmasi
    user sebagai kunci grouping). Urutan kemunculan grup PERTAMA dipertahankan
    (dict di Python 3.7+ sudah insertion-order by default -- tidak perlu
    OrderedDict). Item tanpa 'id' (kosong/None) di-fallback ke 'tiket_id'-nya
    sendiri sebagai kunci grup isi-1 (supaya tidak hilang diam-diam, cuma
    tidak ikut grup manapun).
    """
    groups: dict = {}
    for it in items:
        key = str(it.get("id") or "").strip()
        if not key:
            key = f"_no_id_{str(it.get('tiket_id') or id(it))}"
        groups.setdefault(key, []).append(it)
    return groups


def _already_uploaded_files(group_key: str):
    """Nama file PDF milik ``group_key`` yang SUDAH ada di App B (status apa pun
    selain ``failed``), atau ``None`` bila App B tidak bisa ditanya.

    16 Okt 2026: sejak JOB-3 jalan beberapa kali sehari (JOB3_TIMES), daftar App A
    yang sama terambil berulang dan tiap run mengupload ulang SEMUA grup — satu PDF
    bisa jadi 8 baris Result (clone ``reuse``), menggelembungkan Statistics.
    ``failed`` sengaja tidak dihitung supaya run berikutnya mencoba lagi.
    """
    for attempt in range(2):
        try:
            r = requests.get(
                LIST_TRANSCRIPTS_URL, headers=_appb_auth_headers(),
                params={"ticket_id": group_key, "limit": 100}, timeout=HTTP_TIMEOUT,
            )
        except Exception as e:
            logger.warning("JOB-3: cek duplikat id=%s GAGAL: %s", group_key, e)
            return None
        if r.status_code == 401 and attempt == 0:
            _appb_login(force=True)
            continue
        if r.status_code >= 400:
            logger.warning("JOB-3: cek duplikat id=%s HTTP %s", group_key, r.status_code)
            return None
        return {
            str(i.get("filename") or "")
            for i in (r.json().get("items") or [])
            if str(i.get("status") or "") != "failed"
        }
    return None


def _upload_transcript_multi(pdf_paths: list, campaign: str = None) -> None:
    """Kirim BEBERAPA PDF sekaligus ke /upload_transcript App B (1 request
    HTTP, banyak file di field 'files' yang sama) -- backend otomatis set
    num_calls = jumlah file yang dikirim BERSAMAAN, sehingga 1 ID dengan 3
    file jadi 1 Result dengan num_calls=3 (bukan 3 Result terpisah masing2
    num_calls=1, seperti sebelumnya kalau di-upload satu-satu).

    Refresh token sekali saat 401, sama seperti _upload_transcript() asli.
    """
    if not pdf_paths:
        return
    for attempt in range(2):
        headers = _appb_auth_headers()
        # requests butuh list of (field_name, (filename, fileobj, mimetype))
        # -- SEMUA tuple pakai field_name "files" yang SAMA, supaya FastAPI
        # terima sebagai list.
        open_files = [open(p, "rb") for p in pdf_paths]
        try:
            files_payload = [
                ("files", (p.name, fh, "application/pdf"))
                for p, fh in zip(pdf_paths, open_files)
            ]
            data = {"campaign": campaign or UPLOAD_CAMPAIGN, "reuse": "true"}
            r = requests.post(
                UPLOAD_API_URL, headers=headers, files=files_payload, data=data,
                timeout=HTTP_TIMEOUT,
            )
        finally:
            for fh in open_files:
                fh.close()
        if r.status_code == 401 and attempt == 0:
            logger.warning("JOB-3: upload 401 -- refresh token App B lalu retry.")
            _appb_login(force=True)
            continue
        if r.status_code >= 400:
            raise RuntimeError(f"upload_transcript HTTP {r.status_code}: {r.text[:200]}")
        logger.info(
            "JOB-3: upload OK campaign=%s (%d file: %s) -> %s",
            campaign or UPLOAD_CAMPAIGN, len(pdf_paths), ", ".join(p.name for p in pdf_paths),
            r.text[:200],
        )
        return


def job3():
    """Ambil daftar cashline (App A) -> GROUP per field 'id' ->
    untuk tiap grup: download SEMUA PDF milik grup itu (1 request per file,
    berurutan) -> upload SEMUA file grup itu SEKALIGUS ke App B (1 request,
    banyak file -> num_calls otomatis benar). Grup diproses berurutan
    (sequential per-grup); 1 grup gagal tidak menghentikan grup lain.
    """
    logger.info("==== START JOB-3 download+upload cashline (group by id) ====")
    PDF_WORK_DIR.mkdir(parents=True, exist_ok=True)

    try:
        resp = requests.get(RECORDING_API_URL, timeout=HTTP_TIMEOUT)
        resp.raise_for_status()
        payload = resp.json()
    except Exception as e:
        logger.error("JOB-3: gagal ambil daftar dari %s: %s", RECORDING_API_URL, e)
        logger.info("==== END JOB-3 ====")
        return False

    items = payload.get("items", []) or []
    logger.info("JOB-3: load_date=%s context=%s count=%s",
                payload.get("load_date"), payload.get("context"), payload.get("count"))


    # 13 Okt 2026: CashLine Non Bank (context CLENB) ikut — sebelumnya hanya NTB,
    # sehingga tiket CLENB di-skip dan tidak pernah masuk Results App B.
    TARGET_CAMPAIGNS = {
        c.strip() for c in os.getenv(
            "JOB3_TARGET_CAMPAIGNS", "CashLine NTB,CashLine Non Bank"
        ).split(",") if c.strip()
    }
    TARGET_CAMPAIGN = ", ".join(sorted(TARGET_CAMPAIGNS))  # untuk log

    filtered = []
    skip = 0
    for it in items:
        campaign = str(it.get("campaign") or "").strip()
        if campaign not in TARGET_CAMPAIGNS:
            skip += 1
            logger.info("JOB-3: skip (campaign=%s) tiket=%s", campaign, it.get("tiket_id"))
            continue
        if not str(it.get("tiket_id") or "").strip():
            skip += 1
            continue
        filtered.append(it)

    groups = _group_items_by_id(filtered)
    logger.info("JOB-3: %d item '%s' valid -> %d grup id",
                len(filtered), TARGET_CAMPAIGN, len(groups))

    # [NEW] Warming cache PROAKTIF -- PARALEL (ThreadPoolExecutor), SEBELUM
    # download+upload, supaya evaluasi LLM nanti (Celery process_transcript)
    # langsung dapat cache-hit dari Postgres/Redis, bukan fallback lambat ke
    # DWH. Key "_no_id_..." (fallback item tanpa field "id" asli) DILEWATI --
    # bukan id sungguhan, tidak ada gunanya di-warm.
    #
    # max_workers dibatasi supaya tidak membanjiri App A (port 8002).
    # _warm_cashline_cache() SUDAH membungkus semua exception internal,
    # jadi future.result() aman dipanggil tanpa try/except tambahan.
    from concurrent.futures import ThreadPoolExecutor, as_completed

    warm_ids = [k for k in groups.keys() if not k.startswith("_no_id_")]
    warm_count = 0
    WARM_MAX_WORKERS = 4  # fix 4 worker paralel, TIDAK dinamis
    if warm_ids:
        with ThreadPoolExecutor(max_workers=WARM_MAX_WORKERS) as executor:
            futures = [
                executor.submit(
                    _warm_cashline_cache, rid,
                    NTB_EKSTERNAL_API_BASE if _is_ntb_group(groups[rid]) else CASHLINE_NTB_API_BASE,
                )
                for rid in warm_ids
            ]
            for future in as_completed(futures):
                future.result()
                warm_count += 1
    logger.info("JOB-3: warming cache selesai untuk %d id (paralel, max_workers=%d)",
                warm_count, WARM_MAX_WORKERS)

    ok_groups, fail_groups, dup_groups = 0, 0, 0
    for group_key, group_items in groups.items():
        # Lewati grup yang SEMUA PDF-nya sudah ada di App B. Nama file upload =
        # "{tiket_id}.pdf" (_download_pdf).
        # 28 Okt 2026: App B tak terjangkau -> grup DITUNDA ke run berikutnya
        # (dulu tetap diupload). Saat App B lambat, cek duplikat timeout padahal
        # PDF sudah ada -> Result dobel (010835Ks15 = 3 baris, 27 Okt). Tiket
        # tetap ada di daftar App A (H-1/H-0), jadi run berikutnya mencoba lagi.
        if not group_key.startswith("_no_id_"):
            existing = _already_uploaded_files(group_key)
            wanted = {f"{str(it.get('tiket_id') or '').strip()}.pdf" for it in group_items}
            if existing is None:
                fail_groups += 1
                logger.warning("JOB-3: TUNDA id=%s (cek duplikat App B gagal, dicoba run berikutnya)",
                               group_key)
                continue
            if wanted <= existing:
                dup_groups += 1
                logger.info("JOB-3: skip id=%s (sudah diupload, %d file)", group_key, len(wanted))
                continue

        downloaded = []
        for it in group_items:
            tiket_id = str(it.get("tiket_id") or "").strip()
            try:
                pdf_path = _download_pdf(tiket_id)
                downloaded.append(pdf_path)
                logger.info("JOB-3: download OK id=%s tiket=%s", group_key, tiket_id)
            except Exception as e:
                logger.error("JOB-3: GAGAL download id=%s tiket=%s: %s", group_key, tiket_id, e)

        if not downloaded:
            fail_groups += 1
            logger.error("JOB-3: grup id=%s GAGAL total (0/%d file berhasil di-download)",
                        group_key, len(group_items))
            continue

        # 28 Okt 2026: jangan upload sebagian. Upload sebagian = 1 Result tak
        # lengkap, lalu run berikutnya (set file belum lengkap di App B) upload
        # ulang SEMUA file -> 2 Result untuk id yang sama. Tunggu semua PDF ada.
        if len(downloaded) < len(group_items):
            fail_groups += 1
            logger.warning(
                "JOB-3: TUNDA id=%s (%d/%d file berhasil di-download, dicoba run berikutnya)",
                group_key, len(downloaded), len(group_items),
            )
            continue

        try:
            _upload_transcript_multi(
                downloaded,
                NTB_UPLOAD_CAMPAIGN if _is_ntb_group(group_items) else UPLOAD_CAMPAIGN,
            )
            ok_groups += 1
        except Exception as e:
            fail_groups += 1
            logger.error("JOB-3: GAGAL upload grup id=%s (%d file terkumpul): %s",
                        group_key, len(downloaded), e)

    logger.info("JOB-3: selesai ok_groups=%s fail_groups=%s dup_groups=%s skip_item=%s",
                ok_groups, fail_groups, dup_groups, skip)
    logger.info("==== END JOB-3 ====")
    return fail_groups == 0


# ====== Jobs ======
def job1():
    now = datetime.now(TZ)
    logger.info("==== START JOB-1 ====")
    attempts = 0
    while attempts <= RETRIES:
        rc = _run_bash(JOB1_CMD)
        if rc == 0:
            logger.info("JOB-1 SUCCESS")
            _write_job1_state_succeeded(now.date())
            logger.info("==== END JOB-1 ====")
            return True
        attempts += 1
        if attempts <= RETRIES:
            logger.warning(f"JOB-1 failed (rc={rc}). Retry {attempts}/{RETRIES} in {RETRY_DELAY_SEC}s ...")
            try:
                import time
                time.sleep(RETRY_DELAY_SEC)
            except KeyboardInterrupt:
                break
    logger.error("JOB-1 FAILED after retries.")
    logger.info("==== END JOB-1 ====")
    return False


def job2():
    now = datetime.now(TZ)
    logger.info("==== START JOB-2 ====")
    #if not _is_job1_succeeded_today(now):
    #    logger.warning("SKIP JOB-2: Job-1 belum sukses hari ini. (aturan sequential)")
    #    logger.info("==== END JOB-2 ====")
    #    return False
    attempts = 0
    while attempts <= RETRIES:
        rc = _run_bash(JOB2_CMD)
        if rc == 0:
            logger.info("JOB-2 SUCCESS")
            logger.info("==== END JOB-2 ====")
            return True
        attempts += 1
        if attempts <= RETRIES:
            logger.warning(f"JOB-2 failed (rc={rc}). Retry {attempts}/{RETRIES} in {RETRY_DELAY_SEC}s ...")
            try:
                import time
                time.sleep(RETRY_DELAY_SEC)
            except KeyboardInterrupt:
                break
    logger.error("JOB-2 FAILED after retries.")
    logger.info("==== END JOB-2 ====")
    return False


_JOB_RUN_LOCK = threading.Lock()  # dipakai bila JOB_SERIAL=true


def _wrap_job(name: str, fn):
    """Bungkus job: antre di lock bersama (JOB_SERIAL) + tangkap exception
    tak terduga supaya scheduler tetap hidup."""
    def _runner():
        if JOB_SERIAL and not _JOB_RUN_LOCK.acquire(blocking=False):
            logger.info("%s: job lain masih jalan -- MENUNGGU giliran ...", name.upper())
            _JOB_RUN_LOCK.acquire()
        try:
            return fn()
        except Exception:
            logger.exception("%s: exception tak terduga", name.upper())
            return False
        finally:
            if JOB_SERIAL:
                _JOB_RUN_LOCK.release()
    _runner.__name__ = name
    return _runner


def _build_trigger(name: str, times: str, days: str):
    """"07:00,11:30" -> OrTrigger (1 CronTrigger per slot). Kosong -> (None, [])."""
    from apscheduler.triggers.combining import OrTrigger

    env = name.upper()
    triggers, slots = [], []
    for raw in times.split(","):
        t = raw.strip()
        if not t:
            continue
        try:
            hh, mm = (int(x) for x in t.split(":"))
            if not (0 <= hh <= 23 and 0 <= mm <= 59):
                raise ValueError
        except ValueError:
            raise SystemExit(f"{env}_TIMES tidak valid: '{t}' (format HH:MM, mis. 07:30)")
        slots.append(f"{hh:02d}:{mm:02d}")
        try:
            triggers.append(CronTrigger(day_of_week=days, hour=hh, minute=mm, timezone=TZ))
        except ValueError as e:
            raise SystemExit(f"{env}_DAYS tidak valid: '{days}' ({e})")
    if not triggers:
        return None, []
    return OrTrigger(triggers), sorted(set(slots))


def run_all_once():
    """Untuk test manual: Job 1 -> 2 -> 3 berurutan, sekali jalan."""
    return [_wrap_job(n, f)() for n, f in (("job1", job1), ("job2", job2), ("job3", job3))]


def main():
    try:
        _acquire_lock()
    except RuntimeError as e:
        logger.error(str(e))
        sys.exit(1)

    def _graceful_shutdown(signum, frame):
        logger.info(f"Received signal {signum}, shutting down scheduler...")
        _release_lock()
        sys.exit(0)

    signal.signal(signal.SIGINT, _graceful_shutdown)
    signal.signal(signal.SIGTERM, _graceful_shutdown)

    funcs = {"job1": job1, "job2": job2, "job3": job3}
    sched = BlockingScheduler(timezone=TZ)
    logger.info("Starting APScheduler (Asia/Jakarta) — JOB_SERIAL=%s", JOB_SERIAL)
    active = 0
    try:
        for name, (times, days) in JOB_SCHEDULES.items():
            trigger, slots = _build_trigger(name, times, days)
            if trigger is None:
                logger.info("  %s: NONAKTIF (%s_TIMES kosong)", name.upper(), name.upper())
                continue
            # max_instances=1: job yang sama tidak dobel; kalau run sebelumnya
            # belum selesai saat slot berikutnya tiba, slot itu di-skip.
            sched.add_job(
                _wrap_job(name, funcs[name]), trigger=trigger, id=name,
                coalesce=COALESCE, misfire_grace_time=MISFIRE_GRACE,
                max_instances=1, replace_existing=True,
            )
            active += 1
            logger.info("  %s: %s, hari=%s", name.upper(), ", ".join(slots), days)
    except SystemExit as e:
        logger.error(str(e))
        _release_lock()
        sys.exit(1)
    if not active:
        logger.error("Semua JOBn_TIMES kosong -- tidak ada job dijadwalkan.")
        _release_lock()
        sys.exit(1)

    # opsional test manual (semua job sekali, berurutan):
    # from datetime import timedelta
    # sched.add_job(run_all_once, next_run_time=datetime.now(TZ) + timedelta(seconds=5))

    try:
        sched.start()
    finally:
        _release_lock()


if __name__ == "__main__":
    main()