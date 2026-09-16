#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
job3_cashline.py

Isi JOB 3 (download PDF cashline dari App A -> upload ke App B), dipisah
dari scheduler_jobs.py. Sebelumnya job3() ada di dalam scheduler_jobs.py
versi APScheduler; waktu file itu ditulis ulang jadi runner cron, job3()
ikut terhapus sementara run_job3() masih mengimpornya -- ImportError.

Modul ini TIDAK mengonfigurasi logging sendiri: logger "aps_jobs" mewarisi
handler root yang sudah di-set scheduler_jobs.py (file scheduler.log +
stdout).
"""
import os
import logging
from pathlib import Path

import requests
from dotenv import load_dotenv

BASE_DIR = Path(__file__).parent.resolve()
load_dotenv(dotenv_path=BASE_DIR / ".env")

logger = logging.getLogger("aps_jobs")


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
# Folder kerja PDF.
PDF_WORK_DIR      = Path(os.getenv("PDF_WORK_DIR", "/home/sys-adm/tms_pdf"))
HTTP_TIMEOUT      = int(os.getenv("HTTP_TIMEOUT", "60"))

# Auth App B (login -> JWT Bearer).
APPB_LOGIN_URL    = os.getenv("APPB_LOGIN_URL", "http://localhost:4000/auth/login")
APPB_USERNAME     = os.getenv("APPB_USERNAME", "")
APPB_PASSWORD     = os.getenv("APPB_PASSWORD", "")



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


def _warm_cashline_cache(result_id: str) -> None:
    """[NEW] Panggil endpoint ASLI /campaign/cashline-ntb/{result_id} secara
    PROAKTIF -- supaya cache (Postgres+Redis+MinIO, lihat services/db.py
    App A) SUDAH TERISI sebelum evaluasi LLM (Celery process_transcript)
    butuh data ini nanti lewat fetch_bundle() cache-first.

    SEPENUHNYA best-effort: gagal untuk 1 id (network error, 404 dari DWH,
    HTTP error lain) TIDAK menghentikan job3() sama sekali -- cuma di-log,
    lanjut ke id berikutnya. 404 dianggap WAJAR (id itu memang tidak ada
    di DWH), bukan error yang perlu dikhawatirkan.
    """
    url = f"{CASHLINE_NTB_API_BASE}/{result_id}"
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


def _upload_transcript_multi(pdf_paths: list) -> None:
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
            data = {"campaign": UPLOAD_CAMPAIGN, "reuse": "true"}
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
            "JOB-3: upload OK (%d file: %s) -> %s",
            len(pdf_paths), ", ".join(p.name for p in pdf_paths), r.text[:200],
        )
        return





# def job3():
#     """05:00 WIB -- ambil daftar cashline (App A) -> GROUP per field 'id' ->
#     untuk tiap grup: download SEMUA PDF milik grup itu (1 request per file,
#     berurutan) -> upload SEMUA file grup itu SEKALIGUS ke App B (1 request,
#     banyak file -> num_calls otomatis benar). Grup diproses berurutan
#     (sequential per-grup); 1 grup gagal tidak menghentikan grup lain.
#     """
#     logger.info("==== START JOB-3 (05:00) download+upload cashline (group by id) ====")
#     PDF_WORK_DIR.mkdir(parents=True, exist_ok=True)

#     try:
#         resp = requests.get(RECORDING_API_URL, timeout=HTTP_TIMEOUT)
#         resp.raise_for_status()
#         payload = resp.json()
#     except Exception as e:
#         logger.error("JOB-3: gagal ambil daftar dari %s: %s", RECORDING_API_URL, e)
#         logger.info("==== END JOB-3 ====")
#         return False

#     items = payload.get("items", []) or []
#     logger.info("JOB-3: load_date=%s context=%s count=%s",
#                 payload.get("load_date"), payload.get("context"), payload.get("count"))

#     # Saring context != cashline & tiket_id kosong SEBELUM grouping (item
#     # yang tersaring tidak ikut grup manapun).
#     filtered = []
#     skip = 0
#     for it in items:
#         context = str(it.get("context") or "").strip().lower()
#         if context != "cashline":
#             skip += 1
#             logger.info("JOB-3: skip (context=%s) tiket=%s", context, it.get("tiket_id"))
#             continue
#         if not str(it.get("tiket_id") or "").strip():
#             skip += 1
#             continue
#         filtered.append(it)

#     groups = _group_items_by_id(filtered)
#     logger.info("JOB-3: %d item cashline valid -> %d grup id", len(filtered), len(groups))

def job3():
    """05:00 WIB -- ambil daftar cashline (App A) -> GROUP per field 'id' ->
    untuk tiap grup: download SEMUA PDF milik grup itu (1 request per file,
    berurutan) -> upload SEMUA file grup itu SEKALIGUS ke App B (1 request,
    banyak file -> num_calls otomatis benar). Grup diproses berurutan
    (sequential per-grup); 1 grup gagal tidak menghentikan grup lain.
    """
    logger.info("==== START JOB-3 (05:00) download+upload cashline (group by id) ====")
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

    
    
    TARGET_CAMPAIGN = "CashLine NTB"

    filtered = []
    skip = 0
    for it in items:
        campaign = str(it.get("campaign") or "").strip()
        if campaign != TARGET_CAMPAIGN:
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
    # Paralel (bukan sekuensial) supaya total durasi Job 3 TIDAK linear
    # terhadap jumlah id -- kalau ada 100 id, sekuensial bisa makan puluhan
    # detik cuma untuk warming; paralel (maks 10 sekaligus) jauh lebih cepat.
    # max_workers dibatasi (bukan tak terbatas) supaya tidak membanjiri App A
    # (lightweight_server, port 8002) dengan ratusan koneksi bersamaan.
    #
    # _warm_cashline_cache() SUDAH membungkus semua exception internal
    # (try/except sendiri) -- tidak pernah raise ke caller, jadi
    # future.result() di bawah aman dipanggil tanpa try/except tambahan.
    from concurrent.futures import ThreadPoolExecutor, as_completed

    warm_ids = [k for k in groups.keys() if not k.startswith("_no_id_")]
    warm_count = 0
    WARM_MAX_WORKERS = 4  # fix 4 worker paralel, TIDAK dinamis
    if warm_ids:
        with ThreadPoolExecutor(max_workers=WARM_MAX_WORKERS) as executor:
            futures = [executor.submit(_warm_cashline_cache, rid) for rid in warm_ids]
            for future in as_completed(futures):
                future.result()
                warm_count += 1
    logger.info("JOB-3: warming cache selesai untuk %d id (paralel, max_workers=%d)",
                warm_count, WARM_MAX_WORKERS)

    ok_groups, fail_groups = 0, 0
    for group_key, group_items in groups.items():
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

        try:
            _upload_transcript_multi(downloaded)
            ok_groups += 1
            if len(downloaded) < len(group_items):
                logger.warning(
                    "JOB-3: grup id=%s upload SEBAGIAN (%d/%d file berhasil di-download, sisanya di-skip)",
                    group_key, len(downloaded), len(group_items),
                )
        except Exception as e:
            fail_groups += 1
            logger.error("JOB-3: GAGAL upload grup id=%s (%d file terkumpul): %s",
                          group_key, len(downloaded), e)

    logger.info("JOB-3: selesai ok_groups=%s fail_groups=%s skip_item=%s",
                 ok_groups, fail_groups, skip)
    logger.info("==== END JOB-3 ====")
