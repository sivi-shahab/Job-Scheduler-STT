#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
job5_collection.py

JOB 5 -- recording Collection: ambil nama file .mp3 yang sudah ditarik
process_recording_collection.py (dari manifest {MANIFEST_DIR}/{YYYY-MM-DD}.txt),
download PDF-nya dari :8010/api/downloads/{nama_file_tanpa_ext}, lalu upload
ke App B :4000/upload_transcript dengan campaign "Collection". PDF langsung
dikirim dari memori (tidak disimpan ke disk).

Setiap file di-upload SENDIRI-SENDIRI (1 recording = 1 Result). File yang
sudah sukses di-upload dicatat di {MANIFEST_DIR}/uploaded.txt supaya tidak
dikirim dua kali; file yang PDF-nya belum siap (mis. STT belum selesai)
tetap pending dan dicoba lagi di run berikutnya selama masih dalam
JOB5_LOOKBACK_DAYS hari.

Seperti job3_cashline.py, modul ini TIDAK mengonfigurasi logging sendiri
saat diimpor (logger "aps_jobs" mewarisi handler root scheduler_jobs.py);
kalau dijalankan langsung (python job5_collection.py) baru pasang basicConfig.
"""
import os
import logging
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import quote

import requests
from dotenv import load_dotenv

BASE_DIR = Path(__file__).parent.resolve()
load_dotenv(dotenv_path=BASE_DIR / ".env")

logger = logging.getLogger("aps_jobs")


# ====== Konfigurasi Job-5 ======
# Manifest hasil process_recording_collection.py (harus sama dengan MANIFEST_DIR di sana).
MANIFEST_DIR      = Path(os.getenv("COLLECTION_MANIFEST_DIR", "/data/state/recording_collection"))
UPLOADED_FILE     = MANIFEST_DIR / "uploaded.txt"
# Berapa hari manifest ke belakang yang masih dicek (termasuk hari ini).
LOOKBACK_DAYS     = int(os.getenv("JOB5_LOOKBACK_DAYS", "3"))
# Download PDF (:8010) -- endpoint streaming, sama seperti Job 3.
DOWNLOAD_BASE_URL = os.getenv("DOWNLOAD_BASE_URL", "http://localhost:8010/api/downloads")
DOWNLOAD_API_KEY  = os.getenv("DOWNLOAD_API_KEY", "zTkQMeKmvq9D59z0NhWczv9o9KrPSfnSs8hLJ0J4r1s")
# Upload transcript App B (:4000). Campaign SENGAJA hardcode "Collection" (bukan
# dari env) supaya tidak pernah ketimpa UPLOAD_CAMPAIGN="Cashline" milik Job 3.
# App B menampilkan tiket di view Collection kalau campaign ada di env
# COLLECTION_CAMPAIGNS container API/worker (saat ini: "Collection").
UPLOAD_API_URL    = os.getenv("UPLOAD_API_URL", "http://localhost:4000/upload_transcript")
UPLOAD_CAMPAIGN   = "Collection"
HTTP_TIMEOUT      = int(os.getenv("HTTP_TIMEOUT", "60"))

# Auth App B (login -> JWT Bearer).
APPB_LOGIN_URL    = os.getenv("APPB_LOGIN_URL", "http://localhost:4000/auth/login")
APPB_USERNAME     = os.getenv("APPB_USERNAME", "")
APPB_PASSWORD     = os.getenv("APPB_PASSWORD", "")


# ====== Auth App B (login -> JWT Bearer) ======
_appb_token = None  # cache token antar-file (login sekali per run)


def _appb_login(force: bool = False):
    """Login ke App B -> access_token (JWT). Di-cache; force=True untuk refresh."""
    global _appb_token
    if _appb_token and not force:
        return _appb_token
    if not (APPB_USERNAME and APPB_PASSWORD):
        logger.warning("JOB-5: APPB_USERNAME/APPB_PASSWORD belum di-set — tak bisa login App B.")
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
            logger.error("JOB-5: login App B sukses tapi token tak ada di response: %s", str(data)[:200])
        else:
            logger.info("JOB-5: login App B OK.")
        return _appb_token
    except Exception as e:
        logger.error("JOB-5: gagal login App B (%s): %s", APPB_LOGIN_URL, e)
        return None


def _appb_auth_headers() -> dict:
    token = _appb_login()
    if token:
        return {"Authorization": f"Bearer {token}"}
    logger.warning("JOB-5: header auth App B KOSONG — /upload_transcript akan 401.")
    return {}


# ====== Manifest ======
def _read_lines(path: Path) -> list:
    if not path.exists():
        return []
    return [ln.strip() for ln in path.read_text().splitlines() if ln.strip()]


def _pending_files(dates=None) -> list:
    """Nama .mp3 yang belum ada di uploaded.txt, dari manifest tanggal `dates`
    (list of date; untuk test/backfill) atau LOOKBACK_DAYS hari terakhir."""
    uploaded = set(_read_lines(UPLOADED_FILE))
    pending, seen = [], set()
    if dates is None:
        today = date.today()
        dates = [today - timedelta(days=i) for i in range(LOOKBACK_DAYS)]
    for d in dates:
        manifest = MANIFEST_DIR / f"{d.isoformat()}.txt"
        for name in _read_lines(manifest):
            if name not in uploaded and name not in seen:
                seen.add(name)
                pending.append(name)
    return pending


def _mark_uploaded(name: str) -> None:
    with open(UPLOADED_FILE, "a") as f:
        f.write(name + "\n")


# ====== Download & Upload ======
def _download_pdf(file_id: str) -> bytes:
    """Download PDF dari :8010/api/downloads/{file_id} -> bytes (di memori, tanpa file di disk)."""
    url = f"{DOWNLOAD_BASE_URL}/{quote(file_id)}"
    r = requests.get(url, headers={"X-API-Key": DOWNLOAD_API_KEY}, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    if not r.content:
        raise RuntimeError(f"PDF kosong untuk {file_id}")
    return r.content


def _upload_transcript(filename: str, pdf_bytes: bytes) -> None:
    """Kirim 1 PDF (bytes) ke /upload_transcript App B. Refresh token sekali saat 401."""
    for attempt in range(2):
        headers = _appb_auth_headers()
        r = requests.post(
            UPLOAD_API_URL,
            headers=headers,
            files=[("files", (filename, pdf_bytes, "application/pdf"))],
            # reuse=false WAJIB: App B mencari hasil lama berdasarkan prefix nama
            # file sebelum "_" (untuk Cashline = ID tiket). Nama file Collection
            # diawali NAMA AGENT ("ANGGA PUTRA_0215..."), jadi reuse=true akan
            # meng-clone evaluasi recording LAIN milik agent yang sama.
            data={"campaign": UPLOAD_CAMPAIGN, "reuse": "false"},
            timeout=HTTP_TIMEOUT,
        )
        if r.status_code == 401 and attempt == 0:
            logger.warning("JOB-5: upload 401 -- refresh token App B lalu retry.")
            _appb_login(force=True)
            continue
        if r.status_code >= 400:
            raise RuntimeError(f"upload_transcript HTTP {r.status_code}: {r.text[:200]}")
        logger.info("JOB-5: upload OK %s -> %s", filename, r.text[:200])
        return


def job5(dates=None):
    """Download PDF tiap recording Collection yang pending -> upload ke App B
    (campaign=Collection). 1 file gagal tidak menghentikan file lain.
    `dates` opsional (list of date) untuk test/backfill manifest tanggal tertentu."""
    logger.info("==== START JOB-5 download+upload collection (campaign=%s) ====", UPLOAD_CAMPAIGN)
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)

    pending = _pending_files(dates)
    logger.info("JOB-5: %d file pending (manifest %s di %s)", len(pending),
                f"{len(dates)} tanggal" if dates else f"{LOOKBACK_DAYS} hari terakhir", MANIFEST_DIR)

    ok, not_ready, fail = 0, 0, 0
    for name in pending:
        file_id = Path(name).stem
        try:
            pdf_bytes = _download_pdf(file_id)
            logger.info("JOB-5: download OK %s (%d bytes)", file_id, len(pdf_bytes))
        except requests.HTTPError as e:
            if e.response is not None and e.response.status_code == 404:
                not_ready += 1
                logger.info("JOB-5: PDF belum ada untuk %s (404) — dicoba lagi run berikutnya", file_id)
            else:
                fail += 1
                logger.error("JOB-5: GAGAL download %s: %s", file_id, e)
            continue
        except Exception as e:
            fail += 1
            logger.error("JOB-5: GAGAL download %s: %s", file_id, e)
            continue

        try:
            _upload_transcript(f"{file_id}.pdf", pdf_bytes)
            _mark_uploaded(name)
            ok += 1
        except Exception as e:
            fail += 1
            logger.error("JOB-5: GAGAL upload %s.pdf: %s", file_id, e)

    logger.info("JOB-5: selesai ok=%s belum_siap=%s gagal=%s total_pending=%s",
                ok, not_ready, fail, len(pending))
    logger.info("==== END JOB-5 ====")
    return fail == 0


if __name__ == "__main__":
    import sys
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
    )
    sys.exit(0 if job5() else 1)
