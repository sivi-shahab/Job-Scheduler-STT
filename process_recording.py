#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sys
import shlex
import time
import logging
import pathlib
from pathlib import Path
import subprocess as sp
import psycopg2
from psycopg2.extras import RealDictCursor

# ================== CONFIG (via ENV) ==================
# DB sumber mapping tiket_id ↔ file_path
DB_DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://datamgmt:D%40t44mgmt%21123@10.155.32.17:5432/da",
)
SQL_QUERY = os.getenv(
    "SQL_QUERY",
    """

    SELECT tiket_id, file_path
    FROM dashboard.recording_tms_api
    WHERE DATE(inserted_at) = CURRENT_DATE - INTERVAL '1 day'
    AND status_data IS DISTINCT FROM 'succeeded'
    ORDER BY inserted_at DESC
    """
)
ROW_LIMIT = int(os.getenv("ROW_LIMIT", "0"))  # 0 = no limit

# SCP dari server 10.155.32.15 (aktif jika file lokal belum ada)
REMOTE_HOST = os.getenv("REMOTE_HOST", "10.155.32.15")
REMOTE_USER = os.getenv("REMOTE_USER", "root")
SSH_KEY_ENV = os.getenv("SSH_KEY", os.path.expanduser("~/tlmt_sshkey"))
SSH_KEY_PATH = pathlib.Path(SSH_KEY_ENV).expanduser().resolve()
USE_SCP = int(os.getenv("USE_SCP", "1"))          # 1=aktif
SCP_RETRIES = int(os.getenv("SCP_RETRIES", "2"))  # total percobaan = SCP_RETRIES+1

BASE_DATA = Path(os.getenv("BASE_DATA", "/data")).resolve()

# Direktori lokal
# TMP_GSM_DIR = pathlib.Path(os.getenv("TMP_GSM_DIR", "recording_gsm")).expanduser()
# OUT_WAV_DIR = pathlib.Path(os.getenv("OUT_WAV_DIR", "recording")).expanduser()
# Lokasi default (bisa di-override via env var)
TMP_GSM_DIR = Path(os.getenv("TMP_GSM_DIR", str(BASE_DATA / "recording_gsm"))).expanduser().resolve()
OUT_WAV_DIR = Path(os.getenv("OUT_WAV_DIR", str(BASE_DATA / "recording"))).expanduser().resolve()

# ffmpeg (format cocok Whisper/STT)
WAV_SR = int(os.getenv("WAV_SR", "16000"))
WAV_AC = int(os.getenv("WAV_AC", "1"))
FFMPEG_RETRIES = int(os.getenv("FFMPEG_RETRIES", "1"))

# Hapus .gsm setelah sukses (biar recording_gsm kosong)
DELETE_GSM_AFTER_SUCCESS = int(os.getenv("DELETE_GSM_AFTER_SUCCESS", "1"))  # 1=hapus
# ======================================================

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("rec_convert_flow")


# ------------------ Utils ------------------
def which(cmd: str) -> str | None:
    from shutil import which as _which
    return _which(cmd)

def run_cmd(cmd_list, check=True):
    log.debug("CMD: %s", " ".join(shlex.quote(str(c)) for c in cmd_list))
    return sp.run(cmd_list, check=check, stdout=sp.PIPE, stderr=sp.STDOUT, text=True)

def ensure_dirs():
    TMP_GSM_DIR.mkdir(parents=True, exist_ok=True)
    OUT_WAV_DIR.mkdir(parents=True, exist_ok=True)


# ------------------ SCP --------------------
def scp_gsm(remote_path: str, local_path: pathlib.Path) -> bool:
    """Tarik .gsm dari remote (10.155.32.15) ke recording_gsm."""
    if not SSH_KEY_PATH.exists():
        log.error("SSH key tidak ditemukan: %s (set env SSH_KEY)", SSH_KEY_PATH)
        return False
    try:
        os.chmod(SSH_KEY_PATH, 0o600)  # pastikan permission aman
    except Exception as e:
        log.warning("Gagal chmod 600 pada key %s: %s", SSH_KEY_PATH, e)

    local_path.parent.mkdir(parents=True, exist_ok=True)

    for attempt in range(1, SCP_RETRIES + 2):
        try:
            cmd = [
                "scp",
                "-i", str(SSH_KEY_PATH),
                "-o", "BatchMode=yes",            # fail-fast jika key pakai passphrase & tanpa agent
                "-o", "StrictHostKeyChecking=no",
                f"{REMOTE_USER}@{REMOTE_HOST}:{remote_path}",
                str(local_path),
            ]
            log.info("SCP using key: %s", SSH_KEY_PATH)
            r = run_cmd(cmd, check=True)
            log.debug("scp out:\n%s", r.stdout)
            return True
        except sp.CalledProcessError as e:
            log.warning("SCP gagal (attempt %d/%d): %s\nOUTPUT:\n%s",
                        attempt, SCP_RETRIES + 1, e, e.stdout)
            time.sleep(1.2 * attempt)
    return False


# ------------- Convert & Move --------------
def convert_in_place_then_move(local_gsm: pathlib.Path, tiket_id: str) -> bool:
    """
    Convert DI recording_gsm → .tmp.wav, lalu move ke ~/recording/{tiket_id}.wav,
    lalu hapus .gsm (opsional).
    """
    if not local_gsm.exists():
        log.error("GSM tidak ditemukan: %s", local_gsm)
        return False

    tmp_wav = TMP_GSM_DIR / f".{tiket_id}.tmp.wav"
    final_wav = OUT_WAV_DIR / f"{tiket_id}.wav"

    # Idempotensi ringan: jika WAV final sudah ada → skip
    if final_wav.exists():
        log.info("SKIP (WAV sudah ada): %s", final_wav)
        # Optional: tetap bersihkan GSM bila diminta
        if DELETE_GSM_AFTER_SUCCESS and local_gsm.exists():
            try:
                local_gsm.unlink()
                log.info("Hapus GSM sisa: %s", local_gsm)
            except Exception as e:
                log.warning("Gagal hapus GSM %s: %s", local_gsm, e)
        return True

    # 1) Convert di recording_gsm
    for attempt in range(1, FFMPEG_RETRIES + 2):
        try:
            cmd = [
                "ffmpeg", "-y",
                "-i", str(local_gsm),
                "-ar", str(WAV_SR),
                "-ac", str(WAV_AC),
                "-c:a", "pcm_s16le",
                str(tmp_wav),
            ]
            r = run_cmd(cmd, check=True)
            log.debug("ffmpeg out:\n%s", r.stdout)
            break
        except sp.CalledProcessError as e:
            log.warning("ffmpeg gagal (attempt %d/%d) untuk %s: %s\nOUTPUT:\n%s",
                        attempt, FFMPEG_RETRIES + 1, local_gsm, e, e.stdout)
            if attempt == FFMPEG_RETRIES + 1:
                tmp_wav.unlink(missing_ok=True)
                return False
            time.sleep(1.0 * attempt)

    # 2) Move (rename) ke ~/recording/{tiket_id}.wav
    try:
        tmp_wav.replace(final_wav)  # sama seperti 'mv'
        log.info("OK: %s -> %s", local_gsm.name, final_wav)
    except Exception as e:
        log.error("Gagal move %s -> %s: %s", tmp_wav, final_wav, e)
        tmp_wav.unlink(missing_ok=True)
        return False

    # 3) Hapus GSM sumber (opsional)
    if DELETE_GSM_AFTER_SUCCESS and local_gsm.exists():
        try:
            local_gsm.unlink()
            log.info("Hapus GSM: %s", local_gsm)
        except Exception as e:
            log.warning("Gagal hapus GSM %s: %s", local_gsm, e)

    return True


# ------------- Update Status DB -------------
def mark_success(conn, tiket_id: str):
    """Update status_data='success' untuk tiket_id tertentu."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE dashboard.recording_tms_api
                   SET status_data = 'succeeded'
                 WHERE tiket_id = %s
                """,
                (tiket_id,),
            )
        conn.commit()
        log.info("UPDATE success: tiket_id=%s -> status_data='success'", tiket_id)
    except Exception as e:
        conn.rollback()
        log.warning("Gagal UPDATE status_data untuk tiket_id=%s: %s", tiket_id, e)


# ---------------- Per Row -----------------
def process_row(conn, tiket_id: str, file_path: str):
    """
    Flow:
      - SCP .gsm dari 10.155.32.15:file_path → recording_gsm/<basename>.gsm (jika belum ada)
      - Convert DI recording_gsm → .tmp.wav
      - Move ke recording/{tiket_id}.wav
      - Hapus .gsm (opsional)
      - UPDATE status_data='success' di DB
    """
    if not tiket_id or not file_path:
        log.warning("Skip baris invalid: tiket_id=%r file_path=%r", tiket_id, file_path)
        return

    src_basename = os.path.basename(file_path.strip())  # ex: 2025...abcd.gsm
    local_gsm = TMP_GSM_DIR / src_basename

    # Jika GSM belum ada → SCP dari server
    if not local_gsm.exists():
        if USE_SCP:
            log.info("GSM belum ada lokal. SCP %s -> %s", file_path, local_gsm)
            if not scp_gsm(file_path, local_gsm):
                log.error("Gagal SCP untuk tiket_id=%s (path=%s)", tiket_id, file_path)
                return
        else:
            log.error("GSM lokal tidak ada & USE_SCP=0: %s", local_gsm)
            return

    # Convert di recording_gsm lalu move ke recording/{tiket_id}.wav
    ok = convert_in_place_then_move(local_gsm, tiket_id)
    if ok:
        # update status_data='success'
        mark_success(conn, tiket_id)


# ----------------- Main -------------------
def main():
    # tools
    if not which("ffmpeg"):
        log.error("'ffmpeg' tidak ditemukan. Install: sudo apt-get install -y ffmpeg")
        sys.exit(2)
    if USE_SCP and not which("scp"):
        log.error("'scp' tidak ditemukan. Install: sudo apt-get install -y openssh-client")
        sys.exit(2)

    ensure_dirs()

    # DB → ambil mapping & pakai untuk update juga
    try:
        conn = psycopg2.connect(DB_DSN)
    except Exception as e:
        log.error("Gagal konek DB: %s", e)
        sys.exit(2)

    q = SQL_QUERY if ROW_LIMIT == 0 else f"SELECT * FROM ({SQL_QUERY}) t LIMIT {ROW_LIMIT}"

    with conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        log.info("DB target: %s", DB_DSN.split("@")[-1])
        log.info("Query aktif:\n%s", q)
        cur.execute(q)
        rows = cur.fetchall()

    log.info("Total baris diambil: %d", len(rows))
    for r in rows:
        tiket_id = (str(r.get("tiket_id")) if r.get("tiket_id") is not None else "").strip()
        file_path = (str(r.get("file_path")) if r.get("file_path") is not None else "").strip()
        try:
            process_row(conn, tiket_id, file_path)
        except Exception as e:
            log.exception("Gagal memproses tiket_id=%r file_path=%r: %s", tiket_id, file_path, e)

    log.info("Selesai.")
    try:
        conn.close()
    except Exception:
        pass


if __name__ == "__main__":
    main()

