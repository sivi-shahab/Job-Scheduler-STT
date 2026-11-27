#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import re
import sys
import uuid
import shlex
import shutil
import stat
import subprocess as sp
import tempfile
import socket
import time
import logging
import pathlib
from pathlib import Path
from collections import Counter
import subprocess as sp
import psycopg2
from psycopg2.extras import RealDictCursor

from env_config import env, env_bool, env_float, env_int

# ================== CONFIG (semua dari .env) ==================
# DB sumber mapping tiket_id ↔ file_path
DB_DSN = env("DATABASE_URL")
SQL_QUERY = env("SQL_QUERY")
ROW_LIMIT = env_int("ROW_LIMIT")  # 0 = no limit

# SCP dari server rekaman (aktif jika file lokal belum ada)
REMOTE_HOST = env("REMOTE_HOST")
REMOTE_USER = env("REMOTE_USER")
SSH_KEY_PATH = pathlib.Path(env("SSH_KEY")).expanduser().resolve()
USE_SCP = env_bool("USE_SCP")
SCP_RETRIES = env_int("SCP_RETRIES")  # total percobaan = SCP_RETRIES+1

# Direktori lokal
TMP_GSM_DIR = Path(env("TMP_GSM_DIR")).expanduser().resolve()
OUT_WAV_DIR = Path(env("OUT_WAV_DIR")).expanduser().resolve()

# ffmpeg (format cocok Whisper/STT)
WAV_SR = env_int("WAV_SR")
WAV_AC = env_int("WAV_AC")
FFMPEG_RETRIES = env_int("FFMPEG_RETRIES")

# Hapus .gsm setelah sukses (biar recording_gsm kosong)
DELETE_GSM_AFTER_SUCCESS = env_bool("DELETE_GSM_AFTER_SUCCESS")

# Validasi integritas audio: durasi minimum (detik) supaya file 0/near-empty
# tidak lolos ditandai 'succeeded'. Butuh ffprobe (satu paket dengan ffmpeg).
MIN_AUDIO_DURATION_SEC = env_float("MIN_AUDIO_DURATION_SEC")

# --- Identitas run, supaya log dari VM & dari Kube bisa dibedakan/di-grep bareng ---
RUN_ID = os.getenv("RUN_ID") or uuid.uuid4().hex[:8]
HOST_ID = os.getenv("POD_NAME") or os.getenv("HOSTNAME") or socket.gethostname()
# KUBERNETES_SERVICE_HOST otomatis ada di semua pod k8s — deteksi environment tanpa perlu env var manual
RUN_ENV = "kube" if os.getenv("KUBERNETES_SERVICE_HOST") else env("RUN_ENV")

# --- Logging: SELALU ke stdout, DAN (bila LOG_TO_FILE=1) ke file di JOB2_LOG_DIR ---
# File log dipakai supaya bisa dibaca sama persis dari VM (tail langsung) maupun dari
# Kube (kubectl exec, atau kalau JOB2_LOG_DIR ada di shared mount, langsung dari VM juga),
# terlepas dari apakah wrapper/orchestrator job meng-capture stdout dengan benar atau tidak.
LOG_DIR = Path(env("JOB2_LOG_DIR")).expanduser().resolve()
LOG_TO_FILE = env_bool("LOG_TO_FILE")
# ======================================================


def setup_logging() -> logging.Logger:
    logger = logging.getLogger("rec_convert_flow")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    fmt = logging.Formatter(
        f"%(asctime)s [%(levelname)s] [run={RUN_ID}][env={RUN_ENV}][host={HOST_ID}] %(message)s"
    )

    # stdout: default logging Python sebenarnya ke stderr — kalau wrapper/orchestrator
    # cuma capture stdout, semua log bisa "hilang" walau job jalan normal. Jadi dipaksa ke stdout.
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    if LOG_TO_FILE:
        try:
            LOG_DIR.mkdir(parents=True, exist_ok=True)
            log_file = LOG_DIR / f"{time.strftime('%Y-%m-%d')}.log"
            fh = logging.FileHandler(log_file)
            fh.setFormatter(fmt)
            logger.addHandler(fh)
            logger._file_path = log_file  # dipakai main() buat nampilin lokasinya
        except Exception as e:
            # kalau path read-only/tidak ke-mount, tetap jalan dengan stdout saja (handler stdout
            # sudah terpasang di atas)
            logger.warning("Gagal setup file logging ke %s (%s) — lanjut pakai stdout saja", LOG_DIR, e)

    return logger


log = setup_logging()

HAVE_FFPROBE = False  # diisi di main()


def end_run(status: str):
    """Baris penutup yang gampang di-grep: 'END RUN ... status=OK' vs 'status=FAILED'."""
    log.info("=== END RUN run_id=%s env=%s host=%s status=%s ===", RUN_ID, RUN_ENV, HOST_ID, status)


# ------------------ Utils ------------------
def which(cmd: str) -> str | None:
    from shutil import which as _which
    return _which(cmd)


def run_cmd(cmd_list, check=True):
    log.debug("CMD: %s", " ".join(shlex.quote(str(c)) for c in cmd_list))
    return sp.run(cmd_list, check=check, stdout=sp.PIPE, stderr=sp.STDOUT, text=True)


def ensure_dirs():
    for d in (TMP_GSM_DIR, OUT_WAV_DIR):
        d.mkdir(parents=True, exist_ok=True)
        log.info("Direktori siap: %s", d)


def mask_dsn(dsn: str) -> str:
    return re.sub(r'://([^:]+):([^@]+)@', r'://\1:****@', dsn)


def file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return -1


def probe_duration_seconds(path: Path) -> float | None:
    """Durasi audio (detik) via ffprobe, atau None jika gagal dibaca / ffprobe tidak ada."""
    if not HAVE_FFPROBE:
        return None
    try:
        cmd = ["ffprobe", "-v", "error", "-show_entries", "format=duration",
               "-of", "default=noprint_wrappers=1:nokey=1", str(path)]
        r = sp.run(cmd, stdout=sp.PIPE, stderr=sp.STDOUT, text=True, check=True)
        return float(r.stdout.strip())
    except Exception as e:
        log.warning("ffprobe gagal baca durasi %s: %s", path, e)
        return None


def validate_audio(path: Path) -> tuple[bool, int, float | None]:
    """
    Cek apakah file audio layak dianggap 'berhasil'.
    Return (is_valid, size_bytes, duration_seconds_or_None).
    Kalau ffprobe tidak ada di sistem, validasi jatuh ke size>0 saja (lebih lemah,
    makanya pasang ffprobe kalau mau deteksi file 'ada tapi isinya diam/rusak').
    """
    sz = file_size(path)
    if sz <= 0:
        return False, sz, None
    if not HAVE_FFPROBE:
        return True, sz, None
    dur = probe_duration_seconds(path)
    ok = dur is not None and dur >= MIN_AUDIO_DURATION_SEC
    return ok, sz, dur


def fmt_dur(dur: float | None) -> str:
    return f"{dur:.2f}s" if dur is not None else "unknown(ffprobe n/a)"


# ------------------ SCP --------------------



def _get_usable_ssh_key(src_key: pathlib.Path, tiket_id: str) -> pathlib.Path | None:
    """
    Pastikan SSH key siap pakai dengan permission 0600.
    Jika berada di read-only volume (Kubernetes Secret), salin ke /tmp terlebih dahulu.
    """
    if not src_key.exists():
        log.error("[tiket=%s] SSH key tidak ditemukan: %s (set env SSH_KEY)", tiket_id, src_key)
        return None

    # Cek apakah permission sudah 0600 (misal dari Kubernetes defaultMode: 0600)
    current_mode = stat.S_IMODE(src_key.stat().st_mode)
    if current_mode == 0o600:
        return src_key

    # Coba ubah permission langsung jika filesystem writable
    try:
        os.chmod(src_key, 0o600)
        return src_key
    except OSError:
        # Fallback untuk Kubernetes Read-Only Secret mount: salin ke /tmp
        tmp_key = pathlib.Path(tempfile.gettempdir()) / f"vtt_{src_key.name}"
        try:
            if not tmp_key.exists() or stat.S_IMODE(tmp_key.stat().st_mode) != 0o600:
                shutil.copyfile(src_key, tmp_key)
                os.chmod(tmp_key, 0o600)
            return tmp_key
        except Exception as e:
            log.error("[tiket=%s] Gagal menyiapkan salinan SSH key di %s: %s", tiket_id, tmp_key, e)
            return None


def scp_gsm(remote_path: str, local_path: pathlib.Path, tiket_id: str) -> bool:
    """Tarik .gsm dari remote (10.155.32.15) ke recording_gsm (Kube-ready)."""
    usable_key = _get_usable_ssh_key(SSH_KEY_PATH, tiket_id)
    if not usable_key:
        return False

    local_path.parent.mkdir(parents=True, exist_ok=True)

    for attempt in range(1, SCP_RETRIES + 2):
        try:
            cmd = [
                "scp",
                "-i", str(usable_key),
                "-o", "BatchMode=yes",
                "-o", "StrictHostKeyChecking=no",
                "-o", "UserKnownHostsFile=/dev/null",
                "-o", "ConnectTimeout=15",
                "-o", "ServerAliveInterval=10",
                "-o", "ServerAliveCountMax=3",
                f"{REMOTE_USER}@{REMOTE_HOST}:{remote_path}",
                str(local_path),
            ]
            log.info(
                "[tiket=%s] SCP attempt %d/%d: %s@%s:%s -> %s (key=%s)",
                tiket_id, attempt, SCP_RETRIES + 1, REMOTE_USER, REMOTE_HOST,
                remote_path, local_path, usable_key
            )
            t0 = time.time()
            r = run_cmd(cmd, check=True)
            elapsed = time.time() - t0
            log.debug("[tiket=%s] scp out:\n%s", tiket_id, r.stdout)

            sz = file_size(local_path)
            if sz <= 0:
                log.error(
                    "[tiket=%s] SCP exit 0 TAPI FILE HASIL KOSONG/TIDAK ADA (size=%s) di %s "
                    "— kemungkinan file remote kosong/rusak, atau file_path di DB salah/sudah dipindah",
                    tiket_id, sz, local_path,
                )
                try:
                    local_path.unlink(missing_ok=True)
                except Exception:
                    pass
            else:
                log.info(
                    "[tiket=%s] SCP OK dalam %.2fs, size=%d bytes -> %s",
                    tiket_id, elapsed, sz, local_path
                )
                return True
        except sp.CalledProcessError as e:
            err_msg = (e.stderr or e.stdout or "").strip()
            log.warning(
                "[tiket=%s] SCP gagal (attempt %d/%d): exit=%s | detail=%s",
                tiket_id, attempt, SCP_RETRIES + 1, e.returncode, err_msg
            )
        time.sleep(1.2 * attempt)

    log.error(
        "[tiket=%s] SCP gagal setelah %d percobaan, remote_path=%s",
        tiket_id, SCP_RETRIES + 1, remote_path
    )
    return False
# def scp_gsm(remote_path: str, local_path: pathlib.Path, tiket_id: str) -> bool:
#     """Tarik .gsm dari remote (10.155.32.15) ke recording_gsm."""
#     if not SSH_KEY_PATH.exists():
#         log.error("[tiket=%s] SSH key tidak ditemukan: %s (set env SSH_KEY)", tiket_id, SSH_KEY_PATH)
#         return False
#     try:
#         os.chmod(SSH_KEY_PATH, 0o600)  # pastikan permission aman
#     except Exception as e:
#         log.warning("[tiket=%s] Gagal chmod 600 pada key %s: %s", tiket_id, SSH_KEY_PATH, e)

#     local_path.parent.mkdir(parents=True, exist_ok=True)

#     for attempt in range(1, SCP_RETRIES + 2):
#         try:
#             cmd = [
#                 "scp",
#                 "-i", str(SSH_KEY_PATH),
#                 "-o", "BatchMode=yes",
#                 "-o", "StrictHostKeyChecking=no",
#                 f"{REMOTE_USER}@{REMOTE_HOST}:{remote_path}",
#                 str(local_path),
#             ]
#             log.info("[tiket=%s] SCP attempt %d/%d: %s@%s:%s -> %s (key=%s)",
#                       tiket_id, attempt, SCP_RETRIES + 1, REMOTE_USER, REMOTE_HOST,
#                       remote_path, local_path, SSH_KEY_PATH)
#             t0 = time.time()
#             r = run_cmd(cmd, check=True)
#             elapsed = time.time() - t0
#             log.debug("[tiket=%s] scp out:\n%s", tiket_id, r.stdout)

#             sz = file_size(local_path)
#             if sz <= 0:
#                 log.error(
#                     "[tiket=%s] SCP exit 0 TAPI FILE HASIL KOSONG/TIDAK ADA (size=%s) di %s "
#                     "— kemungkinan file remote kosong/rusak, atau file_path di DB salah/sudah dipindah",
#                     tiket_id, sz, local_path,
#                 )
#                 try:
#                     local_path.unlink(missing_ok=True)
#                 except Exception:
#                     pass
#                 # lanjut ke attempt berikutnya, bukan langsung return True
#             else:
#                 log.info("[tiket=%s] SCP OK dalam %.2fs, size=%d bytes -> %s",
#                           tiket_id, elapsed, sz, local_path)
#                 return True
#         except sp.CalledProcessError as e:
#             log.warning("[tiket=%s] SCP gagal (attempt %d/%d): %s\nOUTPUT:\n%s",
#                         tiket_id, attempt, SCP_RETRIES + 1, e, e.stdout)
#         time.sleep(1.2 * attempt)

#     log.error("[tiket=%s] SCP gagal setelah %d percobaan, remote_path=%s",
#                tiket_id, SCP_RETRIES + 1, remote_path)
#     return False


# ------------- Convert & Move --------------
def convert_in_place_then_move(local_gsm: pathlib.Path, tiket_id: str) -> tuple[bool, str]:
    """
    Convert DI recording_gsm → .tmp.wav, lalu move ke ~/recording/{tiket_id}.wav,
    lalu hapus .gsm (opsional).

    Return (ok, reason_code). reason_code dipakai main() untuk ringkasan run:
      converted, skipped_valid, failed_missing_gsm, failed_empty_gsm,
      failed_invalid_existing_wav, failed_ffmpeg, failed_empty_output, failed_move
    """
    if not local_gsm.exists():
        log.error("[tiket=%s] GSM tidak ditemukan: %s", tiket_id, local_gsm)
        return False, "failed_missing_gsm"

    gsm_size = file_size(local_gsm)
    log.info("[tiket=%s] GSM siap dikonversi: %s (size=%d bytes)", tiket_id, local_gsm, gsm_size)
    if gsm_size <= 0:
        log.error("[tiket=%s] GSM sumber 0 byte, skip konversi: %s", tiket_id, local_gsm)
        return False, "failed_empty_gsm"

    tmp_wav = TMP_GSM_DIR / f".{tiket_id}.tmp.wav"
    final_wav = OUT_WAV_DIR / f"{tiket_id}.wav"

    # Idempotensi: kalau WAV final sudah ada, JANGAN langsung skip+sukses.
    # Validasi dulu — file sisa run gagal sebelumnya (0 byte / durasi 0) adalah
    # penyebab paling umum dari "status succeeded tapi audio kosong".
    if final_wav.exists():
        ok, sz, dur = validate_audio(final_wav)
        if ok:
            log.info("[tiket=%s] SKIP konversi, WAV final sudah valid: %s (size=%d bytes, durasi=%s)",
                      tiket_id, final_wav, sz, fmt_dur(dur))
            if DELETE_GSM_AFTER_SUCCESS and local_gsm.exists():
                try:
                    local_gsm.unlink()
                    log.info("[tiket=%s] Hapus GSM sisa (WAV sudah ada & valid): %s", tiket_id, local_gsm)
                except Exception as e:
                    log.warning("[tiket=%s] Gagal hapus GSM %s: %s", tiket_id, local_gsm, e)
            return True, "skipped_valid"
        else:
            log.warning(
                "[tiket=%s] WAV final ADA TAPI TIDAK VALID (size=%d bytes, durasi=%s) — "
                "INI KEMUNGKINAN BESAR PENYEBAB 'succeeded tapi tidak ada audio ke VTT'. "
                "Menghapus & mengulang konversi dari GSM: %s",
                tiket_id, sz, fmt_dur(dur), final_wav,
            )
            try:
                final_wav.unlink()
            except Exception as e:
                log.error("[tiket=%s] Gagal hapus WAV invalid %s: %s", tiket_id, final_wav, e)
                return False, "failed_invalid_existing_wav"

    # 1) Convert di recording_gsm
    conv_ok = False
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
            log.info("[tiket=%s] ffmpeg attempt %d/%d untuk %s",
                      tiket_id, attempt, FFMPEG_RETRIES + 1, local_gsm.name)
            t0 = time.time()
            r = run_cmd(cmd, check=True)
            elapsed = time.time() - t0
            log.debug("[tiket=%s] ffmpeg out:\n%s", tiket_id, r.stdout)

            ok, sz, dur = validate_audio(tmp_wav)
            log.info("[tiket=%s] ffmpeg selesai dalam %.2fs -> %s (size=%d bytes, durasi=%s)",
                      tiket_id, elapsed, tmp_wav, sz, fmt_dur(dur))
            if not ok:
                log.error(
                    "[tiket=%s] ffmpeg exit 0 TAPI OUTPUT KOSONG/TERLALU PENDEK (size=%d, durasi=%s) "
                    "— GSM sumber kemungkinan corrupt/silence/kepotong: %s",
                    tiket_id, sz, fmt_dur(dur), local_gsm,
                )
                tmp_wav.unlink(missing_ok=True)
                if attempt == FFMPEG_RETRIES + 1:
                    return False, "failed_empty_output"
                time.sleep(1.0 * attempt)
                continue

            conv_ok = True
            break
        except sp.CalledProcessError as e:
            log.warning("[tiket=%s] ffmpeg gagal (attempt %d/%d) untuk %s: %s\nOUTPUT:\n%s",
                        tiket_id, attempt, FFMPEG_RETRIES + 1, local_gsm, e, e.stdout)
            tmp_wav.unlink(missing_ok=True)
            if attempt == FFMPEG_RETRIES + 1:
                return False, "failed_ffmpeg"
            time.sleep(1.0 * attempt)

    if not conv_ok:
        return False, "failed_ffmpeg"

    # 2) Move (rename) ke ~/recording/{tiket_id}.wav
    try:
        tmp_wav.replace(final_wav)
        log.info("[tiket=%s] OK: %s -> %s", tiket_id, local_gsm.name, final_wav)
    except Exception as e:
        log.error("[tiket=%s] Gagal move %s -> %s: %s", tiket_id, tmp_wav, final_wav, e)
        tmp_wav.unlink(missing_ok=True)
        return False, "failed_move"

    # 3) Hapus GSM sumber (opsional)
    if DELETE_GSM_AFTER_SUCCESS and local_gsm.exists():
        try:
            local_gsm.unlink()
            log.info("[tiket=%s] Hapus GSM: %s", tiket_id, local_gsm)
        except Exception as e:
            log.warning("[tiket=%s] Gagal hapus GSM %s: %s", tiket_id, local_gsm, e)

    final_sz = file_size(final_wav)
    final_dur = probe_duration_seconds(final_wav)
    log.info(
        "[tiket=%s] READY-FOR-VTT: %s (size=%d bytes, durasi=%s) — file valid & siap. "
        "CATATAN: script ini TIDAK mengirim ke VTT secara langsung, hanya menyiapkan file "
        "+ update status_data. Pengambilan oleh worker/consumer VTT terjadi di proses lain.",
        tiket_id, final_wav, final_sz, fmt_dur(final_dur),
    )

    return True, "converted"


# ------------- Update Status DB -------------
def mark_success(conn, tiket_id: str):
    """Update status_data='succeeded' untuk tiket_id tertentu."""
    log.info("[tiket=%s] UPDATE status_data mulai", tiket_id)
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
            rowcount = cur.rowcount
        conn.commit()
        if rowcount == 0:
            log.warning(
                "[tiket=%s] UPDATE status_data='succeeded' TIDAK MENGENAI BARIS APAPUN (rowcount=0) "
                "— cek apakah tiket_id di tabel cocok tipe/format-nya (mis. whitespace, tipe kolom)",
                tiket_id,
            )
        else:
            log.info("[tiket=%s] UPDATE sukses (rowcount=%d): status_data='succeeded'", tiket_id, rowcount)
    except Exception as e:
        conn.rollback()
        log.warning("[tiket=%s] Gagal UPDATE status_data: %s", tiket_id, e)


# ---------------- Per Row -----------------
def process_row(conn, tiket_id: str, file_path: str, stats: Counter):
    t_start = time.time()
    if not tiket_id or not file_path:
        log.warning("Skip baris invalid: tiket_id=%r file_path=%r", tiket_id, file_path)
        stats["invalid_row"] += 1
        return

    log.info("[tiket=%s] START, file_path=%s", tiket_id, file_path)

    src_basename = os.path.basename(file_path.strip())
    local_gsm = TMP_GSM_DIR / src_basename

    if not local_gsm.exists():
        if USE_SCP:
            log.info("[tiket=%s] GSM belum ada lokal, SCP dari %s:%s", tiket_id, REMOTE_HOST, file_path)
            if not scp_gsm(file_path, local_gsm, tiket_id):
                log.error("[tiket=%s] Gagal SCP -> baris TIDAK ditandai succeeded (akan dicoba lagi run berikutnya, "
                          "karena WHERE clause query mem-filter status_data != 'succeeded')", tiket_id)
                stats["failed_scp"] += 1
                return
        else:
            log.error("[tiket=%s] GSM lokal tidak ada & USE_SCP=0: %s", tiket_id, local_gsm)
            stats["failed_scp_disabled"] += 1
            return
    else:
        log.info("[tiket=%s] GSM sudah ada lokal (size=%d bytes), skip SCP: %s",
                  tiket_id, file_size(local_gsm), local_gsm)

    ok, reason = convert_in_place_then_move(local_gsm, tiket_id)
    stats[reason] += 1

    if ok:
        mark_success(conn, tiket_id)
    else:
        log.error(
            "[tiket=%s] TIDAK ditandai succeeded (reason=%s) — baris ini akan otomatis dicoba lagi run berikutnya",
            tiket_id, reason,
        )

    log.info("[tiket=%s] SELESAI dalam %.2fs, ok=%s, reason=%s", tiket_id, time.time() - t_start, ok, reason)


# ----------------- Main -------------------
def main():
    global HAVE_FFPROBE

    log_file = getattr(log, "_file_path", None)
    log.info("=== START RUN run_id=%s env=%s host=%s pid=%s log_file=%s ===",
              RUN_ID, RUN_ENV, HOST_ID, os.getpid(), log_file or "(disabled)")

    if not which("ffmpeg"):
        log.error("'ffmpeg' tidak ditemukan. Install: sudo apt-get install -y ffmpeg")
        end_run("FAILED")
        sys.exit(2)
    if USE_SCP and not which("scp"):
        log.error("'scp' tidak ditemukan. Install: sudo apt-get install -y openssh-client")
        end_run("FAILED")
        sys.exit(2)

    HAVE_FFPROBE = which("ffprobe") is not None
    if not HAVE_FFPROBE:
        log.warning(
            "'ffprobe' tidak ditemukan — validasi durasi audio DIMATIKAN, hanya cek size>0. "
            "Install (biasanya satu paket dengan ffmpeg) untuk deteksi WAV 'ada tapi diam/rusak'."
        )

    log.info("Config: TMP_GSM_DIR=%s OUT_WAV_DIR=%s WAV_SR=%d WAV_AC=%d MIN_AUDIO_DURATION_SEC=%.2f",
              TMP_GSM_DIR, OUT_WAV_DIR, WAV_SR, WAV_AC, MIN_AUDIO_DURATION_SEC)

    t_run = time.time()
    ensure_dirs()

    log.info("Connect DB: %s", mask_dsn(DB_DSN))
    try:
        conn = psycopg2.connect(DB_DSN)
    except Exception as e:
        log.error("Gagal konek DB: %s", e)
        end_run("FAILED")
        sys.exit(2)
    log.info("Koneksi DB OK")

    q = SQL_QUERY if ROW_LIMIT == 0 else f"SELECT * FROM ({SQL_QUERY}) t LIMIT {ROW_LIMIT}"
    log.info("Query:\n%s", q.strip())

    t_query = time.time()
    with conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(q)
        rows = cur.fetchall()

    log.info("Total baris diambil: %d (durasi query=%.2fs)", len(rows), time.time() - t_query)
    if not rows:
        log.info("Tidak ada baris yang perlu diproses")

    stats: Counter = Counter()
    for row_no, r in enumerate(rows, 1):
        tiket_id = (str(r.get("tiket_id")) if r.get("tiket_id") is not None else "").strip()
        file_path = (str(r.get("file_path")) if r.get("file_path") is not None else "").strip()
        log.info("Progress: baris %d/%d (tiket=%s)", row_no, len(rows), tiket_id)
        try:
            process_row(conn, tiket_id, file_path, stats)
        except Exception as e:
            log.exception("[tiket=%s] Exception tak tertangani, file_path=%r: %s", tiket_id, file_path, e)
            stats["unhandled_exception"] += 1

    log.info("=== RINGKASAN RUN ===")
    log.info("Total baris    : %d", len(rows))
    for k in sorted(stats):
        log.info("  %-28s: %d", k, stats[k])
    n_ready = stats.get("converted", 0) + stats.get("skipped_valid", 0)
    n_failed = len(rows) - n_ready - stats.get("invalid_row", 0)
    log.info("Siap untuk VTT : %d / %d", n_ready, len(rows))
    log.info("Gagal          : %d / %d", n_failed, len(rows))
    log.info("Selesai. Total durasi=%.1fs", time.time() - t_run)
    try:
        conn.close()
        log.info("Koneksi DB ditutup")
    except Exception as e:
        log.warning("Gagal menutup koneksi DB: %s", e)

    if len(rows) > 0 and n_ready == 0:
        log.error(
            "GAGAL TOTAL: 0 dari %d baris berhasil diproses (cek log 'failed_scp' di atas — "
            "kemungkinan SSH key tidak ada/salah path di environment ini, atau network ke %s "
            "diblokir). Exit code diset 1 SUPAYA job orchestrator TIDAK melaporkan ini sebagai "
            "sukses, walau tidak ada exception yang di-raise Python.",
            len(rows), REMOTE_HOST,
        )
        end_run("FAILED")
        sys.exit(1)

    end_run("OK")


if __name__ == "__main__":
    main()