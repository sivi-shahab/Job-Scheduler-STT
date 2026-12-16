"""JOB-3 mundur beberapa tanggal, slot terlewat, dan laporan ke App B.

Semua HTTP lewat FakeHTTP (pengganti modul ``requests`` di scheduler_jobs);
tidak ada akses jaringan.
"""
import json
import os
import shutil
import subprocess
import sys
import threading
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

import env_config
import scheduler_jobs

from conftest import BASE_ENV, REPO_DIR

TZ = scheduler_jobs.TZ
REAL_NOW = scheduler_jobs._now  # sebelum fixture menggantinya dengan jam tetap
NOW = datetime(2026, 12, 16, 10, 35, tzinfo=TZ)
REPORT_KEYS = {
    "slot", "started_at", "finished_at", "load_dates", "ok_groups", "fail_groups",
    "dup_groups", "skip_items", "missed_slots", "list_errors", "groups",
}
GROUP_KEYS = {"ticket_id", "load_date", "outcome", "tiket_ids_gagal", "error"}


# ----------------------------------------------------------------------
# Pengganti HTTP
# ----------------------------------------------------------------------
class FakeResponse:
    def __init__(self, status_code=200, json_data=None, content=b"", text=None):
        self.status_code = status_code
        self._json = json_data
        self.content = content
        if text is None:
            text = json.dumps(json_data) if json_data is not None else ""
        self.text = text

    def json(self):
        if self._json is None:
            raise ValueError("bukan JSON")
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} Error", response=self)

    def iter_content(self, chunk_size=1):
        if self.content:
            yield self.content


class FakeHTTP:
    """Routing per URL ke App A (daftar, warm), :8010 (download), App B (login,
    cek duplikat, upload, laporan). Semua panggilan dicatat di ``calls``."""

    def __init__(self, sj):
        self.sj = sj
        self.calls = []
        self.lists = {}            # load_date -> [item] | status HTTP | Exception
        self.download_fail = {}    # tiket_id -> status HTTP | Exception
        self.existing = {}         # id -> [filename] yang sudah ada di App B
        self.upload_status = {}    # id (prefix nama file) -> status HTTP
        self.report_replies = []   # antrean balasan laporan: status | Exception
        self.logins = 0
        self._lock = threading.Lock()

    def _record(self, method, url, kwargs):
        with self._lock:
            self.calls.append((method, url, kwargs))

    def get(self, url, **kwargs):
        self._record("GET", url, kwargs)
        sj = self.sj
        if url.startswith(sj.RECORDING_API_URL):
            load_date = parse_qs(urlsplit(url).query)["load_date"][0]
            reply = self.lists.get(load_date, [])
            if isinstance(reply, Exception):
                raise reply
            if isinstance(reply, int):
                return FakeResponse(reply, text="error")
            return FakeResponse(200, {
                "load_date": load_date, "context": "cashline",
                "count": len(reply), "items": reply,
            })
        if url.startswith(sj.DOWNLOAD_BASE_URL + "/"):
            tiket_id = url.rsplit("/", 1)[1]
            fail = self.download_fail.get(tiket_id)
            if isinstance(fail, Exception):
                raise fail
            if fail:
                return FakeResponse(fail)
            return FakeResponse(200, content=b"%PDF-1.4 " + tiket_id.encode())
        if url == sj.LIST_TRANSCRIPTS_URL:
            files = self.existing.get(kwargs["params"]["ticket_id"], [])
            return FakeResponse(200, {"items": [{"filename": f, "status": "done"} for f in files]})
        if url.startswith((sj.CASHLINE_NTB_API_BASE, sj.NTB_EKSTERNAL_API_BASE)):
            return FakeResponse(200, {})
        raise AssertionError(f"GET tak terduga: {url}")

    def post(self, url, **kwargs):
        self._record("POST", url, kwargs)
        sj = self.sj
        if url == sj.APPB_LOGIN_URL:
            self.logins += 1
            return FakeResponse(200, {"access_token": f"tok-{self.logins}"})
        if url == sj.UPLOAD_API_URL:
            names = [f[1][0] for f in kwargs["files"]]
            status = self.upload_status.get(names[0].split("_", 1)[0], 200)
            return FakeResponse(status, {"ok": status < 400}, text=f"status {status}")
        if url == sj.INTAKE_REPORT_URL:
            reply = self.report_replies.pop(0) if self.report_replies else 200
            if isinstance(reply, Exception):
                raise reply
            return FakeResponse(reply, {"ok": reply < 400}, text=f"status {reply}")
        raise AssertionError(f"POST tak terduga: {url}")

    # --- bantu assert ---
    def list_dates(self):
        return [
            parse_qs(urlsplit(u).query)["load_date"][0]
            for m, u, _ in self.calls if m == "GET" and u.startswith(self.sj.RECORDING_API_URL)
        ]

    def uploads(self):
        return [
            sorted(f[1][0] for f in kw["files"])
            for m, u, kw in self.calls if m == "POST" and u == self.sj.UPLOAD_API_URL
        ]

    def reports(self):
        return [kw for m, u, kw in self.calls if m == "POST" and u == self.sj.INTAKE_REPORT_URL]


def item(id_, tiket_id, campaign="CashLine NTB"):
    return {"id": id_, "tiket_id": tiket_id, "campaign": campaign}


# ----------------------------------------------------------------------
# Fixture
# ----------------------------------------------------------------------
@pytest.fixture
def sj(monkeypatch, tmp_path, caplog):
    """scheduler_jobs dengan state modul bersih, jam tetap, folder di tmp_path."""
    mod = scheduler_jobs
    monkeypatch.setattr(mod, "_appb_token", None)
    monkeypatch.setattr(mod, "_missed_slots", [])
    monkeypatch.setattr(mod, "_slot_check_from", {})
    monkeypatch.setattr(mod, "_handled_slots", {n: set() for n in mod.JOB_SCHEDULE})
    monkeypatch.setattr(mod, "STATE_FILES", {n: tmp_path / f".{n}_last_slot" for n in mod.JOB_SCHEDULE})
    monkeypatch.setattr(mod, "LOCK_DIR", tmp_path)
    monkeypatch.setattr(mod, "PDF_WORK_DIR", tmp_path / "pdf")
    monkeypatch.setattr(mod, "JOB3_LOOKBACK_DAYS", 3)
    monkeypatch.setattr(mod, "JOB3_INCLUDE_TODAY", False)
    monkeypatch.setattr(mod, "INTAKE_REPORT_URL", "http://app-b.test/pipeline/intake_report")
    monkeypatch.setattr(mod, "_now", lambda: NOW)
    mod.log.addHandler(caplog.handler)
    yield mod
    mod.log.removeHandler(caplog.handler)


@pytest.fixture
def http(sj, monkeypatch):
    fake = FakeHTTP(sj)
    monkeypatch.setattr(sj, "requests", fake)
    return fake


def messages(caplog, level=None):
    return [r.getMessage() for r in caplog.records if level is None or r.levelname == level]


# ----------------------------------------------------------------------
# URL & tanggal
# ----------------------------------------------------------------------
@pytest.mark.parametrize("url, expected", [
    ("http://a:8002/recording/tms-cashline",
     "http://a:8002/recording/tms-cashline?load_date=2026-12-15"),
    ("http://a:8002/recording/tms-cashline?context=cashline",
     "http://a:8002/recording/tms-cashline?context=cashline&load_date=2026-12-15"),
    ("http://a:8002/recording/tms-cashline?",
     "http://a:8002/recording/tms-cashline?load_date=2026-12-15"),
    ("http://a:8002/recording/tms-cashline?load_date=2026-01-01&context=x",
     "http://a:8002/recording/tms-cashline?context=x&load_date=2026-12-15"),
])
def test_url_with_load_date(sj, url, expected):
    assert sj._url_with_load_date(url, "2026-12-15") == expected


def test_load_dates_lookback(sj, monkeypatch):
    assert sj._job3_load_dates() == ["2026-12-15", "2026-12-14", "2026-12-13"]

    monkeypatch.setattr(sj, "JOB3_INCLUDE_TODAY", True)
    assert sj._job3_load_dates() == ["2026-12-16", "2026-12-15", "2026-12-14", "2026-12-13"]

    monkeypatch.setattr(sj, "JOB3_INCLUDE_TODAY", False)
    monkeypatch.setattr(sj, "JOB3_LOOKBACK_DAYS", 1)
    assert sj._job3_load_dates() == ["2026-12-15"]

    monkeypatch.setattr(sj, "JOB3_LOOKBACK_DAYS", 3)
    monkeypatch.setattr(sj, "_now", lambda: datetime(2027, 1, 1, 5, 0, tzinfo=TZ))
    assert sj._job3_load_dates() == ["2026-12-31", "2026-12-30", "2026-12-29"]


def test_load_dates_use_scheduler_timezone(sj, monkeypatch):
    """01.30 WIB tgl 16 = 18.30 UTC tgl 15: H-1 harus 15 (WIB), bukan 14 (UTC)."""
    instant = datetime(2026, 12, 15, 18, 30, tzinfo=timezone.utc)

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return instant.astimezone(tz) if tz else instant.replace(tzinfo=None)

    monkeypatch.setattr(sj, "_now", REAL_NOW)  # _now asli, memakai datetime yang dibekukan
    monkeypatch.setattr(sj, "datetime", FrozenDatetime)
    assert sj._job3_load_dates() == ["2026-12-15", "2026-12-14", "2026-12-13"]


# ----------------------------------------------------------------------
# Gabung grup lintas tanggal
# ----------------------------------------------------------------------
def test_merge_groups_union_dedup_and_first_date(sj):
    groups, dates = {}, {}
    day1 = {"A": [item("A", "A_1"), item("A", "A_2")], "B": [item("B", "B_1")]}
    day2 = {"A": [item("A", "A_2"), item("A", "A_3")], "C": [item("C", "C_1")]}

    assert sj._merge_groups(groups, dates, day1, "2026-12-15") == 2
    assert sj._merge_groups(groups, dates, day2, "2026-12-14") == 1

    assert [it["tiket_id"] for it in groups["A"]] == ["A_1", "A_2", "A_3"]
    assert list(groups) == ["A", "B", "C"]
    assert dates == {"A": "2026-12-15", "B": "2026-12-15", "C": "2026-12-14"}


def test_run_job3_fetches_each_date_and_merges(sj, http):
    http.lists = {
        "2026-12-15": [item("A", "A_1"), item("B", "B_1"), item("X", "X_1", campaign="Lain")],
        "2026-12-14": [item("A", "A_1"), item("A", "A_2"), item("D", "D_1")],
        "2026-12-13": [item("D", "D_1"), item("E", "E_1")],
    }
    http.existing = {"E": ["E_1.pdf"]}  # E sudah lengkap di App B -> dup

    assert sj.run_job3() is True

    assert http.list_dates() == ["2026-12-15", "2026-12-14", "2026-12-13"]
    # satu upload per id, isi = gabungan semua tanggal tanpa dobel
    assert http.uploads() == [["A_1.pdf", "A_2.pdf"], ["B_1.pdf"], ["D_1.pdf"]]
    report = http.reports()[0]["json"]
    assert report["load_dates"] == ["2026-12-15", "2026-12-14", "2026-12-13"]
    assert (report["ok_groups"], report["fail_groups"], report["dup_groups"]) == (3, 0, 1)
    assert report["skip_items"] == 1


def test_run_job3_logs_per_date_counts(sj, http, caplog):
    http.lists = {
        "2026-12-15": [item("A", "A_1"), item("B", "B_1")],
        "2026-12-14": [item("A", "A_2")],
        "2026-12-13": [],
    }
    sj.run_job3()
    info = messages(caplog, "INFO")
    assert any("load_date=2026-12-15: 2 item" in m and "-> 2 grup id (2 id baru)" in m for m in info)
    assert any("load_date=2026-12-14: 1 item" in m and "-> 1 grup id (0 id baru)" in m for m in info)
    assert any("load_date=2026-12-13: 0 item" in m for m in info)


def test_one_date_failing_does_not_stop_others(sj, http, caplog):
    http.lists = {
        "2026-12-15": [item("A", "A_1")],
        "2026-12-14": requests.ConnectionError("App A mati"),
        "2026-12-13": 500,
    }
    assert sj.run_job3() is False  # ada tanggal gagal

    assert http.list_dates() == ["2026-12-15", "2026-12-14", "2026-12-13"]
    assert http.uploads() == [["A_1.pdf"]]
    errors = messages(caplog, "ERROR")
    assert any("load_date=2026-12-14" in m and "App A mati" in m for m in errors)
    assert any("load_date=2026-12-13" in m for m in errors)
    report = http.reports()[0]["json"]
    assert report["load_dates"] == ["2026-12-15"]
    assert report["ok_groups"] == 1


def test_first_date_failing_still_processes_older_dates(sj, http):
    http.lists = {"2026-12-15": 503, "2026-12-14": [item("B", "B_1")], "2026-12-13": []}
    assert sj.run_job3() is False
    assert http.uploads() == [["B_1.pdf"]]


def test_lookback_one_matches_old_behaviour(sj, http, monkeypatch):
    monkeypatch.setattr(sj, "JOB3_LOOKBACK_DAYS", 1)
    http.lists = {"2026-12-15": [item("A", "A_1"), item("A", "A_2")]}
    assert sj.run_job3() is True
    assert http.list_dates() == ["2026-12-15"]  # hanya H-1, satu kali
    assert http.uploads() == [["A_1.pdf", "A_2.pdf"]]

    http.calls.clear()
    http.lists = {"2026-12-15": 500}
    assert sj.run_job3() is False  # daftar gagal -> False, tidak ada download/upload
    assert http.list_dates() == ["2026-12-15"]
    assert http.uploads() == []
    assert not [u for m, u, _ in http.calls if u.startswith(sj.DOWNLOAD_BASE_URL)]


# ----------------------------------------------------------------------
# Hasil per grup
# ----------------------------------------------------------------------
def test_per_group_outcomes(sj, http):
    http.lists = {
        "2026-12-15": [
            item("DL", "DL_1"), item("DL", "DL_2"),
            item("PART", "PART_1"), item("PART", "PART_2"),
            item("OK", "OK_1"),
            item("DUP", "DUP_1"),
            {"id": None, "tiket_id": "NOID_20261215", "campaign": "CashLine NTB"},
        ],
        "2026-12-14": [item("UPF", "UPF_1")],
    }
    http.download_fail = {
        "DL_1": 404, "DL_2": 404, "PART_2": 500,
        "NOID_20261215": requests.ConnectionError("koneksi putus"),
    }
    http.existing = {"DUP": ["DUP_1.pdf"]}
    http.upload_status = {"UPF": 422}

    assert sj.run_job3() is False

    report = http.reports()[0]["json"]
    assert (report["ok_groups"], report["fail_groups"], report["dup_groups"]) == (2, 3, 1)
    by_id = {g["ticket_id"]: g for g in report["groups"]}
    assert set(by_id) == {"DL", "PART", "UPF", "NOID"}

    assert by_id["DL"] == {
        "ticket_id": "DL", "load_date": "2026-12-15", "outcome": "download_gagal",
        "tiket_ids_gagal": ["DL_1", "DL_2"], "error": "HTTP 404",
    }
    assert by_id["PART"] == {
        "ticket_id": "PART", "load_date": "2026-12-15", "outcome": "upload_sebagian",
        "tiket_ids_gagal": ["PART_2"], "error": "HTTP 500",
    }
    assert by_id["UPF"]["outcome"] == "upload_gagal"
    assert by_id["UPF"]["load_date"] == "2026-12-14"
    assert by_id["UPF"]["tiket_ids_gagal"] == ["UPF_1"]
    assert by_id["UPF"]["error"].startswith("upload_transcript HTTP 422")
    # grup tanpa id: ticket_id = prefix tiket_id (kunci tiket di App B)
    assert by_id["NOID"]["outcome"] == "download_gagal"
    assert by_id["NOID"]["error"] == "koneksi putus"
    # PART tetap diupload dengan file yang ada
    assert ["PART_1.pdf"] in http.uploads()


# ----------------------------------------------------------------------
# Laporan ke App B
# ----------------------------------------------------------------------
def test_report_payload_shape(sj, http):
    http.lists = {"2026-12-15": [item("A", "A_1")], "2026-12-14": [item("B", "B_1")]}
    http.download_fail = {"B_1": 404}
    sj._missed_slots.append({"job": "job3", "slot": "2026-12-16 05:00"})

    assert sj.run_job3(slot="2026-12-16 10:35") is False  # B_1 gagal download

    reports = http.reports()
    assert len(reports) == 1
    kw = reports[0]
    payload = kw["json"]
    json.dumps(payload)  # harus bisa diserialisasi
    assert set(payload) == REPORT_KEYS
    assert payload["slot"] == "10:35"
    assert payload["started_at"] == "2026-12-16T03:35:00+00:00"
    assert payload["finished_at"] == "2026-12-16T03:35:00+00:00"
    assert payload["load_dates"] == ["2026-12-15", "2026-12-14", "2026-12-13"]
    for key in ("ok_groups", "fail_groups", "dup_groups", "skip_items"):
        assert isinstance(payload[key], int)
    assert payload["missed_slots"] == [{"job": "job3", "slot": "2026-12-16 05:00"}]
    assert len(payload["groups"]) == 1 and set(payload["groups"][0]) == GROUP_KEYS
    assert kw["headers"] == {"Authorization": "Bearer tok-1"}
    assert kw["timeout"] <= 10
    # terkirim -> slot terlewat dihapus dari memori
    assert sj._missed_slots == []


def test_report_slot_null_for_manual_run(sj, http):
    sj.run_job3()
    assert http.reports()[0]["json"]["slot"] is None


def test_execute_threads_slot_to_runner(sj, monkeypatch):
    seen = []
    monkeypatch.setitem(sj.JOB_RUNNERS, "job3", lambda slot: seen.append(slot) or True)
    monkeypatch.setattr(sj, "run_job1", lambda: seen.append("job1-tanpa-argumen") or True)

    assert sj._execute("job3", "2026-12-16 10:35") is True
    assert sj._execute("job3", None) is True
    assert sj._execute("job1", "2026-12-16 09:00") is True
    assert seen == ["2026-12-16 10:35", None, "job1-tanpa-argumen"]


def test_report_retries_once_on_401(sj, http):
    http.report_replies = [401, 200]
    report = sj._job3_build_report(None, NOW, NOW, {
        "load_dates": [], "ok_groups": 0, "fail_groups": 0, "dup_groups": 0,
        "skip_items": 0, "groups": [],
    }, [])

    assert sj._job3_send_report(report) is True
    sent = http.reports()
    assert [kw["headers"]["Authorization"] for kw in sent] == ["Bearer tok-1", "Bearer tok-2"]


@pytest.mark.parametrize("reply", [requests.ConnectionError("App B mati"), 500])
def test_send_report_returns_false_without_raising(sj, http, caplog, reply):
    http.report_replies = [reply]
    assert sj._job3_send_report({"groups": [], "missed_slots": []}) is False
    assert any("GAGAL" in m for m in messages(caplog, "WARNING"))


@pytest.mark.parametrize("reply", [
    requests.ConnectionError("App B mati"),
    requests.Timeout("lama"),
    500,
    404,
    401,
])
def test_report_failure_does_not_raise_or_change_result(sj, http, caplog, reply):
    http.lists = {"2026-12-15": [item("A", "A_1")]}
    http.report_replies = [reply, reply]
    sj._missed_slots.append({"job": "job1", "slot": "2026-12-16 09:00"})

    assert sj.run_job3(slot="2026-12-16 10:35") is True

    assert http.reports()  # memang dicoba
    assert any("laporan" in m for m in messages(caplog, "WARNING"))
    # gagal terkirim -> slot terlewat disimpan untuk laporan berikutnya
    assert sj._missed_slots == [{"job": "job1", "slot": "2026-12-16 09:00"}]


def test_report_build_error_does_not_raise(sj, http, caplog, monkeypatch):
    http.lists = {"2026-12-15": [item("A", "A_1")]}

    def boom(*a, **k):
        raise KeyError("rusak")

    monkeypatch.setattr(sj, "_job3_build_report", boom)
    assert sj.run_job3() is True
    assert http.reports() == []
    assert any("laporan ke App B dilewati" in m for m in messages(caplog, "WARNING"))


def test_report_disabled_when_url_empty(sj, http, monkeypatch):
    monkeypatch.setattr(sj, "INTAKE_REPORT_URL", "")
    http.lists = {"2026-12-15": [item("A", "A_1")]}
    sj._missed_slots.append({"job": "job3", "slot": "2026-12-16 05:00"})
    assert sj.run_job3() is True
    assert all("intake_report" not in u for _, u, _ in http.calls)
    assert sj._missed_slots == []  # tidak ada yang mengonsumsi -> tidak ditumpuk


def test_report_sent_even_when_run_crashes(sj, http, monkeypatch):
    monkeypatch.setattr(sj, "_group_items_by_id", lambda items: 1 / 0)
    http.lists = {"2026-12-15": [item("A", "A_1")]}
    with pytest.raises(ZeroDivisionError):
        sj.run_job3()
    assert len(http.reports()) == 1


# ----------------------------------------------------------------------
# Slot terlewat
# ----------------------------------------------------------------------
def at(hh, mm, day=16):
    return datetime(2026, 12, day, hh, mm, tzinfo=TZ)


def test_missed_slot_detection_once_and_only_after_start(sj, monkeypatch, caplog):
    monkeypatch.setitem(sj.JOB_SCHEDULE, "job3", {
        "times": [(5, 0), (10, 35), (12, 30), (13, 0)], "days": set(range(7)),
    })
    monkeypatch.setitem(sj.JOB_SCHEDULE, "job1", {"times": [], "days": set(range(7))})
    sj._start_slot_tracking(at(12, 0))

    assert sj._check_missed_slots("job3", at(12, 44)) == []          # masih dalam grace
    assert sj._check_missed_slots("job3", at(12, 46)) == ["2026-12-16 12:30"]
    assert sj._check_missed_slots("job3", at(12, 50)) == []          # tidak diulang
    sj._mark_slot_done("job3", "2026-12-16 13:00")                    # 13:00 dijalankan
    assert sj._check_missed_slots("job3", at(14, 0)) == []
    assert sj._check_missed_slots("job1", at(14, 0)) == []

    warnings = [m for m in messages(caplog, "WARNING") if "terlewat" in m]
    assert warnings == ["JOB-3: slot 2026-12-16 12:30 terlewat (lewat grace 15 menit)"]
    # 05:00 dan 10:35 (sebelum daemon start) tidak pernah dilaporkan
    assert sj._missed_slots == [{"job": "job3", "slot": "2026-12-16 12:30"}]


def test_missed_slot_not_reported_when_run_by_other_process(sj, monkeypatch):
    monkeypatch.setitem(sj.JOB_SCHEDULE, "job3", {"times": [(12, 30)], "days": set(range(7))})
    sj._start_slot_tracking(at(12, 0))
    sj.STATE_FILES["job3"].write_text("2026-12-16 12:30", encoding="utf-8")
    assert sj._check_missed_slots("job3", at(13, 0)) == []


def test_missed_slot_tracking_off_without_daemon_start(sj):
    assert sj._check_missed_slots("job3", at(23, 0)) == []
    assert sj._missed_slots == []


def test_missed_slot_across_midnight_and_days(sj, monkeypatch):
    # 2026-12-16 = Rabu; job hanya Rabu & Kamis
    monkeypatch.setitem(sj.JOB_SCHEDULE, "job2", {"times": [(0, 5), (23, 50)], "days": {2, 3}})
    sj._start_slot_tracking(at(23, 0))
    assert sj._check_missed_slots("job2", at(0, 30, day=17)) == [
        "2026-12-16 23:50", "2026-12-17 00:05",
    ]


def test_run_tick_logs_slot_missed_while_other_job_runs(sj, monkeypatch, caplog):
    clock = {"now": at(12, 0)}
    monkeypatch.setattr(sj, "_now", lambda: clock["now"])
    monkeypatch.setitem(sj.JOB_SCHEDULE, "job1", {"times": [(12, 20)], "days": set(range(7))})
    monkeypatch.setitem(sj.JOB_SCHEDULE, "job2", {"times": [], "days": set(range(7))})
    monkeypatch.setitem(sj.JOB_SCHEDULE, "job3", {"times": [(12, 30)], "days": set(range(7))})
    ran = []

    def long_job1(slot):
        ran.append(("job1", slot))
        clock["now"] = at(13, 1)  # job1 berjalan 40 menit
        return True

    monkeypatch.setitem(sj.JOB_RUNNERS, "job1", long_job1)
    monkeypatch.setitem(sj.JOB_RUNNERS, "job3", lambda slot: ran.append(("job3", slot)) or True)
    sj._start_slot_tracking(clock["now"])

    clock["now"] = at(12, 21)
    sj._run_tick()
    assert ran == [("job1", "2026-12-16 12:20")]  # job3 12:30 sudah lewat grace

    sj._run_tick()  # 13:01
    clock["now"] = at(13, 5)
    sj._run_tick()

    warnings = [m for m in messages(caplog, "WARNING") if "terlewat" in m]
    assert warnings == ["JOB-3: slot 2026-12-16 12:30 terlewat (lewat grace 15 menit)"]
    assert sj._missed_slots == [{"job": "job3", "slot": "2026-12-16 12:30"}]


# ----------------------------------------------------------------------
# Konfigurasi opsional (env lama tanpa key baru tetap jalan)
# ----------------------------------------------------------------------
def test_env_required_key_missing_exits(monkeypatch):
    monkeypatch.delenv("JOB3_TIDAK_ADA", raising=False)
    with pytest.raises(SystemExit):
        env_config.env("JOB3_TIDAK_ADA")


def test_env_opt_helpers(monkeypatch):
    monkeypatch.delenv("X_OPT", raising=False)
    assert env_config.env_opt("X_OPT") is None
    assert env_config.env_opt("X_OPT", "d") == "d"
    assert env_config.env_opt_int("X_OPT", 3) == 3
    assert env_config.env_opt_bool("X_OPT", False) is False

    monkeypatch.setenv("X_OPT", "")
    assert env_config.env_opt("X_OPT", "d") == ""       # kosong != tidak ada
    assert env_config.env_opt_int("X_OPT", 3) == 3
    assert env_config.env_opt_bool("X_OPT", True) is True

    monkeypatch.setenv("X_OPT", " 5 ")
    assert env_config.env_opt_int("X_OPT", 3) == 5
    for raw, expected in (("true", True), ("1", True), ("yes", True), ("false", False), ("0", False)):
        monkeypatch.setenv("X_OPT", raw)
        assert env_config.env_opt_bool("X_OPT", not expected) is expected

    monkeypatch.setenv("X_OPT", "tiga")
    with pytest.raises(SystemExit):
        env_config.env_opt_int("X_OPT", 3)


@pytest.mark.parametrize("upload_url, expected", [
    ("http://localhost:4000/upload_transcript", "http://localhost:4000/pipeline/intake_report"),
    ("https://appb.example:8443/upload_transcript?x=1#f", "https://appb.example:8443/pipeline/intake_report"),
    ("", ""),
    ("bukan-url", ""),
])
def test_default_intake_report_url(sj, upload_url, expected):
    assert sj._default_intake_report_url(upload_url) == expected


def _import_in_subprocess(tmp_path, extra_env):
    """Import salinan scheduler_jobs di folder tanpa .env, dengan env lama (tanpa key baru)."""
    for name in ("scheduler_jobs.py", "env_config.py"):
        shutil.copy(REPO_DIR / name, tmp_path / name)
    env = dict(BASE_ENV)
    env.update({
        "SCHEDULER_LOG_DIR": str(tmp_path / "logs"),
        "STATE_DIR": str(tmp_path / "state"),
        "LOCK_DIR": str(tmp_path / "lock"),
        "PATH": os.environ.get("PATH", ""),
        "PYTHONDONTWRITEBYTECODE": "1",
    })
    env.update(extra_env)
    code = (
        "import json, scheduler_jobs as s; print(json.dumps("
        "[s.JOB3_LOOKBACK_DAYS, s.JOB3_INCLUDE_TODAY, s.INTAKE_REPORT_URL]))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code], cwd=tmp_path, env=env,
        capture_output=True, text=True, timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


def test_import_without_new_keys_uses_defaults(tmp_path):
    assert _import_in_subprocess(tmp_path, {}) == [
        3, False, "http://app-b.test/pipeline/intake_report",
    ]


def test_import_with_new_keys(tmp_path):
    assert _import_in_subprocess(tmp_path, {
        "JOB3_LOOKBACK_DAYS": "5", "JOB3_INCLUDE_TODAY": "true", "INTAKE_REPORT_URL": "",
    }) == [5, True, ""]


def test_daftar_gagal_dilaporkan_di_list_errors(monkeypatch):
    """Tambahan 16 Desember 2026: kegagalan mengambil daftar App A ikut dilaporkan."""
    import scheduler_jobs as sj
    stats = {"load_dates": ["2026-12-14"], "ok_groups": 0, "fail_groups": 0, "dup_groups": 0,
             "skip_items": 0, "groups": [],
             "list_errors": [{"load_date": "2026-12-15", "error": "HTTP 502"}]}
    now = sj._now()
    rep = sj._job3_build_report(None, now, now, stats, [])
    assert rep["list_errors"] == [{"load_date": "2026-12-15", "error": "HTTP 502"}]
