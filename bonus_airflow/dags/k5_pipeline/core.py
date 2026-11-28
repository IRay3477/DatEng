"""Kode pipeline Kelompok 5, diekspor otomatis dari notebook final oleh tools/export_from_notebook.py.
JANGAN diedit manual: ubah notebook lalu jalankan ekspor ulang."""
import os
from pathlib import Path


def display(obj):
    """Pengganti display() Jupyter: tabel dicetak ke log task Airflow."""
    print(obj.to_string() if hasattr(obj, "to_string") else obj)


BASE_DIR = Path(os.environ.get("K5_BASE_DIR", "/opt/airflow/k5_data"))
BASE_DIR.mkdir(parents=True, exist_ok=True)


# ==================== sel 4: import
import os

import re

import json

import math

import time

import gzip

import shutil

import sqlite3

import requests

import pandas as pd

import numpy as np

import pyarrow as pa

import pyarrow.dataset as ds

from pathlib import Path

from contextlib import closing

from collections import Counter

import hashlib

import importlib.metadata

import platform


# ==================== sel 8: konfigurasi
LOCAL_TZ = "Asia/Makassar"

INGESTION_DATE = "2026-11-26"

SNAPSHOT_DATE = INGESTION_DATE or pd.Timestamp.now(tz=LOCAL_TZ).strftime("%Y-%m-%d")

MIN_YEAR = 2011

CURRENT_YEAR = int(SNAPSHOT_DATE[:4])

CROSSREF_YEARS = list(range(MIN_YEAR, CURRENT_YEAR + 1))

CROSSREF_URL = "https://api.crossref.org/works"

CROSSREF_ROWS_PER_YEAR = 1250

CROSSREF_SAMPLE_SIZE = 100

CROSSREF_EXTRA_REQUESTS = 10

def load_crossref_email():
    """Email polite pool Crossref dibaca dari Colab Secrets (panel 🔑), tidak ditulis di kode."""
    try:
        from google.colab import userdata
        return (userdata.get("CROSSREF_EMAIL") or "").strip()
    except Exception:                                   # di luar Colab / secret belum dibuat / akses belum diizinkan
        return os.environ.get("CROSSREF_EMAIL", "").strip()

CROSSREF_EMAIL = load_crossref_email()

CROSSREF_DELAY = 1.0

DOAJ_CSV_URL = "https://doaj.org/csv"

DOAJ_MIN_ROWS = 20000

DOAJ_PRINT_ISSN_COL = "Journal ISSN (print version)"

DOAJ_ONLINE_ISSN_COL = "Journal EISSN (online version)"

FX_API_URL = "https://open.er-api.com/v6/latest/USD"

FX_MIN_CURRENCIES = 100

HTTP_MAX_RETRIES = 3

ISSN_REGEX = r"^[0-9]{4}-[0-9]{3}[0-9X]$"

RAW_DIR = BASE_DIR / "raw"

STAGING_DIR = BASE_DIR / "staging"

PROCESSED_DIR = BASE_DIR / "processed"

BACKFILL_DIR = BASE_DIR / "processed_backfill"

LOG_DIR = BASE_DIR / "logs"

LOCAL_WORK_DIR = BASE_DIR / "work"

for folder in [RAW_DIR, STAGING_DIR, LOG_DIR]:
    folder.mkdir(parents=True, exist_ok=True)


# ==================== sel 10: helper extract + retry
class IncompleteSnapshotError(RuntimeError):
    """Snapshot raw tidak lengkap → tahap processed tidak boleh dijalankan."""

def raw_snapshot_dir(source, snapshot_date):
    """Folder raw untuk satu sumber pada satu tanggal snapshot."""
    folder = RAW_DIR / source / f"ingestion_date={snapshot_date}"
    folder.mkdir(parents=True, exist_ok=True)
    return folder

def manifest_path(snapshot_date):
    return RAW_DIR / "_manifests" / f"manifest_{snapshot_date}.json"

def snapshot_config(snapshot_date):
    """Daftar tahun & kuota milik SATU snapshot.
    Snapshot yang sudah lengkap → dibaca dari manifest (apa adanya saat diambil).
    Snapshot baru               → dihitung dari tanggal snapshot (bukan tanggal hari ini)."""
    path = manifest_path(snapshot_date)
    if path.exists():
        crossref = json.loads(path.read_text(encoding="utf-8"))["sources"]["crossref"]
        years, quota = [int(y) for y in crossref["years"]], int(crossref["quota_per_year"])
    else:
        years = list(range(MIN_YEAR, int(snapshot_date[:4]) + 1))
        quota = CROSSREF_ROWS_PER_YEAR
    return {"years": years, "quota_per_year": quota, "max_valid_year": max(years)}

class NonRetryableError(RuntimeError):
    """Error permanen (mis. HTTP 400/404): diulang pun hasilnya sama → pipeline langsung berhenti."""

RETRYABLE_STATUS = {429, 500, 502, 503, 504}

ACTIVE_TRACKER = None

def http_get_with_retry(url, params=None, headers=None, timeout=60, label=""):
    """GET dengan retry + exponential backoff (2s, 4s) KHUSUS untuk transient failure.
    Return response (200), None jika transient failure tetap terjadi setelah semua percobaan,
    atau raise NonRetryableError untuk error permanen (4xx selain 429)."""
    for attempt in range(1, HTTP_MAX_RETRIES + 1):
        try:
            response = requests.get(url, params=params, headers=headers, timeout=timeout)
            if response.status_code == 200:
                return response
            if response.status_code not in RETRYABLE_STATUS:
                raise NonRetryableError(
                    f"{label}: HTTP {response.status_code} bukan transient failure → tidak di-retry "
                    f"(cek URL/parameter request).")
            reason = f"{label}: status {response.status_code}"
        except (requests.Timeout, requests.ConnectionError) as error:
            reason = f"{label}: {type(error).__name__}"
        print(f"      ⚠️ {reason} (percobaan {attempt}/{HTTP_MAX_RETRIES})")
        if attempt < HTTP_MAX_RETRIES:
            if ACTIVE_TRACKER is not None:
                ACTIVE_TRACKER.retrying(f"{reason}, percobaan ulang ke-{attempt}")
            time.sleep(CROSSREF_DELAY * 2 ** attempt)
    return None


# ==================== sel 12: aturan 1 snapshot = 1 hari
class SnapshotDateError(ValueError):
    """Snapshot baru hanya boleh diambil pada tanggalnya sendiri (1 snapshot = 1 hari)."""

def today_wita():
    return pd.Timestamp.now(tz=LOCAL_TZ).strftime("%Y-%m-%d")

def assert_extract_allowed(snapshot_date):
    """Opsi A: extract hanya untuk snapshot hari ini (WITA).
    Snapshot lengkap (punya manifest) tidak melewati fungsi ini, jadi rerun/backfill tetap bisa."""
    today = today_wita()
    if snapshot_date != today:
        raise SnapshotDateError(
            f"Extract snapshot {snapshot_date} ditolak: hari ini {today} (WITA). Sumber hanya menyediakan "
            f"kondisi saat ini, jadi data hari ini tidak boleh diberi label tanggal lain. Snapshot yang belum "
            f"lengkap dari hari lain ditinggalkan; jalankan snapshot baru untuk hari ini.")


# ==================== sel 14: extract Crossref
def extract_crossref(snapshot_date):
    """Ambil sampel acak per tahun. Hanya tahun yang kuotanya lengkap yang disimpan sebagai file final."""
    if not CROSSREF_EMAIL:
        raise NonRetryableError("CROSSREF_EMAIL kosong: buat secret CROSSREF_EMAIL di panel 🔑 Colab sebelum mengambil snapshot baru.")
    out_dir = raw_snapshot_dir("crossref", snapshot_date)
    config = snapshot_config(snapshot_date)
    quota = config["quota_per_year"]
    headers = {"User-Agent": f"TugasDataEngineering/1.0 (mailto:{CROSSREF_EMAIL})"}
    max_requests = math.ceil(quota / CROSSREF_SAMPLE_SIZE) + CROSSREF_EXTRA_REQUESTS
    extraction_log, incomplete_years = [], []

    for year in config["years"]:
        final_file = out_dir / f"crossref_{year}.jsonl.gz"
        if final_file.exists():
            print(f"   ✅ {year}: snapshot lengkap sudah ada, dilewati")
            continue

        year_items = {}                                  # DOI (lowercase) → item mentah dari API
        n_requests = n_duplicates = n_failed = 0
        start_year = time.time()
        params = {
            "filter": f"type:journal-article,from-pub-date:{year}-01-01,until-pub-date:{year}-12-31",
            "mailto": CROSSREF_EMAIL,
        }
        while len(year_items) < quota and n_requests < max_requests:
            params["sample"] = min(CROSSREF_SAMPLE_SIZE, quota - len(year_items))
            response = http_get_with_retry(CROSSREF_URL, params=params, headers=headers, label=str(year))
            n_requests += 1
            if response is None:
                n_failed += 1
                continue
            for item in response.json().get("message", {}).get("items", []):
                doi = str(item.get("DOI", "")).lower()
                if doi in year_items:
                    n_duplicates += 1
                else:
                    year_items[doi] = item
            time.sleep(CROSSREF_DELAY)

        # Tulis ke .tmp dulu (1 baris JSON = 1 item respons API apa adanya)
        tmp_file = out_dir / f"crossref_{year}.jsonl.gz.tmp"
        with gzip.open(tmp_file, "wt", encoding="utf-8") as f:
            for item in year_items.values():
                f.write(json.dumps(item, ensure_ascii=False) + "\n")

        shortfall = quota - len(year_items)
        if shortfall == 0:
            os.replace(tmp_file, final_file)             # commit atomik: hanya snapshot lengkap
            status = "✅"
        else:
            os.replace(tmp_file, out_dir / f"crossref_{year}.jsonl.gz.incomplete")
            incomplete_years.append(year)
            status = f"❌ kurang {shortfall}, tidak di-commit"
        extraction_log.append({
            "snapshot_date": snapshot_date, "year": year, "requests": n_requests,
            "failed_requests": n_failed, "articles": len(year_items),
            "duplicate_doi_skipped": n_duplicates, "shortfall": shortfall,
            "seconds": round(time.time() - start_year, 1),
        })
        print(f"   📄 {year} | {n_requests:2d} request | {len(year_items):,} artikel | "
              f"{n_duplicates} DOI duplikat dilewati | {status}")

    if extraction_log:
        log_file = LOG_DIR / "crossref_extraction_log.csv"
        pd.DataFrame(extraction_log).to_csv(log_file, mode="a", header=not log_file.exists(), index=False)
    if incomplete_years:
        raise IncompleteSnapshotError(
            f"Crossref belum lengkap untuk tahun {incomplete_years}. Jalankan ulang: "
            f"tahun yang sudah lengkap akan dilewati.")
    return pd.DataFrame(extraction_log)


# ==================== sel 16: extract DOAJ
def extract_doaj(snapshot_date):
    """Download CSV DOAJ utuh (52 kolom). Commit hanya jika lolos validasi kelengkapan."""
    final_file = raw_snapshot_dir("doaj", snapshot_date) / "doaj_journals.csv"
    if final_file.exists():
        print(f"   ✅ DOAJ: snapshot sudah ada, dilewati")
        return

    response = http_get_with_retry(DOAJ_CSV_URL, timeout=120, label="DOAJ")
    if response is None:
        raise IncompleteSnapshotError("Download DOAJ gagal setelah semua percobaan.")

    tmp_file = final_file.with_name(final_file.name + ".tmp")
    tmp_file.write_bytes(response.content)
    check = pd.read_csv(tmp_file, encoding="utf-8", encoding_errors="replace", low_memory=False)
    required_cols = {"Journal title", DOAJ_PRINT_ISSN_COL, DOAJ_ONLINE_ISSN_COL, "Journal license", "APC amount"}
    missing_cols = required_cols - set(check.columns)
    if len(check) < DOAJ_MIN_ROWS or missing_cols:
        tmp_file.unlink()
        raise IncompleteSnapshotError(
            f"CSV DOAJ tidak lengkap ({len(check):,} baris, kolom hilang: {missing_cols}).")
    os.replace(tmp_file, final_file)
    print(f"   💾 DOAJ: {len(check):,} jurnal × {check.shape[1]} kolom "
          f"({final_file.stat().st_size / 1024**2:.1f} MB)")


# ==================== sel 18: extract kurs
def extract_fx(snapshot_date):
    """Ambil kurs basis USD. Commit hanya jika respons sukses dan cakupan mata uang memadai."""
    final_file = raw_snapshot_dir("fx_rates", snapshot_date) / "fx_rates_usd.json"
    if final_file.exists():
        print(f"   ✅ Kurs: snapshot sudah ada, dilewati")
        return

    response = http_get_with_retry(FX_API_URL, timeout=60, label="Kurs")
    if response is None:
        raise IncompleteSnapshotError("Request kurs gagal setelah semua percobaan.")
    fx_raw = response.json()
    rates = fx_raw.get("rates", {})
    if fx_raw.get("result") != "success" or fx_raw.get("base_code") != "USD" or len(rates) < FX_MIN_CURRENCIES:
        raise IncompleteSnapshotError(
            f"Respons kurs tidak valid (result={fx_raw.get('result')}, mata uang={len(rates)}).")

    tmp_file = final_file.with_name(final_file.name + ".tmp")
    tmp_file.write_text(json.dumps(fx_raw, indent=2), encoding="utf-8")
    os.replace(tmp_file, final_file)
    print(f"   💾 Kurs: {len(rates)} mata uang, update {fx_raw.get('time_last_update_utc')}")


# ==================== sel 19: manifest
def write_manifest(snapshot_date):
    """Tulis manifest (penanda snapshot LENGKAP). Hanya dipanggil setelah ketiga extract berhasil."""
    config = snapshot_config(snapshot_date)
    crossref_dir = raw_snapshot_dir("crossref", snapshot_date)
    crossref_files = sorted(crossref_dir.glob("crossref_*.jsonl.gz"))
    crossref_records = 0
    for path in crossref_files:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            crossref_records += sum(1 for _ in f)
    doaj_file = raw_snapshot_dir("doaj", snapshot_date) / "doaj_journals.csv"
    fx_file = raw_snapshot_dir("fx_rates", snapshot_date) / "fx_rates_usd.json"
    fx_raw = json.loads(fx_file.read_text(encoding="utf-8"))

    manifest = {
        "snapshot_date": snapshot_date,
        "completed_at": pd.Timestamp.now(tz="UTC").isoformat(),
        "sources": {
            "crossref": {
                "endpoint": CROSSREF_URL,
                "method": "stratified random sampling per tahun (parameter sample)",
                "filter_template": "type:journal-article,from-pub-date:{tahun}-01-01,until-pub-date:{tahun}-12-31",
                "quota_per_year": config["quota_per_year"],
                "years": config["years"],
                "records": crossref_records,
                "files": [p.name for p in crossref_files],
            },
            "doaj": {
                "endpoint": DOAJ_CSV_URL,
                "records": len(pd.read_csv(doaj_file, encoding="utf-8", encoding_errors="replace", low_memory=False)),
                "file": doaj_file.name,
                "size_bytes": doaj_file.stat().st_size,
            },
            "fx_rates": {
                "endpoint": FX_API_URL,
                "provider_last_update_utc": fx_raw["time_last_update_utc"],
                "currencies": len(fx_raw["rates"]),
                "file": fx_file.name,
            },
        },
    }
    path = manifest_path(snapshot_date)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_file = path.with_name(path.name + ".tmp")
    tmp_file.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    os.replace(tmp_file, path)
    print(f"📝 Manifest snapshot tersimpan: {path}")
    return manifest

def extract_snapshot(snapshot_date):
    """Ketiga extract + manifest secara berurutan (dipakai di walkthrough Bagian 1).
    Di run_pipeline(), keempat langkah ini dijalankan sebagai task terpisah sesuai DAG."""
    if manifest_path(snapshot_date).exists():
        print(f"✅ Snapshot {snapshot_date} sudah lengkap (manifest ada). Extract dilewati.")
        return json.loads(manifest_path(snapshot_date).read_text(encoding="utf-8"))

    assert_extract_allowed(snapshot_date)       # 1 snapshot = 1 hari
    config = snapshot_config(snapshot_date)
    print(f"📡 Crossref ({config['quota_per_year']:,} artikel × {len(config['years'])} tahun)...")
    extract_crossref(snapshot_date)
    print(f"📡 DOAJ...")
    extract_doaj(snapshot_date)
    print(f"📡 Kurs...")
    extract_fx(snapshot_date)
    return write_manifest(snapshot_date)


# ==================== sel 23: baca raw
def flatten_crossref_item(item, sample_year):
    """Flatten satu item Crossref menjadi dictionary datar.
    Nested objects diubah ke string/nilai sederhana."""
    row = {"sample_year": sample_year}                   # tahun strata saat ekstraksi

    # Scalar / simple fields
    for key in ["DOI", "URL", "type", "publisher", "source", "prefix",
                "member", "volume", "issue", "page", "article-number",
                "reference-count", "references-count", "is-referenced-by-count",
                "score", "language"]:
        row[key] = item.get(key, None)

    # List[str] → join dengan semicolon
    row["title"] = "; ".join(item.get("title", []))
    row["subtitle"] = "; ".join(item.get("subtitle", []))
    row["container-title"] = "; ".join(item.get("container-title", []))
    row["short-container-title"] = "; ".join(item.get("short-container-title", []))
    row["subject"] = "; ".join(item.get("subject", []))
    row["alternative-id"] = "; ".join(item.get("alternative-id", []))

    # ISSN (bisa ada multiple)
    issn_list = item.get("ISSN", [])
    row["ISSN"] = "; ".join(issn_list) if issn_list else None
    row["ISSN_first"] = issn_list[0] if issn_list else None

    # ISSN type → ISSN_print, ISSN_electronic
    for it in item.get("issn-type", []):
        row[f"ISSN_{it.get('type', 'unknown')}"] = it.get("value", None)

    # Author → flatten
    authors = item.get("author", [])
    author_names = [f"{a.get('given', '')} {a.get('family', '')}".strip() for a in authors]
    author_names = [name for name in author_names if name]
    row["author"] = "; ".join(author_names) if author_names else None
    row["author_count"] = len(authors)

    # Date fields
    for date_key in ["issued", "published-print", "published-online",
                     "created", "deposited", "published"]:
        date_obj = item.get(date_key, {})
        parts = date_obj.get("date-parts", [[None]])
        dp = parts[0] if parts and parts[0] else []
        row[f"{date_key}_year"] = dp[0] if len(dp) > 0 else None
        row[f"{date_key}_month"] = dp[1] if len(dp) > 1 else None
        row[f"{date_key}_day"] = dp[2] if len(dp) > 2 else None
        if "date-time" in date_obj:
            row[f"{date_key}_datetime"] = date_obj["date-time"]

    # License (pertama; daftar lengkap tetap ada di raw)
    licenses = item.get("license", [])
    row["license_url"] = licenses[0].get("URL") if licenses else None
    row["license_delay_days"] = licenses[0].get("delay-in-days") if licenses else None
    row["license_content_version"] = licenses[0].get("content-version") if licenses else None

    # Funder
    funders = item.get("funder", [])
    funder_names = [f.get("name", "") for f in funders]
    row["funder"] = "; ".join(funder_names) if funder_names else None
    row["funder_count"] = len(funders)

    # Content-domain
    cd = item.get("content-domain", {})
    row["content_domain"] = "; ".join(cd.get("domain", []))
    row["crossmark_restriction"] = cd.get("crossmark-restriction", None)

    # Link (pertama)
    links = item.get("link", [])
    row["link_url"] = links[0].get("URL") if links else None
    row["link_content_type"] = links[0].get("content-type") if links else None
    return row

def load_raw(snapshot_date):
    """Baca snapshot raw yang LENGKAP (wajib punya manifest) menjadi DataFrame."""
    if not manifest_path(snapshot_date).exists():
        raise IncompleteSnapshotError(f"Snapshot {snapshot_date} belum lengkap (manifest tidak ada).")

    # Crossref: .jsonl.gz → flatten
    rows = []
    crossref_dir = raw_snapshot_dir("crossref", snapshot_date)
    for year in snapshot_config(snapshot_date)["years"]:
        with gzip.open(crossref_dir / f"crossref_{year}.jsonl.gz", "rt", encoding="utf-8") as f:
            rows.extend(flatten_crossref_item(json.loads(line), year) for line in f)
    crossref_raw = pd.DataFrame(rows)
    for col in ["ISSN_print", "ISSN_electronic"]:        # kolom dinamis: pastikan selalu ada
        if col not in crossref_raw.columns:
            crossref_raw[col] = None
    crossref_raw.to_csv(STAGING_DIR / f"crossref_flat_{snapshot_date}.csv", index=False, encoding="utf-8")

    # DOAJ: CSV apa adanya
    doaj_raw = pd.read_csv(raw_snapshot_dir("doaj", snapshot_date) / "doaj_journals.csv",
                           encoding="utf-8", encoding_errors="replace", low_memory=False)

    # Kurs: JSON → tabel
    fx_raw = json.loads((raw_snapshot_dir("fx_rates", snapshot_date) / "fx_rates_usd.json").read_text(encoding="utf-8"))
    fx_date = pd.to_datetime(fx_raw["time_last_update_utc"], utc=True).strftime("%Y-%m-%d")
    fx_table = pd.DataFrame({"currency": list(fx_raw["rates"].keys()),
                             "rate_per_usd": list(fx_raw["rates"].values())})   # 1 USD = rate unit
    fx_table["fx_date"] = fx_date
    fx_table["base_currency"] = fx_raw["base_code"]
    fx_table["source"] = "ExchangeRate-API (open.er-api.com)"
    return crossref_raw, doaj_raw, fx_table, fx_date


# ==================== sel 25: raw validation
def validate_raw(snapshot_date, crossref_raw, doaj_raw, fx_table, verbose=True):
    """Task raw validation. Return DataFrame cek; raise IncompleteSnapshotError jika ada yang gagal."""
    manifest = json.loads(manifest_path(snapshot_date).read_text(encoding="utf-8"))
    checks = []

    def check(source, name, actual, expected):
        checks.append({"sumber": source, "cek": name, "actual": actual,
                       "expected": expected, "lolos": actual == expected})

    per_year = crossref_raw["sample_year"].value_counts()
    config = snapshot_config(snapshot_date)
    years_off_quota = sorted(y for y in config["years"] if per_year.get(y, 0) != config["quota_per_year"])
    check("crossref", "tahun dengan jumlah artikel ≠ kuota", len(years_off_quota), 0)
    check("crossref", "total artikel = manifest", len(crossref_raw), manifest["sources"]["crossref"]["records"])
    check("crossref", "DOI kosong", int(crossref_raw["DOI"].isna().sum()), 0)
    check("crossref", "kolom ISSN_print & ISSN_electronic ada",
          {"ISSN_print", "ISSN_electronic"} <= set(crossref_raw.columns), True)

    required_cols = {"Journal title", DOAJ_PRINT_ISSN_COL, DOAJ_ONLINE_ISSN_COL, "Journal license", "APC", "APC amount"}
    check("doaj", "jumlah baris = manifest", len(doaj_raw), manifest["sources"]["doaj"]["records"])
    check("doaj", f"jumlah baris ≥ {DOAJ_MIN_ROWS:,}", len(doaj_raw) >= DOAJ_MIN_ROWS, True)
    check("doaj", "kolom kunci hilang", sorted(required_cols - set(doaj_raw.columns)), [])
    check("doaj", "judul jurnal kosong", int(doaj_raw["Journal title"].isna().sum()), 0)

    check("fx_rates", "basis mata uang", fx_table["base_currency"].iloc[0], "USD")
    check("fx_rates", f"jumlah mata uang ≥ {FX_MIN_CURRENCIES}", len(fx_table) >= FX_MIN_CURRENCIES, True)
    check("fx_rates", "kurs ≤ 0", int((fx_table["rate_per_usd"] <= 0).sum()), 0)
    check("fx_rates", "kurs USD = 1", dict(zip(fx_table["currency"], fx_table["rate_per_usd"])).get("USD"), 1)

    report = pd.DataFrame(checks)
    if verbose:
        display(report)
    failed = report[~report["lolos"]]
    if len(failed) > 0:
        if not verbose:
            display(failed)
        error = IncompleteSnapshotError(f"{len(failed)} cek raw validation gagal → transformasi tidak dijalankan.")
        error.report = report               # dibawa ke quality report walau gagal
        raise error
    return report


# ==================== sel 61: cleaning Crossref
def standardize_issn(series):
    """Trim + uppercase; nilai yang tidak sesuai format XXXX-XXXX dijadikan NA."""
    series = series.astype("string").str.strip().str.upper()
    return series.where(series.str.match(ISSN_REGEX, na=False), pd.NA)

def clean_crossref(crossref_raw, verbose=True):
    """Task clean Crossref → (df_cr, stats). Tidak ada baris yang dihapus kecuali duplikat DOI."""
    say = print if verbose else (lambda *args, **kwargs: None)
    stats = {"rows_before": len(crossref_raw), "cols_before": crossref_raw.shape[1]}
    say(f"  Sebelum: {stats['rows_before']:,} baris × {stats['cols_before']} kolom")

    # [1] Seleksi kolom yang relevan
    keep_cols = [
        "DOI", "title", "author", "author_count",
        "ISSN_print", "ISSN_electronic",
        "container-title", "publisher", "type",
        "sample_year", "issued_year", "issued_month", "issued_day",
        "subject", "is-referenced-by-count",
        "volume", "issue", "page", "license_url",
    ]
    cleaned = crossref_raw[keep_cols].copy()
    say(f"  [1] Kolom dipertahankan: {len(keep_cols)} dari {stats['cols_before']}")

    # [2] Standarisasi kedua integration key
    cleaned["clean_pissn"] = standardize_issn(cleaned["ISSN_print"])
    cleaned["clean_eissn"] = standardize_issn(cleaned["ISSN_electronic"])
    say(f"  [2] Print ISSN & Online ISSN distandarkan (trim, uppercase, validasi format)")

    # [3] Tandai (bukan hapus) artikel tanpa kedua key
    cleaned["has_issn_key"] = cleaned["clean_pissn"].notna() | cleaned["clean_eissn"].notna()
    stats["no_issn_key"] = int((~cleaned["has_issn_key"]).sum())
    say(f"  [3] Ditandai has_issn_key = False: {stats['no_issn_key']:,} baris (tetap disimpan)")

    # [4] Tandai (bukan hapus) tahun terbit tidak valid
    year = pd.to_numeric(cleaned["issued_year"], errors="coerce")
    max_valid_year = int(cleaned["sample_year"].max())
    bad_year = year.isna() | (year < MIN_YEAR) | (year > max_valid_year)
    cleaned["issued_year_raw"] = year.astype("Int64")                  # nilai asli untuk audit
    cleaned["issued_year"] = year.where(~bad_year).astype("Int64")
    cleaned["is_year_valid"] = ~bad_year
    stats["invalid_year"] = int(bad_year.sum())
    say(f"  [4] Ditandai is_year_valid = False: {stats['invalid_year']:,} baris (issued_year dikosongkan)")

    # [5] Konversi tipe data
    cleaned["sample_year"] = cleaned["sample_year"].astype("Int64")
    cleaned["is-referenced-by-count"] = pd.to_numeric(
        cleaned["is-referenced-by-count"], errors="coerce").astype("Int64")

    # [6] Author kosong → 'Unknown' (author_count = 0 tetap menjadi jejak bahwa aslinya kosong)
    empty_author = cleaned["author"].isna() | (cleaned["author"].astype(str).str.strip() == "")
    cleaned.loc[empty_author, "author"] = "Unknown"
    say(f"  [6] Author kosong → 'Unknown': {int(empty_author.sum()):,} baris")

    # [7] DOI lowercase (DOI case-insensitive) & hapus duplikat → grain 1 baris = 1 artikel
    cleaned["DOI"] = cleaned["DOI"].astype(str).str.strip().str.lower()
    stats["duplicate_doi"] = int(cleaned["DOI"].duplicated().sum())
    cleaned = cleaned.drop_duplicates(subset=["DOI"], keep="first").reset_index(drop=True)
    say(f"  [7] Duplikat DOI dihapus: {stats['duplicate_doi']:,}")

    stats["rows_after"], stats["cols_after"] = cleaned.shape
    say(f"\n  ✅ Crossref: {stats['rows_before']:,} → {stats['rows_after']:,} baris "
        f"({stats['cols_before']} → {stats['cols_after']} kolom)")
    return cleaned, stats


# ==================== sel 63: cleaning DOAJ
def parse_apc(value):
    """Ambil (nominal, mata uang) dari teks APC. Utamakan nominal USD bila tersedia."""
    if pd.isna(value):
        return np.nan, None
    text = re.sub(r"(?<=\d),(?=\d{3}\b)", "", str(value))          # "1,500" → "1500"
    matches = re.findall(r"([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]{3})", text)
    if not matches:
        return np.nan, None
    for amount, currency in matches:
        if currency.upper() == "USD":
            return float(amount), "USD"
    amount, currency = matches[0]
    return float(amount), currency.upper()

def clean_doaj(doaj_raw, fx_table, fx_date, snapshot_date, verbose=True):
    """Task clean DOAJ → (df_dj, df_journal_license, stats)."""
    say = print if verbose else (lambda *args, **kwargs: None)
    stats = {"rows_before": len(doaj_raw), "cols_before": doaj_raw.shape[1]}
    say(f"  Sebelum: {stats['rows_before']:,} baris × {stats['cols_before']} kolom")

    # [1] Seleksi kolom yang relevan
    keep_cols = ["Journal title", DOAJ_PRINT_ISSN_COL, DOAJ_ONLINE_ISSN_COL, "Publisher",
                 "Country of publisher", "Journal license", "APC", "APC amount", "Subjects"]
    journals = doaj_raw[keep_cols].copy()
    say(f"  [1] Kolom dipertahankan: {len(keep_cols)} dari {stats['cols_before']}")

    # [2] Standarisasi kedua integration key (nilai standar disimpan untuk jejak)
    journals["pissn_standardized"] = standardize_issn(journals[DOAJ_PRINT_ISSN_COL])
    journals["eissn_standardized"] = standardize_issn(journals[DOAJ_ONLINE_ISSN_COL])
    say(f"  [2] Print ISSN & E-ISSN distandarkan")

    # [3a] Entri jurnal identik → simpan satu, catat yang dihapus
    duplicate_entry = journals.duplicated(subset=["pissn_standardized", "eissn_standardized"], keep="first")
    dropped = journals.loc[duplicate_entry, ["Journal title", "pissn_standardized", "eissn_standardized"]]
    if len(dropped) > 0:
        dropped.assign(snapshot_date=snapshot_date, reason="identical_issn_pair").to_csv(
            LOG_DIR / f"doaj_dropped_duplicates_{snapshot_date}.csv", index=False)
    journals = journals[~duplicate_entry].reset_index(drop=True)
    stats["dropped_duplicate_entries"] = len(dropped)
    say(f"  [3a] Entri jurnal identik dihapus: {len(dropped)} (dicatat di logs/)")

    # [3b] ISSN dipakai jurnal berbeda → tidak dipakai sebagai key, diberi flag
    journals["clean_pissn"] = journals["pissn_standardized"].copy()
    journals["clean_eissn"] = journals["eissn_standardized"].copy()
    for key, flag in [("clean_pissn", "pissn_is_ambiguous"), ("clean_eissn", "eissn_is_ambiguous")]:
        ambiguous = journals[key].notna() & journals[key].duplicated(keep=False)
        journals[flag] = ambiguous
        if verbose and ambiguous.any():
            display(journals.loc[ambiguous, ["Journal title", "pissn_standardized", "eissn_standardized"]])
        journals.loc[ambiguous, key] = pd.NA
        stats[flag] = int(ambiguous.sum())
    say(f"  [3b] ISSN ambigu (tidak dipakai sebagai key): Print {stats['pissn_is_ambiguous']}, "
        f"E-ISSN {stats['eissn_is_ambiguous']}")

    journals["doaj_id"] = journals.index                                # primary key jurnal

    # [4] Rename kolom → snake_case
    journals = journals.rename(columns={
        "Journal title": "journal_title",
        DOAJ_PRINT_ISSN_COL: "print_issn_raw",
        DOAJ_ONLINE_ISSN_COL: "online_issn_raw",
        "Publisher": "doaj_publisher",
        "Country of publisher": "country",
        "Journal license": "license_raw",
        "APC": "apc_status",
        "APC amount": "apc_amount_raw",
        "Subjects": "doaj_subjects",
    })

    # [5] License: string asli utuh + tabel jembatan (1 jurnal : N lisensi)
    license_list = (journals["license_raw"].fillna("").astype(str).str.split(",")
                    .apply(lambda parts: [p.strip() for p in parts if p.strip()]))
    journals["license_count"] = license_list.str.len().astype("Int64")
    journal_license = (pd.DataFrame({"doaj_id": journals["doaj_id"], "license": license_list})
                       .explode("license").dropna(subset=["license"])
                       .drop_duplicates().reset_index(drop=True))
    say(f"  [5] License: {(journals['license_count'] > 1).sum():,} jurnal multi-license → "
        f"{len(journal_license):,} baris journal_license "
        f"({journal_license['license'].nunique()} lisensi unik)")

    # [6] APC → USD dengan kurs yang dapat ditelusuri
    fx_rates = dict(zip(fx_table["currency"], fx_table["rate_per_usd"]))
    parsed = pd.DataFrame(journals["apc_amount_raw"].apply(parse_apc).tolist(),
                          columns=["apc_amount_original", "apc_currency"], index=journals.index)
    journals["apc_amount_original"] = parsed["apc_amount_original"]
    journals["apc_currency"] = parsed["apc_currency"]
    journals["fx_rate"] = journals["apc_currency"].map(fx_rates)
    journals["apc_amount_usd"] = (journals["apc_amount_original"] / journals["fx_rate"]).round(2)

    no_apc = journals["apc_status"] == "No"
    journals["apc_conversion_status"] = np.select(
        [no_apc, journals["apc_amount_original"].isna(),
         journals["apc_currency"] == "USD", journals["fx_rate"].notna()],
        ["no_apc", "amount_not_parsed", "usd_native", "converted"],
        default="currency_not_found")
    journals.loc[no_apc, ["apc_amount_original", "fx_rate"]] = np.nan
    journals.loc[no_apc, "apc_currency"] = None
    journals.loc[no_apc, "apc_amount_usd"] = 0.0                       # APC=No → gratis
    journals["fx_date"] = np.where(journals["apc_conversion_status"].isin(["converted", "usd_native"]),
                                   fx_date, None)
    stats["apc_conversion_status"] = journals["apc_conversion_status"].value_counts().to_dict()
    say(f"  [6] APC → USD (kurs {fx_date}): {stats['apc_conversion_status']}")
    not_found = journals.loc[journals["apc_conversion_status"] == "currency_not_found", "apc_currency"]
    if len(not_found) > 0:
        say(f"      ⚠️ Mata uang tidak ada di sumber kurs: {not_found.value_counts().to_dict()}")

    stats["rows_after"], stats["cols_after"] = journals.shape
    say(f"\n  ✅ DOAJ: {stats['rows_before']:,} → {stats['rows_after']:,} baris "
        f"({stats['cols_before']} → {stats['cols_after']} kolom)")
    return journals, journal_license, stats


# ==================== sel 67: integrasi
JOURNAL_ATTRIBUTE_COLS = ["journal_title", "doaj_publisher", "country", "license_raw", "license_count",
                          "apc_status", "apc_amount_original", "apc_currency", "fx_rate", "fx_date",
                          "apc_amount_usd", "apc_conversion_status", "doaj_subjects"]

ARTICLE_OUTPUT_COLS = [
    "DOI", "title", "author", "author_count",
    "sample_year", "issued_year", "issued_year_raw", "is_year_valid",
    "print_issn", "online_issn", "has_issn_key", "container-title", "publisher",
    "match_status", "is_matched_to_doaj", "doaj_id",
    *JOURNAL_ATTRIBUTE_COLS,
    "subject", "is-referenced-by-count", "volume", "issue", "page",
]

MATCH_STATUSES = ["matched_print_issn", "matched_online_issn", "ambiguous_issn", "no_issn", "not_matched_to_doaj"]

def integrate(cleaned_crossref, cleaned_doaj, verbose=True):
    """Task integrate: LEFT JOIN Crossref ← DOAJ → (df_final, stats). Grain: 1 baris = 1 DOI."""
    say = print if verbose else (lambda *args, **kwargs: None)
    articles = cleaned_crossref.copy()

    lookup_p = cleaned_doaj.dropna(subset=["clean_pissn"]).set_index("clean_pissn")["doaj_id"]
    lookup_e = cleaned_doaj.dropna(subset=["clean_eissn"]).set_index("clean_eissn")["doaj_id"]
    assert lookup_p.index.is_unique and lookup_e.index.is_unique

    doaj_id_p = articles["clean_pissn"].map(lookup_p)
    doaj_id_e = articles["clean_eissn"].map(lookup_e)
    articles["doaj_id"] = doaj_id_p.fillna(doaj_id_e).astype("Int64")

    # ISSN artikel yang di DOAJ tercatat untuk >1 jurnal
    ambiguous_p = set(cleaned_doaj.loc[cleaned_doaj["pissn_is_ambiguous"], "pissn_standardized"])
    ambiguous_e = set(cleaned_doaj.loc[cleaned_doaj["eissn_is_ambiguous"], "eissn_standardized"])
    hits_ambiguous = articles["clean_pissn"].isin(ambiguous_p) | articles["clean_eissn"].isin(ambiguous_e)

    articles["match_status"] = np.select(
        [doaj_id_p.notna(), doaj_id_e.notna(), hits_ambiguous, ~articles["has_issn_key"]],
        ["matched_print_issn", "matched_online_issn", "ambiguous_issn", "no_issn"],
        default="not_matched_to_doaj")
    conflict = int((doaj_id_p.notna() & doaj_id_e.notna() & (doaj_id_p != doaj_id_e)).sum())

    joined = articles.merge(
        cleaned_doaj[["doaj_id", *JOURNAL_ATTRIBUTE_COLS]].astype({"doaj_id": "Int64"}),
        on="doaj_id", how="left", validate="many_to_one")                 # N artikel : 1 jurnal
    joined["is_matched_to_doaj"] = joined["doaj_id"].notna()
    final = (joined.rename(columns={"clean_pissn": "print_issn", "clean_eissn": "online_issn"})
             [ARTICLE_OUTPUT_COLS].copy())

    stats = {"rows_before": len(cleaned_crossref), "rows_after": len(final), "key_conflicts": conflict}
    stats.update({status: int((final["match_status"] == status).sum()) for status in MATCH_STATUSES})
    stats["matched"] = stats["matched_print_issn"] + stats["matched_online_issn"]
    stats["not_matched"] = len(final) - stats["matched"]

    say(f"  Artikel Crossref (clean) : {stats['rows_before']:,}")
    say(f"  Baris hasil join         : {stats['rows_after']:,}")
    for status in MATCH_STATUSES:
        say(f"  {status:24s} : {stats[status]:,}")
    say(f"  Konflik key (print & online → jurnal berbeda): {conflict}")
    return final, stats


# ==================== sel 78: load + publish
SQLITE_SCHEMA = """
PRAGMA foreign_keys = ON;

DROP VIEW  IF EXISTS v_enriched_publications;
DROP TABLE IF EXISTS journal_license;
DROP TABLE IF EXISTS articles;
DROP TABLE IF EXISTS journals_doaj;
DROP TABLE IF EXISTS fx_rates;

CREATE TABLE journals_doaj (
    doaj_id               INTEGER PRIMARY KEY,
    journal_title         TEXT NOT NULL,
    print_issn_raw        TEXT,
    online_issn_raw       TEXT,
    print_issn            TEXT UNIQUE,      -- key yang dipakai join (NULL bila ambigu)
    online_issn           TEXT UNIQUE,
    pissn_is_ambiguous    INTEGER,
    eissn_is_ambiguous    INTEGER,
    doaj_publisher        TEXT,
    country               TEXT,
    license_raw           TEXT,
    license_count         INTEGER,
    apc_status            TEXT,
    apc_amount_raw        TEXT,
    apc_amount_original   REAL,
    apc_currency          TEXT,
    fx_rate               REAL,
    fx_date               TEXT,
    apc_amount_usd        REAL,
    apc_conversion_status TEXT,
    doaj_subjects         TEXT
);

CREATE TABLE journal_license (
    doaj_id  INTEGER NOT NULL REFERENCES journals_doaj(doaj_id),
    license  TEXT NOT NULL,
    PRIMARY KEY (doaj_id, license)
);

CREATE TABLE articles (
    doi              TEXT PRIMARY KEY,
    title            TEXT,
    author           TEXT,
    author_count     INTEGER,
    sample_year      INTEGER NOT NULL,
    issued_year      INTEGER,
    issued_year_raw  INTEGER,
    is_year_valid    INTEGER NOT NULL,
    print_issn       TEXT,
    online_issn      TEXT,
    has_issn_key     INTEGER NOT NULL,
    container_title  TEXT,
    publisher        TEXT,
    subject          TEXT,
    cited_by_count   INTEGER,
    volume           TEXT,
    issue            TEXT,
    page             TEXT,
    match_status     TEXT NOT NULL,
    doaj_id          INTEGER REFERENCES journals_doaj(doaj_id)
);

CREATE TABLE fx_rates (
    currency      TEXT NOT NULL,
    fx_date       TEXT NOT NULL,
    rate_per_usd  REAL NOT NULL,
    base_currency TEXT,
    source        TEXT,
    PRIMARY KEY (currency, fx_date)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id               TEXT PRIMARY KEY,
    run_type             TEXT,
    run_timestamp        TEXT,
    snapshot_date        TEXT,
    crossref_raw_rows    INTEGER,
    articles_rows        INTEGER,
    doaj_raw_rows        INTEGER,
    journals_rows        INTEGER,
    matched_print_issn   INTEGER,
    matched_online_issn  INTEGER,
    ambiguous_issn       INTEGER,
    no_issn              INTEGER,
    not_matched_to_doaj  INTEGER,
    invalid_year         INTEGER,
    fx_date              TEXT,
    duration_seconds     REAL
);

CREATE INDEX idx_articles_year ON articles(issued_year);
CREATE INDEX idx_articles_doaj ON articles(doaj_id);

CREATE VIEW v_enriched_publications AS
SELECT a.*,
       j.journal_title, j.doaj_publisher, j.country, j.license_raw, j.license_count,
       j.apc_status, j.apc_amount_original, j.apc_currency, j.fx_rate, j.fx_date,
       j.apc_amount_usd, j.apc_conversion_status, j.doaj_subjects
FROM articles a
LEFT JOIN journals_doaj j ON a.doaj_id = j.doaj_id;
"""

YEAR_PARTITIONING = ds.partitioning(pa.schema([("issued_year", pa.int64())]), flavor="hive")

def to_sql_tables(final, journals):
    """Siapkan tabel SQLite: nama kolom ramah SQL, boolean → 0/1, tanpa atribut jurnal yang terduplikasi."""
    sql_articles = final.rename(columns={
        "DOI": "doi", "container-title": "container_title", "is-referenced-by-count": "cited_by_count",
    })[["doi", "title", "author", "author_count", "sample_year", "issued_year", "issued_year_raw",
        "is_year_valid", "print_issn", "online_issn", "has_issn_key", "container_title", "publisher",
        "subject", "cited_by_count", "volume", "issue", "page", "match_status", "doaj_id"]].copy()
    sql_journals = journals.rename(columns={"clean_pissn": "print_issn", "clean_eissn": "online_issn"})[
        ["doaj_id", "journal_title", "print_issn_raw", "online_issn_raw", "print_issn", "online_issn",
         "pissn_is_ambiguous", "eissn_is_ambiguous", "doaj_publisher", "country", "license_raw",
         "license_count", "apc_status", "apc_amount_raw", "apc_amount_original", "apc_currency",
         "fx_rate", "fx_date", "apc_amount_usd", "apc_conversion_status", "doaj_subjects"]].copy()
    for table, cols in [(sql_articles, ["is_year_valid", "has_issn_key"]),
                        (sql_journals, ["pissn_is_ambiguous", "eissn_is_ambiguous"])]:
        for col in cols:
            table[col] = table[col].astype(int)
    return sql_articles, sql_journals

def build_processed(final, journals, journal_license, fx_table, run_record, work_dir, target_dir=PROCESSED_DIR):
    """Task load (tahap 1): tulis Parquet + SQLite ke folder kerja lokal (belum dipublikasikan)."""
    if work_dir.exists():
        shutil.rmtree(work_dir)
    work_dir.mkdir(parents=True)

    # Parquet: fakta artikel dipartisi per issued_year, tabel kecil 1 file
    final.to_parquet(work_dir / "articles_enriched", partition_cols=["issued_year"],
                     index=False, engine="pyarrow")
    journals.to_parquet(work_dir / "journals_doaj.parquet", index=False)
    journal_license.to_parquet(work_dir / "journal_license.parquet", index=False)
    fx_table.to_parquet(work_dir / "fx_rates.parquet", index=False)

    # SQLite: mulai dari DB yang sedang aktif di folder tujuan agar riwayat pipeline_runs tetap tersambung
    db_path = work_dir / "publications.db"
    if (target_dir / "publications.db").exists():
        shutil.copy2(target_dir / "publications.db", db_path)
    sql_articles, sql_journals = to_sql_tables(final, journals)
    with closing(sqlite3.connect(db_path)) as conn:
        conn.executescript(SQLITE_SCHEMA)                                # tabel data: full refresh
        run_columns = {row[1] for row in conn.execute("PRAGMA table_info(pipeline_runs)")}
        if "run_type" not in run_columns:                                # DB lama (dibuat sebelum ada run_type)
            conn.execute("ALTER TABLE pipeline_runs ADD COLUMN run_type TEXT")
        sql_journals.to_sql("journals_doaj", conn, if_exists="append", index=False)   # induk dulu (FK)
        journal_license.to_sql("journal_license", conn, if_exists="append", index=False)
        sql_articles.to_sql("articles", conn, if_exists="append", index=False)
        fx_table[["currency", "fx_date", "rate_per_usd", "base_currency", "source"]].to_sql(
            "fx_rates", conn, if_exists="append", index=False)
        pd.DataFrame([run_record]).to_sql("pipeline_runs", conn, if_exists="append", index=False)  # append
        conn.commit()

def recover_processed(processed_dir=PROCESSED_DIR):
    """Recovery: jika publish sebelumnya terhenti di tengah swap (processed/ hilang,
    tetapi processed_previous/ masih ada), kembalikan processed_previous menjadi processed."""
    previous = processed_dir.with_name(processed_dir.name + "_previous")
    if not processed_dir.exists() and previous.exists():
        os.replace(previous, processed_dir)
        print(f"   ♻️ Recovery: {processed_dir.name}/ dipulihkan dari {previous.name}/")
        return True
    return False

def same_files(folder_a, folder_b):
    """True jika kedua folder berisi file yang sama (path relatif + ukuran byte)."""
    def listing(folder):
        return {(str(p.relative_to(folder)), p.stat().st_size) for p in folder.rglob("*") if p.is_file()}
    return listing(folder_a) == listing(folder_b)

def publish_processed(work_dir, processed_dir=PROCESSED_DIR):
    """Task publish: ganti processed lama dengan hasil baru yang sudah lolos validasi.
    Processed lama baru dihapus setelah processed baru terpasang; jika swap gagal → rollback."""
    incoming = processed_dir.with_name(processed_dir.name + "_incoming")
    previous = processed_dir.with_name(processed_dir.name + "_previous")

    # [1] Recovery dulu: processed_previous tidak boleh dihapus selama processed/ belum ada
    recover_processed(processed_dir)
    for folder in [incoming, previous]:
        if folder.exists():
            shutil.rmtree(folder)

    # [2] Salin hasil baru ke Drive, lalu pastikan salinannya utuh (processed lama belum disentuh)
    shutil.copytree(work_dir, incoming)
    if not same_files(work_dir, incoming):
        shutil.rmtree(incoming)
        raise RuntimeError("Salinan processed_incoming tidak utuh → publish dibatalkan, processed lama tetap.")

    # [3] Swap dengan rollback
    had_old = processed_dir.exists()
    if had_old:
        os.replace(processed_dir, previous)                              # processed lama → previous
    try:
        os.replace(incoming, processed_dir)                              # incoming → processed
    except Exception as error:
        print(f"   ❌ Swap gagal: {error}")
        if had_old and not processed_dir.exists():
            os.replace(previous, processed_dir)                          # ROLLBACK: previous → processed
            print(f"   ↩️ Rollback: {processed_dir.name}/ lama dikembalikan")
        raise

    # [4] Processed lama baru dihapus setelah processed baru terpasang
    if previous.exists():
        shutil.rmtree(previous)


# ==================== sel 81: read-back + quality gate
def validate_readback(work_dir, expected_rows, expected_journals, verbose=True):
    """Baca ulang hasil load dan jalankan cek kualitas. Return (DataFrame cek, sample record)."""
    checks = []

    def check(category, name, actual, expected):
        checks.append({"kategori": category, "cek": name, "actual": actual,
                       "expected": expected, "lolos": actual == expected})

    articles = pd.read_parquet(work_dir / "articles_enriched", partitioning=YEAR_PARTITIONING)
    matched = articles[articles["is_matched_to_doaj"]]
    check("row count", "Parquet articles = hasil transform", len(articles), expected_rows)
    check("key", "Parquet: DOI NULL", int(articles["DOI"].isna().sum()), 0)
    check("key", "Parquet: DOI duplikat", int(articles["DOI"].duplicated().sum()), 0)
    check("schema", "Parquet: kolom sesuai", sorted(articles.columns) == sorted(ARTICLE_OUTPUT_COLS), True)
    check("null", "sample_year NULL", int(articles["sample_year"].isna().sum()), 0)
    check("null", "matched tanpa journal_title", int(matched["journal_title"].isna().sum()), 0)
    check("konsistensi", "is_matched_to_doaj ⇔ doaj_id terisi",
          bool((articles["is_matched_to_doaj"] == articles["doaj_id"].notna()).all()), True)
    check("konsistensi", "match_status di luar daftar",
          int((~articles["match_status"].isin(MATCH_STATUSES)).sum()), 0)

    with closing(sqlite3.connect(work_dir / "publications.db")) as conn:
        query = lambda sql: conn.execute(sql).fetchone()[0]
        check("row count", "SQLite articles = hasil transform", query("SELECT COUNT(*) FROM articles"), expected_rows)
        check("row count", "SQLite journals_doaj = hasil clean", query("SELECT COUNT(*) FROM journals_doaj"),
              expected_journals)
        check("key", "SQLite: COUNT(DISTINCT doi) = COUNT(*)",
              query("SELECT COUNT(DISTINCT doi) FROM articles"), expected_rows)
        check("key", "SQLite: journal_license (doaj_id, license) duplikat",
              query("SELECT COUNT(*) - COUNT(DISTINCT doaj_id || '|' || license) FROM journal_license"), 0)
        check("null", "match_status NULL", query("SELECT COUNT(*) FROM articles WHERE match_status IS NULL"), 0)
        check("null", "APC converted tanpa fx_rate/fx_date",
              query("SELECT COUNT(*) FROM journals_doaj WHERE apc_conversion_status = 'converted' "
                    "AND (fx_rate IS NULL OR fx_date IS NULL)"), 0)
        check("konsistensi", "Pelanggaran foreign key", len(conn.execute("PRAGMA foreign_key_check").fetchall()), 0)
        sqlite_cols = [row[1] for row in conn.execute("PRAGMA table_info(articles)")]
        check("schema", "SQLite articles: jumlah kolom", len(sqlite_cols), 20)
        check("konsistensi", "DOI Parquet = DOI SQLite",
              set(pd.read_sql_query("SELECT doi FROM articles", conn)["doi"]) == set(articles["DOI"]), True)
        sample = pd.read_sql_query(
            "SELECT doi, title, issued_year, match_status, journal_title, license_raw, apc_amount_usd "
            "FROM v_enriched_publications ORDER BY doaj_id IS NULL, doi LIMIT 3", conn)

    report = pd.DataFrame(checks)
    if verbose:
        display(report)
        print("🔎 Sample record (dari view v_enriched_publications):")
        display(sample)
    return report, sample

def articles_fingerprint(db_path):
    """Sidik jari isi tabel articles (urut DOI) untuk membandingkan state antar run."""
    with closing(sqlite3.connect(db_path)) as conn:
        table = pd.read_sql_query("SELECT * FROM articles ORDER BY doi", conn)
    return int(pd.util.hash_pandas_object(table, index=False).sum())

FRESHNESS_MAX_DAYS = 35

QUALITY_DIR = "quality_reports"

READBACK_DIMENSION = {"row count": "completeness", "key": "uniqueness", "null": "completeness",
                      "konsistensi": "consistency", "schema": "validity"}

def raw_dimension(check_name):
    """Dimensi data quality untuk cek raw validation."""
    if "kolom" in check_name or "kurs" in check_name or "basis" in check_name:
        return "validity"
    return "completeness"

def quality_warnings(ctx):
    """Rule WARNING: dicatat di quality report, tidak menghentikan publish."""
    rules = []

    def warn(layer, dimension, rule, actual, expected, ok):
        rules.append({"layer": layer, "dimension": dimension, "rule": rule, "actual": str(actual),
                      "expected": str(expected), "severity": "WARNING", "result": "PASS" if ok else "WARN"})

    not_found = int(ctx["doaj_stats"]["apc_conversion_status"].get("currency_not_found", 0))
    warn("processed", "completeness", "APC dengan mata uang tanpa kurs (currency_not_found)",
         not_found, 0, not_found == 0)
    invalid_year = int(ctx["crossref_stats"]["invalid_year"])
    warn("processed", "validity", "artikel dengan tahun terbit tidak valid", invalid_year, 0, invalid_year == 0)
    ambiguous = int(ctx["integration_stats"]["ambiguous_issn"])
    warn("processed", "consistency", "artikel berstatus ambiguous_issn", ambiguous, 0, ambiguous == 0)
    warn("raw", "timeliness", "tanggal kurs = tanggal snapshot", ctx["fx_date"], ctx["snapshot_date"],
         ctx["fx_date"] == ctx["snapshot_date"])
    if ctx["run_type"] != "backfill":     # backfill memang sengaja memproses snapshot lama
        age = (pd.Timestamp(today_wita()) - pd.Timestamp(ctx["snapshot_date"])).days
        warn("candidate", "timeliness", f"umur snapshot ≤ {FRESHNESS_MAX_DAYS} hari (freshness)",
             age, f"≤ {FRESHNESS_MAX_DAYS}", age <= FRESHNESS_MAX_DAYS)
    return pd.DataFrame(rules)

def standardize_stop_report(report, layer, category_col):
    """Ubah laporan cek lama (raw / read-back) ke format quality report. Semua rule ini STOP."""
    if report is None or len(report) == 0:
        return pd.DataFrame()
    return pd.DataFrame({
        "layer": layer,
        "dimension": [raw_dimension(name) if layer == "raw" else READBACK_DIMENSION.get(cat, "validity")
                      for name, cat in zip(report["cek"], report[category_col])],
        "rule": report[category_col] + ": " + report["cek"],
        "actual": report["actual"].astype(str),
        "expected": report["expected"].astype(str),
        "severity": "STOP",
        "result": report["lolos"].map({True: "PASS", False: "FAIL"}),
    })

def save_quality_report(ctx):
    """Gabungkan rule STOP + WARNING satu run, tentukan status quality gate, simpan ke CSV per run."""
    parts = [standardize_stop_report(ctx.get("raw_report"), "raw", "sumber"),
             standardize_stop_report(ctx.get("readback_report"), "candidate", "kategori"),
             ctx.get("warning_report", pd.DataFrame())]
    parts = [part for part in parts if len(part) > 0]
    if not parts:                          # run berhenti sebelum ada cek kualitas yang dijalankan
        ctx["quality_gate"] = "NOT_RUN"
        return None
    report = pd.concat(parts, ignore_index=True)
    stop_failed = int(((report["severity"] == "STOP") & (report["result"] == "FAIL")).sum())
    warnings = int((report["result"] == "WARN").sum())
    if stop_failed > 0:
        gate = "FAIL"
    elif ctx.get("readback_report") is None:
        gate = "NOT_REACHED"               # cek STOP yang sudah jalan lolos, tapi run berhenti sebelum read-back
    else:
        gate = "PASS"
    ctx["quality_gate"] = gate
    report.insert(0, "quality_gate", gate)
    report.insert(0, "run_type", ctx["run_type"])
    report.insert(0, "snapshot_date", ctx["snapshot_date"])
    report.insert(0, "run_id", ctx["run_id"])
    folder = LOG_DIR / QUALITY_DIR
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"quality_report_{ctx['run_id']}.csv"
    report.to_csv(path, index=False)
    print(f"   🧾 Quality gate {gate}: {len(report)} rule, {stop_failed} STOP gagal, {warnings} WARNING "
          f"→ {path.relative_to(BASE_DIR)}")
    return report


# ==================== sel 84: PIPELINE_DAG
PIPELINE_DAG = {                       # task: [daftar task upstream]
    "extract_crossref":     [],
    "extract_doaj":         [],
    "extract_fx":           [],
    "write_manifest":       ["extract_crossref", "extract_doaj", "extract_fx"],
    "raw_validation":       ["write_manifest"],
    "clean_crossref":       ["raw_validation"],
    "clean_doaj":           ["raw_validation"],
    "integration":          ["clean_crossref", "clean_doaj"],
    "load":                 ["integration"],
    "processed_validation": ["load"],
    "publish":              ["processed_validation"],
}

def topological_levels(dag):
    """Kelompokkan task per level (algoritma Kahn). Task dalam satu level tidak saling bergantung.
    Raise ValueError jika ada dependency melingkar atau upstream yang tidak terdaftar."""
    unknown = {up for ups in dag.values() for up in ups} - set(dag)
    if unknown:
        raise ValueError(f"Upstream tidak terdaftar di DAG: {unknown}")
    remaining = {task: set(ups) for task, ups in dag.items()}
    levels = []
    while remaining:
        ready = sorted(task for task, ups in remaining.items() if not ups)   # semua upstream sudah selesai
        if not ready:
            raise ValueError(f"DAG mengandung siklus: {sorted(remaining)}")
        levels.append(ready)
        for task in ready:
            del remaining[task]
        for ups in remaining.values():
            ups.difference_update(ready)
    return levels

TASK_LEVELS = topological_levels(PIPELINE_DAG)

TASKS = [task for level in TASK_LEVELS for task in level]


# ==================== sel 86: identitas run
HISTORY_COLUMNS = ["run_id", "run_type", "snapshot_date", "run_timestamp", "output_dir", "status",
                   "articles_rows", "distinct_doi", "articles_fingerprint", "duration_seconds", "error"]

def complete_snapshots():
    """Tanggal snapshot raw yang sudah lengkap (punya manifest), urut dari terlama."""
    return sorted(path.stem.removeprefix("manifest_")
                  for path in (RAW_DIR / "_manifests").glob("manifest_*.json"))

def previous_runs(snapshot_date):
    """Berapa kali snapshot ini sudah pernah di-run (berhasil maupun gagal)."""
    history_file = LOG_DIR / "pipeline_run_history.csv"
    if not history_file.exists():
        return 0
    history = pd.read_csv(history_file, dtype=str)
    return int((history["snapshot_date"] == snapshot_date).sum())

def classify_run(snapshot_date):
    """Tentukan run_type: backfill (snapshot lama), rerun (snapshot terbaru, pernah di-run), atau normal."""
    snapshots = complete_snapshots()
    if snapshots and snapshot_date < snapshots[-1]:
        return "backfill"
    if previous_runs(snapshot_date) > 0:
        return "rerun"
    return "normal"

def publish_target(run_type, snapshot_date):
    """Folder tujuan publish: processed/ untuk snapshot terbaru, folder terpisah untuk backfill."""
    if run_type == "backfill":
        return BACKFILL_DIR / f"snapshot_date={snapshot_date}"
    return PROCESSED_DIR


# ==================== sel 88: TaskTracker
class TaskTracker:
    """Mencatat status setiap task (sesuai DAG) dalam satu run."""

    def __init__(self, run_id, snapshot_date):
        self.run_id = run_id
        self.snapshot_date = snapshot_date
        self.tasks = {name: {"state": "pending", "retries": 0, "started_at": None,
                             "finished_at": None, "duration_seconds": None, "message": None}
                      for name in TASKS}
        self.events = []
        self.current = None                                   # task yang sedang berjalan

    def _record(self, name, state, message=None):
        """Ubah status task dan catat kejadiannya."""
        self.tasks[name]["state"] = state
        if message is not None:
            self.tasks[name]["message"] = message
        self.events.append({"run_id": self.run_id, "task": name, "state": state,
                            "time": pd.Timestamp.now(tz=LOCAL_TZ).isoformat(), "message": message})

    def blocked_by(self, name):
        """Upstream (menurut DAG) yang gagal atau di-skip → task ini tidak boleh jalan."""
        return [up for up in PIPELINE_DAG[name] if self.tasks[up]["state"] in ("failed", "skipped")]

    def start(self, name):
        not_done = [up for up in PIPELINE_DAG[name] if self.tasks[up]["state"] != "success"]
        if not_done:                                          # pengaman: dependency wajib terpenuhi
            raise RuntimeError(f"{name} tidak boleh jalan: upstream belum success {not_done}")
        self.current = name
        self.tasks[name]["started_at"] = pd.Timestamp.now(tz=LOCAL_TZ)
        self._record(name, "running")
        print(f"   [{TASKS.index(name) + 1}/{len(TASKS)}] {name}")

    def retrying(self, message):
        if self.current is not None:
            self.tasks[self.current]["retries"] += 1
            self._record(self.current, "retrying", message)

    def success(self, message=None):
        self._finish("success", message)

    def fail(self, error):
        """Tandai task yang sedang berjalan sebagai failed."""
        if self.current is not None:
            self._finish("failed", f"{type(error).__name__}: {error}")

    def skip(self, name, upstream):
        self._record(name, "skipped", f"upstream tidak success: {', '.join(upstream)}")
        print(f"   [{TASKS.index(name) + 1}/{len(TASKS)}] {name} → skipped")

    def skip_all_pending(self, reason):
        """Dipakai jika run terhenti total (mis. interupsi): semua task yang belum jalan → skipped."""
        for name in TASKS:
            if self.tasks[name]["state"] == "pending":
                self._record(name, "skipped", reason)

    def _finish(self, state, message):
        task = self.tasks[self.current]
        task["finished_at"] = pd.Timestamp.now(tz=LOCAL_TZ)
        task["duration_seconds"] = round((task["finished_at"] - task["started_at"]).total_seconds(), 1)
        self._record(self.current, state, message)
        self.current = None

    def table(self):
        return pd.DataFrame([{"run_id": self.run_id, "snapshot_date": self.snapshot_date, "task": name,
                              "state": t["state"], "retries": t["retries"],
                              "started_at": t["started_at"].isoformat() if t["started_at"] is not None else None,
                              "finished_at": t["finished_at"].isoformat() if t["finished_at"] is not None else None,
                              "duration_seconds": t["duration_seconds"], "message": t["message"]}
                             for name, t in self.tasks.items()])

    def save(self):
        """Tambahkan (append) status task & riwayat kejadian ke folder logs/."""
        for table, file_name in [(self.table(), "task_runs.csv"), (pd.DataFrame(self.events), "task_events.csv")]:
            append_csv(LOG_DIR / file_name, table)


# ==================== sel 89: fungsi task + run_pipeline
def task_extract_crossref(ctx):
    if ctx["already_complete"]:
        return "snapshot sudah lengkap, dilewati"
    extract_crossref(ctx["snapshot_date"])
    return "Crossref diambil"

def task_extract_doaj(ctx):
    if ctx["already_complete"]:
        return "snapshot sudah lengkap, dilewati"
    extract_doaj(ctx["snapshot_date"])
    return "DOAJ diambil"

def task_extract_fx(ctx):
    if ctx["already_complete"]:
        return "snapshot sudah lengkap, dilewati"
    extract_fx(ctx["snapshot_date"])
    return "kurs diambil"

def task_write_manifest(ctx):
    if ctx["already_complete"]:
        return "manifest sudah ada, dilewati"
    write_manifest(ctx["snapshot_date"])
    return "manifest ditulis"

def task_raw_validation(ctx):
    ctx["crossref_raw"], ctx["doaj_raw"], ctx["fx_table"], ctx["fx_date"] = load_raw(ctx["snapshot_date"])
    try:
        report = validate_raw(ctx["snapshot_date"], ctx["crossref_raw"], ctx["doaj_raw"], ctx["fx_table"],
                              verbose=False)
    except IncompleteSnapshotError as error:
        ctx["raw_report"] = getattr(error, "report", None)
        raise
    ctx["raw_report"] = report
    return f"{len(report)}/{len(report)} cek raw lolos"

def task_clean_crossref(ctx):
    ctx["cleaned_crossref"], ctx["crossref_stats"] = clean_crossref(ctx["crossref_raw"], verbose=False)
    return f"{len(ctx['cleaned_crossref']):,} artikel"

def task_clean_doaj(ctx):
    ctx["cleaned_doaj"], ctx["journal_license"], ctx["doaj_stats"] = clean_doaj(
        ctx["doaj_raw"], ctx["fx_table"], ctx["fx_date"], ctx["snapshot_date"], verbose=False)
    return f"{len(ctx['cleaned_doaj']):,} jurnal"

def task_integration(ctx):
    ctx["final"], ctx["integration_stats"] = integrate(ctx["cleaned_crossref"], ctx["cleaned_doaj"],
                                                       verbose=False)
    return f"{ctx['integration_stats']['matched']:,} artikel ter-match"

def task_load(ctx):
    run_record = {
        "run_id": ctx["run_id"], "run_type": ctx["run_type"], "run_timestamp": ctx["run_timestamp"],
        "snapshot_date": ctx["snapshot_date"], "crossref_raw_rows": len(ctx["crossref_raw"]),
        "articles_rows": len(ctx["final"]), "doaj_raw_rows": len(ctx["doaj_raw"]),
        "journals_rows": len(ctx["cleaned_doaj"]),
        **{status: ctx["integration_stats"][status] for status in MATCH_STATUSES},
        "invalid_year": ctx["crossref_stats"]["invalid_year"], "fx_date": ctx["fx_date"],
        "duration_seconds": round(time.time() - ctx["started"], 1),
    }
    ctx["work_dir"] = LOCAL_WORK_DIR / ctx["run_id"]
    build_processed(ctx["final"], ctx["cleaned_doaj"], ctx["journal_license"], ctx["fx_table"],
                    run_record, ctx["work_dir"], ctx["target_dir"])
    return f"ditulis ke {ctx['work_dir']}"

def task_processed_validation(ctx):
    """Quality gate: rule STOP (read-back) menentukan publish; rule WARNING hanya dicatat."""
    report, _ = validate_readback(ctx["work_dir"], len(ctx["final"]), len(ctx["cleaned_doaj"]), verbose=False)
    ctx["readback_report"] = report
    ctx["warning_report"] = quality_warnings(ctx)
    n_warn = int((ctx["warning_report"]["result"] == "WARN").sum())
    failed = report[~report["lolos"]]
    if len(failed) > 0:
        display(failed)
        raise ValueError(f"Quality gate FAIL: {len(failed)} cek read-back (STOP) gagal → processed lama TIDAK diganti.")
    return f"quality gate PASS: {len(report)}/{len(report)} cek STOP lolos, {n_warn} WARNING"

def task_publish(ctx):
    publish_processed(ctx["work_dir"], ctx["target_dir"])
    shutil.rmtree(ctx["work_dir"])
    return f"{ctx['target_dir'].relative_to(BASE_DIR)}/ diganti"

TASK_FUNCTIONS = {
    "extract_crossref": task_extract_crossref, "extract_doaj": task_extract_doaj,
    "extract_fx": task_extract_fx, "write_manifest": task_write_manifest,
    "raw_validation": task_raw_validation, "clean_crossref": task_clean_crossref,
    "clean_doaj": task_clean_doaj, "integration": task_integration, "load": task_load,
    "processed_validation": task_processed_validation, "publish": task_publish,
}

assert set(TASK_FUNCTIONS) == set(PIPELINE_DAG), "Setiap task di DAG harus punya fungsi"

def run_pipeline(snapshot_date=None):
    """Jalankan seluruh task DAG untuk satu snapshot (urutan topological). Return ringkasan run."""
    global ACTIVE_TRACKER
    snapshot_date = snapshot_date or pd.Timestamp.now(tz=LOCAL_TZ).strftime("%Y-%m-%d")
    run_start = pd.Timestamp.now(tz="UTC")                       # runtime: kapan run ini benar-benar dieksekusi
    run_id = "run_" + run_start.strftime("%Y%m%dT%H%M%S%f")
    run_type = classify_run(snapshot_date)                       # normal / rerun / backfill
    target_dir = publish_target(run_type, snapshot_date)         # processed/ atau processed_backfill/...
    started = time.time()
    summary = {"run_id": run_id, "run_type": run_type, "snapshot_date": snapshot_date,
               "run_timestamp": run_start.isoformat(), "output_dir": str(target_dir.relative_to(BASE_DIR)),
               "status": "failed", "error": None}
    print(f"▶️ {run_id} | snapshot {snapshot_date} | {run_type} | "
          f"dieksekusi {run_start.tz_convert(LOCAL_TZ):%Y-%m-%d %H:%M:%S} WITA")
    print(f"   output → {summary['output_dir']}/")
    tracker = TaskTracker(run_id, snapshot_date)
    ACTIVE_TRACKER = tracker
    ctx = {"snapshot_date": snapshot_date, "run_id": run_id, "run_type": run_type,
           "run_timestamp": run_start.isoformat(), "target_dir": target_dir, "started": started,
           "already_complete": manifest_path(snapshot_date).exists()}
    first_error = None

    try:
        recover_processed()                     # pulihkan processed jika run sebelumnya terhenti saat publish
        if run_type == "backfill" and not ctx["already_complete"]:
            raise ValueError(f"Backfill {snapshot_date} ditolak: raw snapshot belum lengkap (manifest tidak ada). "
                             "Sumber hanya menyediakan data saat ini, jadi snapshot lama tidak bisa diambil ulang.")
        if not ctx["already_complete"]:         # snapshot baru → wajib tanggal hari ini (1 snapshot = 1 hari)
            assert_extract_allowed(snapshot_date)
        for task_name in TASKS:                 # urutan dari DAG (topological order)
            blocked = tracker.blocked_by(task_name)
            if blocked:                         # upstream gagal → task ini dan turunannya di-skip
                tracker.skip(task_name, blocked)
                continue
            tracker.start(task_name)
            try:
                tracker.success(TASK_FUNCTIONS[task_name](ctx))
            except Exception as error:          # task gagal → cabang lain yang tidak bergantung tetap jalan
                tracker.fail(error)
                print(f"      ❌ {type(error).__name__}: {error}")
                first_error = first_error or error
        if first_error is not None:
            raise first_error

        summary.update({
            "status": "success", "articles_rows": len(ctx["final"]),
            "distinct_doi": int(ctx["final"]["DOI"].nunique()), "journals_rows": len(ctx["cleaned_doaj"]),
            "journal_license_rows": len(ctx["journal_license"]), "matched": ctx["integration_stats"]["matched"],
            "articles_fingerprint": articles_fingerprint(target_dir / "publications.db"),
        })
        print(f"   ✅ selesai dalam {time.time() - started:.1f} detik")
        return summary
    except BaseException as error:              # termasuk interupsi (mis. tombol Stop) agar tetap tercatat
        summary["error"] = f"{type(error).__name__}: {error}"
        tracker.fail(error)                     # run terhenti total di tengah task (bukan Exception biasa)
        tracker.skip_all_pending(f"run terhenti: {type(error).__name__}")
        failed_tasks = [name for name, task in tracker.tasks.items() if task["state"] == "failed"]
        where = f"di task {', '.join(failed_tasks)}" if failed_tasks else "sebelum task pertama"
        print(f"   ❌ run gagal {where}: {summary['error']}")
        raise
    finally:
        ACTIVE_TRACKER = None
        tracker.save()
        quality = None
        try:
            quality = save_quality_report(ctx)  # quality report per run, termasuk run yang gagal
        except Exception as error:              # pencatatan tidak boleh menutupi error pipeline
            print(f"   ⚠️ Quality report gagal ditulis: {error}")
        task_table = tracker.table()
        task_table.insert(1, "upstream", [", ".join(PIPELINE_DAG[t]) or "-" for t in task_table["task"]])
        display(task_table[["task", "upstream", "state", "retries", "duration_seconds", "message"]])
        summary["duration_seconds"] = round(time.time() - started, 1)
        history_file = LOG_DIR / "pipeline_run_history.csv"
        history = pd.DataFrame([{k: summary.get(k) for k in HISTORY_COLUMNS}])
        if history_file.exists():                # baca sebagai teks agar fingerprint tidak berubah jadi float
            history = pd.concat([pd.read_csv(history_file, dtype=str), history], ignore_index=True)
        history[HISTORY_COLUMNS].to_csv(history_file, index=False)   # run lama tanpa run_type → kosong

        try:
            write_monitoring(ctx, summary, tracker, quality)   # monitoring summary + alert per run
        except Exception as error:              # pencatatan tidak boleh menutupi error pipeline
            print(f"   ⚠️ Monitoring/alert gagal ditulis: {error}")
        try:
            write_run_metadata(ctx, summary, tracker)          # metadata & lineage per run
        except Exception as error:              # pencatatan tidak boleh menutupi error pipeline
            print(f"   ⚠️ Run metadata gagal ditulis: {error}")


# ==================== sel 91: monitoring + alert
def append_csv(path, table):
    """Tambahkan baris ke CSV log. Jika kolom berubah (mis. kolom baru), file ditulis ulang agar tetap rapi."""
    if path.exists():
        old_columns = list(pd.read_csv(path, nrows=0).columns)
        if set(old_columns) == set(table.columns):
            table = table[old_columns]                # samakan urutan kolom dengan file lama
        else:
            old = pd.read_csv(path, dtype=str)
            pd.concat([old, table.astype(str)], ignore_index=True).to_csv(path, index=False)
            return
    table.to_csv(path, mode="a", header=not path.exists(), index=False)

def write_monitoring(ctx, summary, tracker, quality):
    """Satu baris monitoring summary per run + alert (ERROR / WARNING) ke folder logs/."""
    tasks = tracker.tasks
    failed = [name for name, t in tasks.items() if t["state"] == "failed"]
    durations = {name: t["duration_seconds"] for name, t in tasks.items() if t["duration_seconds"] is not None}
    slowest = max(durations, key=durations.get) if durations else None
    articles = len(ctx["final"]) if "final" in ctx else None
    matched = ctx["integration_stats"]["matched"] if "integration_stats" in ctx else None
    stop_failed = warnings = None
    if quality is not None:
        stop_failed = int(((quality["severity"] == "STOP") & (quality["result"] == "FAIL")).sum())
        warnings = int((quality["result"] == "WARN").sum())
    row = {
        "run_id": ctx["run_id"], "run_type": ctx["run_type"], "snapshot_date": ctx["snapshot_date"],
        "run_timestamp": ctx["run_timestamp"], "status": summary["status"],
        "failed_tasks": ", ".join(failed) or "-",
        "skipped_tasks": sum(t["state"] == "skipped" for t in tasks.values()),
        "total_retries": sum(t["retries"] for t in tasks.values()),
        "duration_seconds": summary.get("duration_seconds"),
        "slowest_task": slowest or "-", "slowest_task_seconds": durations.get(slowest),
        "crossref_raw_rows": len(ctx["crossref_raw"]) if "crossref_raw" in ctx else None,
        "articles_rows": articles,
        "journals_rows": len(ctx["cleaned_doaj"]) if "cleaned_doaj" in ctx else None,
        "matched": matched,
        "match_rate_pct": round(matched / articles * 100, 2) if articles else None,
        "quality_gate": ctx.get("quality_gate", "NOT_RUN"), "stop_failed": stop_failed, "warnings": warnings,
        "snapshot_age_days": (pd.Timestamp(today_wita()) - pd.Timestamp(ctx["snapshot_date"])).days,
        "fx_date": ctx.get("fx_date"), "error": summary.get("error"),
    }
    append_csv(LOG_DIR / "monitoring_summary.csv", pd.DataFrame([row]))

    now = pd.Timestamp.now(tz=LOCAL_TZ).isoformat()
    alerts = []
    if summary["status"] != "success":
        where = f"task {row['failed_tasks']}" if failed else "sebelum task pertama"
        alerts.append(("ERROR", "pipeline", f"run gagal di {where}: {summary.get('error')}"))
    if row["quality_gate"] == "FAIL":
        alerts.append(("ERROR", "quality_gate", f"quality gate FAIL: {stop_failed} rule STOP gagal"))
    if quality is not None:
        for _, rule in quality[quality["result"] == "WARN"].iterrows():
            alerts.append(("WARNING", "quality_gate",
                           f"{rule['rule']}: actual {rule['actual']}, expected {rule['expected']}"))
    if alerts:
        append_csv(LOG_DIR / "alerts.csv", pd.DataFrame(
            [{"time": now, "run_id": ctx["run_id"], "snapshot_date": ctx["snapshot_date"],
              "severity": severity, "source": source, "message": message}
             for severity, source, message in alerts]))
    n_error = sum(a[0] == "ERROR" for a in alerts)
    slowest_text = f"{slowest} ({durations[slowest]} dtk)" if slowest else "tidak ada task yang berjalan"
    print(f"   📈 Monitoring: status {row['status']}, durasi {row['duration_seconds']} dtk, "
          f"task terlama {slowest_text}, quality gate {row['quality_gate']}"
          f" | 🚨 alert: {n_error} ERROR, {len(alerts) - n_error} WARNING")
    return row


# ==================== sel 92: run metadata
PIPELINE_VERSION = "final-project-1.0"

METADATA_DIR = "run_metadata"

TRACKED_PACKAGES = ["requests", "pandas", "numpy", "pyarrow"]

def file_sha256(path, chunk_size=1 << 20):
    """Checksum SHA-256 satu file (dibaca per 1 MB agar hemat memori)."""
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()

def relative_to_base(path):
    try:
        return str(Path(path).relative_to(BASE_DIR))
    except ValueError:
        return str(path)

def describe_file(path):
    return {"path": relative_to_base(path), "bytes": path.stat().st_size, "sha256": file_sha256(path)}

def package_versions():
    versions = {"python": platform.python_version()}
    for name in TRACKED_PACKAGES:
        try:
            versions[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            versions[name] = None
    return versions

def raw_inputs(snapshot_date):
    """Raw yang dipakai run ini, dibaca dari manifest snapshot (path + jumlah record + checksum)."""
    path = manifest_path(snapshot_date)
    if not path.exists():
        return {"manifest": None, "note": "snapshot raw belum lengkap (manifest tidak ada), tidak ada raw yang dipakai"}
    sources = json.loads(path.read_text(encoding="utf-8"))["sources"]
    folder = lambda source: RAW_DIR / source / f"ingestion_date={snapshot_date}"   # tanpa mkdir
    return {
        "manifest": describe_file(path),
        "crossref": {"endpoint": sources["crossref"]["endpoint"], "records": sources["crossref"]["records"],
                     "files": [describe_file(folder("crossref") / name) for name in sources["crossref"]["files"]]},
        "doaj": {"endpoint": sources["doaj"]["endpoint"], "records": sources["doaj"]["records"],
                 "file": describe_file(folder("doaj") / sources["doaj"]["file"])},
        "fx_rates": {"endpoint": sources["fx_rates"]["endpoint"],
                     "provider_last_update_utc": sources["fx_rates"]["provider_last_update_utc"],
                     "file": describe_file(folder("fx_rates") / sources["fx_rates"]["file"])},
    }

def write_run_metadata(ctx, summary, tracker):
    """1 file JSON per run: sumber, tanggal, run_id, raw yang dipakai, output + checksum, row count, versi."""
    published = tracker.tasks["publish"]["state"] == "success"
    count = lambda key: len(ctx[key]) if key in ctx else None
    stats = ctx.get("integration_stats", {})
    target_dir = Path(ctx["target_dir"])
    metadata = {
        "run_id": ctx["run_id"],
        "run_type": ctx["run_type"],
        "snapshot_date": ctx["snapshot_date"],                    # logical date = tanggal snapshot raw
        "run_timestamp_utc": ctx["run_timestamp"],                # kapan run benar-benar dieksekusi
        "status": summary["status"],
        "error": summary.get("error"),
        "quality_gate": ctx.get("quality_gate", "NOT_RUN"),
        "pipeline_version": PIPELINE_VERSION,
        "environment": package_versions(),
        "tasks": {name: task["state"] for name, task in tracker.tasks.items()},
        "inputs": raw_inputs(ctx["snapshot_date"]),
        "row_counts": {
            "crossref_raw": count("crossref_raw"), "doaj_raw": count("doaj_raw"), "fx_currencies": count("fx_table"),
            "articles": count("final"),
            "distinct_doi": int(ctx["final"]["DOI"].nunique()) if "final" in ctx else None,
            "journals": count("cleaned_doaj"), "journal_license": count("journal_license"),
            **{status: int(stats[status]) if status in stats else None for status in MATCH_STATUSES},
        },
        "output": {
            "dir": relative_to_base(target_dir),
            "published": published,
            "articles_fingerprint": summary.get("articles_fingerprint"),
            "files": [describe_file(p) for p in sorted(target_dir.rglob("*")) if p.is_file()] if published else [],
            "note": None if published else "publish tidak terjadi: output_dir tetap berisi hasil run sebelumnya",
        },
        "logs": {
            "quality_report": relative_to_base(LOG_DIR / QUALITY_DIR / f"quality_report_{ctx['run_id']}.csv"),
            "task_runs": relative_to_base(LOG_DIR / "task_runs.csv"),
            "monitoring_summary": relative_to_base(LOG_DIR / "monitoring_summary.csv"),
        },
    }
    folder = LOG_DIR / METADATA_DIR
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"run_metadata_{ctx['run_id']}.json"
    tmp_file = path.with_name(path.name + ".tmp")
    tmp_file.write_text(json.dumps(metadata, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    os.replace(tmp_file, path)
    print(f"   🧾 Run metadata: {relative_to_base(path)} ({len(metadata['output']['files'])} file output ber-checksum)")
    return metadata
